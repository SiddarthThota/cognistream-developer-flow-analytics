"""Event serialization, in-batch deduplication, and batch insertion for ClickHouse."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import timezone
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from database.client import ClickHouseClient, ClickHouseClientError, ClickHouseConnectionError
from processing.exceptions import NormalizationError
from processing.identity import canonical_json_dumps
from processing.models import UnifiedEvent, _unfreeze_json_value

logger = logging.getLogger(__name__)

RAW_EVENTS_TABLE = "cognistream.raw_events"

# Exact 12 UnifiedEvent columns in `cognistream.raw_events` table order.
# `_ingested_at` is intentionally omitted so ClickHouse applies `DEFAULT now64(6, 'UTC')`.
RAW_EVENTS_COLUMNS: tuple[str, ...] = (
    "event_id",
    "source",
    "provenance_type",
    "event_type",
    "timestamp",
    "developer_id",
    "application",
    "activity_category",
    "repository",
    "duration_seconds",
    "is_simulated",
    "metadata",
)


class EventSerializationError(ClickHouseClientError):
    """Raised when an event cannot be serialized into the ClickHouse contract."""


class DuplicateEventConflictError(ClickHouseClientError):
    """Raised when the same event_id appears in a batch with conflicting fields."""


class BatchInsertResult(BaseModel):
    """Safe, credential-free summary returned by `insert_events()`.

    `inserted_count` reports the number of unique rows submitted through a
    successful ClickHouse driver insert call. It does not represent confirmed
    unique logical records in the database, post-merge row counts, or an
    exactly-once persistence guarantee.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    table: str = RAW_EVENTS_TABLE
    submitted_count: int = Field(ge=0)
    unique_count: int = Field(ge=0)
    duplicate_count: int = Field(ge=0)
    inserted_count: int = Field(ge=0)


def serialize_event(event: UnifiedEvent) -> tuple[Any, ...]:
    """Serialize one validated `UnifiedEvent` into a 12-column row tuple.

    Preserves UTC microsecond timestamps, nullable `None` values, and canonical
    JSON string encoding for `metadata` without mutating the input model.
    """
    if not isinstance(event, UnifiedEvent):
        raise EventSerializationError(
            f"Expected UnifiedEvent instance, got {type(event).__name__}."
        )

    ts = event.timestamp
    if ts.tzinfo is None:
        raise EventSerializationError("UnifiedEvent timestamp must be timezone-aware UTC.")
    ts_utc = ts.astimezone(timezone.utc)

    metadata_json: str | None
    if event.metadata is None:
        metadata_json = None
    else:
        plain_metadata = _unfreeze_json_value(event.metadata)
        if not isinstance(plain_metadata, dict):
            raise EventSerializationError("UnifiedEvent metadata must be a JSON object or null.")
        try:
            metadata_json = canonical_json_dumps(plain_metadata)
        except NormalizationError as exc:
            raise EventSerializationError(
                "UnifiedEvent metadata failed canonical JSON serialization."
            ) from exc

    return (
        event.event_id,
        event.source,
        event.provenance_type,
        event.event_type,
        ts_utc,
        event.developer_id,
        event.application,
        event.activity_category,
        event.repository,
        event.duration_seconds,
        bool(event.is_simulated),
        metadata_json,
    )


def prepare_event_rows(
    events: Sequence[UnifiedEvent],
) -> tuple[list[tuple[Any, ...]], int, int]:
    """Serialize events and perform strict in-batch deduplication by `event_id`.

    - Identical repeated events (matching full 12-column payload including
      `developer_id`, `timestamp`, and `event_id`) are collapsed to one row.
    - Conflicting duplicates sharing an `event_id` raise `DuplicateEventConflictError`.
    """
    if not isinstance(events, Sequence) or isinstance(events, (str, bytes)):
        raise EventSerializationError("events must be a sequence of UnifiedEvent instances.")

    submitted_count = len(events)
    seen_by_event_id: dict[str, tuple[Any, ...]] = {}
    unique_rows: list[tuple[Any, ...]] = []
    duplicate_count = 0

    for event in events:
        row = serialize_event(event)
        event_id = row[0]
        existing = seen_by_event_id.get(event_id)
        if existing is None:
            seen_by_event_id[event_id] = row
            unique_rows.append(row)
        elif existing == row:
            duplicate_count += 1
        else:
            raise DuplicateEventConflictError(
                "Conflicting duplicate event_id detected within batch; "
                "all fields including developer_id and timestamp must match."
            )

    return unique_rows, submitted_count, duplicate_count


def insert_events(
    events: Sequence[UnifiedEvent],
    *,
    client: ClickHouseClient,
    table: str = RAW_EVENTS_TABLE,
) -> BatchInsertResult:
    """Insert validated `UnifiedEvent` records into `cognistream.raw_events`.

    Empty batches return immediately without issuing an `INSERT`. No hidden
    retries are performed; callers must account for asynchronous `ReplacingMergeTree`
    background merges when reading from `cognistream.raw_events`.
    """
    if not isinstance(client, ClickHouseClient):
        raise EventSerializationError("client must be a ClickHouseClient instance.")
    if table != RAW_EVENTS_TABLE:
        raise EventSerializationError(
            "Unsupported target table; insert_events only writes to cognistream.raw_events."
        )

    unique_rows, submitted_count, duplicate_count = prepare_event_rows(events)
    unique_count = len(unique_rows)

    if unique_count == 0:
        return BatchInsertResult(
            table=table,
            submitted_count=0,
            unique_count=0,
            duplicate_count=0,
            inserted_count=0,
        )

    raw_client = client.connect()
    try:
        raw_client.insert(
            table,
            unique_rows,
            column_names=list(RAW_EVENTS_COLUMNS),
        )
    except Exception as exc:
        logger.warning(
            "ClickHouse insert failed table=%s unique_count=%d error_type=%s",
            table,
            unique_count,
            type(exc).__name__,
        )
        raise ClickHouseConnectionError(
            f"ClickHouse insert failed for table={table} (error_type={type(exc).__name__})."
        ) from None

    logger.info(
        "Inserted batch table=%s submitted=%d unique=%d duplicates_collapsed=%d",
        table,
        submitted_count,
        unique_count,
        duplicate_count,
    )
    return BatchInsertResult(
        table=table,
        submitted_count=submitted_count,
        unique_count=unique_count,
        duplicate_count=duplicate_count,
        inserted_count=unique_count,
    )


def insert_polars_events(
    df: Any,
    *,
    client: ClickHouseClient,
    table: str = RAW_EVENTS_TABLE,
) -> BatchInsertResult:
    """Validate a Polars DataFrame and delegate insertion to `insert_events()`.

    Uses local imports for `processing.polars_loader` to keep module import
    overhead low and avoid circular imports with `processing.__init__`.
    Does not create a second ClickHouse writer or perform hidden retries.
    """
    from processing.polars_loader import _row_to_unified_event, validate_polars_events

    if not isinstance(client, ClickHouseClient):
        raise EventSerializationError("client must be a ClickHouseClient instance.")
    if table != RAW_EVENTS_TABLE:
        raise EventSerializationError(
            "Unsupported target table; insert_polars_events only writes to cognistream.raw_events."
        )

    validated_df = validate_polars_events(df)
    if validated_df.height == 0:
        return BatchInsertResult(
            table=table,
            submitted_count=0,
            unique_count=0,
            duplicate_count=0,
            inserted_count=0,
        )

    events = [_row_to_unified_event(row) for row in validated_df.iter_rows(named=False)]
    return insert_events(events, client=client, table=table)
