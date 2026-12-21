"""Read-only parameterized ClickHouse raw-event reader with keyset pagination."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from database.client import ClickHouseClient, ClickHouseClientError, ClickHouseConnectionError
from database.writer import RAW_EVENTS_COLUMNS, RAW_EVENTS_TABLE
from processing.exceptions import NormalizationError
from processing.identity import validate_pseudonymous_developer_id
from processing.models import PROVENANCE_MATRIX
from processing.timestamps import normalize_timestamp

logger = logging.getLogger(__name__)

DEFAULT_READ_LIMIT = 5_000
MAX_READ_LIMIT = 50_000

_SELECT_COLUMNS_SQL = ", ".join(RAW_EVENTS_COLUMNS)


class ClickHouseReadError(ClickHouseClientError):
    """Raised when ClickHouse read parameters or returned metadata are invalid."""


class RawEventPage(BaseModel):
    """Immutable page of raw UnifiedEvent tuples read from `cognistream.raw_events`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    columns: tuple[str, ...] = RAW_EVENTS_COLUMNS
    rows: tuple[tuple[Any, ...], ...] = ()
    returned_count: int = Field(ge=0)
    has_more: bool = False
    next_cursor: tuple[str, datetime, str] | None = None


def _ensure_utc_datetime(value: object) -> datetime:
    """Attach UTC to naive datetimes from ClickHouse or convert aware datetimes to UTC."""
    if not isinstance(value, datetime):
        raise ClickHouseReadError(
            f"Expected datetime timestamp from ClickHouse, got {type(value).__name__}."
        )
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _normalize_row_timestamps(row: tuple[Any, ...] | list[Any]) -> tuple[Any, ...]:
    """Ensure exact 12-column tuple with UTC-aware microsecond timestamp at index 4."""
    if len(row) != len(RAW_EVENTS_COLUMNS):
        raise ClickHouseReadError(
            f"Expected {len(RAW_EVENTS_COLUMNS)} columns from ClickHouse, got {len(row)}."
        )
    items = list(row)
    items[4] = _ensure_utc_datetime(items[4])
    return tuple(items)


def fetch_raw_events(
    *,
    client: ClickHouseClient,
    start_time: datetime | str | None = None,
    end_time: datetime | str | None = None,
    source: str | None = None,
    developer_id: str | None = None,
    limit: int = DEFAULT_READ_LIMIT,
    cursor: tuple[str, datetime, str] | None = None,
) -> RawEventPage:
    """Read a bounded page of normalized events from `cognistream.raw_events FINAL`.

    Uses parameterized SQL and deterministic keyset pagination over the complete
    sorting key `(developer_id, timestamp, event_id)`. Never logs credentials,
    raw developer IDs, or metadata payloads.
    """
    if not isinstance(client, ClickHouseClient):
        raise ClickHouseReadError("client must be a ClickHouseClient instance.")
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > MAX_READ_LIMIT:
        raise ClickHouseReadError(
            f"limit must be an integer between 1 and {MAX_READ_LIMIT}."
        )

    where_clauses: list[str] = []
    params: dict[str, Any] = {"limit_plus_one": limit + 1}

    start_dt: datetime | None = None
    end_dt: datetime | None = None
    if start_time is not None:
        try:
            start_dt = normalize_timestamp(start_time)
        except NormalizationError as exc:
            raise ClickHouseReadError("Invalid start_time filter.") from exc
        where_clauses.append("timestamp >= %(start_time)s")
        params["start_time"] = start_dt

    if end_time is not None:
        try:
            end_dt = normalize_timestamp(end_time)
        except NormalizationError as exc:
            raise ClickHouseReadError("Invalid end_time filter.") from exc
        where_clauses.append("timestamp <= %(end_time)s")
        params["end_time"] = end_dt

    if start_dt is not None and end_dt is not None and start_dt > end_dt:
        raise ClickHouseReadError("start_time must not be later than end_time.")

    if source is not None:
        if source not in PROVENANCE_MATRIX:
            raise ClickHouseReadError("Unsupported source filter.")
        where_clauses.append("source = %(source)s")
        params["source"] = source

    if developer_id is not None:
        try:
            validated_dev = validate_pseudonymous_developer_id(developer_id)
        except NormalizationError as exc:
            raise ClickHouseReadError("Invalid pseudonymous developer_id filter.") from exc
        where_clauses.append("developer_id = %(developer_id)s")
        params["developer_id"] = validated_dev

    if cursor is not None:
        if not isinstance(cursor, (tuple, list)) or len(cursor) != 3:
            raise ClickHouseReadError("cursor must be a 3-tuple (developer_id, timestamp, event_id).")
        c_dev, c_ts, c_evt = cursor
        if not isinstance(c_dev, str):
            raise ClickHouseReadError("Invalid cursor developer_id type.")
        try:
            validated_c_dev = validate_pseudonymous_developer_id(c_dev)
            normalized_c_ts = normalize_timestamp(c_ts)
        except NormalizationError as exc:
            raise ClickHouseReadError("Invalid pagination cursor.") from exc
        if not isinstance(c_evt, str) or not c_evt.strip():
            raise ClickHouseReadError("Invalid cursor event_id.")
        where_clauses.append(
            "(developer_id, timestamp, event_id) > (%(cursor_dev)s, %(cursor_ts)s, %(cursor_evt)s)"
        )
        params["cursor_dev"] = validated_c_dev
        params["cursor_ts"] = normalized_c_ts
        params["cursor_evt"] = c_evt.strip()

    where_sql = f" WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    sql = (
        f"SELECT {_SELECT_COLUMNS_SQL} FROM {RAW_EVENTS_TABLE} FINAL"
        f"{where_sql} "
        "ORDER BY developer_id ASC, timestamp ASC, event_id ASC "
        "LIMIT %(limit_plus_one)s"
    )

    raw_client = client.connect()
    try:
        result = raw_client.query(sql, parameters=params, query_tz="UTC")
        raw_rows = result.result_rows
    except Exception as exc:
        logger.warning(
            "ClickHouse read failed table=%s error_type=%s",
            RAW_EVENTS_TABLE,
            type(exc).__name__,
        )
        raise ClickHouseConnectionError(
            f"ClickHouse read query failed for {RAW_EVENTS_TABLE} (error_type={type(exc).__name__})."
        ) from None

    has_more = len(raw_rows) > limit
    page_rows = tuple(_normalize_row_timestamps(r) for r in raw_rows[:limit])
    next_cursor: tuple[str, datetime, str] | None = None
    if has_more and page_rows:
        last = page_rows[-1]
        try:
            cursor_dev = validate_pseudonymous_developer_id(last[5])
            cursor_ts = normalize_timestamp(last[4])
        except NormalizationError as exc:
            raise ClickHouseReadError("Generated pagination cursor failed validation.") from exc
        if not isinstance(last[0], str) or not last[0].strip():
            raise ClickHouseReadError("Generated pagination cursor event_id is invalid.")
        next_cursor = (cursor_dev, cursor_ts, last[0].strip())

    logger.info(
        "Read page table=%s returned=%d has_more=%s",
        RAW_EVENTS_TABLE,
        len(page_rows),
        has_more,
    )
    return RawEventPage(
        columns=RAW_EVENTS_COLUMNS,
        rows=page_rows,
        returned_count=len(page_rows),
        has_more=has_more,
        next_cursor=next_cursor,
    )


def iter_raw_event_pages(
    *,
    client: ClickHouseClient,
    start_time: datetime | str | None = None,
    end_time: datetime | str | None = None,
    source: str | None = None,
    developer_id: str | None = None,
    page_size: int = DEFAULT_READ_LIMIT,
) -> Iterator[RawEventPage]:
    """Iterate through `cognistream.raw_events FINAL` in bounded keyset-paginated pages."""
    cursor: tuple[str, datetime, str] | None = None
    while True:
        page = fetch_raw_events(
            client=client,
            start_time=start_time,
            end_time=end_time,
            source=source,
            developer_id=developer_id,
            limit=page_size,
            cursor=cursor,
        )
        yield page
        if not page.has_more or page.next_cursor is None:
            break
        cursor = page.next_cursor
