"""Polars DataFrame loading, schema enforcement, and deduplication for UnifiedEvent."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import timezone
from typing import Any

import polars as pl
from pydantic import ValidationError

from processing.exceptions import NormalizationError, SchemaValidationError
from processing.identity import canonical_json_dumps
from processing.models import UnifiedEvent, _unfreeze_json_value

UNIFIED_EVENT_POLARS_SCHEMA: dict[str, pl.DataType] = {
    "event_id": pl.String,
    "source": pl.String,
    "provenance_type": pl.String,
    "event_type": pl.String,
    "timestamp": pl.Datetime("us", "UTC"),
    "developer_id": pl.String,
    "application": pl.String,
    "activity_category": pl.String,
    "repository": pl.String,
    "duration_seconds": pl.Float64,
    "is_simulated": pl.Boolean,
    "metadata": pl.String,
}

REQUIRED_NON_NULL_COLUMNS: tuple[str, ...] = (
    "event_id",
    "source",
    "provenance_type",
    "event_type",
    "timestamp",
    "developer_id",
    "activity_category",
    "is_simulated",
)

_EXPECTED_COLUMNS: tuple[str, ...] = tuple(UNIFIED_EVENT_POLARS_SCHEMA.keys())


def _parse_metadata_field(value: object) -> dict[str, Any] | None:
    """Parse canonical JSON metadata text or validate an existing mapping."""
    if value is None:
        return None
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError as exc:
            raise SchemaValidationError("Metadata string must be valid JSON.") from exc
        if not isinstance(parsed, dict):
            raise SchemaValidationError("Metadata JSON must decode to an object.")
        return parsed
    if isinstance(value, Mapping):
        return _unfreeze_json_value(value)
    raise SchemaValidationError(
        f"Unsupported metadata type for Polars loading: {type(value).__name__}."
    )


def _row_to_unified_event(row: Sequence[Any] | Mapping[str, Any]) -> UnifiedEvent:
    """Convert a 12-column sequence or mapping into a validated `UnifiedEvent`."""
    if isinstance(row, Mapping):
        missing = [col for col in _EXPECTED_COLUMNS if col not in row]
        if missing:
            raise SchemaValidationError(f"Row mapping is missing required columns: {missing}.")
        raw_dict = {col: row[col] for col in _EXPECTED_COLUMNS}
    elif isinstance(row, Sequence) and not isinstance(row, (str, bytes)):
        if len(row) != len(_EXPECTED_COLUMNS):
            raise SchemaValidationError(
                f"Expected {len(_EXPECTED_COLUMNS)} columns, got {len(row)}."
            )
        raw_dict = dict(zip(_EXPECTED_COLUMNS, row, strict=True))
    else:
        raise SchemaValidationError(
            f"Unsupported row type for Polars loading: {type(row).__name__}."
        )

    raw_dict["metadata"] = _parse_metadata_field(raw_dict["metadata"])
    try:
        return UnifiedEvent.model_validate(raw_dict)
    except ValidationError as exc:
        raise SchemaValidationError("Event failed UnifiedEvent schema validation.") from exc


def _event_to_polars_tuple(event: UnifiedEvent) -> tuple[Any, ...]:
    """Convert a validated `UnifiedEvent` into a Polars-ready 12-element tuple."""
    metadata_json: str | None
    if event.metadata is None:
        metadata_json = None
    else:
        plain_meta = _unfreeze_json_value(event.metadata)
        try:
            metadata_json = canonical_json_dumps(plain_meta)
        except NormalizationError as exc:
            raise SchemaValidationError("Event metadata failed canonical JSON serialization.") from exc

    return (
        event.event_id,
        event.source,
        event.provenance_type,
        event.event_type,
        event.timestamp.astimezone(timezone.utc),
        event.developer_id,
        event.application,
        event.activity_category,
        event.repository,
        event.duration_seconds,
        bool(event.is_simulated),
        metadata_json,
    )


def _build_polars_frame(
    validated_events: Sequence[UnifiedEvent],
    *,
    deduplicate: bool,
    sort: bool,
) -> pl.DataFrame:
    """Serialize validated events, optionally deduplicate and sort, and build a Polars DataFrame."""
    if not validated_events:
        return pl.DataFrame(schema=UNIFIED_EVENT_POLARS_SCHEMA)

    seen_by_id: dict[str, tuple[Any, ...]] = {}
    rows: list[tuple[Any, ...]] = []

    for event in validated_events:
        row = _event_to_polars_tuple(event)
        if deduplicate:
            event_id = row[0]
            existing = seen_by_id.get(event_id)
            if existing is None:
                seen_by_id[event_id] = row
                rows.append(row)
            elif existing != row:
                raise SchemaValidationError(
                    "Conflicting duplicate event_id detected while building Polars DataFrame."
                )
        else:
            rows.append(row)

    df = pl.DataFrame(rows, schema=UNIFIED_EVENT_POLARS_SCHEMA, orient="row")
    if sort and df.height > 0:
        df = df.sort(["developer_id", "timestamp", "event_id"])
    return df


def events_to_polars(
    events: Sequence[UnifiedEvent],
    *,
    deduplicate: bool = True,
    sort: bool = True,
) -> pl.DataFrame:
    """Convert validated `UnifiedEvent` instances into a schema-enforced Polars DataFrame."""
    if not isinstance(events, Sequence) or isinstance(events, (str, bytes)):
        raise SchemaValidationError("events must be a sequence of UnifiedEvent instances.")
    for item in events:
        if not isinstance(item, UnifiedEvent):
            raise SchemaValidationError(
                f"Expected UnifiedEvent instance, got {type(item).__name__}."
            )
    return _build_polars_frame(events, deduplicate=deduplicate, sort=sort)


def rows_to_polars(
    rows: Sequence[Sequence[Any] | Mapping[str, Any]],
    *,
    deduplicate: bool = True,
    sort: bool = True,
) -> pl.DataFrame:
    """Validate raw ClickHouse rows or mappings into a schema-enforced Polars DataFrame."""
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise SchemaValidationError("rows must be a sequence of 12-column records.")
    validated = [_row_to_unified_event(row) for row in rows]
    return _build_polars_frame(validated, deduplicate=deduplicate, sort=sort)


def validate_polars_events(df: pl.DataFrame) -> pl.DataFrame:
    """Validate an existing Polars DataFrame against the 12-field UnifiedEvent contract."""
    if not isinstance(df, pl.DataFrame):
        raise SchemaValidationError(f"Expected pl.DataFrame, got {type(df).__name__}.")

    if tuple(df.columns) != _EXPECTED_COLUMNS:
        raise SchemaValidationError(
            "Polars DataFrame columns do not match the exact 12-field UnifiedEvent order."
        )

    for col_name, expected_dtype in UNIFIED_EVENT_POLARS_SCHEMA.items():
        if df.schema[col_name] != expected_dtype:
            raise SchemaValidationError(
                f"Column '{col_name}' has dtype {df.schema[col_name]}, expected {expected_dtype}."
            )

    if df.height == 0:
        return df

    for req_col in REQUIRED_NON_NULL_COLUMNS:
        if df[req_col].null_count() > 0:
            raise SchemaValidationError(f"Required column '{req_col}' contains null values.")

    seen_by_id: dict[str, tuple[Any, ...]] = {}
    for raw_row in df.iter_rows(named=False):
        raw_meta = raw_row[11]
        event = _row_to_unified_event(raw_row)
        canonical_row = _event_to_polars_tuple(event)
        if raw_meta is not None and raw_meta != canonical_row[11]:
            raise SchemaValidationError(
                "Non-canonical JSON metadata detected in Polars DataFrame."
            )
        event_id = canonical_row[0]
        if event_id in seen_by_id:
            if seen_by_id[event_id] == canonical_row:
                raise SchemaValidationError(
                    "Duplicate event_id values are not allowed in validated Polars DataFrame."
                )
            raise SchemaValidationError(
                "Conflicting duplicate event_id detected in Polars DataFrame."
            )
        seen_by_id[event_id] = canonical_row

    return df
