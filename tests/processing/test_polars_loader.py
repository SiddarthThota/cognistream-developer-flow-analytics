"""Offline unit tests for `processing.polars_loader`."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

import polars as pl
import pytest

from processing.exceptions import SchemaValidationError
from processing.models import UnifiedEvent
from processing.polars_loader import (
    UNIFIED_EVENT_POLARS_SCHEMA,
    events_to_polars,
    rows_to_polars,
    validate_polars_events,
)

DEV_A = "a" * 64
DEV_B = "b" * 64


def _make_event(
    *,
    event_id: str = "ide_sim:evt_001",
    developer_id: str = DEV_A,
    timestamp: datetime | None = None,
    application: str | None = "vscode",
    activity_category: str = "coding",
    repository: str | None = None,
    duration_seconds: float | None = 120.0,
    metadata: dict[str, Any] | None = None,
) -> UnifiedEvent:
    return UnifiedEvent(
        event_id=event_id,
        source="ide_sim",
        provenance_type="simulated_fixture",
        event_type="ide_active",
        timestamp=timestamp or datetime(2026, 12, 21, 10, 0, 0, 123456, tzinfo=timezone.utc),
        developer_id=developer_id,
        application=application,
        activity_category=activity_category,  # type: ignore[arg-type]
        repository=repository,
        duration_seconds=duration_seconds,
        is_simulated=True,
        metadata=metadata,
    )


def test_events_to_polars_exact_schema_sorting_and_metadata() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    e1 = _make_event(
        event_id="ide_sim:002",
        developer_id=DEV_B,
        timestamp=datetime(2026, 12, 21, 15, 30, 0, 654321, tzinfo=ist),
        metadata={"z": 2, "a": {"nested": True}},
    )
    e2 = _make_event(
        event_id="ide_sim:001",
        developer_id=DEV_A,
        timestamp=datetime(2026, 12, 21, 9, 0, 0, 111111, tzinfo=timezone.utc),
        application=None,
        repository=None,
        duration_seconds=None,
        metadata=None,
    )

    df = events_to_polars([e1, e2])

    assert df.height == 2
    assert list(df.columns) == list(UNIFIED_EVENT_POLARS_SCHEMA.keys())
    assert dict(df.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    # Sorted by developer_id, timestamp, event_id -> DEV_A comes first
    assert df["event_id"].to_list() == ["ide_sim:001", "ide_sim:002"]
    assert df["timestamp"].dtype == pl.Datetime("us", "UTC")
    assert df["timestamp"].to_list()[0].microsecond == 111111
    assert df["timestamp"].to_list()[1].microsecond == 654321
    assert df["application"].to_list() == [None, "vscode"]
    assert df["duration_seconds"].to_list() == [None, 120.0]
    assert df["metadata"].to_list() == [None, '{"a":{"nested":true},"z":2}']
    assert json.loads(df["metadata"].to_list()[1]) == {"a": {"nested": True}, "z": 2}
    validate_polars_events(df)


def test_empty_events_and_empty_rows_preserve_exact_schema() -> None:
    df1 = events_to_polars([])
    df2 = rows_to_polars([])

    for df in (df1, df2):
        assert df.height == 0
        assert list(df.columns) == list(UNIFIED_EVENT_POLARS_SCHEMA.keys())
        assert dict(df.schema) == UNIFIED_EVENT_POLARS_SCHEMA
        validate_polars_events(df)


def test_rows_to_polars_deduplicates_identical_and_rejects_conflicting() -> None:
    row_a = (
        "ide_sim:dup_001",
        "ide_sim",
        "simulated_fixture",
        "ide_active",
        datetime(2026, 12, 21, 10, 0, 0, 123456, tzinfo=timezone.utc),
        DEV_A,
        "vscode",
        "coding",
        None,
        60.0,
        True,
        '{"b":2,"a":1}',
    )
    row_a_same = (
        "ide_sim:dup_001",
        "ide_sim",
        "simulated_fixture",
        "ide_active",
        datetime(2026, 12, 21, 10, 0, 0, 123456, tzinfo=timezone.utc),
        DEV_A,
        "vscode",
        "coding",
        None,
        60.0,
        True,
        '{"a":1,"b":2}',
    )
    df = rows_to_polars([row_a, row_a_same])
    assert df.height == 1
    assert df["metadata"].to_list() == ['{"a":1,"b":2}']

    row_conflict = list(row_a)
    row_conflict[9] = 999.0
    with pytest.raises(SchemaValidationError, match="Conflicting duplicate event_id"):
        rows_to_polars([row_a, tuple(row_conflict)])


@pytest.mark.parametrize(
    ("index", "bad_value"),
    [
        (2, "real_api"),       # provenance mismatch for ide_sim
        (10, False),           # is_simulated mismatch for ide_sim
        (7, "invalid_cat"),    # invalid activity_category
        (9, -10.0),            # negative duration
        (4, datetime(2026, 12, 21, 10, 0, 0)),  # naive timestamp
        (11, '{"not": "valid"'),  # malformed metadata JSON
    ],
)
def test_rows_to_polars_rejects_invalid_contract_values(index: int, bad_value: Any) -> None:
    row = [
        "ide_sim:bad_001",
        "ide_sim",
        "simulated_fixture",
        "ide_active",
        datetime(2026, 12, 21, 10, 0, 0, tzinfo=timezone.utc),
        DEV_A,
        "vscode",
        "coding",
        None,
        10.0,
        True,
        "{}",
    ]
    row[index] = bad_value
    with pytest.raises(SchemaValidationError):
        rows_to_polars([tuple(row)])


def test_validate_polars_events_rejects_wrong_columns_dtypes_and_null_required() -> None:
    df = events_to_polars([_make_event()])

    with pytest.raises(SchemaValidationError, match="columns"):
        validate_polars_events(df.select(["event_id", "source"]))

    with pytest.raises(SchemaValidationError, match="dtype"):
        validate_polars_events(df.with_columns(pl.col("duration_seconds").cast(pl.Int64)))

    null_required_df = df.with_columns(pl.lit(None, dtype=pl.String).alias("event_id"))
    with pytest.raises(SchemaValidationError, match="null"):
        validate_polars_events(null_required_df)


def test_validate_polars_events_rejects_identical_and_conflicting_duplicates() -> None:
    e1 = _make_event(event_id="ide_sim:dup_check_001")
    e2_same = _make_event(event_id="ide_sim:dup_check_001")
    e2_conflict = _make_event(event_id="ide_sim:dup_check_001", duration_seconds=999.0)

    df_identical_dup = events_to_polars([e1, e2_same], deduplicate=False)
    with pytest.raises(SchemaValidationError, match="Duplicate event_id"):
        validate_polars_events(df_identical_dup)

    df_conflict_dup = events_to_polars([e1, e2_conflict], deduplicate=False)
    with pytest.raises(SchemaValidationError, match="Conflicting duplicate event_id"):
        validate_polars_events(df_conflict_dup)


def test_validate_polars_events_enforces_canonical_metadata() -> None:
    df_valid = events_to_polars([_make_event(metadata={"b": 2, "a": 1})])
    assert df_valid["metadata"].to_list() == ['{"a":1,"b":2}']
    validate_polars_events(df_valid)

    # Non-canonical metadata (unsorted keys / extra whitespace) must be rejected without mutating df
    df_noncanonical = df_valid.with_columns(
        pl.lit('{"b": 2, "a": 1}', dtype=pl.String).alias("metadata")
    )
    with pytest.raises(SchemaValidationError, match="Non-canonical JSON metadata"):
        validate_polars_events(df_noncanonical)
    assert df_noncanonical["metadata"].to_list() == ['{"b": 2, "a": 1}']

    # Malformed JSON, non-object JSON, and non-finite numbers must be rejected
    for bad_meta in ('{"a":', '[1, 2, 3]', '{"a": NaN}'):
        df_bad = df_valid.with_columns(pl.lit(bad_meta, dtype=pl.String).alias("metadata"))
        with pytest.raises(SchemaValidationError):
            validate_polars_events(df_bad)

    # Null metadata remains valid
    df_null_meta = events_to_polars([_make_event(metadata=None)])
    validate_polars_events(df_null_meta)
