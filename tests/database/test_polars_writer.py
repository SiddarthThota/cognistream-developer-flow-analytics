"""Offline unit tests for `database.writer.insert_polars_events`."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

import polars as pl
import pytest

from database import (
    RAW_EVENTS_COLUMNS,
    RAW_EVENTS_TABLE,
    BatchInsertResult,
    ClickHouseClient,
    ClickHouseConnectionError,
    ClickHouseSettings,
    EventSerializationError,
    insert_polars_events,
)
from processing.exceptions import SchemaValidationError
from processing.models import UnifiedEvent
from processing.polars_loader import UNIFIED_EVENT_POLARS_SCHEMA, events_to_polars

SYNTHETIC_DEV_A = "a" * 64
SYNTHETIC_PASSWORD = "synthetic-unit-test-ch-password-only"


def _make_settings() -> ClickHouseSettings:
    return ClickHouseSettings(
        _env_file=None,
        host="127.0.0.1",
        port=8123,
        database="cognistream",
        username="default",
        password=SYNTHETIC_PASSWORD,
    )


def _make_event(
    *,
    event_id: str = "ide_sim:evt_001",
    source: str = "ide_sim",
    provenance_type: str = "simulated_fixture",
    event_type: str = "ide_active",
    timestamp: datetime | None = None,
    developer_id: str = SYNTHETIC_DEV_A,
    application: str | None = "vscode",
    activity_category: str = "coding",
    repository: str | None = "SiddarthThota/cognistream-developer-flow-analytics",
    duration_seconds: float | None = 120.5,
    is_simulated: bool = True,
    metadata: dict[str, Any] | None = None,
) -> UnifiedEvent:
    return UnifiedEvent(
        event_id=event_id,
        source=source,  # type: ignore[arg-type]
        provenance_type=provenance_type,  # type: ignore[arg-type]
        event_type=event_type,
        timestamp=timestamp or datetime(2026, 12, 24, 10, 0, 0, 123456, tzinfo=timezone.utc),
        developer_id=developer_id,
        application=application,
        activity_category=activity_category,  # type: ignore[arg-type]
        repository=repository,
        duration_seconds=duration_seconds,
        is_simulated=is_simulated,
        metadata=metadata,
    )


class _StubRawInsertClient:
    def __init__(self, *, insert_exc: Exception | None = None) -> None:
        self.insert_exc = insert_exc
        self.insert_calls: list[dict[str, Any]] = []
        self.closed = False

    def insert(
        self,
        table: str,
        data: list[tuple[Any, ...]],
        *,
        column_names: list[str],
    ) -> None:
        if self.insert_exc is not None:
            raise self.insert_exc
        self.insert_calls.append(
            {"table": table, "data": data, "column_names": column_names}
        )

    def close(self) -> None:
        self.closed = True


def test_insert_polars_events_preserves_all_12_fields_provenance_nulls_and_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    real_evt = _make_event(
        event_id="github_api:evt_1",
        source="github_api",
        provenance_type="real_api",
        event_type="commit_push",
        timestamp=datetime(2026, 12, 24, 9, 0, 0, 654321, tzinfo=timezone.utc),
        application="github",
        activity_category="vcs",
        duration_seconds=None,
        is_simulated=False,
        metadata={"z": 2, "a": {"nested": True}},
    )
    sim_evt = _make_event(
        event_id="ide_sim:evt_2",
        application=None,
        repository=None,
        duration_seconds=None,
        metadata=None,
    )
    df = events_to_polars([real_evt, sim_evt])

    result = insert_polars_events(df, client=client)

    assert isinstance(result, BatchInsertResult)
    assert result.table == RAW_EVENTS_TABLE
    assert result.submitted_count == 2
    assert result.unique_count == 2
    assert result.duplicate_count == 0
    assert result.inserted_count == 2

    assert len(stub.insert_calls) == 1
    call = stub.insert_calls[0]
    assert call["table"] == RAW_EVENTS_TABLE
    assert call["column_names"] == list(RAW_EVENTS_COLUMNS)
    rows = call["data"]
    assert len(rows) == 2

    # First row (real_evt sorted earlier by timestamp)
    r0 = rows[0]
    assert r0[0] == "github_api:evt_1"
    assert r0[1] == "github_api"
    assert r0[2] == "real_api"
    assert r0[4] == datetime(2026, 12, 24, 9, 0, 0, 654321, tzinfo=timezone.utc)
    assert r0[4].microsecond == 654321
    assert r0[9] is None
    assert r0[10] is False
    assert r0[11] == '{"a":{"nested":true},"z":2}'
    assert json.loads(r0[11]) == {"a": {"nested": True}, "z": 2}

    # Second row (sim_evt with nulls)
    r1 = rows[1]
    assert r1[0] == "ide_sim:evt_2"
    assert r1[6] is None
    assert r1[8] is None
    assert r1[9] is None
    assert r1[10] is True
    assert r1[11] is None


def test_insert_polars_events_empty_valid_dataframe_does_not_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect_called = False

    def _fail_connect(**kwargs: Any) -> Any:
        nonlocal connect_called
        connect_called = True
        raise AssertionError("Should not connect on empty DataFrame")

    monkeypatch.setattr("database.client.clickhouse_connect.get_client", _fail_connect)
    client = ClickHouseClient(settings=_make_settings())
    empty_df = pl.DataFrame(schema=UNIFIED_EVENT_POLARS_SCHEMA)

    result = insert_polars_events(empty_df, client=client)

    assert connect_called is False
    assert client.is_connected is False
    assert result.submitted_count == 0
    assert result.unique_count == 0
    assert result.duplicate_count == 0
    assert result.inserted_count == 0


def test_insert_polars_events_rejects_invalid_inputs_and_schemas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    # Not a Polars DataFrame
    with pytest.raises(SchemaValidationError, match="pl.DataFrame"):
        insert_polars_events([_make_event()], client=client)

    # Empty DataFrame with wrong schema
    with pytest.raises(SchemaValidationError, match="columns"):
        insert_polars_events(pl.DataFrame({"event_id": pl.Series([], dtype=pl.String)}), client=client)

    # Wrong dtype
    df = events_to_polars([_make_event()])
    with pytest.raises(SchemaValidationError, match="dtype"):
        insert_polars_events(
            df.with_columns(pl.col("duration_seconds").cast(pl.Int64)),
            client=client,
        )

    # Unsupported target table
    with pytest.raises(EventSerializationError, match="Unsupported target table"):
        insert_polars_events(df, client=client, table="other_db.secret_table")

    # Invalid activity category, provenance, and metadata
    for bad_col, bad_val in (
        ("activity_category", pl.lit("invalid_cat", dtype=pl.String)),
        ("is_simulated", pl.lit(False, dtype=pl.Boolean)),
        ("metadata", pl.lit('{"b": 2, "a": 1}', dtype=pl.String)),
    ):
        with pytest.raises(SchemaValidationError):
            insert_polars_events(df.with_columns(bad_val.alias(bad_col)), client=client)

    # Duplicate and conflicting event_ids rejected by validate_polars_events
    e1 = _make_event(event_id="ide_sim:dup")
    e2_same = _make_event(event_id="ide_sim:dup")
    e2_conflict = _make_event(event_id="ide_sim:dup", duration_seconds=999.0)
    with pytest.raises(SchemaValidationError, match="Duplicate event_id"):
        insert_polars_events(events_to_polars([e1, e2_same], deduplicate=False), client=client)
    with pytest.raises(SchemaValidationError, match="Conflicting duplicate event_id"):
        insert_polars_events(events_to_polars([e1, e2_conflict], deduplicate=False), client=client)

    assert stub.insert_calls == []


def test_insert_polars_events_connection_and_write_failures_sanitized_no_retry(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    df = events_to_polars([_make_event(metadata={"note": "sensitive_meta_value"})])

    # Connection failure
    conn_attempts = 0

    def _fail_conn(**kwargs: Any) -> Any:
        nonlocal conn_attempts
        conn_attempts += 1
        raise RuntimeError(f"conn failed pwd={SYNTHETIC_PASSWORD} dev={SYNTHETIC_DEV_A}")

    monkeypatch.setattr("database.client.clickhouse_connect.get_client", _fail_conn)
    with caplog.at_level(logging.WARNING):
        with pytest.raises(ClickHouseConnectionError) as exc_info:
            insert_polars_events(df, client=ClickHouseClient(settings=_make_settings()))
    assert conn_attempts == 1
    assert SYNTHETIC_PASSWORD not in str(exc_info.value)
    assert SYNTHETIC_DEV_A not in str(exc_info.value)
    assert SYNTHETIC_PASSWORD not in caplog.text

    # Write failure (must not retry)
    insert_attempts = 0

    class _CountingFailClient:
        def insert(self, table: str, data: list[tuple[Any, ...]], *, column_names: list[str]) -> None:
            nonlocal insert_attempts
            insert_attempts += 1
            raise TimeoutError(f"write timeout pwd={SYNTHETIC_PASSWORD}")

        def close(self) -> None:
            return None

    monkeypatch.setattr(
        "database.client.clickhouse_connect.get_client", lambda **kwargs: _CountingFailClient()
    )
    with caplog.at_level(logging.WARNING):
        with pytest.raises(ClickHouseConnectionError) as exc_info2:
            insert_polars_events(df, client=ClickHouseClient(settings=_make_settings()))
    assert insert_attempts == 1
    assert SYNTHETIC_PASSWORD not in str(exc_info2.value)
    assert "sensitive_meta_value" not in str(exc_info2.value)
    assert SYNTHETIC_PASSWORD not in caplog.text
