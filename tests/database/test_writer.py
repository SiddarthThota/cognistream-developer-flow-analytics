"""Offline unit tests for `database.writer` serialization, deduplication, and insertion."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from database.client import ClickHouseClient, ClickHouseConnectionError
from database.config import ClickHouseSettings
from database.writer import (
    RAW_EVENTS_COLUMNS,
    RAW_EVENTS_TABLE,
    DuplicateEventConflictError,
    EventSerializationError,
    insert_events,
    serialize_event,
)
from processing.models import UnifiedEvent

SYNTHETIC_DEV_ID = "a" * 64
SYNTHETIC_DEV_ID_2 = "b" * 64
SYNTHETIC_PASSWORD = "synthetic-unit-test-ch-password-only"


def _make_event(
    *,
    event_id: str = "ide_sim:evt_001",
    developer_id: str = SYNTHETIC_DEV_ID,
    timestamp: datetime | None = None,
    application: str | None = "vscode",
    repository: str | None = "SiddarthThota/cognistream-developer-flow-analytics",
    duration_seconds: float | None = 120.5,
    metadata: dict[str, Any] | None = None,
    is_simulated: bool = True,
) -> UnifiedEvent:
    ts = timestamp or datetime(2026, 12, 20, 14, 30, 15, 654321, tzinfo=timezone.utc)
    return UnifiedEvent(
        event_id=event_id,
        source="ide_sim",
        provenance_type="simulated_fixture",
        event_type="ide_active",
        timestamp=ts,
        developer_id=developer_id,
        application=application,
        activity_category="coding",
        repository=repository,
        duration_seconds=duration_seconds,
        is_simulated=is_simulated,
        metadata=metadata,
    )


def _make_settings() -> ClickHouseSettings:
    return ClickHouseSettings(
        _env_file=None,
        host="127.0.0.1",
        port=8123,
        database="cognistream",
        username="default",
        password=SYNTHETIC_PASSWORD,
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
            {
                "table": table,
                "data": data,
                "column_names": column_names,
            }
        )

    def close(self) -> None:
        self.closed = True


def test_serialize_event_maps_all_12_fields_and_preserves_utc_microseconds() -> None:
    # Supply a +05:30 timestamp; UnifiedEvent normalizes to UTC with microseconds.
    ist_tz = timezone(timedelta(hours=5, minutes=30))
    ts = datetime(2026, 12, 20, 19, 30, 15, 123456, tzinfo=ist_tz)
    original_meta = {"z_key": 2, "a_key": "value", "nested": {"b": [1, 2], "a": True}}
    event = _make_event(timestamp=ts, metadata=original_meta)

    row = serialize_event(event)

    assert len(row) == 12
    assert len(RAW_EVENTS_COLUMNS) == 12
    assert "_ingested_at" not in RAW_EVENTS_COLUMNS
    assert row[0] == "ide_sim:evt_001"
    assert row[1] == "ide_sim"
    assert row[2] == "simulated_fixture"
    assert row[3] == "ide_active"
    assert row[4] == datetime(2026, 12, 20, 14, 0, 15, 123456, tzinfo=timezone.utc)
    assert row[4].microsecond == 123456
    assert row[5] == SYNTHETIC_DEV_ID
    assert row[6] == "vscode"
    assert row[7] == "coding"
    assert row[8] == "SiddarthThota/cognistream-developer-flow-analytics"
    assert row[9] == 120.5
    assert row[10] is True
    # Deterministic canonical JSON string, not double-encoded
    assert row[11] == '{"a_key":"value","nested":{"a":true,"b":[1,2]},"z_key":2}'
    assert json.loads(row[11]) == original_meta
    # Original event remains frozen and unmutated
    assert event.metadata["a_key"] == "value"


def test_serialize_event_preserves_nullable_none_fields() -> None:
    event = _make_event(
        application=None,
        repository=None,
        duration_seconds=None,
        metadata=None,
    )
    row = serialize_event(event)
    assert row[6] is None
    assert row[8] is None
    assert row[9] is None
    assert row[11] is None


@pytest.mark.parametrize("bad_float", [float("nan"), float("inf"), float("-inf")])
def test_serialize_event_rejects_non_finite_metadata_numbers(bad_float: float) -> None:
    # Bypass UnifiedEvent validation via model_construct to verify writer defense in depth
    unvalidated = UnifiedEvent.model_construct(
        event_id="ide_sim:bad_float",
        source="ide_sim",
        provenance_type="simulated_fixture",
        event_type="ide_active",
        timestamp=datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc),
        developer_id=SYNTHETIC_DEV_ID,
        application="vscode",
        activity_category="coding",
        repository=None,
        duration_seconds=None,
        is_simulated=True,
        metadata={"metric": bad_float},
    )
    with pytest.raises(EventSerializationError, match="canonical JSON"):
        serialize_event(unvalidated)


@pytest.mark.parametrize("bad_input", [{"event_id": "x"}, "not-an-event", None, 123])
def test_serialize_event_rejects_non_unified_event(bad_input: object) -> None:
    with pytest.raises(EventSerializationError, match="Expected UnifiedEvent"):
        serialize_event(bad_input)  # type: ignore[arg-type]


def test_insert_events_empty_batch_performs_no_insert(monkeypatch: pytest.MonkeyPatch) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    result = insert_events([], client=client)

    assert result.submitted_count == 0
    assert result.unique_count == 0
    assert result.duplicate_count == 0
    assert result.inserted_count == 0
    assert client.is_connected is False
    assert stub.insert_calls == []


def test_insert_events_single_and_multiple_events_exact_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    evt1 = _make_event(event_id="ide_sim:evt_001")
    evt2 = _make_event(event_id="ide_sim:evt_002", duration_seconds=None, metadata=None)

    res1 = insert_events([evt1], client=client)
    assert res1.inserted_count == 1
    assert res1.table == RAW_EVENTS_TABLE

    res2 = insert_events([evt1, evt2], client=client)
    assert res2.submitted_count == 2
    assert res2.unique_count == 2
    assert res2.duplicate_count == 0
    assert res2.inserted_count == 2

    assert len(stub.insert_calls) == 2
    assert stub.insert_calls[1]["column_names"] == list(RAW_EVENTS_COLUMNS)
    assert len(stub.insert_calls[1]["data"]) == 2


def test_insert_events_collapses_identical_in_batch_duplicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    evt1 = _make_event(event_id="ide_sim:dup_001", metadata={"k": "v"})
    evt1_copy = _make_event(event_id="ide_sim:dup_001", metadata={"k": "v"})
    evt2 = _make_event(event_id="ide_sim:uniq_002")

    result = insert_events([evt1, evt1_copy, evt2], client=client)

    assert result.submitted_count == 3
    assert result.unique_count == 2
    assert result.duplicate_count == 1
    assert result.inserted_count == 2
    assert len(stub.insert_calls[0]["data"]) == 2


@pytest.mark.parametrize(
    "conflict_kwargs",
    [
        {"developer_id": SYNTHETIC_DEV_ID_2},
        {"timestamp": datetime(2026, 12, 20, 14, 31, 0, tzinfo=timezone.utc)},
        {"duration_seconds": 999.0},
        {"metadata": {"different": True}},
    ],
)
def test_insert_events_rejects_conflicting_duplicate_event_id(
    monkeypatch: pytest.MonkeyPatch, conflict_kwargs: dict[str, Any]
) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    evt_a = _make_event(event_id="ide_sim:conflict_001")
    evt_b = _make_event(event_id="ide_sim:conflict_001", **conflict_kwargs)

    with pytest.raises(DuplicateEventConflictError, match="Conflicting duplicate event_id"):
        insert_events([evt_a, evt_b], client=client)

    assert stub.insert_calls == []


def test_insert_events_repeated_calls_preserve_identical_sorting_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    event = _make_event(event_id="ide_sim:repeat_001")
    insert_events([event], client=client)
    insert_events([event], client=client)

    row_call_1 = stub.insert_calls[0]["data"][0]
    row_call_2 = stub.insert_calls[1]["data"][0]
    # Sorting key is (developer_id, timestamp, event_id) -> indices (5, 4, 0)
    assert (row_call_1[5], row_call_1[4], row_call_1[0]) == (
        row_call_2[5],
        row_call_2[4],
        row_call_2[0],
    )
    assert row_call_1 == row_call_2


def test_insert_events_failure_sanitizes_errors_and_logs(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    stub = _StubRawInsertClient(
        insert_exc=RuntimeError(
            f"insert error pwd={SYNTHETIC_PASSWORD} dev={SYNTHETIC_DEV_ID} secret_meta=leak_me"
        )
    )
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())
    event = _make_event(metadata={"note": "sensitive_meta_payload"})

    with caplog.at_level(logging.INFO):
        with pytest.raises(ClickHouseConnectionError) as exc_info:
            insert_events([event], client=client)

    err_text = str(exc_info.value)
    assert SYNTHETIC_PASSWORD not in err_text
    assert SYNTHETIC_DEV_ID not in err_text
    assert "sensitive_meta_payload" not in err_text
    assert exc_info.value.__cause__ is None

    assert SYNTHETIC_PASSWORD not in caplog.text
    assert SYNTHETIC_DEV_ID not in caplog.text
    assert "sensitive_meta_payload" not in caplog.text


def test_insert_events_rejects_unsupported_table_target_without_connecting(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    stub = _StubRawInsertClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())
    event = _make_event()
    arbitrary_table = "other_db.arbitrary_secret_table"

    with caplog.at_level(logging.INFO):
        with pytest.raises(EventSerializationError, match="Unsupported target table") as exc_info:
            insert_events([event], client=client, table=arbitrary_table)

    assert arbitrary_table not in str(exc_info.value)
    assert arbitrary_table not in caplog.text
    assert client.is_connected is False
    assert stub.insert_calls == []
