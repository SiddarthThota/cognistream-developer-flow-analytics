"""Offline unit tests for `processing.clickhouse_pipeline`."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import polars as pl
import pytest

from database.client import ClickHouseClient, ClickHouseConnectionError
from database.config import ClickHouseSettings
from database.reader import ClickHouseReadError
from processing.clickhouse_pipeline import (
    ClickHouseLoadResult,
    load_events_from_clickhouse,
)
from processing.exceptions import SchemaValidationError
from processing.polars_loader import UNIFIED_EVENT_POLARS_SCHEMA, validate_polars_events

DEV_A = "a" * 64
DEV_B = "b" * 64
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


def _sample_row(
    event_id: str,
    developer_id: str = DEV_A,
    ts: datetime | None = None,
    *,
    source: str = "ide_sim",
    provenance_type: str = "simulated_fixture",
    is_simulated: bool = True,
    duration_seconds: float | None = 120.0,
    metadata: str | None = '{"k":"v"}',
) -> tuple[Any, ...]:
    return (
        event_id,
        source,
        provenance_type,
        "ide_active",
        ts or datetime(2026, 12, 21, 10, 0, 0, 123456),  # naive UTC from driver
        developer_id,
        None,
        "coding",
        None,
        duration_seconds,
        is_simulated,
        metadata,
    )


class _StubPaginatedClient:
    def __init__(self, pages: list[list[tuple[Any, ...]]], exc: Exception | None = None) -> None:
        self.pages = pages
        self.exc = exc
        self.calls: list[dict[str, Any]] = []

    def query(
        self,
        sql: str,
        *,
        parameters: dict[str, Any] | None = None,
        query_tz: str | None = None,
    ) -> SimpleNamespace:
        self.calls.append({"sql": sql, "parameters": parameters, "query_tz": query_tz})
        if self.exc is not None:
            raise self.exc
        idx = min(len(self.calls) - 1, len(self.pages) - 1)
        return SimpleNamespace(result_rows=self.pages[idx])

    def close(self) -> None:
        return None


def test_load_events_from_clickhouse_multi_page_and_deterministic_sort(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    r1 = _sample_row(
        "ide_sim:002",
        DEV_B,
        datetime(2026, 12, 21, 10, 5, 0, 654321),
        source="ide_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        duration_seconds=None,
        metadata='{"b":2,"a":1}',
    )
    r2 = _sample_row(
        "github_api:001",
        DEV_A,
        datetime(2026, 12, 21, 10, 0, 0, 111111),
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        metadata=None,
    )
    r3 = _sample_row(
        "ide_sim:003",
        DEV_B,
        datetime(2026, 12, 21, 10, 6, 0, 222222),
    )
    # page_size=2 -> call 1 returns 3 rows (has_more=True), call 2 returns 1 row (has_more=False)
    stub = _StubPaginatedClient(pages=[[r1, r2, r3], [r3]])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    result = load_events_from_clickhouse(client=client, page_size=2)

    assert isinstance(result, ClickHouseLoadResult)
    assert result.pages_fetched == 2
    assert result.rows_read == 3
    assert result.unique_rows == 3
    assert result.duplicates_collapsed == 0
    assert result.truncated_by_max_pages is False

    df = result.dataframe
    assert df.height == 3
    assert dict(df.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    assert df["event_id"].to_list() == ["github_api:001", "ide_sim:002", "ide_sim:003"]
    assert df["is_simulated"].to_list() == [False, True, True]
    assert df["provenance_type"].to_list() == ["real_api", "simulated_fixture", "simulated_fixture"]
    assert df["duration_seconds"].to_list() == [120.0, None, 120.0]
    assert df["metadata"].to_list() == [None, '{"a":1,"b":2}', '{"k":"v"}']
    assert df["timestamp"].dtype == pl.Datetime("us", "UTC")
    validate_polars_events(df)


def test_load_events_from_clickhouse_empty_result(monkeypatch: pytest.MonkeyPatch) -> None:
    stub = _StubPaginatedClient(pages=[[]])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    result = load_events_from_clickhouse(client=client)

    assert result.pages_fetched == 1
    assert result.rows_read == 0
    assert result.unique_rows == 0
    assert result.duplicates_collapsed == 0
    assert result.truncated_by_max_pages is False
    assert result.dataframe.height == 0
    assert dict(result.dataframe.schema) == UNIFIED_EVENT_POLARS_SCHEMA


def test_load_events_from_clickhouse_respects_max_pages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    r1 = _sample_row("ide_sim:001", DEV_A, datetime(2026, 12, 21, 10, 0, 0))
    r2 = _sample_row("ide_sim:002", DEV_A, datetime(2026, 12, 21, 10, 1, 0))
    stub = _StubPaginatedClient(pages=[[r1, r2], [r2]])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    result = load_events_from_clickhouse(client=client, page_size=1, max_pages=1)

    assert result.pages_fetched == 1
    assert result.rows_read == 1
    assert result.unique_rows == 1
    assert result.truncated_by_max_pages is True
    assert len(stub.calls) == 1


def test_load_events_from_clickhouse_cross_page_duplicates_collapsed_and_conflicts_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    r1 = _sample_row("ide_sim:dup", DEV_A, datetime(2026, 12, 21, 10, 0, 0))
    r2 = _sample_row("ide_sim:other", DEV_A, datetime(2026, 12, 21, 10, 1, 0))
    # Page 1 returns r1 + r2 (triggered has_more), Page 2 also returns identical r1
    stub_ok = _StubPaginatedClient(pages=[[r1, r2], [r1]])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub_ok)
    res = load_events_from_clickhouse(client=ClickHouseClient(settings=_make_settings()), page_size=1)
    assert res.rows_read == 2
    assert res.unique_rows == 1
    assert res.duplicates_collapsed == 1

    # Conflicting duplicate across pages must raise SchemaValidationError
    r1_conflict = _sample_row(
        "ide_sim:dup", DEV_A, datetime(2026, 12, 21, 10, 0, 0), duration_seconds=999.0
    )
    stub_conflict = _StubPaginatedClient(pages=[[r1, r2], [r1_conflict]])
    monkeypatch.setattr(
        "database.client.clickhouse_connect.get_client", lambda **kwargs: stub_conflict
    )
    with pytest.raises(SchemaValidationError, match="Conflicting duplicate event_id"):
        load_events_from_clickhouse(
            client=ClickHouseClient(settings=_make_settings()), page_size=1
        )


def test_load_events_from_clickhouse_rejects_invalid_inputs_and_propagates_sanitized_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(SchemaValidationError, match="ClickHouseClient"):
        load_events_from_clickhouse(client="not-a-client")  # type: ignore[arg-type]

    client = ClickHouseClient(settings=_make_settings())
    for bad_max in (0, -1, True):
        with pytest.raises(SchemaValidationError, match="max_pages"):
            load_events_from_clickhouse(client=client, max_pages=bad_max)

    with pytest.raises(ClickHouseReadError):
        load_events_from_clickhouse(client=client, source="invalid_source")

    stub_err = _StubPaginatedClient(pages=[], exc=RuntimeError(f"boom pwd={SYNTHETIC_PASSWORD}"))
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub_err)
    with pytest.raises(ClickHouseConnectionError) as exc_info:
        load_events_from_clickhouse(client=client)
    assert SYNTHETIC_PASSWORD not in str(exc_info.value)
