"""Offline unit tests for `database.reader`."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from database.client import ClickHouseClient, ClickHouseConnectionError
from database.config import ClickHouseSettings
from database.reader import (
    MAX_READ_LIMIT,
    ClickHouseReadError,
    fetch_raw_events,
    iter_raw_event_pages,
)
from database.writer import RAW_EVENTS_COLUMNS

SYNTHETIC_DEV_ID = "a" * 64
SYNTHETIC_DEV_ID_2 = "b" * 64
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
    event_id: str = "ide_sim:evt_001",
    developer_id: str = SYNTHETIC_DEV_ID,
    ts: datetime | None = None,
    *,
    application: str | None = "vscode",
    repository: str | None = None,
    duration_seconds: float | None = 120.0,
    metadata: str | None = '{"k":"v"}',
) -> tuple[Any, ...]:
    return (
        event_id,
        "ide_sim",
        "simulated_fixture",
        "ide_active",
        ts or datetime(2026, 12, 21, 10, 0, 0, 123456),  # naive UTC from driver
        developer_id,
        application,
        "coding",
        repository,
        duration_seconds,
        True,
        metadata,
    )


class _StubQueryClient:
    def __init__(
        self,
        pages: list[list[tuple[Any, ...]]] | None = None,
        query_exc: Exception | None = None,
    ) -> None:
        self.pages = pages if pages is not None else [[]]
        self.query_exc = query_exc
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def query(
        self,
        sql: str,
        *,
        parameters: dict[str, Any] | None = None,
        query_tz: str | None = None,
    ) -> SimpleNamespace:
        self.calls.append({"sql": sql, "parameters": parameters, "query_tz": query_tz})
        if self.query_exc is not None:
            raise self.query_exc
        idx = min(len(self.calls) - 1, len(self.pages) - 1)
        return SimpleNamespace(result_rows=self.pages[idx])

    def close(self) -> None:
        self.closed = True


def test_fetch_raw_events_builds_parameterized_final_query_with_12_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stub = _StubQueryClient(pages=[[_sample_row()]])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    page = fetch_raw_events(
        client=client,
        start_time="2026-12-21T09:00:00Z",
        end_time="2026-12-21T12:00:00Z",
        source="ide_sim",
        developer_id=SYNTHETIC_DEV_ID,
        limit=100,
    )

    assert len(stub.calls) == 1
    call = stub.calls[0]
    assert "FROM cognistream.raw_events FINAL" in call["sql"]
    assert "_ingested_at" not in call["sql"]
    assert "ORDER BY developer_id ASC, timestamp ASC, event_id ASC" in call["sql"]
    assert "LIMIT %(limit_plus_one)s" in call["sql"]
    assert call["query_tz"] == "UTC"
    assert call["parameters"]["source"] == "ide_sim"
    assert call["parameters"]["developer_id"] == SYNTHETIC_DEV_ID
    assert call["parameters"]["limit_plus_one"] == 101
    assert page.columns == RAW_EVENTS_COLUMNS
    assert page.returned_count == 1
    assert page.has_more is False
    assert page.next_cursor is None
    # Naive UTC datetime from driver gets explicit UTC tzinfo with microseconds preserved
    ts = page.rows[0][4]
    assert ts.tzinfo == timezone.utc
    assert ts.microsecond == 123456


def test_fetch_raw_events_empty_results_and_null_preservation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    null_row = _sample_row(application=None, repository=None, duration_seconds=None, metadata=None)
    stub = _StubQueryClient(pages=[[], [null_row]])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    empty_page = fetch_raw_events(client=client)
    assert empty_page.columns == RAW_EVENTS_COLUMNS
    assert empty_page.rows == ()
    assert empty_page.returned_count == 0
    assert empty_page.has_more is False

    null_page = fetch_raw_events(client=client)
    row = null_page.rows[0]
    assert row[6] is None
    assert row[8] is None
    assert row[9] is None
    assert row[11] is None


def test_keyset_pagination_iterates_all_pages_deterministically(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    r1 = _sample_row("ide_sim:001", SYNTHETIC_DEV_ID, datetime(2026, 12, 21, 10, 0, 0, 1))
    r2 = _sample_row("ide_sim:002", SYNTHETIC_DEV_ID, datetime(2026, 12, 21, 10, 1, 0, 2))
    r3 = _sample_row("ide_sim:003", SYNTHETIC_DEV_ID_2, datetime(2026, 12, 21, 10, 2, 0, 3))
    # Page size 2 -> first query returns 3 rows (limit+1), second query returns 1 row
    stub = _StubQueryClient(pages=[[r1, r2, r3], [r3]])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    pages = list(iter_raw_event_pages(client=client, page_size=2))
    assert len(pages) == 2
    assert pages[0].returned_count == 2
    assert pages[0].has_more is True
    assert pages[0].next_cursor == (
        SYNTHETIC_DEV_ID,
        datetime(2026, 12, 21, 10, 1, 0, 2, tzinfo=timezone.utc),
        "ide_sim:002",
    )
    assert pages[1].returned_count == 1
    assert pages[1].has_more is False
    assert "cursor_dev" in stub.calls[1]["parameters"]


@pytest.mark.parametrize("bad_limit", [0, -1, MAX_READ_LIMIT + 1, True])
def test_fetch_raw_events_rejects_invalid_limits(
    monkeypatch: pytest.MonkeyPatch, bad_limit: Any
) -> None:
    stub = _StubQueryClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    with pytest.raises(ClickHouseReadError, match="limit"):
        fetch_raw_events(client=client, limit=bad_limit)
    assert stub.calls == []


def test_fetch_raw_events_rejects_invalid_filters_and_sanitizes_driver_errors(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    stub = _StubQueryClient(
        query_exc=RuntimeError(f"query failed pwd={SYNTHETIC_PASSWORD} dev={SYNTHETIC_DEV_ID}")
    )
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    with pytest.raises(ClickHouseReadError, match="start_time"):
        fetch_raw_events(
            client=client,
            start_time="2026-12-21T12:00:00Z",
            end_time="2026-12-21T10:00:00Z",
        )
    with pytest.raises(ClickHouseReadError, match="source"):
        fetch_raw_events(client=client, source="unknown_source")
    with pytest.raises(ClickHouseReadError, match="developer_id"):
        fetch_raw_events(client=client, developer_id="raw_handle_not_hmac")

    with caplog.at_level(logging.WARNING):
        with pytest.raises(ClickHouseConnectionError) as exc_info:
            fetch_raw_events(client=client)

    assert SYNTHETIC_PASSWORD not in str(exc_info.value)
    assert SYNTHETIC_DEV_ID not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert SYNTHETIC_PASSWORD not in caplog.text
    assert SYNTHETIC_DEV_ID not in caplog.text


@pytest.mark.parametrize(
    "bad_cursor",
    [
        "abc",  # string of length 3
        {"a": 1, "b": 2, "c": 3},  # mapping of length 3
        (SYNTHETIC_DEV_ID, datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc)),  # wrong length
        ("raw_dev_id", datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc), "evt_1"),  # invalid dev id
        (SYNTHETIC_DEV_ID, datetime(2026, 12, 21, 10, 0), "evt_1"),  # naive timestamp
        (SYNTHETIC_DEV_ID, "not-a-timestamp", "evt_1"),  # malformed timestamp
        (SYNTHETIC_DEV_ID, datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc), "   "),  # blank event_id
        (SYNTHETIC_DEV_ID, datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc), 123),  # non-str event_id
    ],
)
def test_fetch_raw_events_rejects_malformed_cursors(
    monkeypatch: pytest.MonkeyPatch, bad_cursor: Any
) -> None:
    stub = _StubQueryClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)
    client = ClickHouseClient(settings=_make_settings())

    with pytest.raises(ClickHouseReadError):
        fetch_raw_events(client=client, cursor=bad_cursor)
    assert stub.calls == []
