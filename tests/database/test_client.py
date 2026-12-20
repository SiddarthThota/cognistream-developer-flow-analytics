"""Offline unit tests for `database.client.ClickHouseClient`."""

from __future__ import annotations

import logging
import sys
from types import SimpleNamespace
from typing import Any

import pytest

from database.client import ClickHouseClient, ClickHouseConnectionError
from database.config import ClickHouseSettings

SYNTHETIC_PASSWORD = "synthetic-unit-test-ch-password-only"


def _make_settings(*, secure: bool = False) -> ClickHouseSettings:
    return ClickHouseSettings(
        _env_file=None,
        host="127.0.0.1",
        port=8123,
        database="cognistream",
        username="default",
        password=SYNTHETIC_PASSWORD,
        connect_timeout=4.0,
        send_receive_timeout=15.0,
        secure=secure,
    )


class _StubRawClient:
    def __init__(
        self,
        rows: list[tuple[Any, ...]] | None = None,
        query_exc: Exception | None = None,
        close_exc: Exception | None = None,
    ) -> None:
        self.rows = rows if rows is not None else [(1, "26.8.70.13", "cognistream")]
        self.query_exc = query_exc
        self.close_exc = close_exc
        self.queries: list[str] = []
        self.closed = False

    def query(self, sql: str) -> SimpleNamespace:
        self.queries.append(sql)
        if self.query_exc is not None:
            raise self.query_exc
        return SimpleNamespace(result_rows=self.rows)

    def close(self) -> None:
        self.closed = True
        if self.close_exc is not None:
            raise self.close_exc


def test_importing_database_module_does_not_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    called = False

    def _fail_if_called(**kwargs: Any) -> Any:
        nonlocal called
        called = True
        raise AssertionError("get_client should not be called on import")

    monkeypatch.setattr("clickhouse_connect.get_client", _fail_if_called)
    sys.modules.pop("database.client", None)
    import database.client  # noqa: F401

    assert called is False


def test_client_passes_validated_arguments_and_health_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    captured_kwargs: dict[str, Any] = {}
    stub = _StubRawClient()

    def _fake_get_client(**kwargs: Any) -> _StubRawClient:
        captured_kwargs.update(kwargs)
        return stub

    monkeypatch.setattr("database.client.clickhouse_connect.get_client", _fake_get_client)

    client = ClickHouseClient(settings=_make_settings(secure=False))
    assert client.is_connected is False
    assert captured_kwargs == {}

    status = client.health_check()
    assert client.is_connected is True
    assert captured_kwargs == {
        "host": "127.0.0.1",
        "port": 8123,
        "username": "default",
        "password": SYNTHETIC_PASSWORD,
        "database": "cognistream",
        "interface": "http",
        "secure": False,
        "connect_timeout": 4.0,
        "send_receive_timeout": 15.0,
    }
    assert stub.queries == ["SELECT 1, version(), currentDatabase()"]
    assert status.ok is True
    assert status.database == "cognistream"
    assert status.server_version == "26.8.70.13"
    assert SYNTHETIC_PASSWORD not in status.model_dump_json()

    client.close()
    assert stub.closed is True
    assert client.is_connected is False


def test_context_manager_closes_client_on_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    stub = _StubRawClient()
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)

    with ClickHouseClient(settings=_make_settings()) as client:
        assert client.is_connected is True
        status = client.health_check()
        assert status.ok is True

    assert stub.closed is True
    assert client.is_connected is False


def test_connection_failure_raises_sanitized_error_without_secret_leak(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def _broken_get_client(**kwargs: Any) -> Any:
        raise RuntimeError(f"auth failed with password={SYNTHETIC_PASSWORD}")

    monkeypatch.setattr("database.client.clickhouse_connect.get_client", _broken_get_client)

    client = ClickHouseClient(settings=_make_settings())
    with caplog.at_level(logging.WARNING):
        with pytest.raises(ClickHouseConnectionError) as exc_info:
            client.health_check()

    assert SYNTHETIC_PASSWORD not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert SYNTHETIC_PASSWORD not in caplog.text
    assert client.is_connected is False


def test_query_failure_raises_sanitized_error_and_closes_cleanly(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    stub = _StubRawClient(query_exc=RuntimeError(f"query failed secret={SYNTHETIC_PASSWORD}"))
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)

    with ClickHouseClient(settings=_make_settings()) as client:
        with caplog.at_level(logging.WARNING):
            with pytest.raises(ClickHouseConnectionError) as exc_info:
                client.health_check()

    assert SYNTHETIC_PASSWORD not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert SYNTHETIC_PASSWORD not in caplog.text
    assert stub.closed is True


def test_health_check_rejects_unexpected_database(monkeypatch: pytest.MonkeyPatch) -> None:
    stub = _StubRawClient(rows=[(1, "26.8.70.13", "default")])
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)

    with ClickHouseClient(settings=_make_settings()) as client:
        with pytest.raises(ClickHouseConnectionError, match="unexpected database"):
            client.health_check()


def test_direct_close_failure_resets_state_and_sanitizes_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    stub = _StubRawClient(close_exc=RuntimeError(f"close failed secret={SYNTHETIC_PASSWORD}"))
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)

    client = ClickHouseClient(settings=_make_settings())
    client.connect()
    assert client.is_connected is True

    with caplog.at_level(logging.WARNING):
        with pytest.raises(ClickHouseConnectionError) as exc_info:
            client.close()

    assert client.is_connected is False
    assert stub.closed is True
    assert SYNTHETIC_PASSWORD not in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert SYNTHETIC_PASSWORD not in caplog.text


def test_context_manager_does_not_mask_body_exception_on_close_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    stub = _StubRawClient(close_exc=RuntimeError(f"close failed secret={SYNTHETIC_PASSWORD}"))
    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: stub)

    client = ClickHouseClient(settings=_make_settings())
    with caplog.at_level(logging.WARNING):
        with pytest.raises(ValueError, match="original body error"):
            with client:
                raise ValueError("original body error")

    assert client.is_connected is False
    assert stub.closed is True
    assert SYNTHETIC_PASSWORD not in caplog.text
    assert "close failed" in caplog.text
