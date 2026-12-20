"""Offline unit tests for `database.config.ClickHouseSettings`."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from database.config import ClickHouseSettings

SYNTHETIC_PASSWORD = "synthetic-unit-test-ch-password-only"


def test_valid_clickhouse_settings_defaults_and_aliases(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CLICKHOUSE_HOST", raising=False)
    monkeypatch.delenv("CLICKHOUSE_PORT", raising=False)
    monkeypatch.delenv("CLICKHOUSE_HTTP_PORT", raising=False)
    monkeypatch.delenv("CLICKHOUSE_DATABASE", raising=False)
    monkeypatch.delenv("CLICKHOUSE_USER", raising=False)
    monkeypatch.delenv("CLICKHOUSE_SECURE", raising=False)

    settings = ClickHouseSettings(_env_file=None, password=SYNTHETIC_PASSWORD)

    assert settings.host == "127.0.0.1"
    assert settings.port == 8123
    assert settings.database == "cognistream"
    assert settings.username == "default"
    assert settings.connect_timeout == 5.0
    assert settings.send_receive_timeout == 30.0
    assert settings.secure is False
    assert SYNTHETIC_PASSWORD not in repr(settings)


def test_clickhouse_http_port_alias_supported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CLICKHOUSE_PORT", raising=False)
    monkeypatch.setenv("CLICKHOUSE_HTTP_PORT", "18123")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", SYNTHETIC_PASSWORD)

    settings = ClickHouseSettings(_env_file=None)
    assert settings.port == 18123


@pytest.mark.parametrize(
    "bad_password",
    [
        "",
        "   ",
        "replace_with_local_clickhouse_password",
        "replace_with_a_strong_local_clickhouse_password",
        "replace_with_password",
        "REPLACE_WITH_PASSWORD",
        "Replace_With_Password",
    ],
)
def test_missing_or_placeholder_password_rejected(
    monkeypatch: pytest.MonkeyPatch, bad_password: str
) -> None:
    monkeypatch.delenv("CLICKHOUSE_PASSWORD", raising=False)
    with pytest.raises(ValidationError) as exc_info:
        ClickHouseSettings(_env_file=None, password=bad_password)
    if bad_password.strip():
        assert bad_password not in str(exc_info.value)


def test_missing_password_rejected_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CLICKHOUSE_PASSWORD", raising=False)
    with pytest.raises(ValidationError):
        ClickHouseSettings(_env_file=None)


@pytest.mark.parametrize("bad_port", [0, -1, 65536, 99999])
def test_invalid_port_rejected(bad_port: int) -> None:
    with pytest.raises(ValidationError):
        ClickHouseSettings(_env_file=None, password=SYNTHETIC_PASSWORD, port=bad_port)


@pytest.mark.parametrize("bad_timeout", [0.0, -5.0, float("nan"), float("inf")])
def test_invalid_timeout_rejected(bad_timeout: float) -> None:
    with pytest.raises(ValidationError):
        ClickHouseSettings(
            _env_file=None,
            password=SYNTHETIC_PASSWORD,
            connect_timeout=bad_timeout,
        )
    with pytest.raises(ValidationError):
        ClickHouseSettings(
            _env_file=None,
            password=SYNTHETIC_PASSWORD,
            send_receive_timeout=bad_timeout,
        )


@pytest.mark.parametrize("field_name", ["host", "database", "username"])
def test_empty_string_fields_rejected(field_name: str) -> None:
    kwargs: dict[str, object] = {"_env_file": None, "password": SYNTHETIC_PASSWORD, field_name: "   "}
    with pytest.raises(ValidationError):
        ClickHouseSettings(**kwargs)


@pytest.mark.parametrize(
    ("raw_secure", "expected"),
    [(True, True), (False, False), ("true", True), ("false", False), ("1", True), ("0", False)],
)
def test_valid_secure_flag(raw_secure: object, expected: bool) -> None:
    settings = ClickHouseSettings(_env_file=None, password=SYNTHETIC_PASSWORD, secure=raw_secure)
    assert settings.secure is expected


@pytest.mark.parametrize("bad_secure", ["maybe", 2, []])
def test_invalid_secure_flag_rejected(bad_secure: object) -> None:
    with pytest.raises(ValidationError):
        ClickHouseSettings(_env_file=None, password=SYNTHETIC_PASSWORD, secure=bad_secure)
