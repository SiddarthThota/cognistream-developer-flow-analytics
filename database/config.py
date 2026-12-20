"""Environment-backed configuration for the CogniStream ClickHouse client."""

from __future__ import annotations

import math

from pydantic import AliasChoices, Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ClickHouseSettings(BaseSettings):
    """Typed ClickHouse connection settings loaded from environment or `.env`.

    Never stores or logs plaintext passwords; `CLICKHOUSE_PASSWORD` is required
    with no hardcoded fallback.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="CLICKHOUSE_",
        extra="ignore",
        populate_by_name=True,
        hide_input_in_errors=True,
    )

    host: str = Field(
        default="127.0.0.1",
        validation_alias="CLICKHOUSE_HOST",
    )
    port: int = Field(
        default=8123,
        ge=1,
        le=65535,
        validation_alias=AliasChoices("CLICKHOUSE_PORT", "CLICKHOUSE_HTTP_PORT"),
    )
    database: str = Field(
        default="cognistream",
        validation_alias="CLICKHOUSE_DATABASE",
    )
    username: str = Field(
        default="default",
        validation_alias="CLICKHOUSE_USER",
    )
    password: SecretStr = Field(
        validation_alias="CLICKHOUSE_PASSWORD",
    )
    connect_timeout: float = Field(
        default=5.0,
        gt=0.0,
        validation_alias="CLICKHOUSE_CONNECT_TIMEOUT",
    )
    send_receive_timeout: float = Field(
        default=30.0,
        gt=0.0,
        validation_alias="CLICKHOUSE_SEND_RECEIVE_TIMEOUT",
    )
    secure: bool = Field(
        default=False,
        validation_alias="CLICKHOUSE_SECURE",
    )

    @field_validator("host", "database", "username")
    @classmethod
    def _require_non_empty_string(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("ClickHouse connection string settings must not be empty.")
        return stripped

    @field_validator("password", mode="before")
    @classmethod
    def _validate_password(cls, value: object) -> object:
        raw = value.get_secret_value() if isinstance(value, SecretStr) else value
        if not isinstance(raw, str):
            raise ValueError("CLICKHOUSE_PASSWORD must be a non-empty string.")
        stripped = raw.strip()
        if not stripped or stripped.lower().startswith("replace_with_"):
            raise ValueError(
                "CLICKHOUSE_PASSWORD must be configured and must not use a placeholder value."
            )
        return value

    @field_validator("connect_timeout", "send_receive_timeout")
    @classmethod
    def _validate_finite_timeout(cls, value: float) -> float:
        if not math.isfinite(value) or value <= 0.0:
            raise ValueError("ClickHouse timeout values must be finite positive numbers.")
        return value

    @field_validator("secure", mode="before")
    @classmethod
    def _validate_secure_bool(cls, value: object) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in {"true", "1", "yes", "on"}:
                return True
            if normalized in {"false", "0", "no", "off"}:
                return False
        raise ValueError("CLICKHOUSE_SECURE must be a boolean value.")
