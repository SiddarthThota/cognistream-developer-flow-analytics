"""Reusable, secret-safe Python client wrapper around `clickhouse-connect`."""

from __future__ import annotations

import logging
from collections.abc import Callable
from types import TracebackType
from typing import Any

import clickhouse_connect
from pydantic import BaseModel, ConfigDict

from database.config import ClickHouseSettings

logger = logging.getLogger(__name__)


class ClickHouseClientError(Exception):
    """Base exception for CogniStream ClickHouse client failures."""


class ClickHouseConnectionError(ClickHouseClientError):
    """Sanitized exception raised when connecting or querying ClickHouse fails."""


class ClickHouseHealthStatus(BaseModel):
    """Credential-free health-check result returned by `ClickHouseClient.health_check()`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    ok: bool
    database: str
    server_version: str
    host: str
    port: int


class ClickHouseClient:
    """Thin, context-managed ClickHouse HTTP client for CogniStream.

    Does not connect at import time or instantiation time; connections are opened
    explicitly via `connect()`, `health_check()`, or `with ClickHouseClient(...)`.
    """

    def __init__(
        self,
        settings: ClickHouseSettings | None = None,
        *,
        client_factory: Callable[..., Any] | None = None,
    ) -> None:
        self.settings = settings if settings is not None else ClickHouseSettings()
        self._client_factory = client_factory or clickhouse_connect.get_client
        self._client: Any | None = None

    @property
    def is_connected(self) -> bool:
        """Return True if an underlying driver client instance is currently open."""
        return self._client is not None

    def connect(self) -> Any:
        """Create and return the underlying `clickhouse-connect` client."""
        if self._client is not None:
            return self._client

        try:
            self._client = self._client_factory(
                host=self.settings.host,
                port=self.settings.port,
                username=self.settings.username,
                password=self.settings.password.get_secret_value(),
                database=self.settings.database,
                interface="https" if self.settings.secure else "http",
                secure=self.settings.secure,
                connect_timeout=self.settings.connect_timeout,
                send_receive_timeout=self.settings.send_receive_timeout,
            )
            return self._client
        except Exception as exc:
            logger.warning(
                "ClickHouse connection failed host=%s port=%s database=%s error_type=%s",
                self.settings.host,
                self.settings.port,
                self.settings.database,
                type(exc).__name__,
            )
            raise ClickHouseConnectionError(
                f"Failed to connect to ClickHouse at {self.settings.host}:{self.settings.port} "
                f"(database={self.settings.database}, error_type={type(exc).__name__})."
            ) from None

    def health_check(self) -> ClickHouseHealthStatus:
        """Verify ClickHouse connectivity using a lightweight read-only metadata query."""
        client = self.connect()
        try:
            result = client.query("SELECT 1, version(), currentDatabase()")
            rows = result.result_rows
            if not rows or len(rows[0]) < 3 or rows[0][0] != 1:
                raise ClickHouseConnectionError(
                    "ClickHouse health check returned an unexpected response."
                )
            _, server_version, current_db = rows[0][0], str(rows[0][1]), str(rows[0][2])
            if current_db != self.settings.database:
                raise ClickHouseConnectionError(
                    f"ClickHouse connected to unexpected database "
                    f"(expected={self.settings.database}, actual={current_db})."
                )
            return ClickHouseHealthStatus(
                ok=True,
                database=current_db,
                server_version=server_version,
                host=self.settings.host,
                port=self.settings.port,
            )
        except ClickHouseConnectionError:
            raise
        except Exception as exc:
            logger.warning(
                "ClickHouse health check failed host=%s port=%s database=%s error_type=%s",
                self.settings.host,
                self.settings.port,
                self.settings.database,
                type(exc).__name__,
            )
            raise ClickHouseConnectionError(
                f"ClickHouse health check failed at {self.settings.host}:{self.settings.port} "
                f"(database={self.settings.database}, error_type={type(exc).__name__})."
            ) from None

    def close(self) -> None:
        """Safely close the underlying ClickHouse client if open."""
        if self._client is None:
            return
        client = self._client
        self._client = None
        close_fn = getattr(client, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception as exc:
                logger.warning(
                    "ClickHouse client close failed host=%s port=%s database=%s error_type=%s",
                    self.settings.host,
                    self.settings.port,
                    self.settings.database,
                    type(exc).__name__,
                )
                raise ClickHouseConnectionError(
                    f"Failed to close ClickHouse client cleanly for {self.settings.host}:{self.settings.port} "
                    f"(database={self.settings.database}, error_type={type(exc).__name__})."
                ) from None

    def __enter__(self) -> ClickHouseClient:
        self.connect()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            try:
                self.close()
            except ClickHouseConnectionError:
                pass
        else:
            self.close()
