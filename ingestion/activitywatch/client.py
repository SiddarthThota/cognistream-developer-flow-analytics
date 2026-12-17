"""ActivityWatch local REST API HTTP client."""

from __future__ import annotations

import logging
from pathlib import PurePath
from typing import Any

import httpx

from ingestion.exceptions import SourceAPIError, SourceUnavailableError

logger = logging.getLogger(__name__)

# Fields allowed inside ActivityWatch event `data` after privacy sanitization.
# Raw window titles (`title`) and local file paths (`file`) are intentionally excluded.
SAFE_DATA_FIELDS = frozenset({"app", "status", "language", "project"})


def sanitize_activitywatch_event(event: dict[str, Any]) -> dict[str, Any]:
    """Strip sensitive window titles and file paths while preserving timestamps and durations."""
    raw_data = event.get("data")
    sanitized_data: dict[str, Any] = {}
    if isinstance(raw_data, dict):
        for key in SAFE_DATA_FIELDS:
            if key in raw_data and raw_data[key] is not None:
                value = raw_data[key]
                if key == "project" and isinstance(value, str) and ("/" in value or "\\" in value):
                    value = PurePath(value.replace("\\", "/")).name
                sanitized_data[key] = value

    return {
        "id": event.get("id"),
        "timestamp": event.get("timestamp"),
        "duration": event.get("duration"),
        "data": sanitized_data,
    }


class ActivityWatchClient:
    """Lightweight HTTP client for the local ActivityWatch REST API."""

    def __init__(
        self,
        *,
        base_url: str = "http://localhost:5600",
        timeout_seconds: float = 3.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self._transport = transport

    def _get_json(self, path: str, *, params: dict[str, Any] | None = None) -> Any:
        url = f"{self.base_url}/{path.lstrip('/')}"
        with httpx.Client(timeout=self.timeout_seconds, transport=self._transport) as client:
            try:
                response = client.get(url, params=params)
            except httpx.TimeoutException as exc:
                raise SourceUnavailableError(
                    f"ActivityWatch request timed out at {url}: {exc}"
                ) from exc
            except httpx.RequestError as exc:
                raise SourceUnavailableError(
                    f"ActivityWatch service unreachable at {url}: {exc}"
                ) from exc

        if response.status_code >= 400:
            raise SourceAPIError(
                f"ActivityWatch returned HTTP {response.status_code} for {path}.",
                source="activitywatch",
                status_code=response.status_code,
            )

        try:
            return response.json()
        except ValueError as exc:
            raise SourceAPIError(
                f"ActivityWatch returned invalid JSON for {path}.",
                source="activitywatch",
                status_code=response.status_code,
            ) from exc

    def is_available(self) -> bool:
        """Return True if ActivityWatch `/api/0/info` responds with valid JSON."""
        try:
            info = self._get_json("/api/0/info")
        except (SourceUnavailableError, SourceAPIError) as exc:
            logger.info("ActivityWatch unavailable: %s", exc)
            return False
        return isinstance(info, dict)

    def list_buckets(self) -> dict[str, dict[str, Any]]:
        """Discover available ActivityWatch buckets."""
        payload = self._get_json("/api/0/buckets")
        if not isinstance(payload, dict):
            raise SourceAPIError(
                "Expected dictionary of buckets from ActivityWatch /api/0/buckets.",
                source="activitywatch",
            )
        return {
            bucket_id: meta
            for bucket_id, meta in payload.items()
            if isinstance(bucket_id, str) and isinstance(meta, dict)
        }

    def get_bucket_events(
        self,
        bucket_id: str,
        *,
        start: str | None = None,
        end: str | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """Validate bucket existence and retrieve sanitized events from it."""
        buckets = self.list_buckets()
        if bucket_id not in buckets:
            raise SourceUnavailableError(
                f"ActivityWatch bucket '{bucket_id}' was not found."
            )

        params: dict[str, Any] = {}
        if start is not None:
            params["start"] = start
        if end is not None:
            params["end"] = end
        if limit is not None:
            params["limit"] = limit

        payload = self._get_json(f"/api/0/buckets/{bucket_id}/events", params=params or None)
        if not isinstance(payload, list):
            raise SourceAPIError(
                f"Expected list of events from ActivityWatch bucket '{bucket_id}'.",
                source="activitywatch",
            )
        return [
            sanitize_activitywatch_event(item)
            for item in payload
            if isinstance(item, dict)
        ]
