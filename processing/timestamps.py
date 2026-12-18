"""Strict UTC timestamp parsing and formatting for CogniStream events."""

from __future__ import annotations

from datetime import datetime, timezone

from processing.exceptions import TimestampValidationError


def normalize_timestamp(value: object) -> datetime:
    """Parse an ISO-8601 string or timezone-aware datetime and convert to UTC.

    Preserves microsecond precision. Rejects missing, malformed, or timezone-naive
    values without ever substituting the current time.
    """
    if value is None:
        raise TimestampValidationError("Timestamp is missing (None).")

    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise TimestampValidationError("Timestamp string is empty.")
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise TimestampValidationError(
                f"Malformed ISO-8601 timestamp: {raw!r}"
            ) from exc
    else:
        raise TimestampValidationError(
            f"Unsupported timestamp type: {type(value).__name__}."
        )

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise TimestampValidationError(
            "Naive timestamp without timezone offset is not allowed."
        )

    return dt.astimezone(timezone.utc)


def format_utc_timestamp(dt: datetime) -> str:
    """Format a timezone-aware datetime as canonical UTC ISO-8601 with microseconds."""
    utc_dt = normalize_timestamp(dt)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
