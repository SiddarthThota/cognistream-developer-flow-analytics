"""Unit tests for strict UTC timestamp normalization."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from processing.exceptions import TimestampValidationError
from processing.timestamps import format_utc_timestamp, normalize_timestamp


def test_normalize_timestamp_utc_z_suffix_and_microseconds() -> None:
    dt = normalize_timestamp("2026-12-14T04:45:12.123456Z")
    assert dt == datetime(2026, 12, 14, 4, 45, 12, 123456, tzinfo=timezone.utc)
    assert dt.tzinfo == timezone.utc
    assert format_utc_timestamp(dt) == "2026-12-14T04:45:12.123456Z"


def test_normalize_timestamp_positive_offset_conversion() -> None:
    dt = normalize_timestamp("2026-12-14T10:15:12.654321+05:30")
    assert dt == datetime(2026, 12, 14, 4, 45, 12, 654321, tzinfo=timezone.utc)
    assert format_utc_timestamp(dt) == "2026-12-14T04:45:12.654321Z"


def test_normalize_timestamp_negative_offset_conversion() -> None:
    dt = normalize_timestamp("2026-12-14T00:45:12.000500-04:00")
    assert dt == datetime(2026, 12, 14, 4, 45, 12, 500, tzinfo=timezone.utc)
    assert format_utc_timestamp(dt) == "2026-12-14T04:45:12.000500Z"


def test_normalize_timestamp_accepts_aware_datetime_object() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    aware_dt = datetime(2026, 12, 14, 10, 0, 0, 42, tzinfo=ist)
    dt = normalize_timestamp(aware_dt)
    assert dt == datetime(2026, 12, 14, 4, 30, 0, 42, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "bad_value",
    [
        None,
        "",
        "   ",
        "not-a-timestamp",
        "2026-12-14",
        "2026-12-14T04:45:12",
        "2026-12-14T04:45:12+25:00",
        "2026-12-14T04:45:12-99:00",
        datetime(2026, 12, 14, 4, 45, 12),  # naive datetime
        1765687512,
    ],
)
def test_normalize_timestamp_rejects_missing_malformed_naive_and_invalid_offsets(
    bad_value: object,
) -> None:
    with pytest.raises(TimestampValidationError):
        normalize_timestamp(bad_value)
