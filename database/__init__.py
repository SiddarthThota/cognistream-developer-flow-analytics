"""CogniStream ClickHouse configuration and client package."""

from database.client import (
    ClickHouseClient,
    ClickHouseClientError,
    ClickHouseConnectionError,
    ClickHouseHealthStatus,
)
from database.config import ClickHouseSettings
from database.reader import (
    DEFAULT_READ_LIMIT,
    MAX_READ_LIMIT,
    ClickHouseReadError,
    RawEventPage,
    fetch_raw_events,
    iter_raw_event_pages,
)
from database.writer import (
    RAW_EVENTS_COLUMNS,
    RAW_EVENTS_TABLE,
    BatchInsertResult,
    DuplicateEventConflictError,
    EventSerializationError,
    insert_events,
    insert_polars_events,
    prepare_event_rows,
    serialize_event,
)

__all__ = [
    "BatchInsertResult",
    "ClickHouseClient",
    "ClickHouseClientError",
    "ClickHouseConnectionError",
    "ClickHouseHealthStatus",
    "ClickHouseReadError",
    "ClickHouseSettings",
    "DEFAULT_READ_LIMIT",
    "DuplicateEventConflictError",
    "EventSerializationError",
    "MAX_READ_LIMIT",
    "RAW_EVENTS_COLUMNS",
    "RAW_EVENTS_TABLE",
    "RawEventPage",
    "fetch_raw_events",
    "insert_events",
    "insert_polars_events",
    "iter_raw_event_pages",
    "prepare_event_rows",
    "serialize_event",
]
