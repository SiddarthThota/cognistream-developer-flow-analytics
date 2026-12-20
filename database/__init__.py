"""CogniStream ClickHouse configuration and client package."""

from database.client import (
    ClickHouseClient,
    ClickHouseClientError,
    ClickHouseConnectionError,
    ClickHouseHealthStatus,
)
from database.config import ClickHouseSettings
from database.writer import (
    RAW_EVENTS_COLUMNS,
    RAW_EVENTS_TABLE,
    BatchInsertResult,
    DuplicateEventConflictError,
    EventSerializationError,
    insert_events,
    prepare_event_rows,
    serialize_event,
)

__all__ = [
    "BatchInsertResult",
    "ClickHouseClient",
    "ClickHouseClientError",
    "ClickHouseConnectionError",
    "ClickHouseHealthStatus",
    "ClickHouseSettings",
    "DuplicateEventConflictError",
    "EventSerializationError",
    "RAW_EVENTS_COLUMNS",
    "RAW_EVENTS_TABLE",
    "insert_events",
    "prepare_event_rows",
    "serialize_event",
]
