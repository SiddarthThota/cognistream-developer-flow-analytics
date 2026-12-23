"""CogniStream Day 5 normalization and processing package."""

from processing.clickhouse_pipeline import (
    ClickHouseLoadResult,
    load_events_from_clickhouse,
)
from processing.exceptions import (
    NormalizationError,
    ProvenanceError,
    SchemaValidationError,
    SourceMappingError,
    TimestampValidationError,
)
from processing.identity import (
    MIN_HMAC_SECRET_LENGTH,
    build_fallback_canonical_payload,
    canonical_json_dumps,
    generate_event_id,
    normalize_developer_identifier,
    pseudonymize_developer,
    validate_pseudonymous_developer_id,
    verify_developer_pseudonym,
)
from processing.models import PROVENANCE_MATRIX, UnifiedEvent
from processing.normalizer import (
    BatchNormalizationResult,
    QuarantineRecord,
    normalize_batch,
    normalize_record,
)
from processing.polars_loader import (
    REQUIRED_NON_NULL_COLUMNS,
    UNIFIED_EVENT_POLARS_SCHEMA,
    events_to_polars,
    rows_to_polars,
    validate_polars_events,
)
from processing.source_mapping import (
    ACTIVITYWATCH_APP_ALIASES,
    MappedSourceFields,
    map_source_record,
    normalize_activitywatch_app,
)
from processing.timestamps import format_utc_timestamp, normalize_timestamp
from processing.transformer import (
    CleanedEventsResult,
    split_by_provenance,
    transform_raw_records,
)

__all__ = [
    "ACTIVITYWATCH_APP_ALIASES",
    "BatchNormalizationResult",
    "CleanedEventsResult",
    "ClickHouseLoadResult",
    "MIN_HMAC_SECRET_LENGTH",
    "MappedSourceFields",
    "NormalizationError",
    "PROVENANCE_MATRIX",
    "ProvenanceError",
    "QuarantineRecord",
    "REQUIRED_NON_NULL_COLUMNS",
    "SchemaValidationError",
    "SourceMappingError",
    "TimestampValidationError",
    "UNIFIED_EVENT_POLARS_SCHEMA",
    "UnifiedEvent",
    "build_fallback_canonical_payload",
    "canonical_json_dumps",
    "events_to_polars",
    "format_utc_timestamp",
    "generate_event_id",
    "load_events_from_clickhouse",
    "map_source_record",
    "normalize_activitywatch_app",
    "normalize_batch",
    "normalize_developer_identifier",
    "normalize_record",
    "normalize_timestamp",
    "pseudonymize_developer",
    "rows_to_polars",
    "split_by_provenance",
    "transform_raw_records",
    "validate_polars_events",
    "validate_pseudonymous_developer_id",
    "verify_developer_pseudonym",
]
