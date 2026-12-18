"""CogniStream Day 5 normalization and processing package."""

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
from processing.source_mapping import (
    ACTIVITYWATCH_APP_ALIASES,
    MappedSourceFields,
    map_source_record,
    normalize_activitywatch_app,
)
from processing.timestamps import format_utc_timestamp, normalize_timestamp

__all__ = [
    "ACTIVITYWATCH_APP_ALIASES",
    "BatchNormalizationResult",
    "MIN_HMAC_SECRET_LENGTH",
    "MappedSourceFields",
    "NormalizationError",
    "PROVENANCE_MATRIX",
    "ProvenanceError",
    "QuarantineRecord",
    "SchemaValidationError",
    "SourceMappingError",
    "TimestampValidationError",
    "UnifiedEvent",
    "build_fallback_canonical_payload",
    "canonical_json_dumps",
    "format_utc_timestamp",
    "generate_event_id",
    "map_source_record",
    "normalize_activitywatch_app",
    "normalize_batch",
    "normalize_developer_identifier",
    "normalize_record",
    "normalize_timestamp",
    "pseudonymize_developer",
    "validate_pseudonymous_developer_id",
    "verify_developer_pseudonym",
]
