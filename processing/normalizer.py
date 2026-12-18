"""Batch normalization pipeline and privacy-safe invalid-record quarantine."""

from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_serializer,
    model_validator,
)

from ingestion.base import RawSourceRecord
from processing.exceptions import (
    NormalizationError,
    ProvenanceError,
    SchemaValidationError,
    SourceMappingError,
    TimestampValidationError,
)
from processing.identity import generate_event_id, pseudonymize_developer
from processing.models import PROVENANCE_MATRIX, UnifiedEvent, _unfreeze_json_value
from processing.source_mapping import map_source_record

ErrorCategory = Literal[
    "source_mapping_error",
    "timestamp_error",
    "identity_error",
    "provenance_error",
    "schema_validation_error",
    "malformed_record_error",
]


class QuarantineRecord(BaseModel):
    """Privacy-safe diagnostic record for an individual event that failed normalization.

    Never stores raw developer identifiers, tokens, HMAC secrets, or raw payloads.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    record_index: int = Field(ge=0)
    source: str | None = None
    error_category: ErrorCategory
    error_code: str
    error_message: str


class BatchNormalizationResult(BaseModel):
    """Structured output of `normalize_batch()` preserving input and quarantine order."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    events: tuple[UnifiedEvent, ...] = ()
    quarantined: tuple[QuarantineRecord, ...] = ()
    total_count: int = Field(ge=0)
    success_count: int = Field(ge=0)
    failure_count: int = Field(ge=0)

    @model_validator(mode="after")
    def _validate_counts(self) -> BatchNormalizationResult:
        if self.success_count != len(self.events):
            raise ValueError("success_count must equal len(events).")
        if self.failure_count != len(self.quarantined):
            raise ValueError("failure_count must equal len(quarantined).")
        if self.total_count != self.success_count + self.failure_count:
            raise ValueError("total_count must equal success_count + failure_count.")
        return self

    @field_serializer("events", "quarantined")
    def _serialize_collections(
        self, value: tuple[Any, ...]
    ) -> list[dict[str, Any]]:
        return [item.model_dump() for item in value]


def _safe_source_name(candidate: object) -> str | None:
    if isinstance(candidate, str) and candidate in PROVENANCE_MATRIX:
        return candidate
    return None


def _coerce_raw_record(
    raw_item: RawSourceRecord | Mapping[str, Any],
    *,
    default_source: str | None = None,
) -> RawSourceRecord:
    """Validate and copy envelope structure using Pydantic `RawSourceRecord.model_validate`.

    Preserves `extracted_at_utc` from existing `RawSourceRecord` instances or mapping
    envelopes when supplied, and never mutates caller objects or nested payloads.
    """
    has_extracted_at = False
    extracted_at_value: object = None

    if isinstance(raw_item, RawSourceRecord):
        source: object = raw_item.source
        expected_provenance, expected_simulated = (
            PROVENANCE_MATRIX[source]
            if isinstance(source, str) and source in PROVENANCE_MATRIX
            else (None, None)
        )
        provenance_type: object = raw_item.provenance_type
        is_simulated: object = raw_item.is_simulated
        payload: object = raw_item.payload
        raw_source_meta: object = raw_item.source_metadata
        has_extracted_at = True
        extracted_at_value = raw_item.extracted_at_utc
    elif isinstance(raw_item, Mapping):
        source = raw_item.get("source") if "source" in raw_item else default_source
        expected_provenance, expected_simulated = (
            PROVENANCE_MATRIX[source]
            if isinstance(source, str) and source in PROVENANCE_MATRIX
            else (None, None)
        )
        provenance_type = raw_item.get("provenance_type", expected_provenance)
        is_simulated = raw_item.get("is_simulated", expected_simulated)
        payload = raw_item.get("payload")
        raw_source_meta = raw_item.get("source_metadata", None)
        if "extracted_at_utc" in raw_item:
            has_extracted_at = True
            extracted_at_value = raw_item["extracted_at_utc"]
    else:
        raise SchemaValidationError("Input item must be a RawSourceRecord or mapping.")

    if not isinstance(source, str) or source not in PROVENANCE_MATRIX:
        raise SourceMappingError("Unsupported or missing source name.")

    if (
        not isinstance(is_simulated, bool)
        or (provenance_type, is_simulated) != (expected_provenance, expected_simulated)
    ):
        raise ProvenanceError("Source, provenance_type, and is_simulated do not match.")

    if not isinstance(payload, Mapping):
        raise SchemaValidationError("Raw record 'payload' must be a JSON object mapping.")

    if raw_source_meta is None:
        source_metadata: Mapping[str, Any] = {}
    elif isinstance(raw_source_meta, Mapping):
        source_metadata = raw_source_meta
    else:
        raise SchemaValidationError("Raw record 'source_metadata' must be a mapping or null.")

    envelope: dict[str, Any] = {
        "source": source,
        "provenance_type": provenance_type,
        "is_simulated": is_simulated,
        "payload": copy.deepcopy(dict(payload)),
        "source_metadata": copy.deepcopy(dict(source_metadata)),
    }
    if has_extracted_at:
        envelope["extracted_at_utc"] = extracted_at_value

    try:
        return RawSourceRecord.model_validate(envelope)
    except ValidationError as exc:
        raise SchemaValidationError("Raw record failed RawSourceRecord contract validation.") from exc


def normalize_record(
    raw_item: RawSourceRecord | Mapping[str, Any],
    *,
    hmac_secret: SecretStr | str | None,
    local_developer_identifier: str | None = None,
    default_source: str | None = None,
) -> UnifiedEvent:
    """Normalize and validate one raw record into an immutable `UnifiedEvent`."""
    record = _coerce_raw_record(raw_item, default_source=default_source)

    expected_provenance, expected_simulated = PROVENANCE_MATRIX[record.source]  # type: ignore[index]
    if (record.provenance_type, record.is_simulated) != (
        expected_provenance,
        expected_simulated,
    ):
        raise ProvenanceError("Source, provenance_type, and is_simulated do not match.")

    mapped = map_source_record(
        record, local_developer_identifier=local_developer_identifier
    )
    developer_id = pseudonymize_developer(mapped.raw_developer_identifier, hmac_secret)
    event_id = generate_event_id(record, mapped, developer_id=developer_id)

    metadata_dict = (
        _unfreeze_json_value(mapped.metadata) if mapped.metadata is not None else None
    )

    return UnifiedEvent.model_validate(
        {
            "event_id": event_id,
            "source": mapped.source,
            "provenance_type": mapped.provenance_type,
            "event_type": mapped.event_type,
            "timestamp": mapped.timestamp,
            "developer_id": developer_id,
            "application": mapped.application,
            "activity_category": mapped.activity_category,
            "repository": mapped.repository,
            "duration_seconds": mapped.duration_seconds,
            "is_simulated": mapped.is_simulated,
            "metadata": metadata_dict,
        }
    )


def _classify_quarantine_error(
    exc: Exception,
    *,
    safe_source: str | None,
    index: int,
) -> QuarantineRecord:
    """Map expected normalization/validation exceptions to sanitized QuarantineRecords."""
    if isinstance(exc, TimestampValidationError):
        return QuarantineRecord(
            record_index=index,
            source=safe_source,
            error_category="timestamp_error",
            error_code="INVALID_TIMESTAMP",
            error_message="Event timestamp is missing, malformed, or timezone-naive.",
        )
    if isinstance(exc, ProvenanceError):
        return QuarantineRecord(
            record_index=index,
            source=safe_source,
            error_category="provenance_error",
            error_code="PROVENANCE_MISMATCH",
            error_message="Source, provenance_type, and is_simulated do not match the provenance matrix.",
        )
    if isinstance(exc, SourceMappingError):
        return QuarantineRecord(
            record_index=index,
            source=safe_source,
            error_category="source_mapping_error",
            error_code="SOURCE_MAPPING_FAILED",
            error_message="Source payload is missing required fields or has an unsupported source/resource type.",
        )
    if isinstance(exc, SchemaValidationError):
        return QuarantineRecord(
            record_index=index,
            source=safe_source,
            error_category="malformed_record_error",
            error_code="MALFORMED_RECORD",
            error_message="Raw input record envelope or payload structure is invalid.",
        )
    if isinstance(exc, NormalizationError):
        return QuarantineRecord(
            record_index=index,
            source=safe_source,
            error_category="identity_error",
            error_code="IDENTITY_OR_HMAC_FAILED",
            error_message="Developer pseudonymization or event_id generation failed validation.",
        )
    if isinstance(exc, ValidationError):
        return QuarantineRecord(
            record_index=index,
            source=safe_source,
            error_category="schema_validation_error",
            error_code="UNIFIED_EVENT_VALIDATION_FAILED",
            error_message="Normalized event failed UnifiedEvent schema validation.",
        )
    raise exc


def normalize_batch(
    records: Iterable[RawSourceRecord | Mapping[str, Any]],
    *,
    hmac_secret: SecretStr | str | None,
    local_developer_identifier: str | None = None,
    default_source: str | None = None,
) -> BatchNormalizationResult:
    """Normalize a batch of raw records into valid `UnifiedEvent`s and safe `QuarantineRecord`s.

    Expected mapping, timestamp, identity, provenance, and schema errors are isolated
    per record and quarantined with sanitized diagnostics. Unexpected programming errors
    propagate rather than being silently swallowed.
    """
    events: list[UnifiedEvent] = []
    quarantined: list[QuarantineRecord] = []
    total_count = 0

    for index, raw_item in enumerate(records):
        total_count += 1
        candidate_source: object = (
            raw_item.source
            if isinstance(raw_item, RawSourceRecord)
            else (raw_item.get("source", default_source) if isinstance(raw_item, Mapping) else default_source)
        )
        safe_source = _safe_source_name(candidate_source)

        try:
            event = normalize_record(
                raw_item,
                hmac_secret=hmac_secret,
                local_developer_identifier=local_developer_identifier,
                default_source=default_source,
            )
            events.append(event)
        except (
            TimestampValidationError,
            ProvenanceError,
            SourceMappingError,
            SchemaValidationError,
            NormalizationError,
            ValidationError,
        ) as exc:
            quarantined.append(
                _classify_quarantine_error(exc, safe_source=safe_source, index=index)
            )

    return BatchNormalizationResult(
        events=tuple(events),
        quarantined=tuple(quarantined),
        total_count=total_count,
        success_count=len(events),
        failure_count=len(quarantined),
    )
