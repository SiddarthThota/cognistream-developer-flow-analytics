"""Pydantic v2 UnifiedEvent model and provenance matrix validation."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from datetime import datetime
from types import MappingProxyType
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    StrictBool,
    field_serializer,
    field_validator,
    model_validator,
)

from processing.exceptions import NormalizationError, TimestampValidationError
from processing.identity import validate_pseudonymous_developer_id
from processing.source_mapping import ActivityCategory
from processing.timestamps import format_utc_timestamp, normalize_timestamp

UnifiedSource = Literal[
    "github_api",
    "activitywatch",
    "gh_archive",
    "slack_sim",
    "cicd_sim",
    "ide_sim",
]

UnifiedProvenanceType = Literal[
    "real_api",
    "real_local",
    "real_historical",
    "simulated_fixture",
]

# Authoritative immutable 1:1 source -> (provenance_type, is_simulated) matrix
PROVENANCE_MATRIX: Mapping[UnifiedSource, tuple[UnifiedProvenanceType, bool]] = MappingProxyType(
    {
        "github_api": ("real_api", False),
        "activitywatch": ("real_local", False),
        "gh_archive": ("real_historical", False),
        "slack_sim": ("simulated_fixture", True),
        "cicd_sim": ("simulated_fixture", True),
        "ide_sim": ("simulated_fixture", True),
    }
)

_FALLBACK_SHA256_RE = re.compile(r"^sha256_[0-9a-f]{64}$")


def _validate_and_freeze_json_value(value: Any) -> Any:
    """Recursively validate JSON-compatible values and return a deep-immutable copy."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Non-finite float values (NaN, Infinity) are not allowed.")
        return value
    if isinstance(value, (list, tuple)):
        return tuple(_validate_and_freeze_json_value(item) for item in value)
    if isinstance(value, Mapping):
        frozen: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("Metadata object keys must be strings.")
            frozen[key] = _validate_and_freeze_json_value(item)
        return MappingProxyType(frozen)
    raise ValueError(f"Unsupported non-JSON value type in metadata: {type(value).__name__}.")


def _unfreeze_json_value(value: Any) -> Any:
    """Convert deep-immutable metadata back to plain JSON-compatible dicts and lists."""
    if isinstance(value, Mapping):
        return {k: _unfreeze_json_value(v) for k, v in value.items()}
    if isinstance(value, tuple):
        return [_unfreeze_json_value(item) for item in value]
    return value


class UnifiedEvent(BaseModel):
    """Authoritative 12-field normalized CogniStream event contract."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    event_id: str
    source: UnifiedSource
    provenance_type: UnifiedProvenanceType
    event_type: str
    timestamp: datetime
    developer_id: str
    application: str | None
    activity_category: ActivityCategory
    repository: str | None
    duration_seconds: float | None
    is_simulated: StrictBool
    metadata: Mapping[str, Any] | None

    @field_validator("event_id", "event_type")
    @classmethod
    def _require_non_empty_string(cls, value: object) -> str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError("Field must be a non-empty string.")
        return value.strip()

    @field_validator("timestamp", mode="before")
    @classmethod
    def _validate_timestamp(cls, value: object) -> datetime:
        try:
            return normalize_timestamp(value)
        except TimestampValidationError as exc:
            raise ValueError(str(exc)) from exc

    @field_validator("developer_id")
    @classmethod
    def _validate_developer_id(cls, value: object) -> str:
        try:
            return validate_pseudonymous_developer_id(value)
        except NormalizationError as exc:
            raise ValueError(str(exc)) from exc

    @field_validator("duration_seconds", mode="before")
    @classmethod
    def _validate_duration_seconds(cls, value: object) -> float | None:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("duration_seconds must be a finite non-negative number or null.")
        try:
            numeric = float(value)
        except OverflowError as exc:
            raise ValueError("duration_seconds is out of finite float range.") from exc
        if not math.isfinite(numeric) or numeric < 0.0:
            raise ValueError("duration_seconds must be finite and >= 0.0.")
        return numeric

    @field_validator("metadata", mode="before")
    @classmethod
    def _validate_metadata_input(cls, value: object) -> Any:
        if value is None:
            return None
        if not isinstance(value, Mapping):
            raise ValueError("metadata must be a JSON object (dict) or null.")
        return _validate_and_freeze_json_value(value)

    @field_validator("metadata", mode="after")
    @classmethod
    def _freeze_metadata_after(cls, value: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
        if value is None:
            return None
        return _validate_and_freeze_json_value(value)

    @model_validator(mode="after")
    def _validate_provenance_and_event_id(self) -> UnifiedEvent:
        expected_provenance, expected_simulated = PROVENANCE_MATRIX[self.source]
        if (self.provenance_type, self.is_simulated) != (
            expected_provenance,
            expected_simulated,
        ):
            raise ValueError(
                f"Contradictory provenance for source '{self.source}': "
                f"expected ({expected_provenance}, is_simulated={expected_simulated}), "
                f"got ({self.provenance_type}, is_simulated={self.is_simulated})."
            )

        prefix = f"{self.source}:"
        if not self.event_id.startswith(prefix):
            raise ValueError(f"event_id must start with source namespace '{prefix}'.")
        suffix = self.event_id.removeprefix(prefix)
        if not suffix:
            raise ValueError("event_id must contain a non-empty identifier after source prefix.")
        if suffix.startswith("sha256_") and _FALLBACK_SHA256_RE.fullmatch(suffix) is None:
            raise ValueError(
                "Fallback event_id must use full 64-character lowercase SHA-256 hex digest."
            )
        return self

    @field_serializer("timestamp")
    def _serialize_timestamp(self, dt: datetime) -> str:
        return format_utc_timestamp(dt)

    @field_serializer("metadata")
    def _serialize_metadata(self, value: Mapping[str, Any] | None) -> dict[str, Any] | None:
        if value is None:
            return None
        return _unfreeze_json_value(value)
