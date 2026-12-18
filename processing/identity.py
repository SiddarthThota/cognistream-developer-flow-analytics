"""Deterministic event IDs and keyed HMAC-SHA-256 developer pseudonymization."""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import re
import unicodedata
from typing import Any

from pydantic import SecretStr

from ingestion.base import RawSourceRecord
from processing.exceptions import NormalizationError, SourceMappingError
from processing.source_mapping import MappedSourceFields
from processing.timestamps import format_utc_timestamp

MIN_HMAC_SECRET_LENGTH = 32
_PSEUDONYM_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def validate_pseudonymous_developer_id(developer_id: object) -> str:
    """Validate that a developer_id is an exact 64-char lowercase hex HMAC-SHA-256 digest.

    Note: Format validation cannot cryptographically prove HMAC provenance; callers
    must pass only digests produced by `pseudonymize_developer()`. Raises
    `NormalizationError` without echoing the input value.
    """
    if not isinstance(developer_id, str) or _PSEUDONYM_HEX64_RE.fullmatch(developer_id) is None:
        raise NormalizationError(
            "developer_id must be a 64-character lowercase hexadecimal HMAC-SHA-256 digest."
        )
    return developer_id


def _extract_secret_bytes(secret: SecretStr | str | None) -> bytes:
    """Validate and extract a high-entropy HMAC secret (>= 32 chars) without logging it."""
    if secret is None:
        raise NormalizationError(
            "PSEUDONYM_HMAC_KEY is required for developer pseudonymization."
        )

    raw_secret = (
        secret.get_secret_value() if isinstance(secret, SecretStr) else str(secret)
    )
    stripped = raw_secret.strip()
    if (
        not stripped
        or stripped.startswith("replace_with_")
        or len(stripped) < MIN_HMAC_SECRET_LENGTH
    ):
        raise NormalizationError(
            f"PSEUDONYM_HMAC_KEY must be a non-placeholder secret of at least "
            f"{MIN_HMAC_SECRET_LENGTH} characters."
        )
    return stripped.encode("utf-8")


def normalize_developer_identifier(identifier: object) -> str:
    """Normalize a raw developer handle deterministically (NFC, trimmed, lowercase)."""
    if not isinstance(identifier, str):
        raise NormalizationError("Developer identifier must be a non-empty string.")
    stripped = identifier.strip()
    if not stripped:
        raise NormalizationError("Developer identifier cannot be blank or whitespace.")
    return unicodedata.normalize("NFC", stripped.lower())


def pseudonymize_developer(
    identifier: str,
    secret: SecretStr | str | None,
) -> str:
    """Compute a deterministic keyed HMAC-SHA-256 lowercase hex digest for a developer ID."""
    normalized_id = normalize_developer_identifier(identifier)
    secret_bytes = _extract_secret_bytes(secret)
    return hmac.new(
        secret_bytes,
        normalized_id.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def verify_developer_pseudonym(
    identifier: str,
    secret: SecretStr | str | None,
    expected_digest: str,
) -> bool:
    """Verify a developer pseudonym using constant-time comparison."""
    computed = pseudonymize_developer(identifier, secret)
    return hmac.compare_digest(computed, expected_digest)


def _validate_and_canonicalize_value(value: Any) -> Any:
    """Recursively validate finite numbers and normalize Unicode strings for canonical JSON."""
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise NormalizationError(
                "Non-finite numeric values (NaN, Infinity) are not allowed in canonical JSON."
            )
        return value
    if isinstance(value, str):
        return unicodedata.normalize("NFC", value)
    if isinstance(value, dict):
        return {
            unicodedata.normalize("NFC", str(k)): _validate_and_canonicalize_value(v)
            for k, v in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_validate_and_canonicalize_value(item) for item in value]
    raise NormalizationError(
        f"Unsupported type in canonical JSON payload: {type(value).__name__}."
    )


def canonical_json_dumps(payload: dict[str, Any]) -> str:
    """Serialize a dictionary to deterministic canonical JSON (UTF-8, sorted keys, compact)."""
    canonical = _validate_and_canonicalize_value(payload)
    return json.dumps(
        canonical,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def build_fallback_canonical_payload(
    record: RawSourceRecord,
    mapped_fields: MappedSourceFields,
    *,
    developer_id: str,
) -> dict[str, Any]:
    """Build the canonical payload for SHA-256 fallback event IDs.

    Requires a validated 64-character lowercase hex pseudonymous `developer_id`
    from `pseudonymize_developer()` (never `raw_developer_identifier`) and
    excludes `event_id` and volatile extraction timestamps.
    """
    validated_dev_id = validate_pseudonymous_developer_id(developer_id)

    canonical_payload: dict[str, Any] = {
        "source": mapped_fields.source,
        "provenance_type": mapped_fields.provenance_type,
        "event_type": mapped_fields.event_type,
        "timestamp": format_utc_timestamp(mapped_fields.timestamp),
        "developer_id": validated_dev_id,
        "application": mapped_fields.application,
        "activity_category": mapped_fields.activity_category,
        "repository": mapped_fields.repository,
        "duration_seconds": mapped_fields.duration_seconds,
        "is_simulated": mapped_fields.is_simulated,
        "metadata": mapped_fields.metadata,
    }
    if mapped_fields.source == "activitywatch":
        canonical_payload["bucket_id"] = (
            mapped_fields.bucket_id or record.source_metadata.get("bucket_id")
        )
    elif mapped_fields.source == "github_api":
        canonical_payload["resource_type"] = str(
            record.source_metadata.get("resource_type") or "events"
        )
    return canonical_payload


def generate_event_id(
    record: RawSourceRecord,
    mapped_fields: MappedSourceFields,
    *,
    developer_id: str | None = None,
    hmac_secret: SecretStr | str | None = None,
) -> str:
    """Generate a deterministic, collision-free event_id following Day 5 Task 3 priority.

    Native IDs (Priorities 1-3) are independent of the HMAC key. For Priority 4
    fallback hashing, only the pseudonymous `developer_id` is included in the
    canonical payload; rotating the HMAC key changes pseudonymous developer IDs
    and therefore changes fallback event IDs.
    """
    source = mapped_fields.source
    native_id = (
        mapped_fields.native_id.strip()
        if isinstance(mapped_fields.native_id, str) and mapped_fields.native_id.strip()
        else None
    )

    # Priority 1: GitHub native IDs
    if source == "github_api":
        resource_type = str(record.source_metadata.get("resource_type") or "events").strip()
        if native_id is not None:
            return f"github_api:{resource_type}:{native_id}"

    # Priority 1b: GH Archive native IDs
    elif source == "gh_archive":
        if native_id is not None:
            return f"gh_archive:{native_id}"

    # Priority 2: ActivityWatch native IDs (bucket_id required)
    elif source == "activitywatch":
        raw_bucket = mapped_fields.bucket_id or record.source_metadata.get("bucket_id")
        bucket_id = (
            str(raw_bucket).strip()
            if raw_bucket is not None and str(raw_bucket).strip()
            else None
        )
        if bucket_id is None:
            raise SourceMappingError(
                "ActivityWatch event requires a non-empty bucket_id."
            )
        if native_id is not None:
            return f"activitywatch:{bucket_id}:{native_id}"

    # Priority 3: Simulation fixture IDs
    elif source in ("ide_sim", "slack_sim", "cicd_sim"):
        if native_id is not None:
            return f"{source}:{native_id}"

    else:
        raise SourceMappingError(f"Unsupported source for event_id: {source!r}")

    # Priority 4: Full 64-char SHA-256 fallback (uses pseudonymous developer_id only)
    if developer_id is not None:
        pseudonym = validate_pseudonymous_developer_id(developer_id)
    else:
        pseudonym = pseudonymize_developer(
            mapped_fields.raw_developer_identifier, hmac_secret
        )
    canonical_payload = build_fallback_canonical_payload(
        record, mapped_fields, developer_id=pseudonym
    )
    canonical_str = canonical_json_dumps(canonical_payload)
    digest = hashlib.sha256(canonical_str.encode("utf-8")).hexdigest()
    return f"{source}:sha256_{digest}"
