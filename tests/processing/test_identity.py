"""Unit tests for deterministic event IDs and HMAC-SHA-256 pseudonymization."""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone

import pytest
from pydantic import SecretStr, ValidationError

from ingestion.base import RawSourceRecord
from ingestion.config import IngestionSettings
from processing.exceptions import NormalizationError, SourceMappingError
from processing.identity import (
    build_fallback_canonical_payload,
    canonical_json_dumps,
    generate_event_id,
    pseudonymize_developer,
    verify_developer_pseudonym,
)
from processing.source_mapping import map_source_record

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SECRET_32_A = SecretStr("a" * 32)
_SECRET_32_B = SecretStr("b" * 32)


def test_event_id_github_events_commits_pulls_independent_of_hmac_key() -> None:
    ev_rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": "44109823115",
            "type": "PushEvent",
            "actor": {"login": "octocat"},
            "repo": {"name": "o/r"},
            "created_at": "2026-12-14T04:45:12Z",
        },
        source_metadata={"resource_type": "events"},
    )
    mapped_ev = map_source_record(ev_rec)
    assert (
        generate_event_id(ev_rec, mapped_ev, hmac_secret=_SECRET_32_A)
        == generate_event_id(ev_rec, mapped_ev, hmac_secret=_SECRET_32_B)
        == "github_api:events:44109823115"
    )

    commit_rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "sha": "abc123def456",
            "author": {"login": "octocat"},
            "commit": {"author": {"date": "2026-12-14T05:00:00Z"}},
        },
        source_metadata={"resource_type": "commits", "repository": "o/r"},
    )
    assert (
        generate_event_id(commit_rec, map_source_record(commit_rec))
        == "github_api:commits:abc123def456"
    )

    pull_rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": 9001,
            "number": 12,
            "user": {"login": "octocat"},
            "created_at": "2026-12-14T06:00:00Z",
        },
        source_metadata={"resource_type": "pulls", "repository": "o/r"},
    )
    assert generate_event_id(pull_rec, map_source_record(pull_rec)) == "github_api:pulls:9001"


def test_event_id_activitywatch_bucket_and_native_id_and_missing_bucket_rejected() -> None:
    aw_rec = RawSourceRecord(
        source="activitywatch",
        provenance_type="real_local",
        is_simulated=False,
        payload={
            "id": 99281,
            "timestamp": "2026-12-14T05:00:00Z",
            "duration": 120.0,
            "data": {"app": "Code.exe"},
        },
        source_metadata={"bucket_id": "aw-watcher-window_devbox"},
    )
    mapped = map_source_record(aw_rec, local_developer_identifier="local_user")
    assert generate_event_id(aw_rec, mapped) == "activitywatch:aw-watcher-window_devbox:99281"

    aw_no_bucket = RawSourceRecord(
        source="activitywatch",
        provenance_type="real_local",
        is_simulated=False,
        payload={"id": 99281, "timestamp": "2026-12-14T05:00:00Z", "duration": 10.0, "data": {}},
        source_metadata={},
    )
    mapped_no_bucket = map_source_record(aw_no_bucket, local_developer_identifier="local_user")
    with pytest.raises(SourceMappingError, match="bucket_id"):
        generate_event_id(aw_no_bucket, mapped_no_bucket)


@pytest.mark.parametrize(
    ("source_name", "fixture_id", "extra_payload"),
    [
        ("ide_sim", "ide_sim_001", {"event_type": "ide_active", "duration_seconds": 60.0}),
        ("slack_sim", "slack_sim_001", {"event_type": "slack_mention"}),
        ("cicd_sim", "cicd_sim_001", {"event_type": "build_failed"}),
    ],
)
def test_event_id_simulated_fixture_ids(
    source_name: str, fixture_id: str, extra_payload: dict[str, object]
) -> None:
    rec = RawSourceRecord(
        source=source_name,  # type: ignore[arg-type]
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "fixture_id": fixture_id,
            "timestamp": "2026-12-14T10:00:00Z",
            "developer_handle": "dev_001",
            **extra_payload,
        },
    )
    assert generate_event_id(rec, map_source_record(rec)) == f"{source_name}:{fixture_id}"


def test_event_id_sha256_fallback_determinism_key_rotation_and_no_raw_identity() -> None:
    raw_handle = "private_github_username_alice"
    rec1 = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        extracted_at_utc=datetime(2026, 12, 18, 1, 0, 0, tzinfo=timezone.utc),
        payload={
            "timestamp": "2026-12-14T10:36:15Z",
            "developer_handle": raw_handle,
            "event_type": "slack_mention",
            "b_key": 2,
            "a_key": 1,
            "nested": {"z": True, "a": None},
        },
    )
    rec2 = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        extracted_at_utc=datetime(2026, 12, 18, 2, 0, 0, tzinfo=timezone.utc),
        payload={
            "a_key": 1,
            "b_key": 2,
            "nested": {"a": None, "z": True},
            "event_type": "slack_mention",
            "developer_handle": raw_handle,
            "timestamp": "2026-12-14T16:06:15+05:30",
        },
    )
    mapped1 = map_source_record(rec1)
    mapped2 = map_source_record(rec2)

    # Canonical fallback payload contains only the pseudonymous ID, never the raw handle
    pseudonym_a = pseudonymize_developer(mapped1.raw_developer_identifier, _SECRET_32_A)
    canonical_payload = build_fallback_canonical_payload(rec1, mapped1, developer_id=pseudonym_a)
    canonical_str = canonical_json_dumps(canonical_payload)
    assert raw_handle not in canonical_str
    assert "raw_developer_identifier" not in canonical_payload
    assert canonical_payload["developer_id"] == pseudonym_a

    # Same event + same HMAC key -> identical fallback ID
    id1 = generate_event_id(rec1, mapped1, hmac_secret=_SECRET_32_A)
    id2 = generate_event_id(rec2, mapped2, hmac_secret=_SECRET_32_A)
    assert id1 == id2
    assert id1.startswith("slack_sim:sha256_")
    digest_part = id1.removeprefix("slack_sim:sha256_")
    assert _HEX64_RE.match(digest_part) is not None

    # Changing HMAC key -> changes fallback ID
    id_rotated = generate_event_id(rec1, mapped1, hmac_secret=_SECRET_32_B)
    assert id_rotated != id1

    # Missing HMAC secret for fallback fails safely
    with pytest.raises(NormalizationError, match="PSEUDONYM_HMAC_KEY"):
        generate_event_id(rec1, mapped1, hmac_secret=None)

    # Different source namespace -> different fallback ID
    cicd_rec = RawSourceRecord(
        source="cicd_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "timestamp": "2026-12-14T10:36:15Z",
            "developer_handle": raw_handle,
            "event_type": "slack_mention",
        },
    )
    id_cicd = generate_event_id(
        cicd_rec, map_source_record(cicd_rec), hmac_secret=_SECRET_32_A
    )
    assert id_cicd.startswith("cicd_sim:sha256_")
    assert id_cicd.split("sha256_")[1] != digest_part


def test_hmac_pseudonymization_determinism_constant_time_and_isolation() -> None:
    d1 = pseudonymize_developer("OctoCat", _SECRET_32_A)
    d2 = pseudonymize_developer("  octocat ", _SECRET_32_A)
    assert d1 == d2
    assert _HEX64_RE.match(d1) is not None
    assert verify_developer_pseudonym("octocat", _SECRET_32_A, d1) is True
    assert verify_developer_pseudonym("octocat", _SECRET_32_B, d1) is False

    # Different keys and different identifiers produce different pseudonyms
    assert pseudonymize_developer("octocat", _SECRET_32_B) != d1
    assert pseudonymize_developer("other_dev", _SECRET_32_A) != d1
    # No cross-source identity linking assumed
    assert pseudonymize_developer("github_octocat", _SECRET_32_A) != pseudonymize_developer(
        "local_octocat", _SECRET_32_A
    )


@pytest.mark.parametrize("bad_id", ["", "   ", None])
def test_hmac_rejects_missing_or_blank_identifier(bad_id: object) -> None:
    with pytest.raises(NormalizationError):
        pseudonymize_developer(bad_id, _SECRET_32_A)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "bad_secret",
    [
        None,
        "",
        "x" * 31,  # 31-character secret must be rejected
        "replace_with_local_hmac_secret_key",
        SecretStr("replace_with_local_hmac_secret_key"),
    ],
)
def test_hmac_rejects_missing_or_weak_secret(bad_secret: object) -> None:
    with pytest.raises(NormalizationError):
        pseudonymize_developer("octocat", bad_secret)  # type: ignore[arg-type]


def test_hmac_settings_placeholder_and_no_secret_in_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings_placeholder = IngestionSettings(
        pseudonym_hmac_key=SecretStr("replace_with_local_hmac_secret_key")
    )
    assert settings_placeholder.pseudonym_hmac_key is None

    raw_handle = "sensitive_dev_handle"
    secret_32 = "z" * 32
    with caplog.at_level(logging.DEBUG):
        digest = pseudonymize_developer(raw_handle, SecretStr(secret_32))

    assert _HEX64_RE.match(digest) is not None
    assert raw_handle not in caplog.text
    assert secret_32 not in caplog.text


@pytest.mark.parametrize(
    "unset_key",
    [
        None,
        "",
        "   ",
        "replace_with_local_hmac_secret_key",
        SecretStr("replace_with_local_hmac_secret_key"),
    ],
)
def test_ingestion_settings_blank_or_placeholder_hmac_key_becomes_none(
    unset_key: object,
) -> None:
    settings = IngestionSettings(pseudonym_hmac_key=unset_key)  # type: ignore[arg-type]
    assert settings.pseudonym_hmac_key is None


@pytest.mark.parametrize(
    "short_key",
    [
        "short_secret_key",
        "x" * 31,
        SecretStr("x" * 31),
    ],
)
def test_ingestion_settings_rejects_short_non_placeholder_hmac_key(
    short_key: object,
) -> None:
    with pytest.raises(ValidationError, match="32 characters"):
        IngestionSettings(pseudonym_hmac_key=short_key)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "valid_key",
    [
        "k" * 32,
        "m" * 48,
        SecretStr("k" * 32),
        SecretStr("m" * 48),
    ],
)
def test_ingestion_settings_accepts_32_plus_char_hmac_key(valid_key: object) -> None:
    settings = IngestionSettings(pseudonym_hmac_key=valid_key)  # type: ignore[arg-type]
    assert settings.pseudonym_hmac_key is not None
    assert len(settings.pseudonym_hmac_key.get_secret_value()) >= 32


@pytest.mark.parametrize(
    "invalid_dev_id",
    [
        "octocat",                          # raw developer handle
        "",                                 # empty string
        "   ",                              # whitespace
        "a" * 63,                           # short string
        "g" * 64,                           # 64 chars but non-hex
        "A" * 64,                           # uppercase hex rejected
        " " + ("a" * 64),                   # leading whitespace rejected
    ],
)
def test_generate_event_id_rejects_invalid_supplied_developer_id(
    invalid_dev_id: str,
) -> None:
    rec = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "timestamp": "2026-12-14T10:36:15Z",
            "developer_handle": "private_handle_never_leaked",
            "event_type": "slack_mention",
        },
    )
    mapped = map_source_record(rec)

    # Must raise NormalizationError even when a valid hmac_secret is also passed
    # (no silent fallback to deriving another pseudonym).
    with pytest.raises(NormalizationError) as exc_info:
        generate_event_id(
            rec, mapped, developer_id=invalid_dev_id, hmac_secret=_SECRET_32_A
        )
    assert "private_handle_never_leaked" not in str(exc_info.value)
    if invalid_dev_id.strip():
        assert invalid_dev_id not in str(exc_info.value)

    with pytest.raises(NormalizationError):
        build_fallback_canonical_payload(rec, mapped, developer_id=invalid_dev_id)


def test_generate_event_id_accepts_valid_64_lowercase_hex_developer_id() -> None:
    rec = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "timestamp": "2026-12-14T10:36:15Z",
            "developer_handle": "octocat",
            "event_type": "slack_mention",
        },
    )
    mapped = map_source_record(rec)
    trusted_digest = pseudonymize_developer("octocat", _SECRET_32_A)

    id_from_supplied = generate_event_id(rec, mapped, developer_id=trusted_digest)
    id_from_derived = generate_event_id(rec, mapped, hmac_secret=_SECRET_32_A)
    assert id_from_supplied == id_from_derived
    assert id_from_supplied.startswith("slack_sim:sha256_")
