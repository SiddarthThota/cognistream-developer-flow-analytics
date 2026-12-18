"""Unit tests for the UnifiedEvent Pydantic v2 model and provenance matrix."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

import pytest
from pydantic import ValidationError

from processing.models import PROVENANCE_MATRIX, UnifiedEvent

_VALID_DEV_ID = "a" * 64


def _base_event(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "event_id": "github_api:events:44109823115",
        "source": "github_api",
        "provenance_type": "real_api",
        "event_type": "commit_push",
        "timestamp": "2026-12-14T04:45:12.123456Z",
        "developer_id": _VALID_DEV_ID,
        "application": "github",
        "activity_category": "vcs",
        "repository": "SiddarthThota/cognistream-developer-flow-analytics",
        "duration_seconds": None,
        "is_simulated": False,
        "metadata": {"branch": "main", "commit_count": 1},
    }
    data.update(overrides)
    return data


@pytest.mark.parametrize(
    ("source", "provenance_type", "is_simulated", "event_id", "event_type", "category", "extra"),
    [
        (
            "github_api",
            "real_api",
            False,
            "github_api:events:44109823115",
            "commit_push",
            "vcs",
            {"application": "github", "repository": "o/r", "duration_seconds": None},
        ),
        (
            "activitywatch",
            "real_local",
            False,
            "activitywatch:aw-watcher-window:99281",
            "ide_active",
            "coding",
            {"application": "vscode", "repository": None, "duration_seconds": 1840.5},
        ),
        (
            "gh_archive",
            "real_historical",
            False,
            "gh_archive:39812044512",
            "pull_request_opened",
            "vcs",
            {"application": "github", "repository": "org/repo", "duration_seconds": None},
        ),
        (
            "slack_sim",
            "simulated_fixture",
            True,
            "slack_sim:sim_20261214_001",
            "slack_mention",
            "interruption_chat",
            {"application": "slack", "repository": None, "duration_seconds": None},
        ),
        (
            "cicd_sim",
            "simulated_fixture",
            True,
            f"cicd_sim:sha256_{'b' * 64}",
            "build_failed",
            "interruption_cicd",
            {"application": "github_actions", "repository": "o/r", "duration_seconds": 95.0},
        ),
        (
            "ide_sim",
            "simulated_fixture",
            True,
            "ide_sim:ide_sim_20261214_001",
            "ide_active",
            "coding",
            {"application": "vscode", "repository": None, "duration_seconds": 5700.0},
        ),
    ],
)
def test_valid_events_across_all_sources_and_provenance_matrix(
    source: str,
    provenance_type: str,
    is_simulated: bool,
    event_id: str,
    event_type: str,
    category: str,
    extra: dict[str, Any],
) -> None:
    assert PROVENANCE_MATRIX[source] == (provenance_type, is_simulated)  # type: ignore[index]
    ev = UnifiedEvent.model_validate(
        _base_event(
            source=source,
            provenance_type=provenance_type,
            is_simulated=is_simulated,
            event_id=event_id,
            event_type=event_type,
            activity_category=category,
            **extra,
        )
    )
    assert ev.source == source
    assert ev.provenance_type == provenance_type
    assert ev.is_simulated is is_simulated
    assert ev.timestamp.tzinfo == timezone.utc


def test_valid_event_with_nullable_optional_fields_and_null_metadata() -> None:
    ev = UnifiedEvent.model_validate(
        _base_event(
            application=None,
            repository=None,
            duration_seconds=None,
            metadata=None,
        )
    )
    assert ev.application is None
    assert ev.repository is None
    assert ev.duration_seconds is None
    assert ev.metadata is None


@pytest.mark.parametrize(
    "overrides",
    [
        {"source": "github_api", "provenance_type": "real_api", "is_simulated": True},
        {"source": "activitywatch", "provenance_type": "real_api", "is_simulated": False},
        {
            "source": "slack_sim",
            "event_id": "slack_sim:1",
            "provenance_type": "simulated_fixture",
            "is_simulated": False,
        },
        {"source": "unknown_source", "event_id": "unknown_source:1"},
        {"provenance_type": "unknown_provenance"},
    ],
)
def test_invalid_source_or_provenance_combinations_rejected(
    overrides: dict[str, Any],
) -> None:
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(**overrides))


def test_timestamp_normalization_microseconds_and_rejections() -> None:
    ev = UnifiedEvent.model_validate(
        _base_event(timestamp="2026-12-14T10:15:12.654321+05:30")
    )
    assert ev.timestamp == datetime(2026, 12, 14, 4, 45, 12, 654321, tzinfo=timezone.utc)

    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(timestamp=datetime(2026, 12, 14, 4, 45, 12)))

    payload = _base_event()
    del payload["timestamp"]
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(payload)


@pytest.mark.parametrize(
    "bad_dev_id",
    [
        "octocat",
        "dev_001",
        "a" * 63,
        "A" * 64,
        "g" * 64,
    ],
)
def test_developer_id_validation_rejects_raw_and_malformed(bad_dev_id: str) -> None:
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(developer_id=bad_dev_id))


@pytest.mark.parametrize(
    "bad_duration",
    [-0.1, True, False, math.nan, math.inf, -math.inf],
)
def test_duration_seconds_rejects_negative_bool_and_non_finite(bad_duration: Any) -> None:
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(duration_seconds=bad_duration))


@pytest.mark.parametrize("bad_bool", ["true", "false", 1, 0])
def test_is_simulated_strict_boolean(bad_bool: Any) -> None:
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(is_simulated=bad_bool))


@pytest.mark.parametrize(
    "bad_metadata",
    [
        ["not", "a", "dict"],
        "scalar-string",
        123,
        {"nested": {"bad": math.nan}},
        {"nested": [math.inf]},
    ],
)
def test_metadata_rejects_non_dict_and_nested_non_finite(bad_metadata: Any) -> None:
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(metadata=bad_metadata))


def test_metadata_accepts_nested_json_and_preserves_mapping_in_model() -> None:
    nested = {"branch": "main", "tags": ["v1", "rc"], "counts": {"ok": 2, "err": 0}}
    ev = UnifiedEvent.model_validate(_base_event(metadata=nested))
    assert isinstance(ev.metadata, Mapping)
    assert ev.metadata["branch"] == "main"
    assert ev.metadata["counts"] == {"ok": 2, "err": 0}
    assert ev.metadata["tags"] == ("v1", "rc")


def test_model_structure_missing_required_extra_forbid_and_serialization() -> None:
    missing = _base_event()
    del missing["event_id"]
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(missing)

    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(unexpected_extra="nope"))

    ev = UnifiedEvent.model_validate(_base_event())
    dumped = ev.model_dump()
    expected_keys = {
        "event_id",
        "source",
        "provenance_type",
        "event_type",
        "timestamp",
        "developer_id",
        "application",
        "activity_category",
        "repository",
        "duration_seconds",
        "is_simulated",
        "metadata",
    }
    assert set(dumped.keys()) == expected_keys
    assert dumped["timestamp"] == "2026-12-14T04:45:12.123456Z"
    assert isinstance(dumped["metadata"], dict)


def test_unified_event_is_immutable_after_validation() -> None:
    ev = UnifiedEvent.model_validate(_base_event())
    with pytest.raises(ValidationError):
        ev.source = "slack_sim"  # type: ignore[misc]
    with pytest.raises(ValidationError):
        ev.provenance_type = "simulated_fixture"  # type: ignore[misc]
    with pytest.raises(ValidationError):
        ev.is_simulated = True  # type: ignore[misc]
    with pytest.raises(ValidationError):
        ev.developer_id = "b" * 64  # type: ignore[misc]
    with pytest.raises(ValidationError):
        ev.event_id = "github_api:events:999"  # type: ignore[misc]


def test_provenance_matrix_is_immutable_and_complete() -> None:
    assert set(PROVENANCE_MATRIX.keys()) == {
        "github_api",
        "activitywatch",
        "gh_archive",
        "slack_sim",
        "cicd_sim",
        "ide_sim",
    }
    with pytest.raises(TypeError):
        PROVENANCE_MATRIX["github_api"] = ("simulated_fixture", True)  # type: ignore[index]


@pytest.mark.parametrize("overflow_int", [10**400, -(10**400)])
def test_duration_seconds_handles_integer_overflow_cleanly(overflow_int: int) -> None:
    with pytest.raises(ValidationError):
        UnifiedEvent.model_validate(_base_event(duration_seconds=overflow_int))


def test_metadata_deep_immutability_and_input_isolation() -> None:
    original_input: dict[str, Any] = {
        "branch": "main",
        "tags": ["v1", "rc"],
        "nested": {"count": 1, "items": [{"k": "v"}]},
    }
    ev = UnifiedEvent.model_validate(_base_event(metadata=original_input))
    assert ev.metadata is not None

    # 1. Top-level metadata cannot be modified
    with pytest.raises(TypeError):
        ev.metadata["branch"] = "mutated"  # type: ignore[index]

    # 2. Nested dictionary values cannot be modified
    with pytest.raises(TypeError):
        ev.metadata["nested"]["count"] = 999  # type: ignore[index]
    with pytest.raises(TypeError):
        ev.metadata["nested"]["items"][0]["k"] = "mutated"  # type: ignore[index]

    # 3. Nested lists are frozen as tuples and cannot be modified
    assert isinstance(ev.metadata["tags"], tuple)
    with pytest.raises((TypeError, AttributeError)):
        ev.metadata["tags"][0] = "v2"  # type: ignore[index]

    # 4. Mutating original input dictionary/lists does not affect validated model
    original_input["branch"] = "changed_after"
    original_input["tags"].append("extra")
    original_input["nested"]["count"] = 42
    assert ev.metadata["branch"] == "main"
    assert ev.metadata["tags"] == ("v1", "rc")
    assert ev.metadata["nested"]["count"] == 1

    # 5. model_dump() returns normal JSON-compatible dicts and lists
    dumped = ev.model_dump()
    assert type(dumped["metadata"]) is dict
    assert type(dumped["metadata"]["tags"]) is list
    assert type(dumped["metadata"]["nested"]) is dict
    assert dumped["metadata"] == {
        "branch": "main",
        "tags": ["v1", "rc"],
        "nested": {"count": 1, "items": [{"k": "v"}]},
    }


def test_model_dump_json_with_frozen_nested_metadata_and_utc_timestamp() -> None:
    nested_meta = {
        "branch": "main",
        "tags": ["v1", "rc"],
        "nested": {"count": 2, "items": [{"k": "v"}]},
    }
    ev = UnifiedEvent.model_validate(
        _base_event(
            timestamp="2026-12-14T10:15:12.654321+05:30",
            metadata=nested_meta,
        )
    )
    raw_json = ev.model_dump_json()
    parsed = json.loads(raw_json)

    assert set(parsed.keys()) == {
        "event_id",
        "source",
        "provenance_type",
        "event_type",
        "timestamp",
        "developer_id",
        "application",
        "activity_category",
        "repository",
        "duration_seconds",
        "is_simulated",
        "metadata",
    }
    assert parsed["timestamp"] == "2026-12-14T04:45:12.654321Z"
    assert type(parsed["metadata"]) is dict
    assert type(parsed["metadata"]["tags"]) is list
    assert type(parsed["metadata"]["nested"]) is dict
    assert parsed["metadata"] == nested_meta
