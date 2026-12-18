"""End-to-end integration tests for the Day 4 -> Day 5 ingestion & normalization pipeline."""

from __future__ import annotations

import copy
import json
from datetime import datetime, timezone
from typing import Any

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from ingestion.activitywatch import ActivityWatchClient, ActivityWatchConnector
from ingestion.base import RawSourceRecord
from ingestion.fixtures import FixtureLoaderConnector
from ingestion.github import GitHubClient, GitHubConnector
from processing import (
    PROVENANCE_MATRIX,
    BatchNormalizationResult,
    UnifiedEvent,
    normalize_batch,
    pseudonymize_developer,
)

_HMAC_KEY_A = SecretStr("integration-test-hmac-secret-key-alpha-01")
_HMAC_KEY_B = SecretStr("integration-test-hmac-secret-key-beta-002")


def _extract_mocked_github_records() -> list[RawSourceRecord]:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {
                    "id": "44109823115",
                    "type": "PushEvent",
                    "actor": {"login": "octocat"},
                    "repo": {"name": "SiddarthThota/cognistream-developer-flow-analytics"},
                    "created_at": "2026-12-14T10:15:12.123456+05:30",
                    "payload": {"ref": "refs/heads/main", "size": 1},
                }
            ],
            headers={"X-RateLimit-Remaining": "59"},
        )

    client = GitHubClient(transport=httpx.MockTransport(handler))
    res = GitHubConnector(client=client).extract(
        repo="SiddarthThota/cognistream-developer-flow-analytics",
        resource_type="events",
    )
    return res.records


def _extract_mocked_activitywatch_records() -> list[RawSourceRecord]:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/0/info":
            return httpx.Response(200, json={"version": "v0.13.2"})
        if request.url.path == "/api/0/buckets":
            return httpx.Response(
                200,
                json={"aw-watcher-window_devbox": {"type": "currentwindow"}},
            )
        if request.url.path == "/api/0/buckets/aw-watcher-window_devbox/events":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 99281,
                        "timestamp": "2026-12-14T10:30:00.654321+05:30",
                        "duration": 1840.5,
                        "data": {
                            "app": "Code.exe",
                            "title": "sensitive_window_title",
                            "file": "C:\\private\\file.py",
                            "language": "python",
                            "project": "cognistream-developer-flow-analytics",
                        },
                    }
                ],
            )
        return httpx.Response(404)

    client = ActivityWatchClient(transport=httpx.MockTransport(handler))
    res = ActivityWatchConnector(client=client).extract(bucket_id="aw-watcher-window_devbox")
    return res.records


def _gh_archive_record() -> RawSourceRecord:
    return RawSourceRecord(
        source="gh_archive",
        provenance_type="real_historical",
        is_simulated=False,
        payload={
            "id": "39812044512",
            "type": "PullRequestEvent",
            "actor": {"login": "archive_dev"},
            "repo": {"name": "example-org/example-repo"},
            "created_at": "2026-12-13T15:22:10.000500Z",
            "payload": {"action": "opened", "pull_request": {"number": 128, "merged": False}},
        },
        source_metadata={"resource_type": "events"},
    )


def test_six_source_end_to_end_integration() -> None:
    gh_records = _extract_mocked_github_records()
    aw_records = _extract_mocked_activitywatch_records()
    archive_records = [_gh_archive_record()]
    ide_records = FixtureLoaderConnector("ide_sim").extract().records[:1]
    slack_records = FixtureLoaderConnector("slack_sim").extract().records[:1]
    cicd_records = FixtureLoaderConnector("cicd_sim").extract().records[:1]

    combined = gh_records + aw_records + archive_records + ide_records + slack_records + cicd_records
    result = normalize_batch(
        combined,
        hmac_secret=_HMAC_KEY_A,
        local_developer_identifier="local_dev_user",
    )

    assert isinstance(result, BatchNormalizationResult)
    assert result.total_count == 6
    assert result.success_count == 6
    assert result.failure_count == 0
    assert len(result.events) == 6

    expected_categories = {
        "github_api": "vcs",
        "activitywatch": "coding",
        "gh_archive": "vcs",
        "ide_sim": "coding",
        "slack_sim": "interruption_chat",
        "cicd_sim": "interruption_cicd",
    }

    for ev in result.events:
        assert isinstance(ev, UnifiedEvent)
        exp_prov, exp_sim = PROVENANCE_MATRIX[ev.source]
        assert ev.provenance_type == exp_prov
        assert ev.is_simulated is exp_sim
        assert ev.activity_category == expected_categories[ev.source]
        assert ev.timestamp.tzinfo == timezone.utc
        assert len(ev.developer_id) == 64
        assert ev.event_id.startswith(f"{ev.source}:")
        with pytest.raises(ValidationError):
            ev.source = "ide_sim"  # type: ignore[misc]


def test_mixed_batch_quarantine_ordering_and_privacy() -> None:
    valid_gh = _extract_mocked_github_records()[0]
    valid_slack = FixtureLoaderConnector("slack_sim").extract().records[0]

    bad_timestamp = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "developer_handle": "secret_handle_ts",
            "event_type": "slack_mention",
            "timestamp": "2026-12-14T10:00:00",  # naive
        },
    )
    missing_dev = RawSourceRecord(
        source="cicd_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "event_type": "build_failed",
            "timestamp": "2026-12-14T11:30:00Z",
        },
    )
    malformed_record: dict[str, Any] = {
        "source": "gh_archive",
        "payload": "not_a_dict",
    }
    provenance_mismatch: dict[str, Any] = {
        "source": "github_api",
        "provenance_type": "simulated_fixture",
        "is_simulated": True,
        "payload": {"id": "1"},
    }

    batch: list[Any] = [
        bad_timestamp,
        valid_gh,
        missing_dev,
        malformed_record,
        valid_slack,
        provenance_mismatch,
    ]
    result = normalize_batch(batch, hmac_secret=_HMAC_KEY_A)

    assert result.total_count == 6
    assert result.success_count == 2
    assert result.failure_count == 4
    assert result.total_count == result.success_count + result.failure_count
    assert [ev.source for ev in result.events] == ["github_api", "slack_sim"]
    assert [q.record_index for q in result.quarantined] == [0, 2, 3, 5]
    assert [q.error_category for q in result.quarantined] == [
        "timestamp_error",
        "source_mapping_error",
        "malformed_record_error",
        "provenance_error",
    ]

    quarantined_json = result.model_dump_json()
    assert "secret_handle_ts" not in quarantined_json
    assert _HMAC_KEY_A.get_secret_value() not in quarantined_json
    assert "not_a_dict" not in quarantined_json


def test_identity_determinism_key_rotation_and_native_vs_fallback_ids() -> None:
    fallback_rec = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "timestamp": "2026-12-14T10:36:15.000123Z",
            "developer_handle": "alice_raw_handle",
            "event_type": "slack_mention",
        },
    )
    native_rec = _extract_mocked_github_records()[0]

    res_a1 = normalize_batch([fallback_rec, native_rec], hmac_secret=_HMAC_KEY_A)
    res_a2 = normalize_batch([fallback_rec, native_rec], hmac_secret=_HMAC_KEY_A)
    res_b = normalize_batch([fallback_rec, native_rec], hmac_secret=_HMAC_KEY_B)

    assert res_a1.events[0].developer_id == res_a2.events[0].developer_id
    assert res_a1.events[0].developer_id == pseudonymize_developer("alice_raw_handle", _HMAC_KEY_A)
    assert "alice_raw_handle" not in res_a1.events[0].developer_id
    assert res_a1.events[0].event_id == res_a2.events[0].event_id
    assert res_a1.events[0].event_id.startswith("slack_sim:sha256_")

    # Key rotation changes pseudonym and fallback event_id, but not native event_id
    assert res_b.events[0].developer_id != res_a1.events[0].developer_id
    assert res_b.events[0].event_id != res_a1.events[0].event_id
    assert res_b.events[1].event_id == res_a1.events[1].event_id == "github_api:events:44109823115"


def test_timestamp_microseconds_and_missing_timestamp_quarantine() -> None:
    aw_rec = _extract_mocked_activitywatch_records()[0]
    missing_ts = RawSourceRecord(
        source="ide_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={"developer_handle": "dev_001", "event_type": "ide_active"},
    )
    res = normalize_batch(
        [aw_rec, missing_ts],
        hmac_secret=_HMAC_KEY_A,
        local_developer_identifier="local_dev",
    )
    assert res.success_count == 1
    assert res.failure_count == 1
    assert res.events[0].timestamp == datetime(2026, 12, 14, 5, 0, 0, 654321, tzinfo=timezone.utc)
    assert res.quarantined[0].error_category == "timestamp_error"


def test_batch_integrity_empty_duplicates_immutability_and_serialization() -> None:
    empty = normalize_batch([], hmac_secret=_HMAC_KEY_A)
    assert empty.total_count == 0
    assert empty.events == ()
    assert empty.quarantined == ()

    slack_rec = FixtureLoaderConnector("slack_sim").extract().records[0]
    snapshot = copy.deepcopy(slack_rec.payload)
    dup_res = normalize_batch([slack_rec, slack_rec], hmac_secret=_HMAC_KEY_A)

    assert dup_res.total_count == 2
    assert dup_res.success_count == 2
    assert dup_res.events[0].event_id == dup_res.events[1].event_id
    assert slack_rec.payload == snapshot

    with pytest.raises(AttributeError):
        dup_res.events.clear()  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        dup_res.quarantined.clear()  # type: ignore[attr-defined]

    parsed = json.loads(dup_res.model_dump_json())
    assert type(parsed["events"]) is list
    assert type(parsed["quarantined"]) is list
    assert len(parsed["events"]) == 2
