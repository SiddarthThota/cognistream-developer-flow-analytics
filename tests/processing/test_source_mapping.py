"""Unit tests for Day 5 source mapping foundation."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from ingestion.base import RawSourceRecord
from ingestion.fixtures import FixtureLoaderConnector
from processing.exceptions import SourceMappingError, TimestampValidationError
from processing.source_mapping import map_source_record, normalize_activitywatch_app


def test_map_github_events_and_user_events() -> None:
    push_rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": "44109823115",
            "type": "PushEvent",
            "actor": {"login": "octocat"},
            "repo": {"name": "octocat/hello-world"},
            "created_at": "2026-12-14T04:45:12Z",
            "payload": {"ref": "refs/heads/main", "size": 2},
        },
        source_metadata={"resource_type": "events"},
    )
    mapped = map_source_record(push_rec)
    assert mapped.native_id == "44109823115"
    assert mapped.raw_developer_identifier == "octocat"
    assert mapped.event_type == "commit_push"
    assert mapped.activity_category == "vcs"
    assert mapped.application == "github"
    assert mapped.repository == "octocat/hello-world"
    assert mapped.duration_seconds is None
    assert mapped.metadata == {"resource_type": "events", "branch": "main", "commit_count": 2}

    user_pr_rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": "44109823999",
            "type": "PullRequestEvent",
            "actor": {"login": "octocat"},
            "repo": {"name": "octocat/hello-world"},
            "created_at": "2026-12-14T10:00:00+05:30",
            "payload": {"action": "closed", "pull_request": {"number": 7, "merged": True}},
        },
        source_metadata={"resource_type": "user_events"},
    )
    mapped_pr = map_source_record(user_pr_rec)
    assert mapped_pr.event_type == "pull_request_merged"
    assert mapped_pr.activity_category == "vcs"
    assert mapped_pr.timestamp == datetime(2026, 12, 14, 4, 30, 0, tzinfo=timezone.utc)
    assert mapped_pr.metadata == {
        "resource_type": "user_events",
        "pr_action": "closed",
        "pr_number": 7,
    }


def test_map_github_commits_and_pulls_and_unknown_event_type() -> None:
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
    mapped_commit = map_source_record(commit_rec)
    assert mapped_commit.native_id == "abc123def456"
    assert mapped_commit.event_type == "commit_push"
    assert mapped_commit.repository == "o/r"

    pull_rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": 9001,
            "number": 12,
            "state": "open",
            "user": {"login": "octocat"},
            "created_at": "2026-12-14T06:00:00Z",
            "merged_at": None,
            "base": {"repo": {"full_name": "o/r"}},
        },
        source_metadata={"resource_type": "pulls"},
    )
    mapped_pull = map_source_record(pull_rec)
    assert mapped_pull.native_id == "9001"
    assert mapped_pull.event_type == "pull_request_opened"
    assert mapped_pull.metadata == {"resource_type": "pulls", "pr_number": 12, "state": "open"}

    unknown_rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": "555",
            "type": "WatchEvent",
            "actor": {"login": "octocat"},
            "repo": {"name": "o/r"},
            "created_at": "2026-12-14T07:00:00Z",
        },
        source_metadata={"resource_type": "events"},
    )
    mapped_unknown = map_source_record(unknown_rec)
    assert mapped_unknown.event_type == "other"
    assert mapped_unknown.activity_category == "other"
    assert mapped_unknown.metadata == {"resource_type": "events", "original_event_type": "WatchEvent"}


@pytest.mark.parametrize(
    "commit_payload",
    [
        {
            "sha": "no_login_sha",
            "author": None,
            "commit": {
                "author": {"name": "Display Name Only", "date": "2026-12-14T05:00:00Z"}
            },
        },
        {
            "sha": "empty_login_sha",
            "author": {"login": "   "},
            "commit": {
                "author": {"name": "Display Name Only", "date": "2026-12-14T05:00:00Z"}
            },
        },
    ],
)
def test_map_github_commit_rejects_missing_or_empty_author_login(
    commit_payload: dict[str, object],
) -> None:
    rec = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload=commit_payload,
        source_metadata={"resource_type": "commits", "repository": "o/r"},
    )
    with pytest.raises(SourceMappingError, match="author.login"):
        map_source_record(rec)


def test_map_activitywatch_aliases_and_project_not_promoted_to_repository() -> None:
    assert normalize_activitywatch_app("Code.exe") == "vscode"
    assert normalize_activitywatch_app("code") == "vscode"
    assert normalize_activitywatch_app("Firefox.exe") == "firefox.exe"
    assert normalize_activitywatch_app(None) is None

    aw_rec = RawSourceRecord(
        source="activitywatch",
        provenance_type="real_local",
        is_simulated=False,
        payload={
            "id": 99281,
            "timestamp": "2026-12-14T10:30:00.123456+05:30",
            "duration": 1840.5,
            "data": {
                "app": "Code.exe",
                "language": "python",
                "project": "cognistream-developer-flow-analytics",
            },
        },
        source_metadata={"bucket_id": "aw-watcher-window_devbox", "bucket_type": "currentwindow"},
    )
    mapped = map_source_record(aw_rec, local_developer_identifier="local_dev_user")
    assert mapped.native_id == "99281"
    assert mapped.bucket_id == "aw-watcher-window_devbox"
    assert mapped.raw_developer_identifier == "local_dev_user"
    assert mapped.application == "vscode"
    assert mapped.event_type == "ide_active"
    assert mapped.activity_category == "coding"
    assert mapped.repository is None
    assert mapped.duration_seconds == 1840.5
    assert mapped.timestamp == datetime(2026, 12, 14, 5, 0, 0, 123456, tzinfo=timezone.utc)
    assert mapped.metadata == {
        "bucket_id": "aw-watcher-window_devbox",
        "bucket_type": "currentwindow",
        "language": "python",
        "project": "cognistream-developer-flow-analytics",
        "raw_app": "Code.exe",
    }


def test_map_activitywatch_missing_developer_identifier_rejected() -> None:
    aw_rec = RawSourceRecord(
        source="activitywatch",
        provenance_type="real_local",
        is_simulated=False,
        payload={"id": 1, "timestamp": "2026-12-14T05:00:00Z", "duration": 10.0, "data": {}},
    )
    with pytest.raises(SourceMappingError, match="developer identifier"):
        map_source_record(aw_rec, local_developer_identifier=None)


@pytest.mark.parametrize("source_name", ["ide_sim", "slack_sim", "cicd_sim"])
def test_map_simulated_fixtures_preserves_metadata_and_nulls(source_name: str) -> None:
    extraction = FixtureLoaderConnector(source_name).extract()  # type: ignore[arg-type]
    mapped_records = [map_source_record(rec) for rec in extraction.records]
    assert len(mapped_records) >= 1
    for mapped in mapped_records:
        assert mapped.source == source_name
        assert mapped.is_simulated is True
        assert mapped.timestamp.tzinfo == timezone.utc
        assert mapped.metadata is not None


def test_map_rejects_missing_timestamp_and_unsupported_source() -> None:
    bad_ts = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={"developer_handle": "dev_001", "event_type": "slack_mention"},
    )
    with pytest.raises(TimestampValidationError):
        map_source_record(bad_ts)

    bad_source = RawSourceRecord.model_construct(
        source="unknown_source",
        provenance_type="real_api",
        is_simulated=False,
        payload={},
        source_metadata={},
    )
    with pytest.raises(SourceMappingError, match="Unsupported source"):
        map_source_record(bad_source)


@pytest.mark.parametrize("overflow_duration", [10**400, -(10**400)])
def test_map_rejects_duration_integer_overflow_safely(overflow_duration: int) -> None:
    rec = RawSourceRecord(
        source="ide_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "developer_handle": "dev_001",
            "event_type": "ide_active",
            "timestamp": "2026-12-14T09:00:00Z",
            "duration_seconds": overflow_duration,
        },
    )
    with pytest.raises(SourceMappingError, match="finite float range") as exc_info:
        map_source_record(rec)
    assert str(overflow_duration) not in str(exc_info.value)
