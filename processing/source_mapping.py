"""Source-to-unified-field mapping foundation for Day 5 normalization."""

from __future__ import annotations

import math
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from ingestion.base import RawSourceRecord
from processing.exceptions import SourceMappingError
from processing.timestamps import normalize_timestamp

ActivityCategory = Literal[
    "coding",
    "vcs",
    "interruption_chat",
    "interruption_cicd",
    "idle",
    "other",
]

# Explicit ActivityWatch application aliases (no broad substring guessing).
ACTIVITYWATCH_APP_ALIASES: dict[str, str] = {
    "Code.exe": "vscode",
    "code": "vscode",
}

IDE_APPLICATIONS: frozenset[str] = frozenset({"vscode"})

_GITHUB_EVENT_MAP: dict[str, tuple[str, ActivityCategory]] = {
    "PushEvent": ("commit_push", "vcs"),
    "CreateEvent": ("repo_create", "vcs"),
}


class MappedSourceFields(BaseModel):
    """Intermediate mapped fields produced before Task 3 identity & Task 4 schema assembly."""

    source: str
    provenance_type: str
    is_simulated: bool
    native_id: str | None = None
    bucket_id: str | None = None
    raw_developer_identifier: str
    event_type: str
    activity_category: ActivityCategory
    timestamp: datetime
    application: str | None = None
    repository: str | None = None
    duration_seconds: float | None = None
    metadata: dict[str, Any] | None = None


def _require_non_empty_str(value: object, field_label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SourceMappingError(f"Missing or empty required {field_label}.")
    return value.strip()


def _parse_optional_duration(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SourceMappingError(f"Invalid duration_seconds type: {type(value).__name__}.")
    try:
        numeric = float(value)
    except OverflowError as exc:
        raise SourceMappingError("duration_seconds is out of finite float range.") from exc
    if not math.isfinite(numeric) or numeric < 0.0:
        raise SourceMappingError("duration_seconds must be finite and >= 0.0.")
    return numeric


def _compact_metadata(raw: dict[str, Any]) -> dict[str, Any] | None:
    cleaned = {k: v for k, v in raw.items() if v is not None}
    return cleaned or None


def normalize_activitywatch_app(raw_app: object) -> str | None:
    """Normalize an ActivityWatch application name using explicit aliases only."""
    if raw_app is None:
        return None
    if not isinstance(raw_app, str) or not raw_app.strip():
        return None
    stripped = raw_app.strip()
    if stripped in ACTIVITYWATCH_APP_ALIASES:
        return ACTIVITYWATCH_APP_ALIASES[stripped]
    return stripped.lower()


def _map_github_record(record: RawSourceRecord) -> MappedSourceFields:
    payload = record.payload
    resource_type = str(record.source_metadata.get("resource_type") or "events")

    if resource_type in ("events", "user_events"):
        gh_type = payload.get("type")
        if not isinstance(gh_type, str) or not gh_type.strip():
            raise SourceMappingError("GitHub event payload missing 'type'.")

        actor = payload.get("actor")
        login = actor.get("login") if isinstance(actor, dict) else None
        raw_dev = _require_non_empty_str(login, "GitHub actor.login")

        ts = normalize_timestamp(payload.get("created_at"))
        native_id = str(payload["id"]) if payload.get("id") is not None else None
        repo_obj = payload.get("repo")
        repository = (
            repo_obj.get("name")
            if isinstance(repo_obj, dict) and isinstance(repo_obj.get("name"), str)
            else record.source_metadata.get("repository")
        )

        gh_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
        meta: dict[str, Any] = {"resource_type": resource_type}

        if gh_type == "PullRequestEvent":
            action = str(gh_payload.get("action") or "opened").lower()
            pr = gh_payload.get("pull_request") if isinstance(gh_payload.get("pull_request"), dict) else {}
            if action == "closed" and pr.get("merged") is True:
                event_type = "pull_request_merged"
            else:
                event_type = "pull_request_opened"
            category: ActivityCategory = "vcs"
            meta["pr_action"] = action
            meta["pr_number"] = pr.get("number")
        elif gh_type in _GITHUB_EVENT_MAP:
            event_type, category = _GITHUB_EVENT_MAP[gh_type]
            if gh_type == "PushEvent":
                ref = gh_payload.get("ref")
                if isinstance(ref, str) and ref.startswith("refs/heads/"):
                    meta["branch"] = ref.removeprefix("refs/heads/")
                if gh_payload.get("size") is not None:
                    meta["commit_count"] = gh_payload.get("size")
        else:
            event_type = "other"
            category = "other"
            meta["original_event_type"] = gh_type

        return MappedSourceFields(
            source=record.source,
            provenance_type=record.provenance_type,
            is_simulated=record.is_simulated,
            native_id=native_id,
            raw_developer_identifier=raw_dev,
            event_type=event_type,
            activity_category=category,
            timestamp=ts,
            application="github",
            repository=repository,
            duration_seconds=None,
            metadata=_compact_metadata(meta),
        )

    if resource_type == "commits":
        commit_obj = payload.get("commit") if isinstance(payload.get("commit"), dict) else {}
        author_obj = payload.get("author") if isinstance(payload.get("author"), dict) else {}
        commit_author = commit_obj.get("author") if isinstance(commit_obj.get("author"), dict) else {}
        commit_committer = (
            commit_obj.get("committer") if isinstance(commit_obj.get("committer"), dict) else {}
        )

        raw_login = author_obj.get("login")
        raw_dev = _require_non_empty_str(raw_login, "GitHub commit author.login")
        raw_ts = commit_author.get("date") or commit_committer.get("date")
        ts = normalize_timestamp(raw_ts)
        native_id = str(payload["sha"]) if payload.get("sha") is not None else None

        return MappedSourceFields(
            source=record.source,
            provenance_type=record.provenance_type,
            is_simulated=record.is_simulated,
            native_id=native_id,
            raw_developer_identifier=raw_dev,
            event_type="commit_push",
            activity_category="vcs",
            timestamp=ts,
            application="github",
            repository=record.source_metadata.get("repository"),
            duration_seconds=None,
            metadata=_compact_metadata({"resource_type": "commits", "sha": native_id}),
        )

    if resource_type == "pulls":
        user_obj = payload.get("user") if isinstance(payload.get("user"), dict) else {}
        raw_dev = _require_non_empty_str(user_obj.get("login"), "GitHub pull user.login")
        ts = normalize_timestamp(payload.get("created_at"))
        native_id = (
            str(payload["id"])
            if payload.get("id") is not None
            else (str(payload["number"]) if payload.get("number") is not None else None)
        )
        base = payload.get("base") if isinstance(payload.get("base"), dict) else {}
        base_repo = base.get("repo") if isinstance(base.get("repo"), dict) else {}
        repository = base_repo.get("full_name") or record.source_metadata.get("repository")
        event_type = "pull_request_merged" if payload.get("merged_at") else "pull_request_opened"

        return MappedSourceFields(
            source=record.source,
            provenance_type=record.provenance_type,
            is_simulated=record.is_simulated,
            native_id=native_id,
            raw_developer_identifier=raw_dev,
            event_type=event_type,
            activity_category="vcs",
            timestamp=ts,
            application="github",
            repository=repository,
            duration_seconds=None,
            metadata=_compact_metadata(
                {
                    "resource_type": "pulls",
                    "pr_number": payload.get("number"),
                    "state": payload.get("state"),
                }
            ),
        )

    raise SourceMappingError(f"Unsupported GitHub resource_type: {resource_type!r}")


def _map_activitywatch_record(
    record: RawSourceRecord,
    *,
    local_developer_identifier: str | None,
) -> MappedSourceFields:
    raw_dev = _require_non_empty_str(
        local_developer_identifier, "configured ActivityWatch developer identifier"
    )
    payload = record.payload
    ts = normalize_timestamp(payload.get("timestamp"))
    duration = _parse_optional_duration(payload.get("duration"))
    native_id = str(payload["id"]) if payload.get("id") is not None else None
    bucket_id = record.source_metadata.get("bucket_id")

    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    raw_app = data.get("app")
    app = normalize_activitywatch_app(raw_app)
    status = data.get("status")

    if status == "afk":
        event_type = "afk_period"
        category: ActivityCategory = "idle"
    elif app in IDE_APPLICATIONS:
        event_type = "ide_active"
        category = "coding"
    else:
        event_type = "window_focus"
        category = "other"

    meta = _compact_metadata(
        {
            "bucket_id": bucket_id,
            "bucket_type": record.source_metadata.get("bucket_type"),
            "language": data.get("language"),
            "status": status,
            "project": data.get("project"),
            "raw_app": raw_app if isinstance(raw_app, str) and raw_app != app else None,
        }
    )

    return MappedSourceFields(
        source=record.source,
        provenance_type=record.provenance_type,
        is_simulated=record.is_simulated,
        native_id=native_id,
        bucket_id=str(bucket_id) if bucket_id is not None else None,
        raw_developer_identifier=raw_dev,
        event_type=event_type,
        activity_category=category,
        timestamp=ts,
        application=app,
        repository=None,  # Never promote ActivityWatch project name to verified repository
        duration_seconds=duration,
        metadata=meta,
    )


def _map_simulated_record(record: RawSourceRecord) -> MappedSourceFields:
    payload = record.payload
    raw_dev = _require_non_empty_str(
        payload.get("developer_handle"), f"{record.source} developer_handle"
    )
    ts = normalize_timestamp(payload.get("timestamp"))
    native_id = str(payload["fixture_id"]) if payload.get("fixture_id") is not None else None
    raw_event_type = _require_non_empty_str(
        payload.get("event_type"), f"{record.source} event_type"
    )
    duration = _parse_optional_duration(payload.get("duration_seconds"))

    raw_app = payload.get("application")
    application = raw_app.strip().lower() if isinstance(raw_app, str) and raw_app.strip() else None
    raw_repo = payload.get("repository")
    repository = raw_repo.strip() if isinstance(raw_repo, str) and raw_repo.strip() else None

    if record.source == "ide_sim":
        if raw_event_type in ("afk_period", "afk_start"):
            category: ActivityCategory = "idle"
        elif raw_event_type in ("ide_active", "file_edit", "window_focus"):
            category = "coding"
        else:
            category = "other"
    elif record.source == "slack_sim":
        category = "interruption_chat"
    elif record.source == "cicd_sim":
        category = "interruption_cicd"
    else:
        raise SourceMappingError(f"Unsupported simulated source: {record.source!r}")

    excluded = {
        "fixture_id",
        "simulated",
        "timestamp",
        "duration_seconds",
        "developer_handle",
        "application",
        "event_type",
        "repository",
    }
    extra_meta = {k: v for k, v in payload.items() if k not in excluded}

    return MappedSourceFields(
        source=record.source,
        provenance_type=record.provenance_type,
        is_simulated=True,
        native_id=native_id,
        raw_developer_identifier=raw_dev,
        event_type=raw_event_type,
        activity_category=category,
        timestamp=ts,
        application=application,
        repository=repository,
        duration_seconds=duration,
        metadata=_compact_metadata(extra_meta),
    )


def map_source_record(
    record: RawSourceRecord,
    *,
    local_developer_identifier: str | None = None,
) -> MappedSourceFields:
    """Map a Day 4 RawSourceRecord to intermediate unified fields."""
    if record.source in ("github_api", "gh_archive"):
        return _map_github_record(record)
    if record.source == "activitywatch":
        return _map_activitywatch_record(
            record, local_developer_identifier=local_developer_identifier
        )
    if record.source in ("ide_sim", "slack_sim", "cicd_sim"):
        return _map_simulated_record(record)
    raise SourceMappingError(f"Unsupported source: {record.source!r}")
