"""Initial CogniStream ingestion and normalization DAG for Apache Airflow 3.4.1.

Orchestrates the existing Day 4 source connectors (`ingestion/`) and Day 5
normalization engine (`processing/`) with:
- Manual execution only (`schedule=None`, `catchup=False`, `max_active_runs=1`).
- Explicit source selection and strict real vs. simulated provenance separation.
- No silent fallback from unavailable real sources to simulated fixtures.
- No event payloads in XCom: intermediate batches are staged atomically as JSONL
  files under a per-run local staging directory (NOT permanent ClickHouse storage).
- No secrets, tokens, HMAC keys, or raw developer identifiers in logs or XCom.
- Zero network calls or filesystem reads at DAG import/parse time.

NOTE: Intermediate JSONL staging is temporary run-scoped storage only.
Permanent analytical persistence in ClickHouse is a later project milestone.
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from database.client import ClickHouseClient, ClickHouseClientError
from database.config import ClickHouseSettings
from database.writer import RAW_EVENTS_TABLE, insert_events
from ingestion.activitywatch.connector import ActivityWatchConnector
from ingestion.base import PROVENANCE_MAP, ExtractionResult, RawSourceRecord
from ingestion.config import IngestionSettings
from ingestion.exceptions import (
    FixtureValidationError,
    IngestionError,
    RateLimitExceededError,
    SourceAPIError,
    SourceConfigurationError,
    SourceUnavailableError,
)
from ingestion.fixtures.loader import ALLOWED_SIMULATED_SOURCES, FixtureLoaderConnector
from ingestion.github.connector import GitHubConnector, GitHubResourceType
from processing.exceptions import NormalizationError
from processing.models import PROVENANCE_MATRIX, UnifiedEvent
from processing.normalizer import QuarantineRecord, normalize_batch

logger = logging.getLogger(__name__)

DAG_ID = "cognistream_initial_ingestion"

SUPPORTED_CONNECTOR_SOURCES: frozenset[str] = frozenset(
    {"github_api", "activitywatch", "ide_sim", "slack_sim", "cicd_sim"}
)
DEFAULT_SIMULATED_SOURCES: tuple[str, ...] = ("ide_sim", "slack_sim", "cicd_sim")
ALLOWED_ACTIVITY_CATEGORIES: frozenset[str] = frozenset(
    {"coding", "vcs", "interruption_chat", "interruption_cicd", "idle", "other"}
)
EXPECTED_UNIFIED_FIELDS: frozenset[str] = frozenset(
    {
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
)
_SAFE_RUN_ID_RE = re.compile(r"[^A-Za-z0-9_.-]+")
_RAW_FILE_NAME = "raw_records.jsonl"
_NORMALIZED_FILE_NAME = "normalized_events.jsonl"
_QUARANTINE_FILE_NAME = "quarantined_records.jsonl"
_CONTAINER_FIXTURES_DIR = Path("/opt/airflow/cognistream/data/fixtures")


class DagConfigurationError(ValueError):
    """Non-retryable DAG configuration error (contains no secrets)."""


class DagValidationError(ValueError):
    """Non-retryable post-normalization validation error."""


NON_RETRYABLE_EXTRACTION_EXCEPTIONS: tuple[type[Exception], ...] = (
    DagConfigurationError,
    DagValidationError,
    SourceConfigurationError,
    FixtureValidationError,
)
RETRYABLE_EXTRACTION_EXCEPTIONS: tuple[type[Exception], ...] = (
    RateLimitExceededError,
    SourceUnavailableError,
    SourceAPIError,
)


def is_retryable_extraction_error(exc: Exception) -> bool:
    """Classify extraction exceptions into retryable vs. permanent failures.

    Uses only the existing `ingestion.exceptions` hierarchy without modifying it:
    - Configuration, fixture, and validation errors are never retried.
    - Rate limits and temporary source unavailability are retryable.
    - `SourceAPIError` is retryable only for unknown status, 429, or 5xx.
    - Unclassified `IngestionError` subclasses fail closed (non-retryable).
    """
    if isinstance(exc, NON_RETRYABLE_EXTRACTION_EXCEPTIONS):
        return False
    if isinstance(exc, (RateLimitExceededError, SourceUnavailableError)):
        return True
    if isinstance(exc, SourceAPIError):
        return exc.status_code is None or exc.status_code == 429 or exc.status_code >= 500
    return False


def _ensure_private_dir(path: Path) -> None:
    """Create a directory and enforce owner-only permissions (0700) on POSIX systems.

    On Windows, POSIX mode enforcement is skipped so local development and tests
    continue to run cleanly while relying on OS user-profile/ACL permissions.
    """
    if path.is_symlink():
        raise DagValidationError("Staging directory must not be a symlink.")
    path.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        os.chmod(path, 0o700)


def _validate_staging_dir(
    candidate_dir: Path | str,
    *,
    run_id: str,
    staging_root: Path | str | None = None,
) -> Path:
    """Ensure a staging directory matches the exact sanitized run-specific path."""
    safe_run_id = _sanitize_run_id(run_id)
    expected_root = resolve_staging_root(staging_root)
    if expected_root.is_symlink():
        raise DagValidationError("Staging root directory must not be a symlink.")
    expected_dir = expected_root / safe_run_id
    if expected_dir.is_symlink():
        raise DagValidationError("Run staging directory must not be a symlink.")

    raw_path = Path(candidate_dir)
    if ".." in raw_path.parts or raw_path.is_symlink():
        raise DagValidationError("Invalid run staging directory reference.")
    if raw_path.resolve() != expected_dir.resolve():
        raise DagValidationError("Staging directory does not match the expected run directory.")
    return expected_dir.resolve()


def _validate_staging_file(
    candidate_path: Path | str,
    *,
    run_id: str,
    expected_filename: str,
    staging_root: Path | str | None = None,
) -> Path:
    """Validate that a staging file path stays inside its run directory with the exact filename."""
    if not isinstance(candidate_path, (str, Path)) or not str(candidate_path).strip():
        raise DagValidationError("Staging file reference must be a non-empty path.")

    raw_path = Path(candidate_path)
    if ".." in raw_path.parts:
        raise DagValidationError("Staging file reference must not contain path traversal segments.")
    if raw_path.name != expected_filename:
        raise DagValidationError(
            f"Unexpected staging filename; expected '{expected_filename}'."
        )
    if raw_path.is_symlink():
        raise DagValidationError("Staging file must not be a symlink.")

    safe_run_id = _sanitize_run_id(run_id)
    expected_root = resolve_staging_root(staging_root)
    if expected_root.is_symlink():
        raise DagValidationError("Staging root directory must not be a symlink.")
    expected_dir = expected_root / safe_run_id
    if expected_dir.is_symlink():
        raise DagValidationError("Run staging directory must not be a symlink.")

    resolved_expected_dir = expected_dir.resolve()
    resolved_candidate = raw_path.resolve()
    if resolved_candidate.parent != resolved_expected_dir or resolved_candidate.name != expected_filename:
        raise DagValidationError(
            "Staging file reference escapes the expected run directory."
        )
    return resolved_candidate


def _sanitize_run_id(run_id: str) -> str:
    """Convert an Airflow run_id into a safe single directory component."""
    cleaned = _SAFE_RUN_ID_RE.sub("_", run_id.strip())
    if not cleaned or cleaned in {".", ".."}:
        raise DagConfigurationError("run_id must contain at least one safe identifier character.")
    return cleaned[:128]


def resolve_staging_root(staging_root: Path | str | None = None) -> Path:
    """Resolve the writable local run-staging directory without modifying repo files."""
    if staging_root is not None:
        return Path(staging_root)
    env_override = os.environ.get("COGNISTREAM_STAGING_DIR")
    if env_override and env_override.strip():
        return Path(env_override.strip())
    airflow_home = os.environ.get("AIRFLOW_HOME")
    if airflow_home and airflow_home.strip():
        return Path(airflow_home.strip()) / "logs" / "cognistream_staging"
    return Path(tempfile.gettempdir()) / "cognistream_staging"


def resolve_run_dir(run_id: str, staging_root: Path | str | None = None) -> Path:
    """Return the deterministic staging directory for one execution run."""
    return resolve_staging_root(staging_root) / _sanitize_run_id(run_id)


def _atomic_write_jsonl(target_path: Path, items: list[dict[str, Any]]) -> None:
    """Atomically write JSONL records with owner-only permissions (0600 on POSIX).

    Ensures the parent directory is created with mode 0700 on POSIX systems and
    that reruns overwrite cleanly without leaving partial files behind.
    On Windows, POSIX chmod calls are skipped safely.
    """
    if target_path.is_symlink():
        raise DagValidationError("Staging file target must not be a symlink.")
    _ensure_private_dir(target_path.parent)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(target_path.parent),
        prefix=f".{target_path.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        if os.name == "posix":
            os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            for item in items:
                handle.write(json.dumps(item, ensure_ascii=False, sort_keys=True))
                handle.write("\n")
        os.replace(tmp_path, target_path)
        if os.name == "posix":
            os.chmod(target_path, 0o600)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    """Read JSONL objects from a staging file."""
    if not path.exists():
        raise DagValidationError(f"Expected staging file does not exist: {path.name}")
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line_num, line in enumerate(handle, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise DagValidationError(
                    f"Malformed JSONL in staging file '{path.name}' at line {line_num}."
                ) from exc
            if not isinstance(parsed, dict):
                raise DagValidationError(
                    f"Staging file '{path.name}' line {line_num} must be a JSON object."
                )
            records.append(parsed)
    return records


def _resolve_fixtures_dir(settings: IngestionSettings) -> Path:
    """Use mounted container fixtures path if the default relative path is absent."""
    if settings.fixtures_dir.exists():
        return settings.fixtures_dir
    if _CONTAINER_FIXTURES_DIR.exists():
        return _CONTAINER_FIXTURES_DIR
    return settings.fixtures_dir


def _build_settings(fixtures_dir: Path | str | None = None) -> IngestionSettings:
    """Load IngestionSettings from the runtime environment without logging secrets."""
    settings = IngestionSettings()
    resolved_fixtures = Path(fixtures_dir) if fixtures_dir is not None else _resolve_fixtures_dir(settings)
    if resolved_fixtures != settings.fixtures_dir:
        settings = settings.model_copy(update={"fixtures_dir": resolved_fixtures})
    return settings


def validate_execution_config(
    *,
    run_id: str,
    sources: list[str] | tuple[str, ...] | None = None,
    github_repo: str | None = None,
    github_username: str | None = None,
    github_resource_type: GitHubResourceType = "events",
    fail_on_unavailable_real: bool = True,
    settings: IngestionSettings | None = None,
    staging_root: Path | str | None = None,
) -> dict[str, Any]:
    """Validate DAG execution parameters and required runtime configuration.

    Returns only safe metadata suitable for Airflow XCom.
    """
    safe_run_id = _sanitize_run_id(run_id)
    active_settings = settings if settings is not None else _build_settings()

    if active_settings.pseudonym_hmac_key is None:
        raise DagConfigurationError(
            "PSEUDONYM_HMAC_KEY must be configured with a high-entropy secret (>= 32 chars) "
            "before running normalization."
        )

    raw_sources = list(sources) if sources is not None else list(DEFAULT_SIMULATED_SOURCES)
    if not raw_sources:
        raise DagConfigurationError("At least one source must be explicitly configured.")

    deduped_sources: list[str] = []
    for src in raw_sources:
        if not isinstance(src, str) or not src.strip():
            raise DagConfigurationError("Source names must be non-empty strings.")
        normalized = src.strip()
        if normalized == "gh_archive":
            raise DagConfigurationError(
                "Source 'gh_archive' has no implemented ingestion connector in ingestion/ yet."
            )
        if normalized not in SUPPORTED_CONNECTOR_SOURCES:
            raise DagConfigurationError(
                f"Unsupported source '{normalized}'. Allowed sources: "
                f"{sorted(SUPPORTED_CONNECTOR_SOURCES)}."
            )
        if normalized not in deduped_sources:
            deduped_sources.append(normalized)

    if "github_api" in deduped_sources:
        if github_resource_type == "user_events":
            if not github_username or not github_username.strip():
                raise DagConfigurationError(
                    "github_username is required when github_resource_type='user_events'."
                )
        elif not github_repo or "/" not in github_repo or github_repo.count("/") != 1:
            raise DagConfigurationError(
                "github_repo in 'owner/repo' format is required for github_api."
            )

    if "activitywatch" in deduped_sources:
        local_dev_id = os.environ.get("ACTIVITYWATCH_DEVELOPER_ID", "").strip()
        if not local_dev_id:
            logger.warning(
                "ACTIVITYWATCH_DEVELOPER_ID is not set; live ActivityWatch events require "
                "explicit developer identity for normalization."
            )

    resolved_staging_root = resolve_staging_root(staging_root)
    real_sources = [s for s in deduped_sources if not PROVENANCE_MAP[s][1]]  # type: ignore[index]
    simulated_sources = [s for s in deduped_sources if PROVENANCE_MAP[s][1]]  # type: ignore[index]

    config_summary: dict[str, Any] = {
        "run_id": safe_run_id,
        "status": "validated",
        "sources": deduped_sources,
        "real_sources": real_sources,
        "simulated_sources": simulated_sources,
        "github_repo": github_repo.strip() if isinstance(github_repo, str) and github_repo.strip() else None,
        "github_resource_type": github_resource_type,
        "github_token_configured": active_settings.github_token is not None,
        "hmac_key_configured": True,
        "fail_on_unavailable_real": bool(fail_on_unavailable_real),
        "fixtures_dir": str(active_settings.fixtures_dir),
        "staging_dir": str(resolved_staging_root / safe_run_id),
    }
    logger.info(
        "Validated DAG config for run_id=%s sources=%s real=%d simulated=%d github_token_configured=%s",
        safe_run_id,
        deduped_sources,
        len(real_sources),
        len(simulated_sources),
        config_summary["github_token_configured"],
    )
    return config_summary


def extract_configured_sources(
    config_summary: dict[str, Any],
    *,
    github_username: str | None = None,
    settings: IngestionSettings | None = None,
    staging_root: Path | str | None = None,
    github_connector: GitHubConnector | None = None,
    activitywatch_connector: ActivityWatchConnector | None = None,
    fixture_connector_factory: Any | None = None,
) -> dict[str, Any]:
    """Execute configured Day 4 connectors and stage raw records to JSONL.

    Never substitutes simulated fixtures for unavailable real sources.
    Returns only small execution metadata suitable for XCom.
    """
    active_settings = settings if settings is not None else _build_settings(
        fixtures_dir=config_summary.get("fixtures_dir")
    )
    run_id = _sanitize_run_id(str(config_summary["run_id"]))
    sources: list[str] = list(config_summary["sources"])
    run_dir = _validate_staging_dir(
        config_summary["staging_dir"],
        run_id=run_id,
        staging_root=staging_root,
    )
    raw_file = run_dir / _RAW_FILE_NAME
    fail_on_unavailable_real = bool(config_summary.get("fail_on_unavailable_real", True))

    staged_records: list[dict[str, Any]] = []
    source_summaries: list[dict[str, Any]] = []
    unavailable_real_sources: list[str] = []

    for source_name in sources:
        expected_provenance, expected_simulated = PROVENANCE_MAP[source_name]  # type: ignore[index]
        result: ExtractionResult

        if source_name == "github_api":
            connector = github_connector or GitHubConnector(settings=active_settings)
            result = connector.extract(
                repo=config_summary.get("github_repo"),
                username=github_username,
                resource_type=config_summary.get("github_resource_type", "events"),
            )
        elif source_name == "activitywatch":
            aw_connector = activitywatch_connector or ActivityWatchConnector(settings=active_settings)
            result = aw_connector.extract()
        elif source_name in ALLOWED_SIMULATED_SOURCES:
            loader = (
                fixture_connector_factory(source_name, active_settings)
                if fixture_connector_factory is not None
                else FixtureLoaderConnector(source_name, settings=active_settings)  # type: ignore[arg-type]
            )
            result = loader.extract()
        else:
            raise DagConfigurationError(f"Unsupported source '{source_name}'.")

        if (result.provenance_type, result.is_simulated) != (expected_provenance, expected_simulated):
            raise DagValidationError(
                f"Connector for '{source_name}' returned mismatched provenance metadata."
            )

        status: Literal["succeeded", "unavailable"] = "succeeded" if result.available else "unavailable"
        if not result.available and not expected_simulated:
            unavailable_real_sources.append(source_name)
            logger.warning(
                "Real source unavailable run_id=%s source=%s status=%s",
                run_id,
                source_name,
                status,
            )

        for record in result.records:
            staged_records.append(record.model_dump(mode="json"))

        source_summaries.append(
            {
                "source": source_name,
                "provenance_type": result.provenance_type,
                "is_simulated": result.is_simulated,
                "status": status,
                "available": result.available,
                "record_count": len(result.records),
            }
        )
        logger.info(
            "Extracted run_id=%s source=%s status=%s provenance=%s is_simulated=%s records=%d",
            run_id,
            source_name,
            status,
            result.provenance_type,
            result.is_simulated,
            len(result.records),
        )

    if unavailable_real_sources and fail_on_unavailable_real:
        raise SourceUnavailableError(
            f"Requested real source(s) unavailable: {', '.join(unavailable_real_sources)}. "
            "No simulated fallback was substituted."
        )

    _atomic_write_jsonl(raw_file, staged_records)

    return {
        "run_id": run_id,
        "status": "extracted" if not unavailable_real_sources else "extracted_with_unavailable_real",
        "raw_staging_file": str(raw_file),
        "raw_record_count": len(staged_records),
        "unavailable_real_sources": unavailable_real_sources,
        "sources": source_summaries,
    }


def normalize_staged_records(
    extraction_summary: dict[str, Any],
    *,
    settings: IngestionSettings | None = None,
    staging_root: Path | str | None = None,
    local_developer_identifier: str | None = None,
) -> dict[str, Any]:
    """Normalize staged raw records using the existing Day 5 `normalize_batch()`.

    Writes valid events and sanitized quarantine records to local run staging.
    Returns only small metadata counts suitable for XCom.
    """
    active_settings = settings if settings is not None else _build_settings()
    if active_settings.pseudonym_hmac_key is None:
        raise DagConfigurationError(
            "PSEUDONYM_HMAC_KEY must be configured before normalization."
        )

    run_id = _sanitize_run_id(str(extraction_summary["run_id"]))
    raw_file = _validate_staging_file(
        extraction_summary["raw_staging_file"],
        run_id=run_id,
        expected_filename=_RAW_FILE_NAME,
        staging_root=staging_root,
    )
    run_dir = raw_file.parent
    normalized_file = run_dir / _NORMALIZED_FILE_NAME
    quarantine_file = run_dir / _QUARANTINE_FILE_NAME

    raw_items = _read_jsonl(raw_file)
    raw_records = [RawSourceRecord.model_validate(item) for item in raw_items]

    aw_dev_id = (
        local_developer_identifier
        if local_developer_identifier is not None
        else (os.environ.get("ACTIVITYWATCH_DEVELOPER_ID", "").strip() or None)
    )

    batch_result = normalize_batch(
        raw_records,
        hmac_secret=active_settings.pseudonym_hmac_key,
        local_developer_identifier=aw_dev_id,
    )

    _atomic_write_jsonl(
        normalized_file,
        [event.model_dump(mode="json") for event in batch_result.events],
    )
    _atomic_write_jsonl(
        quarantine_file,
        [record.model_dump(mode="json") for record in batch_result.quarantined],
    )

    by_source: dict[str, int] = {}
    real_count = 0
    simulated_count = 0
    for event in batch_result.events:
        by_source[event.source] = by_source.get(event.source, 0) + 1
        if event.is_simulated:
            simulated_count += 1
        else:
            real_count += 1

    quarantine_by_category: dict[str, int] = {}
    for q in batch_result.quarantined:
        quarantine_by_category[q.error_category] = quarantine_by_category.get(q.error_category, 0) + 1

    summary: dict[str, Any] = {
        "run_id": run_id,
        "status": "normalized",
        "normalized_staging_file": str(normalized_file),
        "quarantine_staging_file": str(quarantine_file),
        "total_count": batch_result.total_count,
        "success_count": batch_result.success_count,
        "failure_count": batch_result.failure_count,
        "real_count": real_count,
        "simulated_count": simulated_count,
        "by_source": dict(sorted(by_source.items())),
        "quarantine_by_category": dict(sorted(quarantine_by_category.items())),
    }
    logger.info(
        "Normalized run_id=%s total=%d valid=%d quarantined=%d real=%d simulated=%d",
        run_id,
        summary["total_count"],
        summary["success_count"],
        summary["failure_count"],
        real_count,
        simulated_count,
    )
    return summary


def validate_normalized_output(
    normalization_summary: dict[str, Any],
    *,
    staging_root: Path | str | None = None,
) -> dict[str, Any]:
    """Validate staged normalized events against the 12-field UnifiedEvent contract."""
    run_id = _sanitize_run_id(str(normalization_summary["run_id"]))
    normalized_file = _validate_staging_file(
        normalization_summary["normalized_staging_file"],
        run_id=run_id,
        expected_filename=_NORMALIZED_FILE_NAME,
        staging_root=staging_root,
    )
    quarantine_file = _validate_staging_file(
        normalization_summary["quarantine_staging_file"],
        run_id=run_id,
        expected_filename=_QUARANTINE_FILE_NAME,
        staging_root=staging_root,
    )

    raw_normalized = _read_jsonl(normalized_file)
    raw_quarantine = _read_jsonl(quarantine_file)

    seen_event_ids: set[str] = set()
    duplicate_event_ids = 0
    category_counts: dict[str, int] = {}
    provenance_counts: dict[str, int] = {}

    for item in raw_normalized:
        if set(item.keys()) != EXPECTED_UNIFIED_FIELDS:
            raise DagValidationError(
                "Normalized event does not match the exact 12-field unified schema."
            )
        event = UnifiedEvent.model_validate(item)

        if event.activity_category not in ALLOWED_ACTIVITY_CATEGORIES:
            raise DagValidationError(
                f"Invalid activity_category '{event.activity_category}' in normalized output."
            )

        expected_provenance, expected_simulated = PROVENANCE_MATRIX[event.source]
        if (event.provenance_type, event.is_simulated) != (expected_provenance, expected_simulated):
            raise DagValidationError(
                f"Provenance mismatch detected for source '{event.source}'."
            )

        if event.event_id in seen_event_ids:
            duplicate_event_ids += 1
        else:
            seen_event_ids.add(event.event_id)

        category_counts[event.activity_category] = category_counts.get(event.activity_category, 0) + 1
        provenance_counts[event.provenance_type] = provenance_counts.get(event.provenance_type, 0) + 1

    # Revalidate quarantine records match the sanitized schema
    for q_item in raw_quarantine:
        QuarantineRecord.model_validate(q_item)

    if len(raw_normalized) != int(normalization_summary["success_count"]):
        raise DagValidationError(
            "Normalized staging record count does not match normalization summary."
        )
    if len(raw_quarantine) != int(normalization_summary["failure_count"]):
        raise DagValidationError(
            "Quarantine staging record count does not match normalization summary."
        )

    validation_summary: dict[str, Any] = {
        "run_id": run_id,
        "status": "validated",
        "validated_count": len(raw_normalized),
        "quarantined_count": len(raw_quarantine),
        "unique_event_ids": len(seen_event_ids),
        "duplicate_event_ids": duplicate_event_ids,
        "category_counts": dict(sorted(category_counts.items())),
        "provenance_counts": dict(sorted(provenance_counts.items())),
        "schema_fields_verified": len(EXPECTED_UNIFIED_FIELDS),
        "permanent_storage_persisted": False,
    }
    logger.info(
        "Validated output run_id=%s valid=%d unique_ids=%d duplicates=%d quarantined=%d",
        run_id,
        validation_summary["validated_count"],
        validation_summary["unique_event_ids"],
        duplicate_event_ids,
        validation_summary["quarantined_count"],
    )
    return validation_summary


def persist_staged_events_to_clickhouse(
    normalization_summary: dict[str, Any],
    validation_summary: dict[str, Any],
    *,
    settings: ClickHouseSettings | None = None,
    client: ClickHouseClient | None = None,
    staging_root: Path | str | None = None,
) -> dict[str, Any]:
    """Persist validated normalized events from local JSONL staging into ClickHouse.

    Empty batches return without opening a database connection. Failures are not
    retried automatically because an ambiguous HTTP insert failure may have already
    been committed by ClickHouse; ReplacingMergeTree deduplicates asynchronously
    on the complete sorting key `(developer_id, timestamp, event_id)`.
    """
    run_id = _sanitize_run_id(str(normalization_summary["run_id"]))
    if str(validation_summary.get("run_id")) != run_id:
        raise DagValidationError("Validation summary run_id does not match normalization summary.")

    normalized_file = _validate_staging_file(
        normalization_summary["normalized_staging_file"],
        run_id=run_id,
        expected_filename=_NORMALIZED_FILE_NAME,
        staging_root=staging_root,
    )
    raw_normalized = _read_jsonl(normalized_file)
    events = [UnifiedEvent.model_validate(item) for item in raw_normalized]

    if not events:
        logger.info(
            "Skipped ClickHouse insert for empty batch run_id=%s table=%s",
            run_id,
            RAW_EVENTS_TABLE,
        )
        return {
            "run_id": run_id,
            "status": "skipped_empty",
            "table": RAW_EVENTS_TABLE,
            "submitted_count": 0,
            "unique_count": 0,
            "duplicate_count": 0,
            "inserted_count": 0,
            "permanent_storage_persisted": False,
        }

    if client is not None:
        ch_client = client
    else:
        active_settings = settings if settings is not None else ClickHouseSettings()
        ch_client = ClickHouseClient(settings=active_settings)

    try:
        with ch_client:
            result = insert_events(events, client=ch_client)
    except ClickHouseClientError as exc:
        logger.warning(
            "ClickHouse persistence failed run_id=%s table=%s error_type=%s; "
            "not retrying ambiguous write",
            run_id,
            RAW_EVENTS_TABLE,
            type(exc).__name__,
        )
        raise

    summary: dict[str, Any] = {
        "run_id": run_id,
        "status": "persisted",
        "table": result.table,
        "submitted_count": result.submitted_count,
        "unique_count": result.unique_count,
        "duplicate_count": result.duplicate_count,
        "inserted_count": result.inserted_count,
        "permanent_storage_persisted": True,
    }
    logger.info(
        "Persisted batch run_id=%s table=%s submitted=%d unique=%d duplicates=%d inserted=%d",
        run_id,
        summary["table"],
        summary["submitted_count"],
        summary["unique_count"],
        summary["duplicate_count"],
        summary["inserted_count"],
    )
    return summary


def build_execution_summary(
    *,
    config_summary: dict[str, Any],
    extraction_summary: dict[str, Any],
    normalization_summary: dict[str, Any],
    validation_summary: dict[str, Any],
    persistence_summary: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the final secret-free, metadata-only execution summary."""
    persisted = bool(
        persistence_summary is not None
        and persistence_summary.get("permanent_storage_persisted") is True
    )
    ch_inserted_count = (
        int(persistence_summary["inserted_count"])
        if persistence_summary is not None
        else 0
    )
    ch_table = (
        str(persistence_summary["table"])
        if persistence_summary is not None and persistence_summary.get("table")
        else RAW_EVENTS_TABLE
    )
    storage_note = (
        f"Submitted {ch_inserted_count} unique row(s) to {ch_table} "
        "(ReplacingMergeTree merges asynchronously on (developer_id, timestamp, event_id); "
        "staging JSONL retained for traceability)."
        if persisted
        else "Events are staged locally as run-scoped JSONL only; no rows were persisted to ClickHouse."
    )
    summary: dict[str, Any] = {
        "dag_id": DAG_ID,
        "run_id": str(config_summary["run_id"]),
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": (
            "completed"
            if not extraction_summary.get("unavailable_real_sources")
            else "completed_with_unavailable_real_sources"
        ),
        "sources_requested": list(config_summary["sources"]),
        "sources_extracted": extraction_summary["sources"],
        "unavailable_real_sources": list(extraction_summary.get("unavailable_real_sources", [])),
        "raw_record_count": int(extraction_summary["raw_record_count"]),
        "normalized_count": int(normalization_summary["success_count"]),
        "quarantined_count": int(normalization_summary["failure_count"]),
        "real_event_count": int(normalization_summary["real_count"]),
        "simulated_event_count": int(normalization_summary["simulated_count"]),
        "unique_event_ids": int(validation_summary["unique_event_ids"]),
        "duplicate_event_ids": int(validation_summary["duplicate_event_ids"]),
        "category_counts": dict(validation_summary["category_counts"]),
        "provenance_counts": dict(validation_summary["provenance_counts"]),
        "quarantine_by_category": dict(normalization_summary["quarantine_by_category"]),
        "staging_only": not persisted,
        "permanent_storage_persisted": persisted,
        "clickhouse_table": ch_table if persisted else None,
        "clickhouse_inserted_count": ch_inserted_count,
        "storage_note": storage_note,
    }
    logger.info(
        "Completed %s run_id=%s status=%s raw=%d normalized=%d quarantined=%d real=%d simulated=%d",
        DAG_ID,
        summary["run_id"],
        summary["status"],
        summary["raw_record_count"],
        summary["normalized_count"],
        summary["quarantined_count"],
        summary["real_event_count"],
        summary["simulated_event_count"],
    )
    return summary


# ---------------------------------------------------------------------------
# Apache Airflow 3.4.1 TaskFlow DAG definition
# ---------------------------------------------------------------------------
try:
    from airflow.sdk import Param, dag, get_current_context, task
    from airflow.sdk.exceptions import AirflowFailException
except ImportError:  # pragma: no cover - Airflow is intentionally absent in host .venv
    _AIRFLOW_AVAILABLE = False
else:
    _AIRFLOW_AVAILABLE = True

    def _raise_non_retryable(exc: Exception) -> None:
        raise AirflowFailException(str(exc)) from exc

    @dag(
        dag_id=DAG_ID,
        description=(
            "Manual Day 6 initial ingestion and normalization DAG orchestrating "
            "existing CogniStream connectors and UnifiedEvent normalization."
        ),
        schedule=None,
        start_date=datetime(2026, 12, 14, tzinfo=timezone.utc),
        catchup=False,
        max_active_runs=1,
        tags=["cognistream", "ingestion", "normalization", "day6"],
        default_args={
            "owner": "cognistream",
            "retries": 2,
            "retry_delay": timedelta(seconds=30),
        },
        params={
            "sources": Param(
                default=list(DEFAULT_SIMULATED_SOURCES),
                type="array",
                description=(
                    "Explicit list of sources to extract: github_api, activitywatch, "
                    "ide_sim, slack_sim, cicd_sim. Simulated fixtures are selected by "
                    "default for safe manual runs."
                ),
            ),
            "github_repo": Param(
                default=None,
                type=["null", "string"],
                description="GitHub repository in 'owner/repo' format when github_api is selected.",
            ),
            "github_username": Param(
                default=None,
                type=["null", "string"],
                description="GitHub username when github_resource_type='user_events'.",
            ),
            "github_resource_type": Param(
                default="events",
                type="string",
                enum=["events", "commits", "pulls", "user_events"],
                description="GitHub REST API resource type to extract.",
            ),
            "fail_on_unavailable_real": Param(
                default=True,
                type="boolean",
                description=(
                    "Fail extraction if an explicitly requested real source is unavailable "
                    "instead of marking the run complete."
                ),
            ),
        },
    )
    def cognistream_initial_ingestion() -> None:
        @task(task_id="validate_config", retries=0)
        def validate_config_task() -> dict[str, Any]:
            ctx = get_current_context()
            params = ctx.get("params", {})
            run_id = str(ctx["run_id"])
            try:
                return validate_execution_config(
                    run_id=run_id,
                    sources=params.get("sources"),
                    github_repo=params.get("github_repo"),
                    github_username=params.get("github_username"),
                    github_resource_type=params.get("github_resource_type", "events"),
                    fail_on_unavailable_real=bool(params.get("fail_on_unavailable_real", True)),
                )
            except (DagConfigurationError, ValueError) as exc:
                _raise_non_retryable(exc)
                raise  # pragma: no cover

        @task(task_id="extract_sources")
        def extract_sources_task(config_summary: dict[str, Any]) -> dict[str, Any]:
            ctx = get_current_context()
            params = ctx.get("params", {})
            try:
                return extract_configured_sources(
                    config_summary,
                    github_username=params.get("github_username"),
                )
            except IngestionError as exc:
                if is_retryable_extraction_error(exc):
                    raise
                _raise_non_retryable(exc)
                raise  # pragma: no cover
            except NON_RETRYABLE_EXTRACTION_EXCEPTIONS as exc:
                _raise_non_retryable(exc)
                raise  # pragma: no cover

        @task(task_id="normalize_records", retries=0)
        def normalize_records_task(extraction_summary: dict[str, Any]) -> dict[str, Any]:
            try:
                return normalize_staged_records(extraction_summary)
            except (DagConfigurationError, DagValidationError, NormalizationError) as exc:
                _raise_non_retryable(exc)
                raise  # pragma: no cover

        @task(task_id="validate_output", retries=0)
        def validate_output_task(normalization_summary: dict[str, Any]) -> dict[str, Any]:
            try:
                return validate_normalized_output(normalization_summary)
            except (DagValidationError, ValueError) as exc:
                _raise_non_retryable(exc)
                raise  # pragma: no cover

        @task(task_id="persist_to_clickhouse", retries=0)
        def persist_to_clickhouse_task(
            normalization_summary: dict[str, Any],
            validation_summary: dict[str, Any],
        ) -> dict[str, Any]:
            try:
                return persist_staged_events_to_clickhouse(
                    normalization_summary,
                    validation_summary,
                )
            except (ClickHouseClientError, DagValidationError, ValueError) as exc:
                _raise_non_retryable(exc)
                raise  # pragma: no cover

        @task(task_id="summarize_run", retries=0)
        def summarize_run_task(
            config_summary: dict[str, Any],
            extraction_summary: dict[str, Any],
            normalization_summary: dict[str, Any],
            validation_summary: dict[str, Any],
            persistence_summary: dict[str, Any],
        ) -> dict[str, Any]:
            return build_execution_summary(
                config_summary=config_summary,
                extraction_summary=extraction_summary,
                normalization_summary=normalization_summary,
                validation_summary=validation_summary,
                persistence_summary=persistence_summary,
            )

        cfg = validate_config_task()
        extracted = extract_sources_task(cfg)
        normalized = normalize_records_task(extracted)
        validated = validate_output_task(normalized)
        persisted = persist_to_clickhouse_task(normalized, validated)
        summarize_run_task(cfg, extracted, normalized, validated, persisted)

    cognistream_initial_ingestion_dag = cognistream_initial_ingestion()
