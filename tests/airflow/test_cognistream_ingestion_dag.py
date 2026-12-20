"""Offline unit and integration tests for `airflow/dags/cognistream_ingestion_dag.py`."""

from __future__ import annotations

import importlib.util
import json
import logging
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from pydantic import SecretStr

from database.client import ClickHouseClient, ClickHouseConnectionError
from database.config import ClickHouseSettings
from ingestion.base import ExtractionResult, RawSourceRecord
from ingestion.config import IngestionSettings
from ingestion.exceptions import (
    FixtureValidationError,
    IngestionError,
    RateLimitExceededError,
    SourceAPIError,
    SourceConfigurationError,
    SourceUnavailableError,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DAG_FILE = REPO_ROOT / "airflow" / "dags" / "cognistream_ingestion_dag.py"
TEST_HMAC_KEY = "unit-test-hmac-secret-key-with-at-least-32-chars!"
TEST_GITHUB_TOKEN = "fake-unit-test-token-must-never-leak-into-logs"


def _load_dag_module() -> ModuleType:
    module_name = "cognistream_ingestion_dag_test_mod"
    spec = importlib.util.spec_from_file_location(module_name, DAG_FILE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _make_settings(tmp_path: Path, *, with_hmac: bool = True, with_token: bool = False) -> IngestionSettings:
    return IngestionSettings(
        fixtures_dir=REPO_ROOT / "data" / "fixtures",
        pseudonym_hmac_key=SecretStr(TEST_HMAC_KEY) if with_hmac else None,
        github_token=SecretStr(TEST_GITHUB_TOKEN) if with_token else None,
        activitywatch_url="http://host.docker.internal:5600",
    )


class _StubGitHubConnector:
    def __init__(self, records: list[RawSourceRecord]) -> None:
        self._records = records

    def extract(self, **kwargs: Any) -> ExtractionResult:
        return ExtractionResult(
            source="github_api",
            provenance_type="real_api",
            is_simulated=False,
            available=True,
            records=self._records,
            status_message=f"Extracted {len(self._records)} stubbed GitHub events.",
        )


class _UnavailableActivityWatchConnector:
    def __init__(self, status_message: str | None = None) -> None:
        self._status_message = (
            status_message
            or "ActivityWatch is not reachable at http://host.docker.internal:5600."
        )

    def extract(self, **kwargs: Any) -> ExtractionResult:
        return ExtractionResult(
            source="activitywatch",
            provenance_type="real_local",
            is_simulated=False,
            available=False,
            records=[],
            status_message=self._status_message,
        )


def test_dag_module_imports_without_airflow_or_network() -> None:
    dag_mod = _load_dag_module()
    assert dag_mod.DAG_ID == "cognistream_initial_ingestion"
    assert dag_mod.ALLOWED_ACTIVITY_CATEGORIES == {
        "coding",
        "vcs",
        "interruption_chat",
        "interruption_cicd",
        "idle",
        "other",
    }
    assert len(dag_mod.EXPECTED_UNIFIED_FIELDS) == 12


def test_full_simulated_pipeline_runs_with_small_xcom_and_no_secret_leaks(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path, with_hmac=True, with_token=True)
    staging_root = tmp_path / "staging"

    with caplog.at_level(logging.INFO):
        cfg = dag_mod.validate_execution_config(
            run_id="manual__2026-12-19T12:00:00+00:00",
            sources=["ide_sim", "slack_sim", "cicd_sim"],
            settings=settings,
            staging_root=staging_root,
        )
        extracted = dag_mod.extract_configured_sources(
            cfg, settings=settings, staging_root=staging_root
        )
        normalized = dag_mod.normalize_staged_records(
            extracted, settings=settings, staging_root=staging_root
        )
        validated = dag_mod.validate_normalized_output(
            normalized, staging_root=staging_root
        )
        summary = dag_mod.build_execution_summary(
            config_summary=cfg,
            extraction_summary=extracted,
            normalization_summary=normalized,
            validation_summary=validated,
        )

    assert summary["dag_id"] == "cognistream_initial_ingestion"
    assert summary["status"] == "completed"
    assert summary["raw_record_count"] == 5
    assert summary["normalized_count"] == 5
    assert summary["quarantined_count"] == 0
    assert summary["real_event_count"] == 0
    assert summary["simulated_event_count"] == 5
    assert summary["duplicate_event_ids"] == 0
    assert summary["staging_only"] is True
    assert summary["permanent_storage_persisted"] is False
    assert summary["provenance_counts"] == {"simulated_fixture": 5}

    # Verify no XCom payload contains full raw/normalized event batches or secrets
    for payload in (cfg, extracted, normalized, validated, summary):
        serialized = json.dumps(payload)
        assert TEST_HMAC_KEY not in serialized
        assert TEST_GITHUB_TOKEN not in serialized
        assert "dev_001" not in serialized
        for forbidden_key in ("records", "events", "payload"):
            assert forbidden_key not in payload

    # Verify logs contain no secrets or raw developer identifiers
    assert TEST_HMAC_KEY not in caplog.text
    assert TEST_GITHUB_TOKEN not in caplog.text
    assert "dev_001" not in caplog.text


def test_real_and_simulated_provenance_remain_distinct(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"

    github_record = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": "gh_evt_12345",
            "type": "PushEvent",
            "actor": {"login": "octocat_real"},
            "repo": {"name": "SiddarthThota/cognistream-developer-flow-analytics"},
            "created_at": "2026-12-19T08:00:00Z",
        },
        source_metadata={"resource_type": "events"},
    )

    cfg = dag_mod.validate_execution_config(
        run_id="hybrid_test_001",
        sources=["github_api", "slack_sim"],
        github_repo="SiddarthThota/cognistream-developer-flow-analytics",
        settings=settings,
        staging_root=staging_root,
    )
    extracted = dag_mod.extract_configured_sources(
        cfg,
        settings=settings,
        staging_root=staging_root,
        github_connector=_StubGitHubConnector([github_record]),
    )
    normalized = dag_mod.normalize_staged_records(
        extracted, settings=settings, staging_root=staging_root
    )
    validated = dag_mod.validate_normalized_output(
        normalized, staging_root=staging_root
    )

    assert normalized["real_count"] == 1
    assert normalized["simulated_count"] == 2
    assert validated["provenance_counts"] == {"real_api": 1, "simulated_fixture": 2}
    assert "octocat_real" not in json.dumps(normalized)


def test_unavailable_real_source_fails_strictly_without_simulated_fallback(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"

    cfg = dag_mod.validate_execution_config(
        run_id="aw_fail_001",
        sources=["activitywatch"],
        fail_on_unavailable_real=True,
        settings=settings,
        staging_root=staging_root,
    )
    with pytest.raises(SourceUnavailableError, match="No simulated fallback"):
        dag_mod.extract_configured_sources(
            cfg,
            settings=settings,
            staging_root=staging_root,
            activitywatch_connector=_UnavailableActivityWatchConnector(),
        )


def test_unavailable_real_source_marked_explicitly_when_non_fatal(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"

    cfg = dag_mod.validate_execution_config(
        run_id="aw_warn_001",
        sources=["activitywatch", "slack_sim"],
        fail_on_unavailable_real=False,
        settings=settings,
        staging_root=staging_root,
    )
    extracted = dag_mod.extract_configured_sources(
        cfg,
        settings=settings,
        staging_root=staging_root,
        activitywatch_connector=_UnavailableActivityWatchConnector(),
    )
    assert extracted["status"] == "extracted_with_unavailable_real"
    assert extracted["unavailable_real_sources"] == ["activitywatch"]
    aw_entry = next(item for item in extracted["sources"] if item["source"] == "activitywatch")
    assert aw_entry["status"] == "unavailable"
    assert aw_entry["available"] is False
    assert aw_entry["is_simulated"] is False
    assert aw_entry["record_count"] == 0

    normalized = dag_mod.normalize_staged_records(
        extracted, settings=settings, staging_root=staging_root
    )
    validated = dag_mod.validate_normalized_output(
        normalized, staging_root=staging_root
    )
    summary = dag_mod.build_execution_summary(
        config_summary=cfg,
        extraction_summary=extracted,
        normalization_summary=normalized,
        validation_summary=validated,
    )
    assert summary["status"] == "completed_with_unavailable_real_sources"
    assert summary["real_event_count"] == 0
    assert summary["simulated_event_count"] == 2


def test_invalid_records_are_quarantined_without_aborting_valid_batch(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    run_dir = tmp_path / "staging" / "quarantine_run"
    raw_file = run_dir / "raw_records.jsonl"

    bad_record = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "fixture_id": "bad_001",
            "timestamp": "not-a-timestamp",
            "developer_handle": "secret_raw_handle_999",
            "application": "slack",
            "event_type": "slack_dm",
        },
    )
    good_record = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "fixture_id": "good_001",
            "timestamp": "2026-12-19T10:00:00Z",
            "developer_handle": "dev_001",
            "application": "slack",
            "event_type": "slack_dm",
        },
    )
    dag_mod._atomic_write_jsonl(
        raw_file,
        [bad_record.model_dump(mode="json"), good_record.model_dump(mode="json")],
    )

    normalized = dag_mod.normalize_staged_records(
        {"run_id": "quarantine_run", "raw_staging_file": str(raw_file)},
        settings=settings,
        staging_root=tmp_path / "staging",
    )
    validated = dag_mod.validate_normalized_output(
        normalized, staging_root=tmp_path / "staging"
    )

    assert normalized["total_count"] == 2
    assert normalized["success_count"] == 1
    assert normalized["failure_count"] == 1
    assert normalized["quarantine_by_category"] == {"timestamp_error": 1}
    assert validated["validated_count"] == 1
    assert validated["quarantined_count"] == 1

    quarantine_text = Path(normalized["quarantine_staging_file"]).read_text(encoding="utf-8")
    assert "secret_raw_handle_999" not in quarantine_text


def test_rerun_with_same_run_id_overwrites_staging_without_duplicates(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"

    for _ in range(2):
        cfg = dag_mod.validate_execution_config(
            run_id="rerun_idempotent_001",
            sources=["ide_sim"],
            settings=settings,
            staging_root=staging_root,
        )
        extracted = dag_mod.extract_configured_sources(
            cfg, settings=settings, staging_root=staging_root
        )
        normalized = dag_mod.normalize_staged_records(
            extracted, settings=settings, staging_root=staging_root
        )
        validated = dag_mod.validate_normalized_output(
            normalized, staging_root=staging_root
        )

    assert extracted["raw_record_count"] == 2
    assert normalized["success_count"] == 2
    assert validated["unique_event_ids"] == 2
    assert validated["duplicate_event_ids"] == 0


def test_config_validation_rejects_missing_hmac_and_gh_archive(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()

    with pytest.raises(dag_mod.DagConfigurationError, match="PSEUDONYM_HMAC_KEY"):
        dag_mod.validate_execution_config(
            run_id="no_hmac",
            sources=["ide_sim"],
            settings=_make_settings(tmp_path, with_hmac=False),
            staging_root=tmp_path / "staging",
        )

    with pytest.raises(dag_mod.DagConfigurationError, match="gh_archive"):
        dag_mod.validate_execution_config(
            run_id="no_gh_archive",
            sources=["gh_archive"],
            settings=_make_settings(tmp_path, with_hmac=True),
            staging_root=tmp_path / "staging",
        )


def test_sensitive_connector_status_message_not_logged_or_returned(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"
    leaky_message = (
        f"auth failed token={TEST_GITHUB_TOKEN} "
        f"hmac={TEST_HMAC_KEY} user=sensitive_raw_dev_42"
    )

    cfg = dag_mod.validate_execution_config(
        run_id="aw_leaky_status",
        sources=["activitywatch"],
        fail_on_unavailable_real=False,
        settings=settings,
        staging_root=staging_root,
    )
    with caplog.at_level(logging.WARNING):
        extracted = dag_mod.extract_configured_sources(
            cfg,
            settings=settings,
            staging_root=staging_root,
            activitywatch_connector=_UnavailableActivityWatchConnector(leaky_message),
        )

    serialized = json.dumps(extracted)
    for secret in (TEST_GITHUB_TOKEN, TEST_HMAC_KEY, "sensitive_raw_dev_42"):
        assert secret not in caplog.text
        assert secret not in serialized
    assert "status=unavailable" in caplog.text
    assert "status_message" not in extracted["sources"][0]


def test_activitywatch_url_absent_from_config_summary(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)

    cfg = dag_mod.validate_execution_config(
        run_id="no_aw_url_xcom",
        sources=["activitywatch", "ide_sim"],
        settings=settings,
        staging_root=tmp_path / "staging",
    )
    assert "activitywatch_url" not in cfg
    assert "host.docker.internal" not in json.dumps(cfg)


def test_staging_permissions_enforced_on_posix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os
    import stat

    dag_mod = _load_dag_module()
    target = tmp_path / "private_run" / "raw_records.jsonl"

    if os.name == "posix":
        dag_mod._atomic_write_jsonl(target, [{"ok": True}])
        assert stat.S_IMODE(target.parent.stat().st_mode) == 0o700
        assert stat.S_IMODE(target.stat().st_mode) == 0o600
    else:
        chmod_calls: list[tuple[str, int]] = []
        monkeypatch.setattr(dag_mod.os, "name", "posix")
        monkeypatch.setattr(
            dag_mod.os,
            "chmod",
            lambda path, mode: chmod_calls.append((str(path), mode)),
        )
        dag_mod._atomic_write_jsonl(target, [{"ok": True}])
        assert target.exists()
        assert (str(target.parent), 0o700) in chmod_calls
        assert (str(target), 0o600) in chmod_calls


def test_staging_path_traversal_and_unexpected_filename_rejected(tmp_path: Path) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"
    run_id = "safe_run_001"
    run_dir = staging_root / run_id
    run_dir.mkdir(parents=True)

    # Path traversal via '..'
    traversal_path = str(run_dir / ".." / "other_run" / "raw_records.jsonl")
    with pytest.raises(dag_mod.DagValidationError, match="traversal"):
        dag_mod.normalize_staged_records(
            {"run_id": run_id, "raw_staging_file": traversal_path},
            settings=settings,
            staging_root=staging_root,
        )

    # Unexpected filename inside the run directory
    wrong_name = str(run_dir / "unexpected.jsonl")
    with pytest.raises(dag_mod.DagValidationError, match="Unexpected staging filename"):
        dag_mod.normalize_staged_records(
            {"run_id": run_id, "raw_staging_file": wrong_name},
            settings=settings,
            staging_root=staging_root,
        )

    # Absolute-path escape to a different directory
    outside_file = tmp_path / "outside" / "raw_records.jsonl"
    outside_file.parent.mkdir(parents=True)
    with pytest.raises(dag_mod.DagValidationError, match="escapes"):
        dag_mod.normalize_staged_records(
            {"run_id": run_id, "raw_staging_file": str(outside_file)},
            settings=settings,
            staging_root=staging_root,
        )

    # Validate output rejects wrong filenames and traversal for normalized/quarantine files
    with pytest.raises(dag_mod.DagValidationError, match="Unexpected staging filename"):
        dag_mod.validate_normalized_output(
            {
                "run_id": run_id,
                "normalized_staging_file": str(run_dir / "wrong.jsonl"),
                "quarantine_staging_file": str(run_dir / "quarantined_records.jsonl"),
                "success_count": 0,
                "failure_count": 0,
            },
            staging_root=staging_root,
        )

    # Extract rejects mismatched staging_dir
    with pytest.raises(dag_mod.DagValidationError, match="expected run directory"):
        dag_mod.extract_configured_sources(
            {
                "run_id": run_id,
                "sources": ["ide_sim"],
                "staging_dir": str(tmp_path / "other_staging" / run_id),
                "fixtures_dir": str(REPO_ROOT / "data" / "fixtures"),
            },
            settings=settings,
            staging_root=staging_root,
        )


def test_exception_retry_classification() -> None:
    dag_mod = _load_dag_module()

    # Transient / retryable errors
    assert dag_mod.is_retryable_extraction_error(
        RateLimitExceededError("rate limited", source="github_api", status_code=403)
    ) is True
    assert dag_mod.is_retryable_extraction_error(
        SourceUnavailableError("temporary timeout")
    ) is True
    assert dag_mod.is_retryable_extraction_error(
        SourceAPIError("bad gateway", source="github_api", status_code=502)
    ) is True
    assert dag_mod.is_retryable_extraction_error(
        SourceAPIError("too many requests", source="github_api", status_code=429)
    ) is True
    assert dag_mod.is_retryable_extraction_error(
        SourceAPIError("unknown api error", source="github_api", status_code=None)
    ) is True

    # Permanent / non-retryable errors
    assert dag_mod.is_retryable_extraction_error(
        SourceAPIError("not found", source="github_api", status_code=404)
    ) is False
    assert dag_mod.is_retryable_extraction_error(
        SourceAPIError("unauthorized", source="github_api", status_code=401)
    ) is False
    assert dag_mod.is_retryable_extraction_error(
        SourceConfigurationError("bad repo format")
    ) is False
    assert dag_mod.is_retryable_extraction_error(
        FixtureValidationError("malformed fixture json")
    ) is False
    assert dag_mod.is_retryable_extraction_error(
        dag_mod.DagConfigurationError("missing hmac")
    ) is False
    assert dag_mod.is_retryable_extraction_error(
        dag_mod.DagValidationError("bad staging path")
    ) is False
    # Unclassified base IngestionError fails closed (non-retryable)
    assert dag_mod.is_retryable_extraction_error(IngestionError("unclassified")) is False


def test_persist_to_clickhouse_succeeds_with_safe_xcom_and_no_secret_leaks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"
    ch_password = "synthetic-dag-clickhouse-password-only"

    inserted_batches: list[dict[str, Any]] = []

    class _StubRawClient:
        def insert(self, table: str, data: list[tuple[Any, ...]], *, column_names: list[str]) -> None:
            inserted_batches.append({"table": table, "data": data, "column_names": column_names})

        def close(self) -> None:
            return None

    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: _StubRawClient())
    ch_settings = ClickHouseSettings(_env_file=None, password=ch_password)
    ch_client = ClickHouseClient(settings=ch_settings)

    with caplog.at_level(logging.INFO):
        cfg = dag_mod.validate_execution_config(
            run_id="ch_persist_001",
            sources=["ide_sim", "slack_sim", "cicd_sim"],
            settings=settings,
            staging_root=staging_root,
        )
        extracted = dag_mod.extract_configured_sources(
            cfg, settings=settings, staging_root=staging_root
        )
        normalized = dag_mod.normalize_staged_records(
            extracted, settings=settings, staging_root=staging_root
        )
        validated = dag_mod.validate_normalized_output(
            normalized, staging_root=staging_root
        )
        persisted = dag_mod.persist_staged_events_to_clickhouse(
            normalized,
            validated,
            client=ch_client,
            staging_root=staging_root,
        )
        summary = dag_mod.build_execution_summary(
            config_summary=cfg,
            extraction_summary=extracted,
            normalization_summary=normalized,
            validation_summary=validated,
            persistence_summary=persisted,
        )

    assert persisted["status"] == "persisted"
    assert persisted["table"] == "cognistream.raw_events"
    assert persisted["submitted_count"] == 5
    assert persisted["unique_count"] == 5
    assert persisted["duplicate_count"] == 0
    assert persisted["inserted_count"] == 5
    assert persisted["permanent_storage_persisted"] is True
    assert len(inserted_batches) == 1
    assert len(inserted_batches[0]["data"]) == 5

    assert summary["permanent_storage_persisted"] is True
    assert summary["staging_only"] is False
    assert summary["clickhouse_table"] == "cognistream.raw_events"
    assert summary["clickhouse_inserted_count"] == 5

    for payload in (persisted, summary):
        serialized = json.dumps(payload)
        assert ch_password not in serialized
        assert TEST_HMAC_KEY not in serialized
        assert "dev_001" not in serialized
        for forbidden_key in ("records", "events", "payload"):
            assert forbidden_key not in payload

    assert ch_password not in caplog.text
    assert TEST_HMAC_KEY not in caplog.text
    assert "dev_001" not in caplog.text


def test_persist_to_clickhouse_empty_batch_skips_db_connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dag_mod = _load_dag_module()
    run_id = "ch_empty_001"
    run_dir = tmp_path / "staging" / run_id
    norm_file = run_dir / "normalized_events.jsonl"
    dag_mod._atomic_write_jsonl(norm_file, [])

    connect_called = False

    def _fail_connect(**kwargs: Any) -> Any:
        nonlocal connect_called
        connect_called = True
        raise AssertionError("ClickHouse should not connect on empty batch")

    monkeypatch.setattr("database.client.clickhouse_connect.get_client", _fail_connect)

    persisted = dag_mod.persist_staged_events_to_clickhouse(
        {"run_id": run_id, "normalized_staging_file": str(norm_file)},
        {"run_id": run_id},
        staging_root=tmp_path / "staging",
    )

    assert connect_called is False
    assert persisted["status"] == "skipped_empty"
    assert persisted["inserted_count"] == 0
    assert persisted["permanent_storage_persisted"] is False


def test_persist_to_clickhouse_failure_is_sanitized_and_no_auto_retry_configured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import ast

    dag_mod = _load_dag_module()
    settings = _make_settings(tmp_path)
    staging_root = tmp_path / "staging"
    ch_password = "synthetic-dag-clickhouse-password-only"

    class _FailingRawClient:
        def insert(self, table: str, data: list[tuple[Any, ...]], *, column_names: list[str]) -> None:
            raise TimeoutError(f"ambiguous write timeout pwd={ch_password}")

        def close(self) -> None:
            return None

    monkeypatch.setattr("database.client.clickhouse_connect.get_client", lambda **kwargs: _FailingRawClient())
    ch_client = ClickHouseClient(
        settings=ClickHouseSettings(_env_file=None, password=ch_password)
    )

    cfg = dag_mod.validate_execution_config(
        run_id="ch_fail_001",
        sources=["cicd_sim"],
        settings=settings,
        staging_root=staging_root,
    )
    extracted = dag_mod.extract_configured_sources(
        cfg, settings=settings, staging_root=staging_root
    )
    normalized = dag_mod.normalize_staged_records(
        extracted, settings=settings, staging_root=staging_root
    )
    validated = dag_mod.validate_normalized_output(
        normalized, staging_root=staging_root
    )

    with caplog.at_level(logging.WARNING):
        with pytest.raises(ClickHouseConnectionError) as exc_info:
            dag_mod.persist_staged_events_to_clickhouse(
                normalized,
                validated,
                client=ch_client,
                staging_root=staging_root,
            )

    assert ch_password not in str(exc_info.value)
    assert ch_password not in caplog.text
    assert "not retrying ambiguous write" in caplog.text

    # Verify persist_to_clickhouse task decorator explicitly sets retries=0 and order in DAG source
    source_text = DAG_FILE.read_text(encoding="utf-8")
    tree = ast.parse(source_text)
    persist_task_retries = None
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "persist_to_clickhouse_task":
            for dec in node.decorator_list:
                if isinstance(dec, ast.Call):
                    for kw in dec.keywords:
                        if kw.arg == "retries" and isinstance(kw.value, ast.Constant):
                            persist_task_retries = kw.value.value
    assert persist_task_retries == 0
    assert "persisted = persist_to_clickhouse_task(normalized, validated)" in source_text
    assert "summarize_run_task(cfg, extracted, normalized, validated, persisted)" in source_text
