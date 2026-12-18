"""Unit tests for batch normalization pipeline and privacy-safe quarantine."""

from __future__ import annotations

import copy
import json
from datetime import datetime, timezone
from typing import Any

import pytest
from pydantic import SecretStr

from ingestion.base import PROVENANCE_MAP, RawSourceRecord
from ingestion.fixtures import FixtureLoaderConnector
from processing.identity import pseudonymize_developer
from processing.models import UnifiedEvent
from processing.normalizer import BatchNormalizationResult, _coerce_raw_record, normalize_batch

_SECRET = SecretStr("s" * 32)


def _github_record(event_id: str = "44109823115", login: str = "octocat") -> RawSourceRecord:
    return RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": event_id,
            "type": "PushEvent",
            "actor": {"login": login},
            "repo": {"name": "SiddarthThota/cognistream-developer-flow-analytics"},
            "created_at": "2026-12-14T10:15:12.123456+05:30",
            "payload": {"ref": "refs/heads/main", "size": 1},
        },
        source_metadata={"resource_type": "events"},
    )


def _activitywatch_record(event_id: int = 99281) -> RawSourceRecord:
    return RawSourceRecord(
        source="activitywatch",
        provenance_type="real_local",
        is_simulated=False,
        payload={
            "id": event_id,
            "timestamp": "2026-12-14T05:00:00Z",
            "duration": 1840.5,
            "data": {"app": "Code.exe", "language": "python", "project": "cognistream"},
        },
        source_metadata={"bucket_id": "aw-watcher-window_devbox", "bucket_type": "currentwindow"},
    )


def _gh_archive_dict(event_id: str = "39812044512") -> dict[str, Any]:
    return {
        "source": "gh_archive",
        "provenance_type": "real_historical",
        "is_simulated": False,
        "payload": {
            "id": event_id,
            "type": "PullRequestEvent",
            "actor": {"login": "archive_dev"},
            "repo": {"name": "example-org/example-repo"},
            "created_at": "2026-12-13T15:22:10Z",
            "payload": {"action": "opened", "pull_request": {"number": 128, "merged": False}},
        },
        "source_metadata": {"resource_type": "events"},
    }


def test_normalize_empty_batch() -> None:
    result = normalize_batch([], hmac_secret=_SECRET)
    assert isinstance(result, BatchNormalizationResult)
    assert result.events == ()
    assert result.quarantined == ()
    assert result.total_count == 0
    assert result.success_count == 0
    assert result.failure_count == 0


def test_normalize_single_and_all_six_sources() -> None:
    ide_records = FixtureLoaderConnector("ide_sim").extract().records
    slack_records = FixtureLoaderConnector("slack_sim").extract().records
    cicd_records = FixtureLoaderConnector("cicd_sim").extract().records

    batch: list[Any] = [
        _github_record(),
        _activitywatch_record(),
        _gh_archive_dict(),
        ide_records[0],
        slack_records[0],
        cicd_records[0],
    ]
    result = normalize_batch(
        batch,
        hmac_secret=_SECRET,
        local_developer_identifier="local_dev_user",
    )

    assert result.total_count == 6
    assert result.success_count == 6
    assert result.failure_count == 0
    assert result.total_count == result.success_count + result.failure_count
    assert all(isinstance(ev, UnifiedEvent) for ev in result.events)

    sources = [ev.source for ev in result.events]
    assert sources == ["github_api", "activitywatch", "gh_archive", "ide_sim", "slack_sim", "cicd_sim"]
    assert result.events[0].event_id == "github_api:events:44109823115"
    assert result.events[0].timestamp == datetime(2026, 12, 14, 4, 45, 12, 123456, tzinfo=timezone.utc)
    assert result.events[0].developer_id == pseudonymize_developer("octocat", _SECRET)
    assert result.events[1].event_id == "activitywatch:aw-watcher-window_devbox:99281"
    assert result.events[1].application == "vscode"
    assert result.events[1].repository is None
    assert result.events[2].event_id == "gh_archive:39812044512"
    assert result.events[2].provenance_type == "real_historical"
    assert result.events[3].is_simulated is True
    assert result.events[4].is_simulated is True
    assert result.events[5].is_simulated is True


def test_normalize_mixed_batch_order_and_boundary_resilience() -> None:
    bad_first = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={"developer_handle": "secret_user_1", "event_type": "slack_mention"},  # missing ts
    )
    valid_mid = _github_record("101", "valid_user")
    bad_mid = RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": "102",
            "type": "PushEvent",
            "actor": {"login": "naive_ts_user"},
            "repo": {"name": "o/r"},
            "created_at": "2026-12-14T05:00:00",  # naive timestamp
        },
        source_metadata={"resource_type": "events"},
    )
    valid_late = _github_record("103", "valid_user_2")
    bad_last = {
        "source": "unknown_source",
        "payload": {"developer_handle": "secret_user_last"},
    }

    result = normalize_batch(
        [bad_first, valid_mid, bad_mid, valid_late, bad_last],
        hmac_secret=_SECRET,
    )

    assert result.total_count == 5
    assert result.success_count == 2
    assert result.failure_count == 3
    assert [ev.event_id for ev in result.events] == [
        "github_api:events:101",
        "github_api:events:103",
    ]
    assert [q.record_index for q in result.quarantined] == [0, 2, 4]
    assert result.quarantined[0].error_category == "timestamp_error"
    assert result.quarantined[0].source == "slack_sim"
    assert result.quarantined[1].error_category == "timestamp_error"
    assert result.quarantined[2].error_category == "source_mapping_error"
    assert result.quarantined[2].source is None


def test_normalize_all_invalid_batch_and_hmac_secret_failures() -> None:
    rec = _github_record("201", "octocat")
    res_missing = normalize_batch([rec], hmac_secret=None)
    assert res_missing.success_count == 0
    assert res_missing.failure_count == 1
    assert res_missing.quarantined[0].error_category == "identity_error"

    res_weak = normalize_batch([rec], hmac_secret="short_secret")
    assert res_weak.success_count == 0
    assert res_weak.failure_count == 1
    assert res_weak.quarantined[0].error_category == "identity_error"


def test_quarantine_never_leaks_handles_secrets_tokens_or_raw_payloads() -> None:
    sensitive_handle = "private_dev_handle_xyz"
    sensitive_token = "ghp_super_secret_token_987654"
    sensitive_secret = "z" * 32
    bad_record = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "developer_handle": sensitive_handle,
            "event_type": "slack_mention",
            "timestamp": "not-a-valid-timestamp",
            "authorization": f"Bearer {sensitive_token}",
        },
    )
    missing_dev = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "event_type": "slack_mention",
            "timestamp": "2026-12-14T10:00:00Z",
            "token": sensitive_token,
        },
    )
    bad_provenance = {
        "source": "github_api",
        "provenance_type": "simulated_fixture",
        "is_simulated": True,
        "payload": {"developer_handle": sensitive_handle},
    }

    result = normalize_batch(
        [bad_record, missing_dev, bad_provenance],
        hmac_secret=SecretStr(sensitive_secret),
    )
    assert result.failure_count == 3
    for q in result.quarantined:
        dumped = q.model_dump_json()
        assert sensitive_handle not in dumped
        assert sensitive_token not in dumped
        assert sensitive_secret not in dumped
        assert "not-a-valid-timestamp" not in dumped
        assert q.error_code
        assert q.error_category


def test_deterministic_fallback_id_no_silent_dedup_and_no_input_mutation() -> None:
    fallback_rec = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "timestamp": "2026-12-14T10:36:15Z",
            "developer_handle": "dev_001",
            "event_type": "slack_mention",
        },
    )
    snapshot = copy.deepcopy(fallback_rec.payload)

    # Repeated identical records must not be silently deduplicated
    result = normalize_batch([fallback_rec, fallback_rec], hmac_secret=_SECRET)
    assert result.total_count == 2
    assert result.success_count == 2
    assert result.events[0].event_id == result.events[1].event_id
    assert result.events[0].event_id.startswith("slack_sim:sha256_")
    assert fallback_rec.payload == snapshot

    # Validated events remain immutable
    with pytest.raises(Exception):
        result.events[0].source = "cicd_sim"  # type: ignore[misc]


def test_unexpected_programming_error_is_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("Unexpected bug in mapper")

    monkeypatch.setattr("processing.normalizer.map_source_record", boom)
    with pytest.raises(RuntimeError, match="Unexpected bug in mapper"):
        normalize_batch([_github_record()], hmac_secret=_SECRET)


def test_batch_result_collections_are_immutable_and_serialize_as_arrays() -> None:
    bad_rec = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={"developer_handle": "dev_001", "event_type": "slack_mention"},
    )
    result = normalize_batch([_github_record(), bad_rec], hmac_secret=_SECRET)

    assert isinstance(result.events, tuple)
    assert isinstance(result.quarantined, tuple)
    with pytest.raises(AttributeError):
        result.events.append(_github_record())  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        result.events.clear()  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        result.quarantined.append(result.quarantined[0])  # type: ignore[attr-defined]
    with pytest.raises(AttributeError):
        result.quarantined.clear()  # type: ignore[attr-defined]

    assert result.total_count == result.success_count + result.failure_count == 2

    dumped = result.model_dump()
    assert type(dumped["events"]) is list
    assert type(dumped["quarantined"]) is list

    parsed_json = json.loads(result.model_dump_json())
    assert type(parsed_json["events"]) is list
    assert type(parsed_json["quarantined"]) is list
    assert len(parsed_json["events"]) == 1
    assert len(parsed_json["quarantined"]) == 1


@pytest.mark.parametrize(
    ("source_meta", "expect_valid"),
    [
        ("OMIT", True),
        (None, True),
        ({"resource_type": "events"}, True),
        ([], False),
        ("", False),
        (0, False),
        (False, False),
    ],
)
def test_coerce_raw_record_source_metadata_validation(
    source_meta: Any, expect_valid: bool
) -> None:
    item: dict[str, Any] = {
        "source": "gh_archive",
        "provenance_type": "real_historical",
        "is_simulated": False,
        "payload": {
            "id": "39812044512",
            "type": "PushEvent",
            "actor": {"login": "archive_dev"},
            "repo": {"name": "o/r"},
            "created_at": "2026-12-13T15:22:10Z",
        },
    }
    if source_meta != "OMIT":
        item["source_metadata"] = source_meta

    result = normalize_batch([item], hmac_secret=_SECRET)
    if expect_valid:
        assert result.success_count == 1
        assert result.failure_count == 0
    else:
        assert result.success_count == 0
        assert result.failure_count == 1
        assert result.quarantined[0].error_category == "malformed_record_error"
        assert result.quarantined[0].error_code == "MALFORMED_RECORD"


def test_gh_archive_raw_source_record_and_mutated_record_revalidation() -> None:
    assert PROVENANCE_MAP["gh_archive"] == ("real_historical", False)

    valid_gh_archive = RawSourceRecord(
        source="gh_archive",
        provenance_type="real_historical",
        is_simulated=False,
        payload={
            "id": "39812044512",
            "type": "PullRequestEvent",
            "actor": {"login": "archive_dev"},
            "repo": {"name": "example-org/example-repo"},
            "created_at": "2026-12-13T15:22:10Z",
        },
        source_metadata={"resource_type": "events"},
    )
    snapshot_payload = copy.deepcopy(valid_gh_archive.payload)
    snapshot_meta = copy.deepcopy(valid_gh_archive.source_metadata)

    # 1-2. Valid GH Archive RawSourceRecord normalizes cleanly without mutating caller object
    ok_res = normalize_batch([valid_gh_archive], hmac_secret=_SECRET)
    assert ok_res.success_count == 1
    assert ok_res.events[0].event_id == "gh_archive:39812044512"
    assert ok_res.events[0].provenance_type == "real_historical"
    assert ok_res.events[0].is_simulated is False
    assert valid_gh_archive.payload == snapshot_payload
    assert valid_gh_archive.source_metadata == snapshot_meta

    # 3. Invalid GH Archive provenance rejected
    bad_gh_prov = RawSourceRecord(
        source="gh_archive",
        provenance_type="real_api",
        is_simulated=False,
        payload=valid_gh_archive.payload,
    )

    # 4. Mutated unsupported source
    mutated_source = _github_record("301", "octocat")
    mutated_source.source = "unsupported_src"  # type: ignore[assignment]

    # 5. Mutated invalid provenance
    mutated_prov = _github_record("302", "octocat")
    mutated_prov.is_simulated = True

    # 6. Mutated invalid payload and invalid source_metadata
    mutated_payload = _github_record("303", "octocat")
    mutated_payload.payload = ["not", "a", "dict"]  # type: ignore[assignment]

    mutated_meta = _github_record("304", "octocat")
    mutated_meta.source_metadata = "bad_meta"  # type: ignore[assignment]

    res = normalize_batch(
        [bad_gh_prov, mutated_source, mutated_prov, mutated_payload, mutated_meta],
        hmac_secret=_SECRET,
    )
    assert res.success_count == 0
    assert res.failure_count == 5
    assert [q.error_category for q in res.quarantined] == [
        "provenance_error",
        "source_mapping_error",
        "provenance_error",
        "malformed_record_error",
        "malformed_record_error",
    ]
    assert res.quarantined[1].source is None


def test_coerce_raw_record_preserves_extracted_at_and_rejects_invalid_keys_or_timestamps() -> None:
    custom_dt = datetime(2026, 12, 10, 8, 30, 0, tzinfo=timezone.utc)

    # Preserves extracted_at_utc from existing RawSourceRecord
    rec_with_ts = RawSourceRecord(
        source="gh_archive",
        provenance_type="real_historical",
        is_simulated=False,
        extracted_at_utc=custom_dt,
        payload={"id": "1", "nested": {"k": [1, 2]}},
        source_metadata={"resource_type": "events"},
    )
    coerced = _coerce_raw_record(rec_with_ts)
    assert coerced.extracted_at_utc == custom_dt
    # Mutating coerced nested payload does not mutate caller's original object
    coerced.payload["nested"]["k"].append(3)
    assert rec_with_ts.payload["nested"]["k"] == [1, 2]

    # Preserves explicit extracted_at_utc in mapping envelope
    coerced_map = _coerce_raw_record(
        {
            "source": "gh_archive",
            "extracted_at_utc": "2026-12-10T08:30:00Z",
            "payload": {"id": "2"},
        }
    )
    assert coerced_map.extracted_at_utc == custom_dt

    # Missing extracted_at_utc uses default utc_now
    coerced_default = _coerce_raw_record({"source": "gh_archive", "payload": {"id": "3"}})
    assert coerced_default.extracted_at_utc.tzinfo == timezone.utc

    # Non-string keys in payload/source_metadata and invalid extracted_at_utc are quarantined
    bad_payload_key = {"source": "gh_archive", "payload": {123: "bad_key"}}
    bad_meta_key = {
        "source": "gh_archive",
        "payload": {"id": "4"},
        "source_metadata": {456: "bad_meta_key"},
    }
    bad_extracted_at = {
        "source": "gh_archive",
        "extracted_at_utc": "not-a-timestamp",
        "payload": {"id": "5"},
    }
    res = normalize_batch([bad_payload_key, bad_meta_key, bad_extracted_at], hmac_secret=_SECRET)
    assert res.success_count == 0
    assert res.failure_count == 3
    assert [q.error_category for q in res.quarantined] == [
        "malformed_record_error",
        "malformed_record_error",
        "malformed_record_error",
    ]


def test_normalize_batch_quarantines_duration_overflow_and_continues() -> None:
    overflow_rec = RawSourceRecord(
        source="ide_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "developer_handle": "dev_001",
            "event_type": "ide_active",
            "timestamp": "2026-12-14T09:00:00Z",
            "duration_seconds": 10**400,
        },
    )
    valid_after = _github_record("999", "octocat")

    res = normalize_batch([overflow_rec, valid_after], hmac_secret=_SECRET)
    assert res.total_count == 2
    assert res.success_count == 1
    assert res.failure_count == 1
    assert res.quarantined[0].record_index == 0
    assert res.quarantined[0].error_category == "source_mapping_error"
    assert res.events[0].event_id == "github_api:events:999"
