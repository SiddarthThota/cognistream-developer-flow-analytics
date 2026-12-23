"""Offline unit tests for `processing.transformer`."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import polars as pl
import pytest

from ingestion.base import RawSourceRecord
from processing import (
    CleanedEventsResult,
    SchemaValidationError,
    UNIFIED_EVENT_POLARS_SCHEMA,
    events_to_polars,
    split_by_provenance,
    transform_raw_records,
)
from processing.identity import pseudonymize_developer
from processing.models import UnifiedEvent

TEST_HMAC_KEY = "unit-test-transformer-hmac-secret-at-least-32-chars!"


def _sim_slack_record(
    fixture_id: str,
    timestamp: str = "2026-12-23T10:00:00Z",
    *,
    developer_handle: str = "dev_001",
    application: str | None = "slack",
    repository: str | None = None,
    event_type: str = "slack_mention",
    extra_meta: dict[str, Any] | None = None,
) -> RawSourceRecord:
    payload: dict[str, Any] = {
        "fixture_id": fixture_id,
        "timestamp": timestamp,
        "developer_handle": developer_handle,
        "application": application,
        "repository": repository,
        "event_type": event_type,
    }
    if extra_meta:
        payload.update(extra_meta)
    return RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload=payload,
    )


def _real_github_record(
    event_id: str,
    timestamp: str = "2026-12-23T09:00:00Z",
    *,
    login: str = "octocat_test",
    repo_name: str = "SiddarthThota/cognistream-developer-flow-analytics",
) -> RawSourceRecord:
    return RawSourceRecord(
        source="github_api",
        provenance_type="real_api",
        is_simulated=False,
        payload={
            "id": event_id,
            "type": "PushEvent",
            "actor": {"login": login},
            "repo": {"name": repo_name},
            "created_at": timestamp,
        },
        source_metadata={"resource_type": "events"},
    )


def _assert_invariants(result: CleanedEventsResult) -> None:
    assert result.total_count == result.valid_count + result.quarantined_count
    assert result.valid_count == result.unique_count + result.duplicates_collapsed
    assert result.unique_count == result.real_count + result.simulated_count


def test_empty_input_returns_zero_stats_and_exact_schema() -> None:
    result = transform_raw_records([], hmac_secret=TEST_HMAC_KEY)
    assert isinstance(result, CleanedEventsResult)
    assert result.dataframe.height == 0
    assert dict(result.dataframe.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    assert result.quarantined == ()
    assert result.total_count == 0
    assert result.valid_count == 0
    assert result.unique_count == 0
    assert result.quarantined_count == 0
    assert result.duplicates_collapsed == 0
    assert result.real_count == 0
    assert result.simulated_count == 0
    _assert_invariants(result)


def test_single_and_multiple_valid_records_from_generator() -> None:
    gen = (
        rec
        for rec in [
            _sim_slack_record("s2", "2026-12-23T10:05:00+05:30"),
            _sim_slack_record("s1", "2026-12-23T04:00:00Z"),
        ]
    )
    result = transform_raw_records(gen, hmac_secret=TEST_HMAC_KEY)
    assert result.total_count == 2
    assert result.valid_count == 2
    assert result.unique_count == 2
    assert result.quarantined_count == 0
    assert result.duplicates_collapsed == 0
    assert result.real_count == 0
    assert result.simulated_count == 2
    assert dict(result.dataframe.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    assert result.dataframe["event_id"].to_list() == ["slack_sim:s1", "slack_sim:s2"]
    assert result.dataframe["timestamp"].dtype == pl.Datetime("us", "UTC")
    _assert_invariants(result)


def test_mixed_provenance_and_split_by_provenance() -> None:
    records = [
        _real_github_record("gh_1", "2026-12-23T09:00:00Z", login="real_user"),
        _sim_slack_record("sim_1", "2026-12-23T10:00:00Z", developer_handle="sim_user"),
        _sim_slack_record("sim_2", "2026-12-23T11:00:00Z", developer_handle="sim_user"),
    ]
    result = transform_raw_records(records, hmac_secret=TEST_HMAC_KEY)
    _assert_invariants(result)
    assert result.real_count == 1
    assert result.simulated_count == 2

    real_df, sim_df = split_by_provenance(result.dataframe)
    assert dict(real_df.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    assert dict(sim_df.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    assert real_df["event_id"].to_list() == ["github_api:events:gh_1"]
    assert real_df["is_simulated"].to_list() == [False]
    assert sim_df["event_id"].to_list() == ["slack_sim:sim_1", "slack_sim:sim_2"]
    assert sim_df["is_simulated"].to_list() == [True, True]


def test_real_only_and_simulated_only_split_preserve_empty_schema() -> None:
    real_only = transform_raw_records([_real_github_record("gh_only")], hmac_secret=TEST_HMAC_KEY)
    r_df, s_df = split_by_provenance(real_only.dataframe)
    assert r_df.height == 1
    assert s_df.height == 0
    assert dict(s_df.schema) == UNIFIED_EVENT_POLARS_SCHEMA

    sim_only = transform_raw_records([_sim_slack_record("sim_only")], hmac_secret=TEST_HMAC_KEY)
    r_df2, s_df2 = split_by_provenance(sim_only.dataframe)
    assert r_df2.height == 0
    assert dict(r_df2.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    assert s_df2.height == 1

    empty_r, empty_s = split_by_provenance(pl.DataFrame(schema=UNIFIED_EVENT_POLARS_SCHEMA))
    assert empty_r.height == 0 and empty_s.height == 0
    assert dict(empty_r.schema) == UNIFIED_EVENT_POLARS_SCHEMA
    assert dict(empty_s.schema) == UNIFIED_EVENT_POLARS_SCHEMA


def test_data_preservation_verbatim_empty_strings_nulls_and_pseudonyms() -> None:
    expected_dev = pseudonymize_developer("dev_001", TEST_HMAC_KEY)
    records = [
        _sim_slack_record(
            "verbatim_1",
            application="  Slack Desktop  ",
            repository="",
            extra_meta={"channel_type": "dm", "z": 2, "a": 1},
        ),
        _sim_slack_record(
            "nulls_2",
            timestamp="2026-12-23T10:05:00Z",
            application=None,
            repository=None,
        ),
    ]
    result = transform_raw_records(records, hmac_secret=TEST_HMAC_KEY)
    df = result.dataframe
    assert df["developer_id"].to_list() == [expected_dev, expected_dev]
    # Note: Day 5 source_mapping normalizes `application` (strip/lowercase) and
    # converts blank `repository` to None; transformer.py adds no extra trimming
    # or empty-to-null conversion (verified verbatim via split_by_provenance below).
    assert df["application"].to_list() == ["slack desktop", None]
    assert df["repository"].to_list() == [None, None]
    assert df["duration_seconds"].to_list() == [None, None]
    meta_1 = df["metadata"].to_list()[0]
    assert meta_1 is not None
    parsed = json.loads(meta_1)
    assert parsed["channel_type"] == "dm"
    assert parsed["a"] == 1
    assert parsed["z"] == 2
    assert meta_1 == json.dumps(parsed, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    # Verify split_by_provenance preserves padded strings and empty strings verbatim
    padded_evt = UnifiedEvent(
        event_id="ide_sim:padded_1",
        source="ide_sim",
        provenance_type="simulated_fixture",
        event_type="ide_active",
        timestamp=datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc),
        developer_id=expected_dev,
        application="  VS Code  ",
        activity_category="coding",
        repository="",
        duration_seconds=None,
        is_simulated=True,
        metadata=None,
    )
    _, sim_split = split_by_provenance(events_to_polars([padded_evt]))
    assert sim_split["application"].to_list() == ["  VS Code  "]
    assert sim_split["repository"].to_list() == [""]


def test_identical_duplicates_collapsed_and_conflicting_duplicates_rejected() -> None:
    rec = _sim_slack_record("dup_1", "2026-12-23T10:00:00Z")
    rec_same = _sim_slack_record("dup_1", "2026-12-23T10:00:00Z")
    res = transform_raw_records([rec, rec_same], hmac_secret=TEST_HMAC_KEY)
    _assert_invariants(res)
    assert res.total_count == 2
    assert res.valid_count == 2
    assert res.unique_count == 1
    assert res.duplicates_collapsed == 1

    rec_conflict = _sim_slack_record("dup_1", "2026-12-23T10:01:00Z")
    with pytest.raises(SchemaValidationError, match="Conflicting duplicate event_id"):
        transform_raw_records([rec, rec_conflict], hmac_secret=TEST_HMAC_KEY)


def test_invalid_records_quarantined_without_leaking_raw_identity() -> None:
    records = [
        _sim_slack_record("good_1", "2026-12-23T10:00:00Z"),
        _sim_slack_record("bad_ts", "not-a-timestamp", developer_handle="secret_handle_xyz"),
        {
            "source": "slack_sim",
            "provenance_type": "real_api",  # provenance mismatch
            "is_simulated": False,
            "payload": {
                "fixture_id": "bad_prov",
                "timestamp": "2026-12-23T10:00:00Z",
                "developer_handle": "secret_handle_abc",
                "event_type": "slack_dm",
            },
        },
        "not-a-record",
    ]
    result = transform_raw_records(records, hmac_secret=TEST_HMAC_KEY)
    _assert_invariants(result)
    assert result.total_count == 4
    assert result.valid_count == 1
    assert result.unique_count == 1
    assert result.quarantined_count == 3
    q_text = " ".join(q.model_dump_json() for q in result.quarantined)
    assert "secret_handle_xyz" not in q_text
    assert "secret_handle_abc" not in q_text
    assert TEST_HMAC_KEY not in q_text


def test_split_by_provenance_rejects_schema_mismatch_and_invalid_provenance() -> None:
    wrong_cols_df = pl.DataFrame({"event_id": ["x"]})
    with pytest.raises(SchemaValidationError, match="columns"):
        split_by_provenance(wrong_cols_df)

    valid_evt = UnifiedEvent(
        event_id="ide_sim:p1",
        source="ide_sim",
        provenance_type="simulated_fixture",
        event_type="ide_active",
        timestamp=datetime(2026, 12, 23, 10, 0, 0, tzinfo=timezone.utc),
        developer_id="a" * 64,
        application="vscode",
        activity_category="coding",
        repository=None,
        duration_seconds=30.0,
        is_simulated=True,
        metadata=None,
    )
    bad_prov_df = events_to_polars([valid_evt]).with_columns(
        pl.lit(False, dtype=pl.Boolean).alias("is_simulated")
    )
    with pytest.raises(SchemaValidationError):
        split_by_provenance(bad_prov_df)


def test_missing_developer_identity_is_quarantined_safely() -> None:
    missing_dev_record = RawSourceRecord(
        source="slack_sim",
        provenance_type="simulated_fixture",
        is_simulated=True,
        payload={
            "fixture_id": "missing_dev_1",
            "timestamp": "2026-12-23T10:00:00Z",
            "application": "slack",
            "event_type": "slack_mention",
        },
    )
    blank_dev_record = _sim_slack_record(
        "blank_dev_2",
        "2026-12-23T10:05:00Z",
        developer_handle="   ",
    )
    valid_record = _sim_slack_record("valid_dev_3", "2026-12-23T10:10:00Z")

    result = transform_raw_records(
        [missing_dev_record, blank_dev_record, valid_record],
        hmac_secret=TEST_HMAC_KEY,
    )
    _assert_invariants(result)
    assert result.total_count == 3
    assert result.valid_count == 1
    assert result.unique_count == 1
    assert result.quarantined_count == 2
    assert result.real_count == 0
    assert result.simulated_count == 1
    q_text = " ".join(q.model_dump_json() for q in result.quarantined)
    assert TEST_HMAC_KEY not in q_text
    assert "dev_001" not in q_text


@pytest.mark.parametrize("bad_input", [None, 123, "not-records", b"bytes"])
def test_non_iterable_outer_input_raises_schema_validation_error(bad_input: object) -> None:
    with pytest.raises(SchemaValidationError, match="iterable"):
        transform_raw_records(bad_input, hmac_secret=TEST_HMAC_KEY)  # type: ignore[arg-type]
