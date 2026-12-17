"""Offline unit tests for simulation fixture loaders (ide_sim, slack_sim, cicd_sim)."""

from __future__ import annotations

from pathlib import Path

import pytest

from ingestion.exceptions import FixtureValidationError, SourceConfigurationError
from ingestion.fixtures import FixtureLoaderConnector


@pytest.mark.parametrize("source_name", ["ide_sim", "slack_sim", "cicd_sim"])
def test_load_default_json_fixtures_and_preserve_provenance(
    source_name: str,
) -> None:
    connector = FixtureLoaderConnector(source_name)  # type: ignore[arg-type]
    result = connector.extract()

    assert result.source == source_name
    assert result.provenance_type == "simulated_fixture"
    assert result.is_simulated is True
    assert result.available is True
    assert len(result.records) >= 1
    for record in result.records:
        assert record.source == source_name
        assert record.provenance_type == "simulated_fixture"
        assert record.is_simulated is True


def test_load_valid_ndjson_fixture_preserves_metadata(tmp_path: Path) -> None:
    ndjson_file = tmp_path / "slack_events.ndjson"
    ndjson_file.write_text(
        '{"fixture_id": "s1", "channel_type": "dm", "simulated": false}\n'
        '{"fixture_id": "s2", "channel_type": "public_channel"}\n',
        encoding="utf-8",
    )

    connector = FixtureLoaderConnector("slack_sim")
    result = connector.extract(fixture_path=ndjson_file)

    assert len(result.records) == 2
    assert result.records[0].is_simulated is True
    assert result.records[0].provenance_type == "simulated_fixture"
    assert result.records[0].payload["channel_type"] == "dm"
    assert result.records[1].payload["fixture_id"] == "s2"


def test_empty_json_and_ndjson_fixtures_return_zero_records(tmp_path: Path) -> None:
    empty_json = tmp_path / "empty.json"
    empty_json.write_text("[]", encoding="utf-8")
    empty_ndjson = tmp_path / "empty.ndjson"
    empty_ndjson.write_text("\n\n", encoding="utf-8")

    connector = FixtureLoaderConnector("cicd_sim")
    res_json = connector.extract(fixture_path=empty_json)
    res_ndjson = connector.extract(fixture_path=empty_ndjson)

    assert res_json.available is True
    assert res_json.records == []
    assert res_ndjson.available is True
    assert res_ndjson.records == []


def test_malformed_json_and_ndjson_raise_fixture_validation_error(tmp_path: Path) -> None:
    bad_json = tmp_path / "bad.json"
    bad_json.write_text('[{"id": 1},', encoding="utf-8")

    bad_ndjson = tmp_path / "bad.ndjson"
    bad_ndjson.write_text('{"id": 1}\n{bad-line}\n', encoding="utf-8")

    connector = FixtureLoaderConnector("ide_sim")
    with pytest.raises(FixtureValidationError):
        connector.extract(fixture_path=bad_json)

    with pytest.raises(FixtureValidationError, match="line 2"):
        connector.extract(fixture_path=bad_ndjson)


def test_missing_fixture_file_raises_fixture_validation_error(tmp_path: Path) -> None:
    connector = FixtureLoaderConnector("slack_sim")
    with pytest.raises(FixtureValidationError):
        connector.extract(fixture_path=tmp_path / "does_not_exist.json")


def test_non_simulated_source_rejected_by_fixture_loader() -> None:
    with pytest.raises(SourceConfigurationError):
        FixtureLoaderConnector("github_api")  # type: ignore[arg-type]
