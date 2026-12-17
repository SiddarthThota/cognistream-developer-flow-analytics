"""Deterministic JSON and NDJSON loader for simulated CogniStream fixtures."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Literal

from ingestion.base import (
    PROVENANCE_MAP,
    BaseConnector,
    ExtractionResult,
    RawSourceRecord,
)
from ingestion.config import IngestionSettings
from ingestion.exceptions import FixtureValidationError, SourceConfigurationError

SimulatedSourceName = Literal["ide_sim", "slack_sim", "cicd_sim"]
ALLOWED_SIMULATED_SOURCES: frozenset[str] = frozenset({"ide_sim", "slack_sim", "cicd_sim"})


class FixtureLoaderConnector(BaseConnector):
    """Loads deterministic JSON/NDJSON fixtures for simulated developer events."""

    def __init__(
        self,
        source: SimulatedSourceName,
        settings: IngestionSettings | None = None,
    ) -> None:
        if source not in ALLOWED_SIMULATED_SOURCES:
            raise SourceConfigurationError(
                f"Source '{source}' is not a valid simulated fixture source."
            )
        self.source: SimulatedSourceName = source
        self.settings = settings or IngestionSettings()

    def _resolve_fixture_path(self, fixture_path: Path | str | None) -> Path:
        if fixture_path is not None:
            candidate = Path(fixture_path)
            if not candidate.is_absolute():
                return Path.cwd() / candidate
            return candidate

        source_dir = self.settings.fixtures_dir / self.source
        if not source_dir.exists() or not source_dir.is_dir():
            raise FixtureValidationError(
                f"Fixture directory not found for source '{self.source}': {source_dir}"
            )
        candidates = sorted(
            p
            for p in source_dir.iterdir()
            if p.is_file() and p.suffix.lower() in {".json", ".ndjson", ".jsonl"}
        )
        if not candidates:
            raise FixtureValidationError(
                f"No .json/.ndjson fixture files found in {source_dir}"
            )
        return candidates[0]

    @staticmethod
    def _parse_json_file(path: Path, raw_text: str) -> list[dict[str, Any]]:
        if not raw_text.strip():
            return []
        try:
            parsed = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            raise FixtureValidationError(
                f"Malformed JSON in fixture '{path}': {exc}"
            ) from exc

        if isinstance(parsed, dict):
            return [parsed]
        if not isinstance(parsed, list):
            raise FixtureValidationError(
                f"Fixture '{path}' must contain a JSON array or object, got {type(parsed).__name__}."
            )

        records: list[dict[str, Any]] = []
        for idx, item in enumerate(parsed):
            if not isinstance(item, dict):
                raise FixtureValidationError(
                    f"Fixture '{path}' element at index {idx} must be a JSON object, "
                    f"got {type(item).__name__}."
                )
            records.append(item)
        return records

    @staticmethod
    def _parse_ndjson_file(path: Path, raw_text: str) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        for line_num, line in enumerate(raw_text.splitlines(), start=1):
            stripped = line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped)
            except json.JSONDecodeError as exc:
                raise FixtureValidationError(
                    f"Malformed NDJSON in fixture '{path}' at line {line_num}: {exc}"
                ) from exc
            if not isinstance(item, dict):
                raise FixtureValidationError(
                    f"Fixture '{path}' line {line_num} must be a JSON object, "
                    f"got {type(item).__name__}."
                )
            records.append(item)
        return records

    def extract(self, *, fixture_path: Path | str | None = None) -> ExtractionResult:
        """Read and validate a simulated JSON or NDJSON fixture file."""
        provenance_type, is_simulated = PROVENANCE_MAP[self.source]
        # Defensive invariant: simulated loaders must never label data as real.
        if provenance_type != "simulated_fixture" or not is_simulated:
            raise SourceConfigurationError(
                f"Invalid provenance configuration for simulated source '{self.source}'."
            )

        resolved_path = self._resolve_fixture_path(fixture_path)
        if not resolved_path.exists() or not resolved_path.is_file():
            raise FixtureValidationError(f"Fixture file does not exist: {resolved_path}")

        try:
            raw_text = resolved_path.read_text(encoding="utf-8")
        except OSError as exc:
            raise FixtureValidationError(
                f"Unable to read fixture file '{resolved_path}': {exc}"
            ) from exc

        suffix = resolved_path.suffix.lower()
        if suffix in {".ndjson", ".jsonl"}:
            raw_items = self._parse_ndjson_file(resolved_path, raw_text)
        elif suffix == ".json":
            raw_items = self._parse_json_file(resolved_path, raw_text)
        else:
            raise FixtureValidationError(
                f"Unsupported fixture extension '{suffix}' for '{resolved_path}'."
            )

        records = [
            RawSourceRecord(
                source=self.source,
                provenance_type=provenance_type,
                is_simulated=True,
                payload=dict(item),
                source_metadata={"fixture_file": resolved_path.name},
            )
            for item in raw_items
        ]

        return ExtractionResult(
            source=self.source,
            provenance_type=provenance_type,
            is_simulated=True,
            available=True,
            records=records,
            status_message=(
                f"Loaded {len(records)} simulated '{self.source}' records from {resolved_path.name}."
            ),
            metadata={"fixture_path": str(resolved_path), "record_count": len(records)},
        )
