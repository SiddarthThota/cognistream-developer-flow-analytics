"""Base connector contracts and provenance-aware extraction envelopes."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, Field

SourceName = Literal[
    "github_api",
    "activitywatch",
    "gh_archive",
    "ide_sim",
    "slack_sim",
    "cicd_sim",
]
ProvenanceType = Literal["real_api", "real_local", "real_historical", "simulated_fixture"]

PROVENANCE_MAP: dict[SourceName, tuple[ProvenanceType, bool]] = {
    "github_api": ("real_api", False),
    "activitywatch": ("real_local", False),
    "gh_archive": ("real_historical", False),
    "ide_sim": ("simulated_fixture", True),
    "slack_sim": ("simulated_fixture", True),
    "cicd_sim": ("simulated_fixture", True),
}


def utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


class RawSourceRecord(BaseModel):
    """Raw extracted payload wrapped with Day 4 provenance metadata for Day 5 normalization."""

    source: SourceName
    provenance_type: ProvenanceType
    is_simulated: bool
    extracted_at_utc: datetime = Field(default_factory=utc_now)
    payload: dict[str, Any]
    source_metadata: dict[str, Any] = Field(default_factory=dict)


class ExtractionResult(BaseModel):
    """Result envelope returned by every Day 4 source connector."""

    source: SourceName
    provenance_type: ProvenanceType
    is_simulated: bool
    available: bool
    records: list[RawSourceRecord] = Field(default_factory=list)
    status_message: str = ""
    metadata: dict[str, Any] = Field(default_factory=dict)


class BaseConnector(ABC):
    """Abstract interface for all CogniStream source connectors."""

    source: SourceName

    @abstractmethod
    def extract(self, **kwargs: Any) -> ExtractionResult:
        """Extract raw payloads from the configured source."""
