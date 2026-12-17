"""GitHub REST API source connector."""

from __future__ import annotations

from typing import Any, Literal

from ingestion.base import (
    PROVENANCE_MAP,
    BaseConnector,
    ExtractionResult,
    RawSourceRecord,
)
from ingestion.config import IngestionSettings
from ingestion.exceptions import SourceConfigurationError
from ingestion.github.client import GitHubClient

GitHubResourceType = Literal["events", "commits", "pulls", "user_events"]


class GitHubConnector(BaseConnector):
    """Extracts raw public GitHub activity payloads for Day 5 normalization."""

    source = "github_api"

    def __init__(
        self,
        settings: IngestionSettings | None = None,
        *,
        client: GitHubClient | None = None,
    ) -> None:
        self.settings = settings or IngestionSettings()
        self.client = client or GitHubClient(
            base_url=self.settings.github_api_base_url,
            token=self.settings.github_token,
            timeout_seconds=self.settings.github_timeout_seconds,
            max_pages=self.settings.github_max_pages,
            per_page=self.settings.github_per_page,
        )

    @staticmethod
    def _resolve_endpoint(
        *,
        repo: str | None,
        username: str | None,
        resource_type: GitHubResourceType,
    ) -> tuple[str, dict[str, Any]]:
        if resource_type == "user_events":
            if not username or not username.strip():
                raise SourceConfigurationError(
                    "username is required when resource_type='user_events'."
                )
            return f"users/{username.strip()}/events/public", {}

        if not repo or "/" not in repo or repo.count("/") != 1:
            raise SourceConfigurationError(
                "repo must be in 'owner/repo' format for repository endpoints."
            )
        owner, name = (part.strip() for part in repo.split("/", 1))
        if not owner or not name:
            raise SourceConfigurationError(
                "repo must contain non-empty owner and repository names."
            )

        if resource_type == "events":
            return f"repos/{owner}/{name}/events", {}
        if resource_type == "commits":
            return f"repos/{owner}/{name}/commits", {}
        if resource_type == "pulls":
            return f"repos/{owner}/{name}/pulls", {"state": "all"}
        raise SourceConfigurationError(f"Unsupported GitHub resource_type: {resource_type}")

    def extract(
        self,
        *,
        repo: str | None = None,
        username: str | None = None,
        resource_type: GitHubResourceType = "events",
    ) -> ExtractionResult:
        """Extract raw payloads from GitHub REST API without normalization."""
        provenance_type, is_simulated = PROVENANCE_MAP[self.source]
        endpoint, params = self._resolve_endpoint(
            repo=repo,
            username=username,
            resource_type=resource_type,
        )
        items, client_meta = self.client.fetch_paginated(endpoint, params=params)

        records = [
            RawSourceRecord(
                source=self.source,
                provenance_type=provenance_type,
                is_simulated=is_simulated,
                payload=item,
                source_metadata={
                    "endpoint": endpoint,
                    "resource_type": resource_type,
                    "repository": repo,
                },
            )
            for item in items
        ]

        return ExtractionResult(
            source=self.source,
            provenance_type=provenance_type,
            is_simulated=is_simulated,
            available=True,
            records=records,
            status_message=f"Extracted {len(records)} GitHub {resource_type} records.",
            metadata={"endpoint": endpoint, "resource_type": resource_type, **client_meta},
        )
