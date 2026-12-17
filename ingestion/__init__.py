"""CogniStream Day 4 source connector package."""

from ingestion.activitywatch import ActivityWatchClient, ActivityWatchConnector
from ingestion.base import (
    PROVENANCE_MAP,
    BaseConnector,
    ExtractionResult,
    RawSourceRecord,
)
from ingestion.config import IngestionSettings
from ingestion.exceptions import (
    FixtureValidationError,
    IngestionError,
    RateLimitExceededError,
    SourceAPIError,
    SourceConfigurationError,
    SourceUnavailableError,
)
from ingestion.fixtures import FixtureLoaderConnector
from ingestion.github import GitHubClient, GitHubConnector

__all__ = [
    "ActivityWatchClient",
    "ActivityWatchConnector",
    "BaseConnector",
    "ExtractionResult",
    "FixtureLoaderConnector",
    "FixtureValidationError",
    "GitHubClient",
    "GitHubConnector",
    "IngestionError",
    "IngestionSettings",
    "PROVENANCE_MAP",
    "RateLimitExceededError",
    "RawSourceRecord",
    "SourceAPIError",
    "SourceConfigurationError",
    "SourceUnavailableError",
]
