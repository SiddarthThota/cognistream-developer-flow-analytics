"""GitHub REST API connector package."""

from ingestion.github.client import GitHubClient
from ingestion.github.connector import GitHubConnector

__all__ = ["GitHubClient", "GitHubConnector"]
