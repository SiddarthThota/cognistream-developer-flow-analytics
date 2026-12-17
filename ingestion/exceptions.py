"""Custom exceptions for CogniStream source ingestion."""

from __future__ import annotations


class IngestionError(Exception):
    """Base exception for all ingestion connector errors."""


class SourceConfigurationError(IngestionError):
    """Raised when connector configuration or target parameters are invalid."""


class SourceUnavailableError(IngestionError):
    """Raised when a local or remote source cannot be reached or is missing."""


class SourceAPIError(IngestionError):
    """Raised when a source HTTP API returns an unexpected error response."""

    def __init__(self, message: str, *, source: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.source = source
        self.status_code = status_code


class RateLimitExceededError(SourceAPIError):
    """Raised when an upstream API rate limit is exhausted."""

    def __init__(
        self,
        message: str,
        *,
        source: str,
        status_code: int | None = 403,
        reset_at: int | None = None,
    ) -> None:
        super().__init__(message, source=source, status_code=status_code)
        self.reset_at = reset_at


class FixtureValidationError(IngestionError):
    """Raised when a simulation fixture file is missing, unreadable, or malformed."""
