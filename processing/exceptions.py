"""Custom exceptions for CogniStream normalization and processing."""

from __future__ import annotations


class NormalizationError(Exception):
    """Base exception for Day 5 event normalization and validation errors."""


class TimestampValidationError(NormalizationError):
    """Raised when an event timestamp is missing, malformed, or timezone-naive."""


class SourceMappingError(NormalizationError):
    """Raised when a raw source payload cannot be mapped safely."""


class ProvenanceError(NormalizationError):
    """Raised when source/provenance_type/is_simulated values contradict the matrix."""


class SchemaValidationError(NormalizationError):
    """Raised when a normalized record violates the unified event schema."""
