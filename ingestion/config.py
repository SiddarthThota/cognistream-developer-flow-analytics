"""Environment-backed configuration for CogniStream ingestion connectors."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class IngestionSettings(BaseSettings):
    """Typed settings loaded from environment variables or optional `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="development")
    log_level: str = Field(default="INFO")
    data_mode: Literal["real", "simulated", "hybrid"] = Field(default="hybrid")

    # GitHub REST API settings
    github_api_base_url: str = Field(default="https://api.github.com")
    github_token: SecretStr | None = Field(default=None)
    github_timeout_seconds: float = Field(default=10.0, gt=0.0)
    github_max_pages: int = Field(default=3, ge=1, le=10)
    github_per_page: int = Field(default=30, ge=1, le=100)

    # ActivityWatch local API settings
    activitywatch_url: str = Field(default="http://localhost:5600")
    activitywatch_timeout_seconds: float = Field(default=3.0, gt=0.0)

    # Privacy & pseudonymization (requires a randomly generated high-entropy secret >= 32 chars)
    pseudonym_hmac_key: SecretStr | None = Field(default=None)

    # Simulation fixture root directory
    fixtures_dir: Path = Field(default=Path("data/fixtures"))

    @field_validator("github_token", "pseudonym_hmac_key", mode="before")
    @classmethod
    def _empty_or_placeholder_token_is_none(cls, value: object) -> object:
        """Treat blank strings or `.env.example` placeholder text as no token."""
        raw = value.get_secret_value() if isinstance(value, SecretStr) else value
        if isinstance(raw, str):
            stripped = raw.strip()
            if not stripped or stripped.startswith("replace_with_"):
                return None
        return value

    @field_validator("pseudonym_hmac_key", mode="after")
    @classmethod
    def _validate_hmac_key_length(cls, value: SecretStr | None) -> SecretStr | None:
        """Reject configured non-placeholder HMAC secrets shorter than 32 characters."""
        if value is None:
            return None
        if len(value.get_secret_value().strip()) < 32:
            raise ValueError(
                "PSEUDONYM_HMAC_KEY must be a high-entropy secret of at least 32 characters."
            )
        return value
