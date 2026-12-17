"""GitHub REST API HTTP client with bounded pagination and rate-limit safety."""

from __future__ import annotations

import logging
import re
from typing import Any
from urllib.parse import urlparse

import httpx
from pydantic import SecretStr

from ingestion.exceptions import (
    RateLimitExceededError,
    SourceAPIError,
    SourceUnavailableError,
)

logger = logging.getLogger(__name__)

_NEXT_LINK_RE = re.compile(r'<([^>]+)>;\s*rel="next"')


class GitHubClient:
    """Bounded, rate-limit-aware HTTP client for the GitHub REST API."""

    def __init__(
        self,
        *,
        base_url: str = "https://api.github.com",
        token: SecretStr | None = None,
        timeout_seconds: float = 10.0,
        max_pages: int = 3,
        per_page: int = 30,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._token = token
        self.timeout_seconds = timeout_seconds
        self.max_pages = max_pages
        self.per_page = per_page
        self._transport = transport

    def _build_headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": "CogniStream-Ingestion/0.1",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if self._token is not None:
            secret = self._token.get_secret_value().strip()
            if secret:
                headers["Authorization"] = f"Bearer {secret}"
        return headers

    @staticmethod
    def _parse_int_header(headers: httpx.Headers, name: str) -> int | None:
        raw = headers.get(name)
        if raw is None:
            return None
        try:
            return int(raw)
        except ValueError:
            return None

    @staticmethod
    def _extract_next_url(link_header: str | None) -> str | None:
        if not link_header:
            return None
        match = _NEXT_LINK_RE.search(link_header)
        return match.group(1) if match else None

    def _validate_pagination_url(self, next_url: str) -> str:
        """Ensure pagination URLs use HTTPS and match the configured base URL origin."""
        parsed_base = urlparse(self.base_url)
        parsed_next = urlparse(next_url)

        base_host = (parsed_base.hostname or "").lower()
        base_port = parsed_base.port or 443
        next_host = (parsed_next.hostname or "").lower()
        next_port = parsed_next.port or 443

        if (
            parsed_next.scheme.lower() != "https"
            or parsed_next.username is not None
            or parsed_next.password is not None
            or not next_host
            or next_host != base_host
            or next_port != base_port
        ):
            raise SourceAPIError(
                "Rejected unsafe or cross-origin GitHub pagination URL.",
                source="github_api",
            )
        return next_url

    def _check_rate_limit(self, response: httpx.Response) -> None:
        remaining = self._parse_int_header(response.headers, "X-RateLimit-Remaining")
        reset_at = self._parse_int_header(response.headers, "X-RateLimit-Reset")

        if response.status_code in (403, 429) and (remaining == 0 or response.status_code == 429):
            raise RateLimitExceededError(
                "GitHub API rate limit exhausted; stopping without retry.",
                source="github_api",
                status_code=response.status_code,
                reset_at=reset_at,
            )

        if response.is_success and remaining == 0:
            logger.warning(
                "GitHub API rate limit reached 0 remaining (reset_at=%s).",
                reset_at,
            )

    def fetch_paginated(
        self,
        endpoint: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        """Fetch up to `max_pages` from a GitHub list endpoint."""
        url: str | None = f"{self.base_url}/{endpoint.lstrip('/')}"
        query: dict[str, Any] | None = {"per_page": self.per_page, **(params or {})}
        items: list[dict[str, Any]] = []
        pages_fetched = 0
        last_rate_remaining: int | None = None
        last_rate_limit: int | None = None
        truncated_by_page_limit = False

        with httpx.Client(
            headers=self._build_headers(),
            timeout=self.timeout_seconds,
            transport=self._transport,
        ) as client:
            while url is not None and pages_fetched < self.max_pages:
                logger.info(
                    "Fetching GitHub endpoint=%s page=%d authenticated=%s",
                    endpoint,
                    pages_fetched + 1,
                    self._token is not None,
                )
                try:
                    response = client.get(url, params=query)
                except httpx.TimeoutException as exc:
                    raise SourceUnavailableError(
                        f"GitHub API request timed out for {endpoint}: {exc}"
                    ) from exc
                except httpx.RequestError as exc:
                    raise SourceUnavailableError(
                        f"GitHub API network error for {endpoint}: {exc}"
                    ) from exc

                self._check_rate_limit(response)

                if response.status_code >= 400:
                    raise SourceAPIError(
                        f"GitHub API returned HTTP {response.status_code} for {endpoint}.",
                        source="github_api",
                        status_code=response.status_code,
                    )

                try:
                    payload = response.json()
                except ValueError as exc:
                    raise SourceAPIError(
                        f"GitHub API returned invalid JSON for {endpoint}.",
                        source="github_api",
                        status_code=response.status_code,
                    ) from exc

                if not isinstance(payload, list):
                    raise SourceAPIError(
                        f"Expected list payload from GitHub endpoint {endpoint}.",
                        source="github_api",
                        status_code=response.status_code,
                    )

                dict_items = [item for item in payload if isinstance(item, dict)]
                items.extend(dict_items)
                pages_fetched += 1
                last_rate_remaining = self._parse_int_header(
                    response.headers, "X-RateLimit-Remaining"
                )
                last_rate_limit = self._parse_int_header(
                    response.headers, "X-RateLimit-Limit"
                )

                next_url = self._extract_next_url(response.headers.get("Link"))
                if next_url is None:
                    url = None
                elif pages_fetched >= self.max_pages:
                    truncated_by_page_limit = True
                    url = None
                elif last_rate_remaining == 0:
                    raise RateLimitExceededError(
                        "GitHub API rate limit exhausted after page fetch; stopping pagination.",
                        source="github_api",
                        status_code=response.status_code,
                        reset_at=self._parse_int_header(
                            response.headers, "X-RateLimit-Reset"
                        ),
                    )
                else:
                    url = self._validate_pagination_url(next_url)
                    query = None  # `Link` next URL already includes query parameters

        meta = {
            "pages_fetched": pages_fetched,
            "max_pages": self.max_pages,
            "truncated_by_page_limit": truncated_by_page_limit,
            "rate_limit": last_rate_limit,
            "rate_limit_remaining": last_rate_remaining,
            "authenticated": self._token is not None,
        }
        return items, meta
