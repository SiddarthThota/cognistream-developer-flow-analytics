"""Offline unit tests for the GitHub REST API connector."""

from __future__ import annotations

import logging

import httpx
import pytest
from pydantic import SecretStr

from ingestion.config import IngestionSettings
from ingestion.exceptions import (
    RateLimitExceededError,
    SourceAPIError,
    SourceConfigurationError,
    SourceUnavailableError,
)
from ingestion.github import GitHubClient, GitHubConnector


def test_github_connector_success_unauthenticated() -> None:
    captured_headers: list[httpx.Headers] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_headers.append(request.headers)
        return httpx.Response(
            200,
            json=[
                {"id": "101", "type": "PushEvent", "created_at": "2026-12-14T04:45:12Z"},
                {"id": "102", "type": "CreateEvent", "created_at": "2026-12-14T05:00:00Z"},
            ],
            headers={"X-RateLimit-Limit": "60", "X-RateLimit-Remaining": "59"},
        )

    client = GitHubClient(transport=httpx.MockTransport(handler))
    connector = GitHubConnector(client=client)
    result = connector.extract(repo="SiddarthThota/cognistream-developer-flow-analytics")

    assert result.source == "github_api"
    assert result.provenance_type == "real_api"
    assert result.is_simulated is False
    assert result.available is True
    assert len(result.records) == 2
    assert result.records[0].payload["id"] == "101"
    assert result.records[0].source_metadata["endpoint"] == (
        "repos/SiddarthThota/cognistream-developer-flow-analytics/events"
    )
    assert "Authorization" not in captured_headers[0]


def test_github_connector_optional_auth_header_and_no_token_in_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_value = "ghp_test_secret_token_do_not_log_12345"
    captured_auth: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_auth.append(request.headers.get("Authorization"))
        return httpx.Response(
            200,
            json=[{"id": "201", "type": "PushEvent"}],
            headers={"X-RateLimit-Limit": "5000", "X-RateLimit-Remaining": "4999"},
        )

    settings = IngestionSettings(github_token=SecretStr(secret_value))
    client = GitHubClient(token=settings.github_token, transport=httpx.MockTransport(handler))
    connector = GitHubConnector(settings=settings, client=client)

    with caplog.at_level(logging.INFO):
        result = connector.extract(repo="owner/repo", resource_type="commits")

    assert result.metadata["authenticated"] is True
    assert captured_auth == [f"Bearer {secret_value}"]
    assert secret_value not in caplog.text


def test_github_pagination_stops_at_max_pages() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        next_page = calls + 1
        return httpx.Response(
            200,
            json=[{"id": f"evt_{calls}"}],
            headers={
                "Link": f'<https://api.github.com/repos/o/r/events?page={next_page}>; rel="next"',
                "X-RateLimit-Remaining": "50",
            },
        )

    client = GitHubClient(max_pages=2, per_page=1, transport=httpx.MockTransport(handler))
    connector = GitHubConnector(client=client)
    result = connector.extract(repo="o/r")

    assert calls == 2
    assert len(result.records) == 2
    assert result.metadata["pages_fetched"] == 2
    assert result.metadata["truncated_by_page_limit"] is True


def test_github_rate_limit_exhausted_does_not_retry() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            403,
            json={"message": "API rate limit exceeded"},
            headers={"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "1765700000"},
        )

    client = GitHubClient(transport=httpx.MockTransport(handler))
    connector = GitHubConnector(client=client)

    with pytest.raises(RateLimitExceededError) as exc_info:
        connector.extract(repo="o/r")

    assert calls == 1
    assert exc_info.value.status_code == 403
    assert exc_info.value.reset_at == 1765700000


def test_github_http_error_raises_source_api_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, json={"message": "Bad Gateway"})

    client = GitHubClient(transport=httpx.MockTransport(handler))
    connector = GitHubConnector(client=client)

    with pytest.raises(SourceAPIError) as exc_info:
        connector.extract(repo="o/r")

    assert exc_info.value.status_code == 502


def test_github_timeout_raises_source_unavailable_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("Timed out", request=request)

    client = GitHubClient(transport=httpx.MockTransport(handler))
    connector = GitHubConnector(client=client)

    with pytest.raises(SourceUnavailableError):
        connector.extract(username="octocat", resource_type="user_events")


def test_github_invalid_target_raises_configuration_error() -> None:
    connector = GitHubConnector(
        client=GitHubClient(transport=httpx.MockTransport(lambda r: httpx.Response(200, json=[])))
    )
    with pytest.raises(SourceConfigurationError):
        connector.extract(repo="invalid-repo-format")


def test_github_valid_same_origin_https_pagination_is_followed() -> None:
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        if len(requested_urls) == 1:
            return httpx.Response(
                200,
                json=[{"id": "p1"}],
                headers={
                    "Link": '<https://api.github.com:443/repos/o/r/events?page=2>; rel="next"',
                    "X-RateLimit-Remaining": "50",
                },
            )
        return httpx.Response(
            200,
            json=[{"id": "p2"}],
            headers={"X-RateLimit-Remaining": "49"},
        )

    client = GitHubClient(
        token=SecretStr("ghp_same_origin_test_token"),
        max_pages=3,
        transport=httpx.MockTransport(handler),
    )
    result = GitHubConnector(client=client).extract(repo="o/r")

    assert len(requested_urls) == 2
    assert [r.payload["id"] for r in result.records] == ["p1", "p2"]


@pytest.mark.parametrize(
    "unsafe_next_url",
    [
        "https://evil.example.com/repos/o/r/events?page=2",
        "https://api.github.com:8443/repos/o/r/events?page=2",
        "http://api.github.com/repos/o/r/events?page=2",
        "https://api.github.com@evil.example.com/repos/o/r/events?page=2",
    ],
)
def test_github_unsafe_or_cross_origin_pagination_rejected_without_request(
    unsafe_next_url: str,
) -> None:
    requested_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        return httpx.Response(
            200,
            json=[{"id": "p1"}],
            headers={
                "Link": f'<{unsafe_next_url}>; rel="next"',
                "X-RateLimit-Remaining": "50",
            },
        )

    client = GitHubClient(
        token=SecretStr("ghp_must_not_leak_token"),
        max_pages=3,
        transport=httpx.MockTransport(handler),
    )
    connector = GitHubConnector(client=client)

    with pytest.raises(SourceAPIError, match="cross-origin"):
        connector.extract(repo="o/r")

    # Only the initial configured base_url request was made; the rejected URL was never requested.
    assert len(requested_urls) == 1
    assert requested_urls[0].startswith("https://api.github.com/")
