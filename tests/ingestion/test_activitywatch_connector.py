"""Offline unit tests for the ActivityWatch local REST API connector."""

from __future__ import annotations

import httpx

from ingestion.activitywatch import ActivityWatchClient, ActivityWatchConnector


def test_activitywatch_availability_bucket_discovery_and_sanitized_events() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/0/info":
            return httpx.Response(200, json={"version": "v0.13.2", "hostname": "devbox"})
        if request.url.path == "/api/0/buckets":
            return httpx.Response(
                200,
                json={
                    "aw-watcher-window_devbox": {
                        "id": "aw-watcher-window_devbox",
                        "type": "currentwindow",
                    }
                },
            )
        if request.url.path == "/api/0/buckets/aw-watcher-window_devbox/events":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 99281,
                        "timestamp": "2026-12-14T05:00:00.123456+00:00",
                        "duration": 1840.5,
                        "data": {
                            "app": "Code.exe",
                            "title": "secret_client_contract.py - C:\\Users\\private\\secret",
                            "file": "C:\\Users\\private\\secret\\secret_client_contract.py",
                            "project": "E:\\repos\\cognistream-developer-flow-analytics",
                            "language": "python",
                        },
                    }
                ],
            )
        return httpx.Response(404)

    client = ActivityWatchClient(transport=httpx.MockTransport(handler))
    connector = ActivityWatchConnector(client=client)

    assert client.is_available() is True
    buckets = client.list_buckets()
    assert "aw-watcher-window_devbox" in buckets

    result = connector.extract(bucket_id="aw-watcher-window_devbox")
    assert result.source == "activitywatch"
    assert result.provenance_type == "real_local"
    assert result.is_simulated is False
    assert result.available is True
    assert len(result.records) == 1

    payload = result.records[0].payload
    assert payload["id"] == 99281
    assert payload["timestamp"] == "2026-12-14T05:00:00.123456+00:00"
    assert payload["duration"] == 1840.5
    assert payload["data"]["app"] == "Code.exe"
    assert payload["data"]["language"] == "python"
    assert payload["data"]["project"] == "cognistream-developer-flow-analytics"
    assert "title" not in payload["data"]
    assert "file" not in payload["data"]
    assert result.records[0].source_metadata["bucket_id"] == "aw-watcher-window_devbox"


def test_activitywatch_service_unavailable_returns_clean_result() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Connection refused", request=request)

    client = ActivityWatchClient(transport=httpx.MockTransport(handler))
    connector = ActivityWatchConnector(client=client)
    result = connector.extract()

    assert result.source == "activitywatch"
    assert result.provenance_type == "real_local"
    assert result.is_simulated is False
    assert result.available is False
    assert result.records == []
    assert "not reachable" in result.status_message.lower()


def test_activitywatch_missing_bucket_returns_unavailable_result() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/0/info":
            return httpx.Response(200, json={"version": "v0.13.2"})
        if request.url.path == "/api/0/buckets":
            return httpx.Response(200, json={"aw-watcher-afk": {"type": "afkstatus"}})
        return httpx.Response(404)

    client = ActivityWatchClient(transport=httpx.MockTransport(handler))
    connector = ActivityWatchConnector(client=client)
    result = connector.extract(bucket_id="nonexistent_bucket")

    assert result.available is False
    assert result.records == []
    assert "nonexistent_bucket" in result.status_message


def test_activitywatch_timeout_and_malformed_json_handled_cleanly() -> None:
    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("Timeout", request=request)

    timeout_connector = ActivityWatchConnector(
        client=ActivityWatchClient(transport=httpx.MockTransport(timeout_handler))
    )
    timeout_result = timeout_connector.extract()
    assert timeout_result.available is False
    assert timeout_result.records == []

    def bad_json_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/0/info":
            return httpx.Response(200, json={"version": "v0.13.2"})
        if request.url.path == "/api/0/buckets":
            return httpx.Response(200, content=b"{not-valid-json")
        return httpx.Response(404)

    bad_json_connector = ActivityWatchConnector(
        client=ActivityWatchClient(transport=httpx.MockTransport(bad_json_handler))
    )
    bad_json_result = bad_json_connector.extract()
    assert bad_json_result.available is False
    assert bad_json_result.records == []
