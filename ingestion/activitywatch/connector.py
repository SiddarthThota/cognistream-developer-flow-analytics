"""ActivityWatch local REST API source connector."""

from __future__ import annotations

import logging
from typing import Any

from ingestion.activitywatch.client import ActivityWatchClient
from ingestion.base import (
    PROVENANCE_MAP,
    BaseConnector,
    ExtractionResult,
    RawSourceRecord,
)
from ingestion.config import IngestionSettings
from ingestion.exceptions import SourceAPIError, SourceUnavailableError

logger = logging.getLogger(__name__)


class ActivityWatchConnector(BaseConnector):
    """Extracts sanitized local IDE/window/AFK events when ActivityWatch is running."""

    source = "activitywatch"

    def __init__(
        self,
        settings: IngestionSettings | None = None,
        *,
        client: ActivityWatchClient | None = None,
    ) -> None:
        self.settings = settings or IngestionSettings()
        self.client = client or ActivityWatchClient(
            base_url=self.settings.activitywatch_url,
            timeout_seconds=self.settings.activitywatch_timeout_seconds,
        )

    def extract(
        self,
        *,
        bucket_id: str | None = None,
        start: str | None = None,
        end: str | None = None,
        limit: int | None = None,
    ) -> ExtractionResult:
        """Discover buckets and extract events, or return unavailable result cleanly."""
        provenance_type, is_simulated = PROVENANCE_MAP[self.source]

        if not self.client.is_available():
            return ExtractionResult(
                source=self.source,
                provenance_type=provenance_type,
                is_simulated=is_simulated,
                available=False,
                records=[],
                status_message=(
                    f"ActivityWatch is not reachable at {self.client.base_url}. "
                    "Use ide_sim fixture fallback if local IDE telemetry is unavailable."
                ),
            )

        try:
            buckets = self.client.list_buckets()
            target_buckets = [bucket_id] if bucket_id is not None else sorted(buckets.keys())
            records: list[RawSourceRecord] = []
            for current_bucket in target_buckets:
                events = self.client.get_bucket_events(
                    current_bucket,
                    start=start,
                    end=end,
                    limit=limit,
                )
                for event in events:
                    records.append(
                        RawSourceRecord(
                            source=self.source,
                            provenance_type=provenance_type,
                            is_simulated=is_simulated,
                            payload=event,
                            source_metadata={
                                "bucket_id": current_bucket,
                                "bucket_type": buckets.get(current_bucket, {}).get("type"),
                                "sanitized_fields_excluded": ["title", "file"],
                            },
                        )
                    )
        except (SourceUnavailableError, SourceAPIError) as exc:
            logger.warning("ActivityWatch extraction failed: %s", exc)
            return ExtractionResult(
                source=self.source,
                provenance_type=provenance_type,
                is_simulated=is_simulated,
                available=False,
                records=[],
                status_message=str(exc),
                metadata={"error_type": type(exc).__name__},
            )

        return ExtractionResult(
            source=self.source,
            provenance_type=provenance_type,
            is_simulated=is_simulated,
            available=True,
            records=records,
            status_message=f"Extracted {len(records)} ActivityWatch events.",
            metadata={"buckets_discovered": sorted(buckets.keys())},
        )
