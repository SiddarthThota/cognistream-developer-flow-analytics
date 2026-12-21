"""Reusable ClickHouse-to-Polars loading, aggregation, and validation pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

import polars as pl

from processing.exceptions import SchemaValidationError
from processing.polars_loader import (
    UNIFIED_EVENT_POLARS_SCHEMA,
    rows_to_polars,
    validate_polars_events,
)

if TYPE_CHECKING:
    from database.client import ClickHouseClient


@dataclass(frozen=True)
class ClickHouseLoadResult:
    """Immutable result container returned by `load_events_from_clickhouse()`."""

    dataframe: pl.DataFrame
    pages_fetched: int
    rows_read: int
    unique_rows: int
    duplicates_collapsed: int
    truncated_by_max_pages: bool


def _reconcile_cross_page_duplicates(df: pl.DataFrame) -> tuple[pl.DataFrame, int]:
    """Collapse identical cross-page duplicate `event_id`s and reject conflicting ones."""
    if df.height <= 1:
        return df, 0

    unique_id_count = df["event_id"].n_unique()
    if unique_id_count == df.height:
        return df, 0

    unique_full_row_count = df.unique(maintain_order=True).height
    if unique_full_row_count != unique_id_count:
        raise SchemaValidationError(
            "Conflicting duplicate event_id detected across paginated ClickHouse results."
        )

    deduped = df.unique(subset=["event_id"], keep="first", maintain_order=True)
    return deduped, df.height - deduped.height


def load_events_from_clickhouse(
    *,
    client: ClickHouseClient,
    start_time: datetime | str | None = None,
    end_time: datetime | str | None = None,
    source: str | None = None,
    developer_id: str | None = None,
    page_size: int | None = None,
    max_pages: int | None = None,
) -> ClickHouseLoadResult:
    """Read paginated raw events from ClickHouse and validate into a Polars DataFrame.

    Streams keyset-paginated pages via `iter_raw_event_pages()`, converts each
    page via `rows_to_polars()`, reconciles cross-page duplicates, sorts
    deterministically by `(developer_id, timestamp, event_id)`, and enforces the
    12-column `UnifiedEvent` contract via `validate_polars_events()`.
    """
    from database.reader import DEFAULT_READ_LIMIT, iter_raw_event_pages

    if client is None or not callable(getattr(client, "connect", None)):
        raise SchemaValidationError("client must be a ClickHouseClient instance.")
    effective_page_size = DEFAULT_READ_LIMIT if page_size is None else page_size
    if max_pages is not None:
        if isinstance(max_pages, bool) or not isinstance(max_pages, int) or max_pages < 1:
            raise SchemaValidationError("max_pages must be a positive integer when provided.")

    page_frames: list[pl.DataFrame] = []
    pages_fetched = 0
    rows_read = 0
    in_page_duplicates = 0
    truncated = False

    for page in iter_raw_event_pages(
        client=client,
        start_time=start_time,
        end_time=end_time,
        source=source,
        developer_id=developer_id,
        page_size=effective_page_size,
    ):
        pages_fetched += 1
        rows_read += page.returned_count

        if page.returned_count > 0:
            page_df = rows_to_polars(page.rows, deduplicate=True, sort=False)
            in_page_duplicates += page.returned_count - page_df.height
            page_frames.append(page_df)

        if max_pages is not None and pages_fetched >= max_pages:
            truncated = page.has_more
            break

    if not page_frames:
        empty_df = pl.DataFrame(schema=UNIFIED_EVENT_POLARS_SCHEMA)
        validated_empty = validate_polars_events(empty_df)
        return ClickHouseLoadResult(
            dataframe=validated_empty,
            pages_fetched=pages_fetched,
            rows_read=rows_read,
            unique_rows=0,
            duplicates_collapsed=0,
            truncated_by_max_pages=truncated,
        )

    combined = page_frames[0] if len(page_frames) == 1 else pl.concat(page_frames, how="vertical")
    deduped, cross_page_duplicates = _reconcile_cross_page_duplicates(combined)
    sorted_df = deduped.sort(["developer_id", "timestamp", "event_id"])
    validated_df = validate_polars_events(sorted_df)

    return ClickHouseLoadResult(
        dataframe=validated_df,
        pages_fetched=pages_fetched,
        rows_read=rows_read,
        unique_rows=validated_df.height,
        duplicates_collapsed=in_page_duplicates + cross_page_duplicates,
        truncated_by_max_pages=truncated,
    )
