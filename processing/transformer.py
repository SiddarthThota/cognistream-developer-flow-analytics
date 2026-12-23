"""Polars transformation orchestration bridging normalization to validated DataFrames."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import polars as pl
from pydantic import SecretStr

from ingestion.base import RawSourceRecord
from processing.exceptions import SchemaValidationError
from processing.normalizer import QuarantineRecord, normalize_batch
from processing.polars_loader import events_to_polars, validate_polars_events


@dataclass(frozen=True)
class CleanedEventsResult:
    """Immutable result of `transform_raw_records()` with compact statistics.

    Does not store duplicate real/simulated DataFrames; call
    `split_by_provenance(result.dataframe)` on demand to avoid extra memory copies.
    """

    dataframe: pl.DataFrame
    quarantined: tuple[QuarantineRecord, ...]
    total_count: int
    valid_count: int
    unique_count: int
    quarantined_count: int
    duplicates_collapsed: int
    real_count: int
    simulated_count: int

    def __post_init__(self) -> None:
        if self.total_count != self.valid_count + self.quarantined_count:
            raise ValueError("total_count must equal valid_count + quarantined_count.")
        if self.valid_count != self.unique_count + self.duplicates_collapsed:
            raise ValueError("valid_count must equal unique_count + duplicates_collapsed.")
        if self.unique_count != self.real_count + self.simulated_count:
            raise ValueError("unique_count must equal real_count + simulated_count.")


def split_by_provenance(df: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Validate and split a UnifiedEvent Polars DataFrame into `(real_events, simulated_events)`.

    Uses vectorized Polars filtering without mutating the input DataFrame or
    reordering rows. Both outputs preserve the exact 12-column schema.
    """
    validated_df = validate_polars_events(df)
    real_events = validated_df.filter(~pl.col("is_simulated"))
    simulated_events = validated_df.filter(pl.col("is_simulated"))
    return real_events, simulated_events


def transform_raw_records(
    records: Iterable[RawSourceRecord | Mapping[str, Any]],
    *,
    hmac_secret: SecretStr | str | None,
    local_developer_identifier: str | None = None,
    default_source: str | None = None,
) -> CleanedEventsResult:
    """Normalize raw records into a validated, deduplicated, sorted Polars DataFrame.

    Consumes `records` in a single pass via `normalize_batch()`, converts valid
    `UnifiedEvent` models via `events_to_polars(..., deduplicate=True, sort=True)`,
    validates via `validate_polars_events()`, and returns `CleanedEventsResult`.

    Preserves the normalized `application` and `repository` values returned by
    `normalize_batch()` without additional trimming or empty-string-to-null
    conversion (Day 5 `source_mapping` may normalize raw inputs beforehand).
    Fails safely with `SchemaValidationError` on invalid outer input types or
    conflicting duplicate `event_id` values.
    """
    if not isinstance(records, Iterable) or isinstance(records, (str, bytes)):
        raise SchemaValidationError(
            f"records must be an iterable of raw records, got {type(records).__name__}."
        )

    batch = normalize_batch(
        records,
        hmac_secret=hmac_secret,
        local_developer_identifier=local_developer_identifier,
        default_source=default_source,
    )

    df = events_to_polars(batch.events, deduplicate=True, sort=True)
    validated_df = validate_polars_events(df)

    total_count = batch.total_count
    valid_count = batch.success_count
    quarantined_count = batch.failure_count
    unique_count = validated_df.height
    duplicates_collapsed = valid_count - unique_count

    if unique_count == 0:
        real_count = 0
        simulated_count = 0
    else:
        simulated_count = int(validated_df.select(pl.col("is_simulated").sum()).item())
        real_count = unique_count - simulated_count

    return CleanedEventsResult(
        dataframe=validated_df,
        quarantined=batch.quarantined,
        total_count=total_count,
        valid_count=valid_count,
        unique_count=unique_count,
        quarantined_count=quarantined_count,
        duplicates_collapsed=duplicates_collapsed,
        real_count=real_count,
        simulated_count=simulated_count,
    )
