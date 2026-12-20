# CogniStream – ClickHouse Analytical Database

This directory contains the containerized ClickHouse deployment (`docker-compose.yaml`) and the authoritative analytical schema (`schema.sql`) for CogniStream.

---

## 1. Database & Table Purpose

- **Database:** `cognistream`
- **Table:** `cognistream.raw_events`
- **Purpose:** Persist normalized 12-field `UnifiedEvent` records (both real telemetry and explicitly tagged simulated fixtures) for analytical queries, sessionization validation, and downstream FastAPI metrics.

---

## 2. Schema & Column Types

`cognistream.raw_events` implements the exact 12-field contract from [docs/DATA_DICTIONARY.md](../docs/DATA_DICTIONARY.md) in order, plus one internal ClickHouse storage column (`_ingested_at`):

| # | Column | ClickHouse Type | Nullable | Role |
|---|---|---|---|---|
| 1 | `event_id` | `String` | No | Deterministic event ID (`<source>:<native_id>`, `activitywatch:<bucket_id>:<native_id>`, or `<source>:sha256_<64hex>`) |
| 2 | `source` | `LowCardinality(String)` | No | Source identifier (`github_api`, `activitywatch`, `gh_archive`, `slack_sim`, `cicd_sim`, `ide_sim`) |
| 3 | `provenance_type` | `LowCardinality(String)` | No | Provenance (`real_api`, `real_local`, `real_historical`, `simulated_fixture`) |
| 4 | `event_type` | `LowCardinality(String)` | No | Normalized snake_case action |
| 5 | `timestamp` | `DateTime64(6, 'UTC')` | No | UTC event timestamp with microsecond precision |
| 6 | `developer_id` | `String` | No | Pseudonymous 64-hex HMAC-SHA-256 developer identifier (`String` rather than `LowCardinality(String)` per storage design) |
| 7 | `application` | `Nullable(String)` | Yes | Normalized application name or `NULL` |
| 8 | `activity_category` | `LowCardinality(String)` | No | `coding`, `vcs`, `interruption_chat`, `interruption_cicd`, `idle`, `other` |
| 9 | `repository` | `Nullable(String)` | Yes | `owner/repo` or `NULL` |
| 10 | `duration_seconds` | `Nullable(Float64)` | Yes | Non-negative interval duration or `NULL` for point events |
| 11 | `is_simulated` | `Bool` | No | Distinguishes simulated fixtures (`true`) from real telemetry (`false`) |
| 12 | `metadata` | `Nullable(String)` | Yes | Canonical JSON string (`sort_keys=True`, `ensure_ascii=False`) or `NULL` |
| 13 | `_ingested_at` | `DateTime64(6, 'UTC')` (`DEFAULT now64(6, 'UTC')`) | No | **Internal storage column only** (not part of the 12-field `UnifiedEvent` payload); version column for `ReplacingMergeTree` |

---

## 3. Partitioning & Sorting Rationale

- **Partitioning (`PARTITION BY toYYYYMM(timestamp)`):** Monthly partitions bound part counts for multi-week/multi-month developer activity datasets while enabling efficient date-range pruning and clean partition-level retention if needed.
- **Sorting Key (`ORDER BY (developer_id, timestamp, event_id)`):** Optimizes per-developer chronological time-series queries (flow blocks, context switches, recovery intervals) and aligns with `ReplacingMergeTree` deduplication.

---

## 4. `ReplacingMergeTree` Deduplication Behavior & Limitations

> [!IMPORTANT]
> **`cognistream.raw_events` does NOT guarantee immediate uniqueness on ordinary `SELECT` queries.**

1. **Sorting-key identity:** `ReplacingMergeTree(_ingested_at)` identifies duplicates using the **complete `ORDER BY` key** `(developer_id, timestamp, event_id)`, keeping the row with the latest `_ingested_at` during merges. It does not deduplicate solely by `event_id` unless `developer_id` and `timestamp` are also identical.
2. **Repeated ingestion invariant:** Re-ingesting an unchanged `UnifiedEvent` preserves the exact same `developer_id`, `timestamp`, and `event_id`, so it maps to the same sorting key.
3. **Asynchronous merges:** ClickHouse merges data parts asynchronously in the background. Until a merge runs, ordinary `SELECT` queries against `cognistream.raw_events` **may temporarily return duplicate rows**.
4. **Query-time correctness:** Analytical queries and future views/endpoints must apply query-time deduplication (such as `FINAL` or `argMax(..., _ingested_at)` grouped by the complete sorting key `(developer_id, timestamp, event_id)`) and pre-insert Polars batch deduplication, rather than relying on `OPTIMIZE TABLE ... FINAL` as a routine ingestion step.

---

## 5. Inspecting the Schema

Using `clickhouse-client` inside the running `cognistream-clickhouse-server` container (supplying `CLICKHOUSE_PASSWORD` securely via environment variable):

```sql
SHOW DATABASES;
SHOW CREATE TABLE cognistream.raw_events;

SELECT name, type, default_kind, default_expression
FROM system.columns
WHERE database = 'cognistream' AND table = 'raw_events'
ORDER BY position;
```

For deduplicated reads when querying `cognistream.raw_events` directly:

```sql
SELECT
    event_id, source, provenance_type, event_type, timestamp,
    developer_id, application, activity_category, repository,
    duration_seconds, is_simulated, metadata
FROM cognistream.raw_events FINAL;
```

---

## 6. Python Client & Configuration (`database/config.py`, `database/client.py`)

### Required Environment Variables
Set in local gitignored `.env` (see `.env.example`):
- `CLICKHOUSE_HOST` (default `127.0.0.1`)
- `CLICKHOUSE_PORT` or `CLICKHOUSE_HTTP_PORT` (default `8123`)
- `CLICKHOUSE_DATABASE` (default `cognistream`)
- `CLICKHOUSE_USER` (default `default`)
- `CLICKHOUSE_PASSWORD` (**required**, no fallback, placeholders rejected)
- `CLICKHOUSE_CONNECT_TIMEOUT` (default `5.0`, positive)
- `CLICKHOUSE_SEND_RECEIVE_TIMEOUT` (default `30.0`, positive)
- `CLICKHOUSE_SECURE` (default `false`)

### Usage Example
```python
from database import ClickHouseClient, ClickHouseSettings

settings = ClickHouseSettings()  # reads environment / .env
with ClickHouseClient(settings) as client:
    status = client.health_check()
    print(status.ok, status.database, status.server_version)
```

> **Note:** `ClickHouseClient` does not connect at import or instantiation time.

---

## 7. Event Serialization & Batch Writer (`database/writer.py`)

### Serialization Rules (`serialize_event`)
- Accepts only validated `UnifiedEvent` instances and outputs a 12-element tuple in exact `cognistream.raw_events` column order (`RAW_EVENTS_COLUMNS`).
- `_ingested_at` is **not** included in the insert payload; ClickHouse populates `DEFAULT now64(6, 'UTC')`.
- Preserves UTC microsecond timestamps, nullable `None` values, and canonical JSON strings (`canonical_json_dumps`: sorted keys, compact separators, UTF-8, `NaN`/`Infinity` rejected, never double-encoded).

### Writer API (`insert_events`)
```python
from database import ClickHouseClient, ClickHouseSettings, insert_events

with ClickHouseClient(ClickHouseSettings()) as client:
    result = insert_events(events, client=client)
    print(result.submitted_count, result.unique_count, result.duplicate_count, result.inserted_count)
```
- Empty sequences return `BatchInsertResult(submitted_count=0, unique_count=0, duplicate_count=0, inserted_count=0)` without issuing an `INSERT`.
- **Batch result semantics:** `inserted_count` represents the number of unique rows submitted through a successful ClickHouse driver insert call. It does **not** represent confirmed unique logical records in the database, rows remaining after `ReplacingMergeTree` background merges, or an exactly-once persistence guarantee.
- **In-batch deduplication (`prepare_event_rows`):** Identical repeated `event_id` rows (matching all 12 serialized fields, including `developer_id` and `timestamp`) are collapsed and counted in `duplicate_count`. Conflicting duplicates sharing an `event_id` raise `DuplicateEventConflictError`.
- **Cross-batch & `ReplacingMergeTree` limitations:**
  - Strict exactly-once physical insertion is **not** guaranteed.
  - `ReplacingMergeTree(_ingested_at)` deduplicates asynchronously during background merges using the **complete sorting key `(developer_id, timestamp, event_id)`**—not `event_id` alone. Global `event_id` uniqueness is not guaranteed by the table.
  - If the same `event_id` arrives in separate batches with a different `developer_id` or `timestamp`, its sorting key differs and ClickHouse will not collapse the rows.
  - Ordinary `SELECT` queries may temporarily return unmerged duplicates; downstream analytical reads should use `FINAL` or `argMax(..., _ingested_at)` grouped by the complete sorting key `(developer_id, timestamp, event_id)` rather than running `OPTIMIZE TABLE FINAL` on every insert.
