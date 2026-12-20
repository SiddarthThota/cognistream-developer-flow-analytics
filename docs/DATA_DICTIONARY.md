# CogniStream – Unified Event Data Dictionary

**Project:** CogniStream – Developer Flow-State & Cognitive Load Analytics  
**Organization:** Infotact Solutions (`ITS/DA/2679`)  
**Date:** 15 December 2026 (Day 2 – Task 3)  
**Starting Basis:** [DATA_SOURCE_STRATEGY.md](./DATA_SOURCE_STRATEGY.md)

---

## 1. Purpose

This document defines the formal **Unified Event Contract** for CogniStream. Every event entering the Polars transformation layer and ClickHouse raw-event storage must conform to this specification.

---

## 2. Unified Event Schema

| Field Name | Data Type | Required / Optional | Nullable | Description | Allowed Values / Constraints | Example | Source Applicability |
|---|---|---|---|---|---|---|---|
| `event_id` | `String` | Required | Non-Nullable | Deterministic unique identifier for idempotency | Non-empty; format `<source>:<native_id>` (scoped by namespace where needed) or `<source>:sha256_<64hex>` | `"github_api:44109823115"` | All sources |
| `source` | `String` | Required | Non-Nullable | Specific connector/fixture origin | Enum: `github_api`, `activitywatch`, `gh_archive`, `slack_sim`, `cicd_sim`, `ide_sim` | `"github_api"` | All sources |
| `provenance_type` | `String` | Required | Non-Nullable | Data collection provenance classification | Enum: `real_api`, `real_local`, `real_historical`, `simulated_fixture` | `"real_api"` | All sources |
| `event_type` | `String` | Required | Non-Nullable | Normalized action or state transition | Controlled snake_case vocabulary (Section 3F) | `"commit_push"` | All sources |
| `timestamp` | `DateTime64(6, 'UTC')` / `ISO-8601 UTC` | Required | Non-Nullable | Event occurrence timestamp in UTC | Valid ISO-8601 UTC string ending in `Z` | `"2026-12-14T04:45:12.000000Z"` | All sources |
| `developer_id` | `String` | Required | Non-Nullable | Pseudonymous developer identifier | Non-empty alphanumeric/underscore (`dev_<id>`); no raw email/PII | `"dev_001"` | All sources |
| `application` | `String` | Optional | Nullable | Tool or application associated with event | Lowercase normalized name (e.g., `vscode`, `github`, `slack`, `github_actions`) or `null` | `"github"` | All sources |
| `activity_category` | `String` | Required | Non-Nullable | High-level analytical category | Enum: `coding`, `vcs`, `interruption_chat`, `interruption_cicd`, `idle`, `other` | `"vcs"` | All sources |
| `repository` | `String` | Optional | Nullable | Repository identifier (`owner/repo`) | `owner/repo` string or `null` when not applicable | `"SiddarthThota/cognistream-developer-flow-analytics"` | `github_api`, `gh_archive`, `cicd_sim`, optional `activitywatch`/`ide_sim` |
| `duration_seconds` | `Float64` | Optional | Nullable | Interval duration in seconds for interval events | `>= 0.0` when present; `null` for point-in-time events | `null` (point) or `184.5` (interval) | `activitywatch`, `ide_sim`, optional `cicd_sim` |
| `is_simulated` | `Boolean` | Required | Non-Nullable | Distinguishes simulated fixtures from real data | `true` or `false` (must match `provenance_type` matrix) | `false` | All sources |
| `metadata` | `JSON Object` (`dict[str, Any]`) | Optional | Nullable | Source-specific non-PII attributes | Valid JSON object (`dict`) or `null` (never a double-encoded JSON string) | `{"branch": "main", "commit_count": 1}` | All sources |

---

## 3. Formal Design Decisions

### A. Event Identity (`event_id`)
1. **Native ID Priority & Source-Specific Namespaces:** When a source provides a stable unique ID, construct `event_id` using a collision-free namespace:
   - **GitHub API / GH Archive:** `<source>:<native_id>` (globally unique per event ID, e.g., `github_api:44109823115`).
   - **ActivityWatch:** Event IDs are only guaranteed unique within a bucket, so incorporate the bucket identity into the namespace: `activitywatch:<bucket_id>:<native_id>` (e.g., `activitywatch:aw-watcher-window:aw_99281`).
2. **Fallback Hashing Strategy (Full 64-Hex SHA-256):** When a native ID is absent (e.g., certain fixtures or derived events), compute the full **64-character lowercase hexadecimal SHA-256 digest** over a canonical JSON payload:
   - Format: `<source>:sha256_<64hex>`
   - **Canonical Payload Scope:**
     - `event_id` is **excluded** from the canonical payload used to compute its own fallback hash.
     - The canonical payload includes the stable `source` namespace and all normalized event fields needed to distinguish events: `source`, `provenance_type`, `event_type`, `timestamp`, `developer_id`, `application`, `activity_category`, `repository`, `duration_seconds`, `is_simulated`, and `metadata`.
   - **Canonical Serialization Rules:**
     - **Stable key ordering:** Recursive `sort_keys=True` across the top-level canonical object and any nested `metadata` dictionaries.
     - **Consistent Unicode handling:** UTF-8 encoding with `ensure_ascii=False` (and NFC normalization on string values where applicable).
     - **Consistent timestamp representation:** Normalized UTC ISO-8601 string with microsecond precision (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
     - **Consistent numeric serialization & finite check:** Non-finite numeric values (`NaN`, `+Infinity`, `-Infinity`) are **rejected before serialization**; finite numbers use deterministic numeric representation.
     - **Explicit `null` treatment:** Preserve JSON `null` explicitly in the canonical structure rather than omitting keys or substituting empty strings.
     - **Compact separators:** `separators=(",", ":")` with no insignificant whitespace.
3. **Repeated Ingestion:** Because both native-ID namespacing and canonical SHA-256 hashing are deterministic, re-ingesting the same logical event produces the exact same `event_id`. Polars deduplicates within each batch by `event_id`, and ClickHouse storage/query design prevents duplicate metric inflation.

### B. Provenance Matrix (`source`, `provenance_type`, `is_simulated`)
Only the following combinations are valid; **any contradictory combination must be rejected during validation**:

| `source` | Allowed `provenance_type` | Allowed `is_simulated` |
|---|---|---|
| `github_api` | `real_api` | `false` |
| `activitywatch` | `real_local` | `false` |
| `gh_archive` | `real_historical` | `false` |
| `slack_sim` | `simulated_fixture` | `true` |
| `cicd_sim` | `simulated_fixture` | `true` |
| `ide_sim` | `simulated_fixture` | `true` |

### C. Time & Duration Semantics
1. **Timezone-Aware Parsing:** Incoming timestamps (whether `Z`, `+05:30`, or another ISO-8601 offset) are parsed as timezone-aware datetimes. Naive timestamps without timezone info are rejected unless explicitly documented for a local source (e.g., local ActivityWatch assumed system timezone only if verified).
2. **UTC Output Precision:** All timestamps are normalized to **UTC** with microsecond precision (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
3. **Missing / Invalid Timestamps:** Events with `null`, empty, or unparseable timestamps are **rejected and logged**—never replaced with `now()`.
4. **Point Events vs. Interval Events:**
   - **Point events** (e.g., `commit_push`, `slack_mention`) represent an instant; `duration_seconds` is `null`.
   - **Interval events** (e.g., `ide_active`, `afk_period`) have a start `timestamp` and non-negative `duration_seconds` (`>= 0.0`).

### D. Developer Identity (`developer_id`) & Pseudonymization
- Actual account usernames, emails, or machine hostnames are **never** stored in analytical tables, logs, or API responses.
- **Deterministic Pseudonymization Strategy:**
  - Raw identifiers (normalized lowercase) are mapped using **keyed HMAC-SHA-256** (`hmac.new(secret_key, raw_id.encode("utf-8"), hashlib.sha256).hexdigest()[:12]`, e.g., `dev_<12hex>`) or an explicit local pseudonymization mapping (e.g., `dev_001`) backed by the same secret key.
  - The HMAC secret key (`PSEUDONYM_HMAC_KEY`) is stored outside Git in `.env` / environment configuration and never exposed in logs or API payloads.
  - **Cross-Source Identity Linking:** HMAC produces the same pseudonym **only when the normalized input identifier is identical**. If GitHub and ActivityWatch use different identifiers for the same developer (e.g., a GitHub username vs. a local OS account), a deliberate, protected identity-linking mapping (kept outside Git and outside analytical tables) is required prior to HMAC hashing. Never automatically assume two different usernames or local identities belong to the same person.
  - Because the mapping is keyed and deterministic, identical normalized inputs map to the same `developer_id` across repeated ingestion runs.
  - **Scope Note:** This provides **pseudonymization** for privacy hygiene—not cryptographic anonymity.

### E. Nullability Rules
- **Required Non-Nullable:** `event_id`, `source`, `provenance_type`, `event_type`, `timestamp`, `developer_id`, `activity_category`, `is_simulated`. Missing or `null` values cause record rejection.
- **Optional Nullable:** `application`, `repository`, `duration_seconds`, `metadata`. JSON `null` is preserved as `None` / `null`—**never** replaced with synthetic defaults like `"unknown"` or `0.0` (which would distort duration or repository metrics).

### F. Event Categories & Normalized Vocabulary
Permitted `activity_category` values and standard `event_type` examples:
- `coding`: `ide_active`, `file_edit`, `window_focus`
- `vcs`: `commit_push`, `pull_request_opened`, `pull_request_merged`, `repo_create`
- `interruption_chat`: `slack_mention`, `slack_dm`, `slack_channel_alert`
- `interruption_cicd`: `build_started`, `build_failed`, `build_succeeded`, `deployment_alert`
- `idle`: `afk_start`, `afk_period`
- `other`: `browser_docs`, `terminal_session`

Source-specific attributes (e.g., `commit_count`, `interruption_severity`, `pipeline_name`) are retained in `metadata` without losing source semantics or leaking PII.

### G. Cross-Layer Data Type & Metadata Representation

| Unified Type | Python / Pydantic | Polars (`DataFrame`) | ClickHouse | Conversion Notes |
|---|---|---|---|---|
| `event_id` | `str` | `pl.Utf8` | `String` | Enforce non-empty; `<source>:<native_id>` or `<source>:sha256_<64hex>` |
| `source` | `Literal[...]` / `str` | `pl.Utf8` | `LowCardinality(String)` | Low-cardinality enum optimizes ClickHouse storage |
| `provenance_type` | `Literal[...]` | `pl.Utf8` | `LowCardinality(String)` | Cross-validate with `is_simulated` |
| `event_type` | `str` | `pl.Utf8` | `LowCardinality(String)` | Normalized snake_case |
| `timestamp` | `datetime` (tz=UTC) | `pl.Datetime("us", "UTC")` | `DateTime64(6, 'UTC')` | Ensure Polars & ClickHouse both preserve UTC microsecond precision |
| `developer_id` | `str` | `pl.Utf8` | `String` | Pseudonymous ID (64-hex HMAC-SHA-256); `String` avoids low-cardinality dictionary limits |
| `application` | `Optional[str]` | `pl.Utf8` (nullable) | `Nullable(String)` | Preserve `null` |
| `activity_category` | `Literal[...]` | `pl.Utf8` | `LowCardinality(String)` | Used in context-switching transitions |
| `repository` | `Optional[str]` | `pl.Utf8` (nullable) | `Nullable(String)` | Preserve `null` |
| `duration_seconds` | `Optional[float]` | `pl.Float64` (nullable) | `Nullable(Float64)` | Validate `>= 0.0` when not `null` |
| `is_simulated` | `bool` | `pl.Boolean` | `Bool` | Never nullable |
| `metadata` | `Optional[dict[str, Any]]` | `pl.Utf8` (nullable canonical JSON string) | `Nullable(String)` | See Metadata Representation rules below |

#### Metadata Representation Rules
- **Logical Contract:** `metadata` is a nullable JSON object (`dict[str, Any] | None`). Examples and JSON fixtures must always represent `metadata` as a JSON object (`{...}`) or `null`—never as an escaped JSON string embedded inside JSON.
- **Python / Pydantic:** Parsed and validated as `Optional[dict[str, Any]]`. Non-object JSON values (e.g., arrays, primitives, or unparsed strings) are rejected during validation.
- **Polars Representation:** Serialized to `pl.Utf8` as a deterministic canonical JSON string (`json.dumps(metadata, sort_keys=True, separators=(",", ":"), ensure_ascii=False)`) when present, or `null` when `None`. Using `pl.Utf8` avoids heterogeneous `pl.Struct` schema conflicts across diverse event sources.
- **ClickHouse Storage:** Stored as `Nullable(String)` containing the canonical JSON string (queryable via ClickHouse `JSONExtract*` functions; final `String` vs. ClickHouse `JSON` type may be evaluated during Day 9 schema design).

---

## 4. Illustrative Examples (Representative Format Only)

> **Note:** All examples below are **illustrative format samples** conforming to this contract, not claimed live telemetry.

### 1. Illustrative Genuine GitHub API Event
```json
{
  "event_id": "github_api:44109823115",
  "source": "github_api",
  "provenance_type": "real_api",
  "event_type": "commit_push",
  "timestamp": "2026-12-14T04:45:12.000000Z",
  "developer_id": "dev_001",
  "application": "github",
  "activity_category": "vcs",
  "repository": "SiddarthThota/cognistream-developer-flow-analytics",
  "duration_seconds": null,
  "is_simulated": false,
  "metadata": {
    "branch": "main",
    "commit_count": 1
  }
}
```

### 2. Illustrative Genuine ActivityWatch Event
```json
{
  "event_id": "activitywatch:aw-watcher-window:aw_99281",
  "source": "activitywatch",
  "provenance_type": "real_local",
  "event_type": "ide_active",
  "timestamp": "2026-12-14T05:00:00.000000Z",
  "developer_id": "dev_001",
  "application": "vscode",
  "activity_category": "coding",
  "repository": null,
  "duration_seconds": 1840.5,
  "is_simulated": false,
  "metadata": {
    "bucket": "aw-watcher-window",
    "language": "python"
  }
}
```

### 3. Illustrative Simulated Slack Notification Event
```json
{
  "event_id": "slack_sim:sim_20261214_001",
  "source": "slack_sim",
  "provenance_type": "simulated_fixture",
  "event_type": "slack_mention",
  "timestamp": "2026-12-14T05:12:30.000000Z",
  "developer_id": "dev_001",
  "application": "slack",
  "activity_category": "interruption_chat",
  "repository": null,
  "duration_seconds": null,
  "is_simulated": true,
  "metadata": {
    "channel_type": "public_channel",
    "interruption_severity": "medium"
  }
}
```

### 4. Illustrative Simulated CI/CD Event
```json
{
  "event_id": "cicd_sim:sha256_a94f1c2b8e01d3457b90c4e12f8a6d3c9b5e4f7a1c2d3e4f5a6b7c8d9e0f1a2b",
  "source": "cicd_sim",
  "provenance_type": "simulated_fixture",
  "event_type": "build_failed",
  "timestamp": "2026-12-14T05:40:00.000000Z",
  "developer_id": "dev_001",
  "application": "github_actions",
  "activity_category": "interruption_cicd",
  "repository": "SiddarthThota/cognistream-developer-flow-analytics",
  "duration_seconds": 95.0,
  "is_simulated": true,
  "metadata": {
    "pipeline_name": "ci-pytest",
    "trigger": "push"
  }
}
```

### 5. Illustrative Historical GH Archive Event (Optional Source)
```json
{
  "event_id": "gh_archive:39812044512",
  "source": "gh_archive",
  "provenance_type": "real_historical",
  "event_type": "pull_request_opened",
  "timestamp": "2026-12-13T15:22:10.000000Z",
  "developer_id": "dev_public_042",
  "application": "github",
  "activity_category": "vcs",
  "repository": "example-org/example-repo",
  "duration_seconds": null,
  "is_simulated": false,
  "metadata": {
    "pr_number": 128
  }
}
```
