# CogniStream – System Architecture

**Project:** CogniStream – Developer Flow-State & Cognitive Load Analytics  
**Organization:** Infotact Solutions (`ITS/DA/2679`)  
**Date:** 15 December 2026 (Day 2 – Task 2)  
**Target Release:** `v1.0.0`

---

## 1. System Context

CogniStream is a local-first, containerized analytical platform that collects observable developer activity events, transforms them into sessionized flow and interruption metrics, stores them in an OLAP database, and serves them to an interactive web dashboard.

```mermaid
flowchart LR
    GH["GitHub REST API"] --> ING["Python Ingestion Modules"]
    AW["ActivityWatch / ide_sim"] --> ING
    SL["Simulated Slack Fixtures"] --> ING
    CI["Simulated CI/CD Fixtures"] --> ING

    ING --> NORM["Unified Event Normalization"]
    NORM --> POL["Polars Transformation & Analytics"]
    POL --> CH[("ClickHouse OLAP DB")]
    AF["Apache Airflow (Orchestrator)"] -.->|"Schedules & Retries"| ING
    AF -.->|"Triggers"| POL
    CH --> API["FastAPI Backend"]
    API --> UI["React + Tremor Dashboard"]
```

---

## 2. Logical Architecture & Component Responsibilities

| Layer | Directory / Service | Execution Runtime | Primary Responsibilities |
|---|---|---|---|
| **1. Data Sources** | External APIs & JSON Fixtures | External / Localhost / Repo | Provide raw GitHub, ActivityWatch (or `ide_sim`), `slack_sim`, and `cicd_sim` events. |
| **2. Ingestion Connectors** | `ingestion/` | Python module (invoked by CLI or Airflow) | Fetch/read raw source payloads, handle API rate limits, and tag initial source metadata. |
| **3. Event Normalization** | `ingestion/` / `processing/` | Python + Pydantic / Polars | Map raw payloads to the unified event contract (`DATA_DICTIONARY.md`), parse UTC timestamps, enforce provenance rules, and generate deterministic `event_id`s. |
| **4. Polars Transformation** | `processing/` | Python + Polars | Clean, deduplicate, sort chronologically, sessionize events, detect 90+ min flow blocks, classify interruptions, measure context switches, and compute recovery intervals. |
| **5. Orchestration** | `airflow/` | Docker (Airflow Webserver + Scheduler + Postgres) | Schedule batch/periodic ingestion and transformation DAGs, manage retries, and log task execution status. |
| **6. Analytical Storage** | `database/` | Docker (`clickhouse-server`) | Store normalized events and analytical summaries in partitioned, sorted MergeTree-family tables optimized for time-series queries. |
| **7. Backend API** | `backend/` | Local Python (`uvicorn` / FastAPI) or Docker | Validate query parameters, query ClickHouse via `clickhouse-connect`, and serve JSON responses with CORS and error handling. |
| **8. Frontend Dashboard** | `frontend/` | Local Node.js / Vite (`React + Tremor`) | Render KPI cards, flow timelines, interruption/context-switch charts, filters, and loading/empty/error states. |
| **9. Testing & Validation** | `tests/` + `frontend/` | Pytest & React testing tools | Verify unit logic, schema contracts, ClickHouse idempotency, API responses, and UI components. |

> **Design Principle:** Airflow acts as the **orchestrator** of the ingestion and transformation pipeline—it does not embed heavy business logic inside DAG files. Instead, DAG tasks invoke modular Python functions from `ingestion/` and `processing/`.

---

## 3. Data-Flow Sequence

```mermaid
sequenceDiagram
    participant AF as Apache Airflow
    participant ING as Python Ingestion
    participant NORM as Normalizer (UTC + Schema)
    participant POL as Polars Engine
    participant CH as ClickHouse
    participant API as FastAPI
    participant UI as React + Tremor

    AF->>ING: Trigger extraction tasks
    ING-->>NORM: Raw JSON payloads (real & simulated)
    NORM-->>POL: Validated unified JSON/NDJSON
    POL->>POL: Deduplicate, sessionize, compute flow & interruptions
    POL->>CH: Idempotent insert (events & analytical tables)
    UI->>API: GET /api/v1/metrics?start=...&end=...
    API->>CH: Parameterized OLAP query
    CH-->>API: Aggregated rows
    API-->>UI: Validated JSON response
```

---

## 4. Integration & Persistence Boundaries

### Integration Boundaries
- **Source → Ingestion:** Read-only HTTP/JSON or local fixture reads; isolated per connector so one unavailable source (e.g., ActivityWatch offline) does not crash unrelated connectors.
- **Ingestion → Processing:** File-based or in-memory handoff using the strict unified event schema (`docs/DATA_DICTIONARY.md`).
- **Processing → ClickHouse:** Typed batch inserts via `clickhouse-connect` after Polars validation.
- **ClickHouse → FastAPI:** Parameterized read-only SQL queries via a dedicated database client module; the frontend never queries ClickHouse directly.
- **FastAPI → React:** RESTful JSON over HTTP (`http://localhost:8000`) with explicit Pydantic response models and CORS rules.

### Data Persistence Boundaries
- **Transient / Staging Data:** Raw JSON extracts and intermediate normalized files (stored locally under an ignored data/staging folder) for debugging and replayability.
- **Analytical Persistence:** ClickHouse volumes (Docker-managed) persist raw normalized events and computed session/analytical tables.
- **Airflow Metadata:** Postgres container persists DAG run history and task state.

---

## 5. Configuration & Secrets Strategy

- All environment-specific settings (ports, ClickHouse host/credentials, optional `GITHUB_TOKEN`, CORS origins, data mode) are loaded from environment variables (`.env` locally, `.env.example` committed as template).
- `.env` and local data caches are excluded from Git via `.gitignore`.
- No secrets are hardcoded in Python, Airflow DAGs, SQL scripts, or React code.

---

## 6. Error Handling, Logging, Retries & Idempotency

- **Connector Resilience:** HTTP clients use explicit timeouts and check GitHub `X-RateLimit-Remaining` headers; missing optional sources log warnings and fall back only when configured to use fixtures.
- **Validation Isolation:** Records failing mandatory schema checks are logged with reason codes and excluded from analytical tables rather than silently corrupting metrics.
- **Airflow Retries:** Transient extraction/DB tasks use bounded retries with backoff; DAGs remain safe to re-run.
- **Idempotency & ClickHouse Deduplication:** `ReplacingMergeTree` background merges are asynchronous and do **not** guarantee immediate duplicate elimination in ordinary `SELECT` queries. Therefore, CogniStream's idempotency strategy combines five layers (final table/view implementation selected on Day 9/11):
  1. **Deterministic Event IDs:** Native-ID namespacing or full 64-hex canonical SHA-256 fallback (`docs/DATA_DICTIONARY.md`).
  2. **Pre-Insert Batch Deduplication:** Polars deduplicates by `event_id` prior to loading.
  3. **ClickHouse Table Design:** Appropriate MergeTree-family sorting/partitioning keys designed on Day 9.
  4. **Query-Time Deduplication / View:** Deduplicated analytical views or query-time deduplication (e.g., `FINAL` or `GROUP BY event_id` / `argMax` patterns) where required so KPI queries never count unmerged duplicates.
  5. **Repeated-Ingestion Integration Tests:** Day 11 integration tests that load identical batches twice and assert unchanged record counts and KPI totals.

---

## 7. Security & Privacy Considerations

- **Pseudonymization:** Developer identifiers use pseudonymous `developer_id` values derived via keyed HMAC-SHA-256 (`PSEUDONYM_HMAC_KEY` in `.env`, never exposed in logs or API responses); personal emails, raw handles, and credentials are not stored.
- **Window-Title Minimization:** ActivityWatch window titles are projected/sanitized to avoid storing sensitive local file paths or browser URLs.
- **API Hardening:** FastAPI validates all query inputs via Pydantic, restricts CORS origins, and returns generic error payloads without stack traces in responses.

---

## 8. Deployment Approach (Windows 11 + Docker Desktop + WSL2)

```mermaid
flowchart TB
    subgraph Windows["Windows 11 Host (15.69 GB RAM)"]
        FE["React + Tremor Dev Server (Node v24)"]
        BE["FastAPI Server (Python 3.13 .venv)"]
        PY["Local CLI / Pytest (.venv)"]
        subgraph WSL2["Docker Desktop / WSL2"]
            AF["Airflow (Webserver + Scheduler)"]
            PG[("Postgres (Airflow DB)")]
            CH[("ClickHouse Server")]
        end
    end
    FE <-->|"HTTP :5173 -> :8000"| BE
    BE <-->|"HTTP :8123"| CH
    AF -->|"SQL"| PG
    AF -->|"Python Tasks"| CH
```

### Resource-Aware Design Decisions
Based on the Day 1 point-in-time workstation audit (`15.69 GB` total RAM, `2.45 GB` free RAM during audit, `15.33 GB` free on `C:`, `162.42 GB` free on `E:`):
1. **No Unnecessary Infrastructure:** Use single-node Docker Compose with `LocalExecutor` for Airflow (no Celery/Redis/RabbitMQ/Kubernetes).
2. **Memory & Disk Awareness:** Keep Docker Compose service count minimal (`airflow`, `postgres`, `clickhouse`) and avoid pulling oversized unused images onto `C:`.
3. **Host-Based FastAPI & React:** Running FastAPI (`.venv`) and React (`npm run dev`) directly on the Windows host during development avoids extra container memory overhead while keeping Airflow and ClickHouse cleanly containerized.
4. **No Silent System Changes:** Docker/WSL2 storage paths are not modified automatically; any relocation from `C:` to `E:` remains an explicit user decision.

---

## 9. Architecture Assumptions & Risks

| Assumption / Risk | Impact | Architectural Mitigation |
|---|---|---|
| **Docker Engine must be started by user** | Airflow and ClickHouse cannot run until Docker Desktop is active | Validate Docker startup on Day 3 before Day 6/8 |
| **Low `C:` headroom (`15.33 GB` free)** | Large container images/volumes could fill `C:` | Minimal Compose stack; user may optionally relocate Docker data root to `E:` |
| **Memory contention on 15.69 GB host** | Heavy background apps + containers may slow execution | Lightweight `LocalExecutor` and targeted query/batch sizes |
| **ActivityWatch availability** | Local IDE tracking may not be active during all tests | Clean connector abstraction with `ide_sim` fallback |
