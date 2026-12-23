# CogniStream – Project Status

**Last Updated:** 23 December 2026 (Day 10 – Completed Locally, Pending Git Publication)

**Current Phase:** Week 2 – Data Engineering and Base Metrics (Day 10: Polars Transformation Module Implemented & Validated Locally)

**Overall Completion:** Days 1–9 Published (`origin/main` at `3a156a8c8328537a968f547d1726a068051e61e8`); Day 10 Completed Locally (not yet published; `269/269` offline Pytest passing, 10 of 32 calendar days active)

---

## 1. Project Identity & Overview

| Attribute | Value |
|---|---|
| **Project Name** | CogniStream – Developer Flow-State & Cognitive Load Analytics |
| **Organization** | Infotact Solutions |
| **Domain** | Data Analytics & Engineering |
| **Assignment Number** | ITS/DA/2679 |
| **Project Duration** | 14 December 2026 – 14 January 2027 (32 calendar days) |
| **Repository** | `https://github.com/SiddarthThota/cognistream-developer-flow-analytics` |
| **Active Branch** | `main` |
| **Latest Published Commit** | `3a156a8c8328537a968f547d1726a068051e61e8` (`docs: record Day 9 completion and transformation design approval`) |
| **Development Type** | Individual Project |

### Project Objective

CogniStream analyzes observable developer activity event data (GitHub, IDE/ActivityWatch, simulated Slack notifications, and simulated CI/CD events) to provide analytical insights into developer activity patterns, uninterrupted flow-state proxy sessions, context-switching frequency, interruption sources, and post-interruption recovery intervals.

> **Scope Boundary:** CogniStream analyzes observable event patterns and flow-state proxy metrics only; it does **not** directly measure or diagnose psychological cognitive load.

---

## 2. Official Technology Stack & Current Status

| Layer | Technology | Current Status |
|---|---|---|
| **Orchestration** | Apache Airflow `3.4.1` + PostgreSQL `16` | Deployed in Docker (`airflow/`, `cognistream-airflow` Compose project, `LocalExecutor`); simulated-only end-to-end DAG validated; stack currently stopped cleanly with named volumes preserved |
| **Ingestion** | Python `3.12` + `httpx` | Day 4 connectors (`ingestion/`) implemented and offline-tested for `github_api`, `activitywatch`, and fixture loaders (`ide_sim`, `slack_sim`, `cicd_sim`); live GitHub/ActivityWatch ingestion inside Airflow not yet executed |
| **Normalization & Polars Processing** | Python `3.12.15` + Pydantic v2 + Polars `2.2.0` | Day 5 normalization/quarantine (`processing/`), Day 8 Polars loader (`processing/polars_loader.py`), ClickHouse-to-Polars pipeline (`processing/clickhouse_pipeline.py`), and Day 10 transformation orchestration (`processing/transformer.py`) implemented and verified; Week 3 analytics (`FR-008`–`FR-012`) not yet implemented |
| **Analytical Database** | ClickHouse `26.8.70.13` (`clickhouse/clickhouse-server:26.8-alpine`) | Deployed in Docker (`database/`, `cognistream-clickhouse` Compose project, running & healthy); `cognistream.raw_events` schema created; `ClickHouseSettings`, `ClickHouseClient`, `insert_events()`, and `fetch_raw_events()` / `iter_raw_event_pages()` implemented and verified; `8` logical / `8` physical synthetic rows preserved |
| **Backend API** | FastAPI | Not yet implemented (Planned: Days 22–23); `fastapi` & `uvicorn` installed in `.venv` |
| **Frontend & Charts** | React + Tremor | Not yet scaffolded (Roadmap lists Day 7; deferred while ClickHouse/processing foundation was prioritized); Node.js `v24.14.1` & npm `11.11.0` verified |
| **Testing & Containers** | Pytest `9.2.0`, Docker Desktop `4.42.1` / Engine `28.2.2`, WSL2 `2.5.10.0` | `269/269` offline Pytest passing (`pip check` clean); container execution validated on Day 6 (Airflow `3.4.1`) and Day 7 (ClickHouse `26.8.70.13`) |

---

## 3. Current Implemented Architecture

```text
Source Connectors & Fixtures (ingestion/)
  [github_api | activitywatch | ide_sim | slack_sim | cicd_sim]
        │
        ▼
Apache Airflow 3.4.1 Ingestion DAG (airflow/dags/cognistream_ingestion_dag.py)
  validate_config → extract_sources → normalize_records → validate_output
        │                                                       │
        │  (run-scoped JSONL staging, POSIX 0700/0600)          ▼
        │                                           persist_to_clickhouse (retries=0)
        │                                                       │
        ▼                                                       ▼
  summarize_run                               ClickHouse cognistream.raw_events
                                              (ReplacingMergeTree(_ingested_at))
                                                                │
                                                                ▼
                                              ClickHouse Reader (database/reader.py)
                                              fetch_raw_events() / iter_raw_event_pages()
                                              (parameterized SQL, FINAL, keyset pagination)
                                                                │
                                                                ▼
                                              Polars Loader & Pipeline (processing/)
                                              rows_to_polars() / validate_polars_events()
                                              load_events_from_clickhouse()
                                                                │
                                                                ▼
                                              Polars Transformation Layer (processing/transformer.py)
                                              transform_raw_records() / split_by_provenance()
                                              (CleanedEventsResult: local, pending Git publication)
```

> **Note:** Day 10 Polars transformation orchestration (`processing/transformer.py`) is implemented and tested locally (pending Git publication). Week 3 analytical metrics (sessionization, flow blocks, interruptions, context switching, recovery intervals), FastAPI endpoints, and the React + Tremor dashboard are **not yet implemented**.

---

## 4. Day-by-Day Progress (Days 1–9)

### Day 1 – Project Foundation (14 December 2026)
- **Implementation:** Completed initial repository audit; created `docs/DEVELOPMENT_ROADMAP.md`, `docs/PROJECT_STATUS.md`, `docs/PROJECT_SCOPE.md`, `docs/DATA_SOURCE_STRATEGY.md`, and `docs/ENVIRONMENT_SETUP.md`.
- **Validation:** Verified repository structure, `origin` remote, `main` tracking branch, data-source feasibility, and workstation toolchain baseline (historical 14 Dec 2026 audit: Python `3.13.14`, Node `v24.14.1`, Git `2.52.0`, Docker installed but stopped).
- **Publication:** Published to `origin/main` in `3247a8e` (`docs: establish CogniStream project foundation`) and `41c2e24` (`docs: record Day 1 completion`).

### Day 2 – Requirements and Architecture (15 December 2026)
- **Implementation:** Created `docs/REQUIREMENTS.md` (`FR-001`–`FR-018`, `NFR-001`–`NFR-009`, `BR-001`–`BR-006`, `AC-001`–`AC-008`), `docs/ARCHITECTURE.md`, and authoritative `docs/DATA_DICTIONARY.md` (12-field `UnifiedEvent` contract, provenance matrix, UTC microsecond timestamps, HMAC-SHA-256 pseudonymization, full 64-hex SHA-256 fallback event IDs, canonical JSON metadata rules).
- **Validation:** Cross-document consistency review and technical review corrections applied.
- **Publication:** Published to `origin/main` in `ae355f0fb823cd6d852dfa4a05ebf40f026c011a` (`docs: finalize requirements architecture and event schema`).

### Day 3 – Development Environment (16 December 2026)
- **Implementation:** Created `.gitignore`, `.env.example` (placeholder keys only), and isolated Python `3.12.15` `.venv` with 9 core packages (Apache Airflow intentionally excluded for Docker).
- **Validation:** Verified `pip check` clean, `.env` ignored by Git, Node `v24.14.1` / npm `11.11.0`, Git `2.52.0`, Docker Desktop `4.42.1` / Engine `28.2.2` / Compose `v2.37.1`, and WSL2 `2.5.10.0` (final Day 3 result: `PARTIAL PASS`; **Docker container execution was not yet tested on Day 3 and was validated later on Day 6**).
- **Publication:** Published to `origin/main` in `811fe70f19dd9ccb5f4cb46f87357ccf6919bdea` (`chore: finalize Day 3 development environment setup`).

### Day 4 – Source Ingestion Connectors (17 December 2026)
- **Implementation:** Built `ingestion/base.py`, `ingestion/config.py`, `ingestion/exceptions.py`, `ingestion/github/` (`GitHubConnector` with bounded pagination and same-origin HTTPS validation), `ingestion/activitywatch/` (`ActivityWatchConnector` with privacy sanitization), and `ingestion/fixtures/` (`FixtureLoaderConnector`) plus sample JSON fixtures under `data/fixtures/` (`ide_sim`, `slack_sim`, `cicd_sim`).
- **Validation:** Offline ingestion test suite passed (`24/24` tests, including pagination origin security regression tests). Live ActivityWatch extraction was not tested (service not installed locally).
- **Publication:** Published to `origin/main` in `eee931e5edcaa0ccf9186b499bec9a1c80510b4c` (`feat: implement Day 4 source ingestion connectors`).

### Day 5 – Normalization (18–19 December 2026)
- **Implementation:** Built `processing/exceptions.py`, `processing/timestamps.py` (strict UTC microsecond parsing), `processing/source_mapping.py`, `processing/identity.py` (native ID priority + 64-hex SHA-256 fallback + keyed HMAC-SHA-256 developer pseudonymization requiring 32+ char `PSEUDONYM_HMAC_KEY`), `processing/models.py` (frozen 12-field `UnifiedEvent`, immutable `PROVENANCE_MATRIX`, deep-frozen metadata), `processing/normalizer.py` (`normalize_batch()`, sanitized `QuarantineRecord`, immutable `BatchNormalizationResult`), and `tests/integration/test_processing_pipeline.py`.
- **Validation:** Offline Pytest suite passed (`150/150` tests: `24` ingestion, `121` processing, `5` integration), clean `pip check` and `git diff --check`.
- **Publication:** Published to `origin/main` in `b1730f11a5a55076441d44fffb2892eba4ecd137` (`feat: complete Day 5 data normalization and integration testing`).

### Day 6 – Apache Airflow (19 December 2026)
- **Implementation:** Added `airflow/Dockerfile` (Apache Airflow `3.4.1` + Python `3.12` with official constraints, `httpx==0.28.1`), `airflow/requirements-airflow.txt`, `airflow/docker-compose.yaml` (`cognistream-airflow`, `LocalExecutor`, PostgreSQL `16`, required DB password with no `:-airflow` fallback, least-privilege secret scoping, `ACTIVITYWATCH_CONTAINER_URL` host/container separation), `airflow/dags/cognistream_ingestion_dag.py` (`cognistream_initial_ingestion`, `schedule=None`, `catchup=False`, `max_active_runs=1`), and `tests/airflow/test_cognistream_ingestion_dag.py`. Updated `.env.example`.
- **Validation:** Resolved Day 3's carry-forward item with successful Docker container execution test (`hello-world` and Airflow `3.4.1` stack); `DagBag` validation passed with zero import errors; live simulated-only DAG run (`day6_task6_sim_validation_001`) succeeded (`5/5` tasks, POSIX `0700`/`0600` staging permissions, zero XCom/log leaks, `staging_only=True`, `permanent_storage_persisted=False`); `163/163` offline Pytest passing. Stack shut down cleanly preserving named volumes. Live GitHub/ActivityWatch extraction inside Airflow was not executed.
- **Publication:** Published to `origin/main` in `e0fa621d196d59b2abfa386585bb78c873b3a5d1` (`feat: add Airflow 3.4.1 deployment and initial ingestion DAG`).

### Day 7 – ClickHouse (20 December 2026)
- **Implementation:** Added `database/docker-compose.yaml` (`cognistream-clickhouse`, `clickhouse/clickhouse-server:26.8-alpine`, loopback-only `127.0.0.1:8123` & `127.0.0.1:9000`, `mem_limit: 1024m`, named volume `cognistream-clickhouse-data`), `database/schema.sql` (`cognistream.raw_events`, 12 contract fields + `_ingested_at`, `ReplacingMergeTree(_ingested_at)`, `PARTITION BY toYYYYMM(timestamp)`, `ORDER BY (developer_id, timestamp, event_id)`), `database/config.py` (`ClickHouseSettings`), `database/client.py` (`ClickHouseClient`), `database/writer.py` (`serialize_event`, `prepare_event_rows`, `insert_events` restricted to `cognistream.raw_events`), `database/README.md`, and `tests/database/` (`test_config.py`, `test_client.py`, `test_writer.py`). Aligned `developer_id` ClickHouse type to `String` in `docs/DATA_DICTIONARY.md`. Wired `persist_to_clickhouse` (`retries=0`) into `airflow/dags/cognistream_ingestion_dag.py` with read-only `../database` mount and scheduler-only `CLICKHOUSE_*` env vars in `airflow/docker-compose.yaml`.
- **Validation:** Verified ClickHouse `26.8.70.13` HTTP & TCP health; executed controlled live Task 5 synthetic insertion & repeat (`ide_sim:day7_live_val_001..003`, observing `6` physical / `3` `FINAL` rows); executed two controlled simulated-only Airflow-to-ClickHouse E2E runs (`day7_task6_e2e_run_001` & `day7_task6_e2e_run_002`, `6/6` tasks `success`, zero XCom/log leaks, `16` physical / `8` `FINAL` rows total at Day 7 closure); shut down Airflow cleanly preserving all volumes and synthetic records; `223/223` offline Pytest passing (`16` Airflow, `57` database, `150` ingestion/processing/integration).
- **Publication:** Published to `origin/main` in `ff2e5c133972140497293348a918322ba3bbac16` (`feat: implement ClickHouse deployment, schema, writer, and Airflow persistence`).

### Day 8 – Processing Foundation (21 December 2026)
- **Implementation:** Added `database/reader.py` (`fetch_raw_events`, `iter_raw_event_pages`, `RawEventPage`, `ClickHouseReadError` — parameterized `SELECT ... FROM cognistream.raw_events FINAL`, keyset pagination on `(developer_id, timestamp, event_id)`, strict cursor validation, `query_tz="UTC"`), `processing/polars_loader.py` (`UNIFIED_EVENT_POLARS_SCHEMA`, `events_to_polars`, `rows_to_polars`, `validate_polars_events` — exact 12-column schema, canonical JSON metadata checks, strict duplicate/conflict rejection, deterministic sort), `processing/clickhouse_pipeline.py` (`load_events_from_clickhouse`, `ClickHouseLoadResult`, cross-page duplicate reconciliation), and unit tests (`tests/database/test_reader.py`, `tests/processing/test_polars_loader.py`, `tests/processing/test_clickhouse_pipeline.py`). Updated package exports in `database/__init__.py` and `processing/__init__.py` (also recovered `processing/__init__.py` after an accidental rename to `processing/processing_init.py.py`, preserving all Day 5 and Day 8 exports).
- **Validation:** Read-only live verification confirmed ClickHouse `cognistream.raw_events` had naturally compacted via background `ReplacingMergeTree` merges to `8` physical / `8` `FINAL` rows and loaded cleanly into an 8-row, 12-column UTC Polars DataFrame; Day 8 final pre-publication audit confirmed **`256/256` offline Pytest passing** (`33` targeted Day 8 tests + `223` existing tests), clean `pip check`, clean `git diff --check`, and zero real secret hits.
- **Publication:** Published to `origin/main` in `361b4622b1db2e2c600015a8307fb75fa8d077d5` (`feat: implement ClickHouse reader and Polars processing pipeline`).

### Day 9 – Audit, Reconciliation & Transformation Design (22 December 2026)
- **Overall Status:** **COMPLETED – Tasks 1, 2 and 3 reviewed and approved** (local documentation only; **not yet published** to GitHub).
- **Task 1 – Repository, Database & Processing Integration Audit (`PASS – Reviewed and approved`):**
  - Verified repository baseline (`main` == `origin/main` at `361b4622b1db2e2c600015a8307fb75fa8d077d5`), ClickHouse `26.8.70.13` health, `cognistream.raw_events` schema, database reader, and Polars pipeline.
  - Reported validation evidence: live read-only `load_events_from_clickhouse()` returned `8` unique logical events (`8` physical / `8` `FINAL`), full offline Pytest suite `256 passed` (`5.11s`), and `pip check` reported no broken requirements found.
- **Task 2 – Project Status Documentation Reconciliation (`COMPLETED – Reviewed and approved`):**
  - Reconciled `docs/PROJECT_STATUS.md` through Day 8 (including implementation, validation, and publication status) and completed review.
- **Task 3 – Polars Transformation Requirements & Technical Design Review (`COMPLETED – Design approved`):**
  - Approved design decisions for upcoming **Day 10** implementation (future work; **not yet implemented**):
    - Proposed module: `processing/transformer.py`.
    - Proposed functions: `transform_raw_records()` and `split_by_provenance()`.
    - Proposed result structure: main cleaned DataFrame, quarantined records, and processing statistics.
    - Provenance splitting returns real events first and simulated events second.
    - Preserve `application` and `repository` values verbatim; no additional trimming.
    - Reuse existing validation functionality rather than duplicating checks.
    - Collapse identical duplicates; conflicting duplicate `event_id`s must fail safely.
    - Use eager Polars processing for bounded batches.
- **Task 4 – Official Day 9 Closure & Documentation Update (`COMPLETED – Approved and published`):**
  - Updated `docs/PROJECT_STATUS.md` to record Day 9 Tasks 1–3 approvals and approved Day 10 transformation design decisions.
- **Publication:** Published to `origin/main` in `3a156a8c8328537a968f547d1726a068051e61e8` (`docs: record Day 9 completion and transformation design approval`).

### Day 10 – Polars Transformation Implementation (23 December 2026)
- **Overall Status:** **COMPLETED LOCALLY – Tasks 1, 2 and 3 implemented and validated** (not yet published to GitHub).
- **Task 1 – Readiness Audit (`PASS – Approved`):**
  - Verified repository baseline (`main` == `origin/main` at `3a156a8c8328537a968f547d1726a068051e61e8`) and inspected existing processing interfaces.
  - Confirmed `256/256` existing offline Pytest tests passed before implementation; approved implementation readiness.
- **Task 2 – Transformation Implementation (`COMPLETED – Reviewed and approved`):**
  - Implemented `processing/transformer.py` with `CleanedEventsResult` (frozen dataclass with arithmetic invariants), `transform_raw_records()` (single-pass normalization → Polars conversion → dedup/sort → validation), and `split_by_provenance()` (vectorized `(real_events, simulated_events)` split).
  - Updated package exports in `processing/__init__.py` and added unit tests in `tests/processing/test_transformer.py` (`13` tests, including missing developer identity quarantine and non-iterable outer-input guard).
  - Verified full suite **`269 passed`**, clean `pip check`, and clean `git diff --check`.
- **Task 3 – Integration Validation (`PASS – Reviewed and approved`):**
  - Verified offline fixture transformation (`ide_sim`, `slack_sim`, `cicd_sim`: `5/5` simulated events).
  - Validated read-only ClickHouse-to-Polars integration (`load_events_from_clickhouse()` → `validate_polars_events()` → `split_by_provenance()`) with all `8` existing synthetic logical records preserved.
  - Targeted tests: **`53 passed`** (`2.55s`); full regression suite: **`269 passed`** (`6.47s`); zero integration defects identified.
- **Task 4 – Project Status Update & Final Implementation Audit (`Completed locally, pending Git publication`):**
  - Documentation updated (`docs/PROJECT_STATUS.md`).
  - Final implementation audit completed with zero unrelated modifications.
  - Validation confirmed: `269/269` tests passed, `pip check` clean, `git diff --check` passed.
  - Four intended publication files identified: `docs/PROJECT_STATUS.md`, `processing/__init__.py`, `processing/transformer.py`, `tests/processing/test_transformer.py`.
- **Publication:** Pending explicit Project Owner authorization to commit and push.

---

## 5. Current Project State (23 December 2026)

- **Published Baseline:** `main` synchronized with `origin/main` at `3a156a8c8328537a968f547d1726a068051e61e8`.
- **Day 10 Status:** **COMPLETED LOCALLY – Not yet published** (`processing/transformer.py`, `processing/__init__.py`, `tests/processing/test_transformer.py`, and `docs/PROJECT_STATUS.md`).
- **Next Planned Milestone:** Day 11 – Data loading pipeline integration and validation.
- **Live Data Provenance Note:** All `8` logical records currently stored in `cognistream.raw_events` are **explicitly tagged simulated fixture/synthetic records** (`is_simulated=True`). Live GitHub REST API and live ActivityWatch ingestion inside Airflow have not yet been executed.

---

## 6. Remaining Work (Per `docs/DEVELOPMENT_ROADMAP.md`)

> **Schedule Note:** ClickHouse deployment/schema/writer (originally Days 8–9) and the ClickHouse-to-Polars loader/pipeline were completed ahead of schedule on Days 7–8. React + Tremor frontend scaffolding (originally Day 7) remains pending.

- [x] **Day 10 – Polars Transformations (`FR-007`):** Implemented locally & validated (`processing/transformer.py`, `tests/processing/test_transformer.py`; pending Git publication).
- [ ] **Day 11 – Data Loading Pipeline:** Complete repeatable Polars-to-ClickHouse loading and failure-handling integration checks.
- [ ] **Day 12 – Base Analytical Metrics:** Document formal KPI definitions in `docs/METRICS.md` and validate baseline analytical queries (commits, IDE duration, event counts).
- [ ] **Day 7 (Deferred) & Day 13 – React + Tremor Frontend Scaffold & Initial Dashboard:** Initialize `frontend/` with KPI cards and baseline charts (clearly labelling simulated data).
- [ ] **Day 14 – Mid-Review Readiness:** Consolidated Week 2 technical review and status report.
- [ ] **Days 15–21 – Week 3 Advanced Analytics (`FR-008`–`FR-012`):** Activity sessionization, 90+ minute flow-block detection, interruption attribution, context-switching frequency, post-interruption recovery intervals, and analytical tests.
- [ ] **Days 22–28 – Week 4 Backend & Integration:** FastAPI service (`backend/`), React dashboard live integration, performance/security review, full test suite, and `v1.0.0` RC.
- [ ] **Days 29–32 – Final Buffer & Submission:** Final QA, documentation, demo/viva preparation, and internship submission (deadline: 14 January 2027).

---

## 7. Key Technical Risks & Constraints

| Risk | Impact | Mitigation Strategy |
|---|---|---|
| **Host RAM Headroom (`15.69 GB` total, ~`2 GB` free)** | Running Airflow (`~772 MiB`), ClickHouse (`1024m` cap), FastAPI, and React concurrently can strain host memory | Keep Airflow and ClickHouse in separate Compose projects; stop unused stacks; use keyset pagination (`page_size <= 5000`) |
| **Asynchronous `ReplacingMergeTree` Merges** | Ordinary `SELECT` queries may temporarily return duplicate physical rows before background merges | Use `FINAL` or `argMax(..., _ingested_at)` grouped by `(developer_id, timestamp, event_id)`; never rely on `OPTIMIZE TABLE FINAL` per insert |
| **No Exactly-Once Physical Writes** | Ambiguous HTTP timeout on ClickHouse `INSERT` may leave write outcome uncertain | `persist_to_clickhouse` uses `retries=0` and fails closed rather than blindly retrying |
| **ActivityWatch & Live Source Availability** | ActivityWatch is not installed locally; live GitHub/ActivityWatch Airflow runs remain untested | Maintain explicit provenance separation between `real_*` and `simulated_fixture` data in all tables, metrics, and UI views |
| **Metric Definition Drift** | Inconsistent rules across Polars, SQL, API, and UI | Formalize definitions in `docs/METRICS.md` prior to analytical implementation |
| **Scope Creep** | Unapproved ML or enterprise features could jeopardize the 14 January 2027 deadline | Enforce `docs/PROJECT_SCOPE.md` and `v1.0.0` mandatory deliverables |
