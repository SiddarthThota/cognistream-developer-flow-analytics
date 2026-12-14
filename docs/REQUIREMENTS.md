# CogniStream – Functional & Non-Functional Requirements

**Project:** CogniStream – Developer Flow-State & Cognitive Load Analytics  
**Organization:** Infotact Solutions (`ITS/DA/2679`)  
**Date:** 15 December 2026 (Day 2 – Task 1)  
**Target Release:** `v1.0.0`

---

## 1. Project Overview

CogniStream is an end-to-end data analytics and engineering application built on Apache Airflow, Python, Polars, ClickHouse, FastAPI, React, and Tremor. It ingests, normalizes, stores, analyzes, and visualizes observable developer activity events to surface insights into focus sessions, interruptions, context switching, and recovery intervals.

---

## 2. Problem Statement

Traditional engineering metrics (commits, lines of code, closed tickets) measure output volume but omit workflow friction. They do not show how often a developer's focus is fragmented by notifications, build failures, or tool switching, nor how long it takes to resume focused work afterward.

---

## 3. Project Objectives

1. Ingest observable developer activity events from real and clearly labelled simulated sources.
2. Standardize, validate, and deduplicate events into a unified UTC-based event contract.
3. Sessionize developer activity and detect uninterrupted flow-state proxy blocks (including 90+ minute sessions).
4. Identify interruption events, categorize sources, measure context-switching frequency, and compute post-interruption recovery intervals.
5. Persist raw and analytical data in ClickHouse and expose validated aggregations via FastAPI.
6. Present actionable, transparent insights in an interactive React + Tremor dashboard.

---

## 4. Stakeholders and Users

| Stakeholder / User | Role | Primary Interest |
|---|---|---|
| **Project Owner / Developer** | Siddarth Thota (Builder & Primary User) | Reliable local execution, clean architecture, reproducible demo, and viva readiness |
| **Technical Mentor / Architect** | ChatGPT (Project Architect & Reviewer) | Adherence to approved stack, data quality, and incremental roadmap delivery |
| **Evaluator / Engineering Reviewer** | Infotact Solutions Viva Panel / Engineering Manager | Clear metric definitions, real-vs-simulated transparency, and end-to-end working demo |

---

## 5. Functional Requirements

**Priority Legend:** `Must Have` | `Should Have` | `Could Have` | `Out of Scope`

### Ingestion & Normalization
| ID | Requirement | Priority | Acceptance / Verification Method |
|---|---|---|---|
| **FR-001** | The system shall extract public repository activity events (commits, pushes, PRs where accessible) from the GitHub REST API using Python. | Must Have | Unit test with mocked API response + live public API smoke test (`tests/`). |
| **FR-002** | The system shall extract local IDE/window/AFK activity from ActivityWatch (`localhost:5600`) when available, or fall back to clearly labelled `ide_sim` JSON fixtures. | Must Have | Unit tests for ActivityWatch parser and fixture loader; local check when ActivityWatch is running. |
| **FR-003** | The system shall ingest clearly labelled simulated Slack notification and CI/CD pipeline interruption events from structured JSON fixtures. | Must Have | Pytest fixture ingestion test verifying all events carry `is_simulated = true`. |
| **FR-004** | The system may optionally ingest historical public GitHub events from GH Archive (`.json.gz`) for supplemental dataset volume. | Could Have | Optional connector test on sample `.json.gz` slice (deferred unless core pipeline is complete). |
| **FR-005** | The system shall normalize all source payloads into the unified event contract defined in [DATA_DICTIONARY.md](./DATA_DICTIONARY.md), converting all timestamps to UTC. | Must Have | Pytest schema validation tests across all source types and timezone offsets. |
| **FR-006** | The system shall reject or quarantine events missing mandatory fields or containing contradictory provenance flags (`source`, `provenance_type`, `is_simulated`). | Must Have | Negative unit tests verifying invalid records fail validation without crashing the batch. |

### Processing, Orchestration & Storage
| ID | Requirement | Priority | Acceptance / Verification Method |
|---|---|---|---|
| **FR-007** | The Polars transformation layer shall clean, deduplicate (by deterministic `event_id`), and sort events chronologically per `developer_id`. | Must Have | Pytest tests verifying duplicate removal and chronological ordering. |
| **FR-008** | The system shall group events into bounded activity sessions using a documented inactivity threshold. | Must Have | Pytest sessionization tests covering boundary gaps and single-event sessions. |
| **FR-009** | The system shall detect uninterrupted flow-state proxy blocks (including evaluating 90+ minute continuous development blocks) and record interruption boundaries. | Must Have | Pytest tests with synthetic timelines including 90+ minute uninterrupted blocks and interrupted blocks. |
| **FR-010** | The system shall identify interruption events (`interruption_chat`, `interruption_cicd`), associate them with developer sessions, and compute interruption frequency. | Must Have | Pytest tests verifying source categorization and session-level counts. |
| **FR-011** | The system shall detect activity transitions across categories/tools and compute context-switching frequency and transition breakdowns. | Must Have | Pytest tests verifying transition detection and frequency calculation. |
| **FR-012** | The system shall compute post-interruption recovery intervals between an interruption event and subsequent resumed coding/VCS activity, handling missing or ambiguous recovery events explicitly. | Must Have | Pytest tests covering normal recovery, end-of-session (no recovery), and back-to-back interruptions. |
| **FR-013** | Apache Airflow DAGs shall orchestrate extraction, normalization, Polars transformation, and ClickHouse loading with logging and retry configuration. | Must Have | Airflow DAG parse check (`airflow dags list`) and successful local DAG run in Docker. |
| **FR-014** | ClickHouse shall store normalized events and analytical aggregates using time-series partitioning and sorting keys that prevent duplicate metric inflation on re-runs. | Must Have | Integration test loading the same batch twice and asserting unchanged row/metric counts. |

### Backend API & Frontend Dashboard
| ID | Requirement | Priority | Acceptance / Verification Method |
|---|---|---|---|
| **FR-015** | FastAPI shall expose a `/health` endpoint reporting API status and ClickHouse connectivity. | Must Have | FastAPI `TestClient` / HTTP `GET /health` check returning HTTP `200` (or `503` when DB unavailable). |
| **FR-016** | FastAPI shall expose validated analytical endpoints for overview KPIs, flow sessions, interruptions, context switching, and recovery metrics with date-range and source filters. | Must Have | FastAPI `TestClient` tests verifying schema-compliant JSON responses and `422` on invalid query params. |
| **FR-017** | The React + Tremor dashboard shall display KPI cards, flow-session visualizations, interruption charts, context-switching charts, and trend views driven by FastAPI responses. | Must Have | Frontend component tests + live E2E browser verification against running FastAPI. |
| **FR-018** | The dashboard shall provide interactive filters (date range, source/provenance mode) and handle loading, empty-state, and API error states gracefully. | Should Have | React UI tests for loading/empty/error states and manual filter verification. |

---

## 6. Non-Functional Requirements

| ID | Category | Requirement | Priority | Verification Method |
|---|---|---|---|---|
| **NFR-001** | **Reliability** | Pipeline tasks and API endpoints shall handle transient source errors, empty datasets, and unavailable external APIs gracefully with structured logging. | Must Have | Negative unit/integration tests and Airflow retry configuration review. |
| **NFR-002** | **Reproducibility** | The entire local stack (Airflow, ClickHouse, FastAPI, React) shall start and run deterministically from documented commands and `.env.example` templates. | Must Have | Clean-start smoke test following `README.md` / `ENVIRONMENT_SETUP.md`. |
| **NFR-003** | **Performance** | Polars transformations, ClickHouse queries, and FastAPI responses shall execute interactively for local demonstration-scale datasets without exhausting workstation RAM (`15.69 GB` total). | Should Have | Local execution observation during Day 26–28 integration and query profiling. |
| **NFR-004** | **Maintainability** | Codebase shall maintain strict separation across `ingestion/`, `processing/`, `airflow/`, `database/`, `backend/`, and `frontend/` with type hints and modular functions. | Must Have | Code structure review and linting/type-check inspection. |
| **NFR-005** | **Security** | Secrets (`GITHUB_TOKEN`, DB credentials) shall be loaded from environment variables (`.env`), excluded from Git via `.gitignore`, and never returned in API responses or logs. | Must Have | `.gitignore` audit, `git diff` secret scan, and FastAPI CORS/config review. |
| **NFR-006** | **Privacy** | Developer identities shall use pseudonymous `developer_id` values; raw window titles or PII shall not be exposed unnecessarily. | Must Have | Schema and fixture inspection against `DATA_DICTIONARY.md`. |
| **NFR-007** | **Usability** | Dashboard charts and KPIs shall clearly label units, metric definitions, and whether simulated data is included. | Must Have | UI visual inspection during Day 13, 20, and 25 reviews. |
| **NFR-008** | **Data Quality** | All stored events shall have valid UTC timestamps, deterministic `event_id`s, and validated provenance metadata. | Must Have | Polars validation suite + ClickHouse row-count/null checks. |
| **NFR-009** | **Testability** | Core ingestion, transformation, analytical, API, and frontend modules shall be testable offline using deterministic JSON fixtures without requiring live internet or private APIs. | Must Have | Running `pytest` and React test suite in offline/fixture mode. |

---

## 7. Business Rules

| ID | Rule | Rationale |
|---|---|---|
| **BR-001** | **Observable Proxy Boundary:** Metrics represent observable tool-activity proxies only and must never be labelled as psychological cognitive load or burnout diagnoses. | Ethical and scientific accuracy (Project Scope). |
| **BR-002** | **Real vs. Simulated Transparency:** Every event must carry `provenance_type` and `is_simulated`; simulated events must never be marked `is_simulated = false`. | Data integrity and viva defensibility. |
| **BR-003** | **UTC Standardization:** All event timestamps must be converted to UTC ISO-8601 before storage and sessionization. | Prevents timezone-offset bugs in session boundaries. |
| **BR-004** | **Idempotent Ingestion:** Re-ingesting identical events with the same `event_id` must not create duplicate records or inflate KPI totals. | Safe Airflow retries and repeatable demos. |
| **BR-005** | **Sessionization & Flow Blocks:** Activity sessions are bounded by a documented inactivity gap; uninterrupted flow blocks (e.g., 90+ minutes) break when an interruption event or inactivity gap exceeds documented thresholds (formalized in `docs/METRICS.md` on Week 2–3). | Consistent analytical definitions across Polars, SQL, and UI. |
| **BR-006** | **Recovery Interval Rule:** Recovery time is measured from an interruption timestamp to the next resumed coding/VCS event within the same session or recovery window; missing/ambiguous cases are recorded as null/unrecovered rather than guessed. | Prevents fabricated analytical values. |

---

## 8. Data Requirements

- **DR-001:** Support JSON/NDJSON ingestion from GitHub REST API, ActivityWatch (or `ide_sim`), `slack_sim`, and `cicd_sim`.
- **DR-002:** Enforce the unified event contract (`docs/DATA_DICTIONARY.md`) with strict required vs. optional nullability rules.
- **DR-003:** Preserve source-specific attributes in a structured `metadata` JSON field only when they add analytical value without leaking PII.
- **DR-004:** Retain raw ingested snapshots/files or raw ClickHouse tables alongside transformed session/metric tables for auditability.

---

## 9. Security and Privacy Requirements

- **SPR-001:** Store no API tokens, passwords, or private keys in Git history or documentation.
- **SPR-002:** Use `.env.example` with placeholder values only; keep `.env` ignored in `.gitignore`.
- **SPR-003:** Restrict FastAPI CORS origins via environment configuration rather than open wildcards in production-like mode.
- **SPR-004:** Sanitize or omit sensitive local file paths/window titles from ActivityWatch events before persistence.
- **SPR-005:** Use pseudonymous `developer_id` identifiers rather than personal email addresses or full legal names.

---

## 10. Out-of-Scope Requirements

| ID | Excluded Capability | Reason |
|---|---|---|
| **OOS-001** | Psychological or medical diagnosis (burnout, stress, mental fatigue) | Outside observable event scope; requires clinical methodology |
| **OOS-002** | Individual employee surveillance, keystroke logging, or performance scoring | Ethical boundary; tool is for workflow friction analysis |
| **OOS-003** | Unauthorized private Slack workspace or private enterprise CI/CD scraping | No authorized credentials; replaced by `slack_sim` and `cicd_sim` |
| **OOS-004** | Kubernetes, multi-region cloud clusters, or Kafka/Flink streaming | Unnecessary complexity for local 32-day internship scope |
| **OOS-005** | Predictive AI/ML models or LLM coaching | Not justified by core project objectives |

---

## 11. Requirement Priorities Summary

- **Must Have:** `FR-001`–`FR-003`, `FR-005`–`FR-017`, `NFR-001`–`NFR-002`, `NFR-004`–`NFR-009`, `BR-001`–`BR-006`.
- **Should Have:** `FR-018` (advanced dashboard filters & full state polish), `NFR-003` (interactive local query performance).
- **Could Have:** `FR-004` (GH Archive optional historical connector).
- **Out of Scope:** `OOS-001`–`OOS-005`.

---

## 12. Acceptance Criteria

Aligned with [PROJECT_SCOPE.md](./PROJECT_SCOPE.md#L120-L131):

- **AC-001:** Valid events from real and simulated sources extract and serialize to JSON without unhandled errors (`FR-001`–`FR-003`).
- **AC-002:** Normalized events conform to `DATA_DICTIONARY.md` with UTC timestamps and valid provenance (`FR-005`, `FR-006`, `BR-002`, `BR-003`).
- **AC-003:** Repeated ingestion of identical events produces identical ClickHouse row/metric counts (`FR-007`, `FR-014`, `BR-004`).
- **AC-004:** Sessionization, 90+ minute flow-block detection, interruptions, context switching, and recovery intervals pass unit and edge-case tests (`FR-008`–`FR-012`, `BR-005`, `BR-006`).
- **AC-005:** Airflow DAG parses and executes the ingestion-to-ClickHouse workflow cleanly (`FR-013`).
- **AC-006:** FastAPI `/health` and analytical endpoints validate inputs and return ClickHouse-backed JSON (`FR-015`, `FR-016`).
- **AC-007:** React + Tremor dashboard renders live FastAPI metrics with filters and loading/empty/error handling (`FR-017`, `FR-018`, `NFR-007`).
- **AC-008:** Setup and execution instructions reproduce the working system cleanly (`NFR-002`, `NFR-005`).

---

## 13. Requirement-to-Test Traceability

| Requirement Group | Planned Implementation Module | Planned Verification / Test Suite | Planned Target Day |
|---|---|---|---|
| `FR-001`–`FR-004` | `ingestion/` | `tests/ingestion/` (Pytest mocked + fixture tests) | Days 4–5 |
| `FR-005`–`FR-006`, `DR-001`–`DR-003` | `ingestion/` / `processing/` | `tests/test_normalization.py` (schema & negative tests) | Day 5, 10 |
| `FR-007`–`FR-012`, `BR-005`–`BR-006` | `processing/` | `tests/processing/` (Polars dedup, session, flow, recovery tests) | Days 10, 15–21 |
| `FR-013` | `airflow/` | Airflow DAG parse & local Docker run verification | Day 6, 14 |
| `FR-014` | `database/` + `processing/` | ClickHouse idempotency & count integration test | Days 9, 11 |
| `FR-015`–`FR-016`, `NFR-005` | `backend/` | `tests/backend/` (FastAPI `TestClient` + validation tests) | Days 22–23, 27 |
| `FR-017`–`FR-018`, `NFR-007` | `frontend/` | React component tests + live E2E dashboard smoke test | Days 13, 24, 27–28 |
