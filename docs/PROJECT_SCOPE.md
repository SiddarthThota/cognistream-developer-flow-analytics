# CogniStream – Project Scope & Initial Requirements

**Project:** CogniStream – Developer Flow-State & Cognitive Load Analytics  
**Organization:** Infotact Solutions  
**Assignment Number:** ITS/DA/2679  
**Timeline:** 14 December 2026 – 14 January 2027  
**Target Release:** `v1.0.0`

---

## 1. Project Background

Software engineering teams commonly evaluate productivity using output-oriented metrics such as commit counts, lines of code, and closed tickets. While these indicators capture completed artifacts, they do not explain workflow friction—such as frequent context switching, poorly timed interruptions, or fragmented work intervals—that disrupts sustained focus.

CogniStream is an end-to-end data analytics and engineering project developed for Infotact Solutions (`ITS/DA/2679`) to ingest, process, store, analyze, and visualize observable developer activity events using a modern analytical stack (Apache Airflow, Python, Polars, ClickHouse, FastAPI, React, and Tremor).

---

## 2. Problem Statement

Output-based engineering metrics fail to capture how interruptions and context switches fragment a developer's workday. Without structured visibility into:

- When uninterrupted development sessions occur,
- How frequently interruptions and tool/task transitions happen, and
- How long it takes to resume focused work after an interruption,

engineering teams cannot objectively assess workflow friction or identify opportunities to improve the development environment.

---

## 3. Project Objectives

1. **Analyze developer activity patterns** across code, IDE, and notification event streams.
2. **Identify uninterrupted development sessions** (flow-state proxy blocks) using documented sessionization rules.
3. **Measure context-switching frequency** and categorize activity transitions.
4. **Identify and categorize interruption sources** and associate them with active sessions.
5. **Analyze post-interruption recovery patterns** using documented recovery-interval rules.
6. **Define and compute flow-state proxy metrics** with explicit assumptions and limitations.
7. **Deliver an interactive analytics dashboard** backed by an analytical database and validated REST API.

---

## 4. In-Scope Features

### A. Developer Activity Ingestion
- **GitHub Activity:** Repository events, commits, pull requests (where accessible), and activity timestamps via Python extraction modules.
- **IDE Activity:** Application and IDE usage sessions (including active/inactive periods where supported) via ActivityWatch or a validated VS Code activity source.
- **Simulated Slack Events:** Clearly labelled simulated notification and message events with interruption timestamps and categories.
- **Simulated CI/CD Events:** Clearly labelled simulated build/pipeline notifications and interruption timestamps.
- **Orchestration & Traceability:** Scheduled/repeatable ingestion via Apache Airflow DAGs, explicitly distinguishing real API-collected events from simulated/fixture events.

### B. Data Processing (Polars)
- **Event Normalization:** Mapping heterogeneous source payloads into a unified event structure.
- **Timestamp Standardization:** Consistent timezone-aware (UTC) timestamp parsing and formatting.
- **Missing-Value Handling:** Explicit rules for optional vs. required fields and invalid-record handling.
- **Duplicate Detection:** Deterministic deduplication to support safe repeated ingestion and Airflow retries.
- **Activity Sessionization:** Grouping chronologically ordered events into bounded developer activity sessions using documented inactivity thresholds.

### C. Analytical Engine
- **Baseline Activity Analytics:** Total commits, IDE active duration, and event counts by source/category.
- **Uninterrupted Flow-Block Detection:** Identifying continuous development sessions (including evaluation of the 90+ minute flow-block scenario) based on documented interruption boundaries.
- **Interruption Identification:** Detecting interruption events, categorizing sources, and calculating interruption frequency per session/period.
- **Context-Switching Analytics:** Identifying activity transitions, categorizing transition types, and computing switching frequency.
- **Recovery-Time Calculations:** Measuring intervals between interruption events and subsequent resumed development activity, with explicit handling of missing or ambiguous recovery events.

### D. Data Storage (ClickHouse)
- **OLAP Analytical Storage:** Local ClickHouse deployment configured for time-series event analytics.
- **Raw & Processed Structures:** Defined tables with appropriate column types, partitioning, sorting keys, and idempotent loading from Polars.

### E. Backend API (FastAPI)
- **Service Foundation:** Modular FastAPI application connected to ClickHouse with environment-based configuration and health-check endpoint (`/health`).
- **Analytical Endpoints:** Endpoints serving aggregated KPIs, flow-session data, interruption summaries, and context-switching/recovery metrics.
- **Validation & Error Handling:** Pydantic query/response validation, structured HTTP error responses, and safe CORS configuration.

### F. Frontend Dashboard (React + Tremor)
- **Application Layout:** Responsive React dashboard using Tremor analytics components and clear navigation.
- **Visualizations:** KPI cards, flow-session timelines/summaries, interruption breakdowns, context-switching charts, and trend/distribution views.
- **Interactivity & States:** Useful filters (e.g., date range, source/category) along with loading, empty-state, and API error handling.

---

## 5. Out-of-Scope Features

The first release (`v1.0.0`) explicitly **will not** implement:

- **Psychological or Medical Diagnosis:** CogniStream will not diagnose burnout, stress, fatigue, or any psychological condition.
- **Direct Cognitive Load Measurement:** Observable activity patterns (sessions, transitions, interruptions, recovery intervals) are **analytical proxies only**—not definitive measurements of internal mental or cognitive state.
- **Employee Surveillance or Performance Scoring:** No individual developer ranking, productivity scoring, keystroke logging, or screen/webcam monitoring.
- **Unapproved Private Integrations:** No unauthorized scraping or access to private Slack workspaces, private repositories, or enterprise tools without verified credentials.
- **Unnecessary Enterprise Infrastructure:** No multi-region cloud clusters, Kubernetes deployments, SSO/RBAC identity providers, or distributed streaming brokers beyond the approved local/Docker stack.
- **Unjustified AI/ML Features:** No predictive ML models, LLM-based coaching, or anomaly-detection models not required by the project objectives.
- **Timeline-Prohibitive Features:** Real-time sub-second streaming or multi-tenant SaaS billing/onboarding that cannot be completed reliably within the 32-day internship schedule.

---

## 6. Major System Capabilities (Essential for `v1.0.0`)

1. **Reproducible Local Infrastructure:** Containerized/local setup for Airflow and ClickHouse alongside Python and Node.js services.
2. **End-to-End Automated Pipeline:** Ingestion → Normalization → Polars Transformation → ClickHouse Load orchestrated by Airflow.
3. **Transparent Data Provenance:** Every stored event and dashboard view distinguishes genuine API data from simulated/fixture data.
4. **Documented Metric Engine:** Deterministic, testable calculation rules for sessions, flow blocks, interruptions, context switches, and recovery intervals.
5. **API-Driven Dashboard:** FastAPI serving validated ClickHouse aggregations to a responsive React + Tremor UI.

---

## 7. Expected Deliverables

### Mandatory Deliverables (Required for `v1.0.0`)
1. **Data Ingestion Modules:** Python connectors for GitHub, IDE/ActivityWatch, simulated Slack, and simulated CI/CD events (`ingestion/`).
2. **Apache Airflow Orchestration:** Configured Airflow DAGs with logging, retries, and idempotent execution (`airflow/`).
3. **Polars Transformation Pipeline:** Cleaning, timestamp normalization, deduplication, sessionization, and analytical computations (`processing/`).
4. **ClickHouse Database:** Schema DDL, partitioning/sorting strategy, and verified data loading (`database/`).
5. **Flow-State & Interruption Analytics:** Documented and validated baseline, flow-block, interruption, context-switching, and recovery-time metrics (`docs/METRICS.md`).
6. **FastAPI Backend:** Health check, validated analytical endpoints, and ClickHouse integration (`backend/`).
7. **React + Tremor Dashboard:** Interactive visualizations connected to FastAPI with filters and error/loading states (`frontend/`).
8. **Testing & Validation:** Pytest unit/integration/API tests and React frontend tests (`tests/`, `docs/TESTING.md`).
9. **Technical Documentation:** Complete `README.md` and `docs/` suite (`DEVELOPMENT_ROADMAP.md`, `PROJECT_STATUS.md`, `PROJECT_SCOPE.md`, `REQUIREMENTS.md`, `ARCHITECTURE.md`, `DATA_DICTIONARY.md`, `METRICS.md`, `TESTING.md`).
10. **Final Demonstration & Report:** Working end-to-end demo, presentation/viva preparation, and final internship project report.

### Optional Enhancements (Only if Feasible Without Delaying Mandatory Scope)
- **GH Archive Connector:** Public historical GitHub event ingestion for supplemental dataset volume.
- **Jira Event Connector:** Issue/ticket transition events if accessible and useful.

---

## 8. Initial Acceptance Criteria

All criteria below must be verifiable through automated tests, CLI checks, or live UI inspection prior to `v1.0.0` release:

1. **Ingestion:** Valid events from configured real and simulated sources can be extracted and serialized into JSON without unhandled exceptions.
2. **Normalization:** All ingested events conform to the unified schema with standardized UTC timestamps and explicit real-vs-simulated source flags.
3. **Deduplication:** Re-ingesting identical raw events does not inflate record counts or analytical metrics in ClickHouse.
4. **Data Quality:** Records with missing required fields are handled deterministically (rejected/quarantined or defaulted per documented schema rules).
5. **Metric Traceability:** Every KPI and analytical metric (session duration, flow blocks, interruptions, context switches, recovery time) has a documented formula, assumption list, and matching Pytest verification.
6. **API Validation:** FastAPI endpoints validate query parameters, return schema-compliant JSON responses from ClickHouse, and return structured HTTP errors for invalid inputs or unavailable dependencies.
7. **Frontend Integration:** React + Tremor dashboard renders live FastAPI responses across KPI cards, charts, and filters, and handles loading, empty, and error states gracefully.
8. **Reproducibility:** A developer following the documented setup and execution instructions can start the stack, run the pipeline, and view results in the dashboard.

---

## 9. Assumptions and Limitations

### Assumptions
- Local development runs on Windows with Docker Desktop (WSL2) available for Apache Airflow and ClickHouse.
- Public GitHub API access (or authenticated personal token via `.env`) is available for GitHub activity extraction.
- Simulated fixtures accurately represent realistic Slack and CI/CD interruption timestamps for analytical demonstration.

### Limitations
- **Proxy Nature of Metrics:** Flow blocks and recovery intervals reflect observable digital tool activity; offline thinking, pair programming, or verbal discussions are not captured.
- **IDE Activity Coverage:** If local ActivityWatch data is unavailable or sparse, clearly labelled IDE activity fixtures will be used and documented.
- **Simulated Interruption Sources:** Slack and CI/CD events are simulated unless verified API credentials are available, and will never be presented as live production telemetry.
- **Single-User / Small-Scale Scope:** Designed for individual/demonstration-scale analytical datasets rather than high-throughput enterprise multi-tenant ingestion.

---

## 10. Project Success Criteria

CogniStream will be considered successful upon achieving all of the following by **14 January 2027**:

1. All 10 mandatory deliverables are complete, tested, and verified on the `main` branch.
2. End-to-end data flow (Ingestion → Airflow → Polars → ClickHouse → FastAPI → React/Tremor) executes reliably in a live demonstration.
3. All analytical metrics are defensible, clearly documented with assumptions/limitations, and free of fabricated data claims.
4. Repository documentation, test results, and release `v1.0.0` pass final quality audit for Infotact Solutions (`ITS/DA/2679`) viva and submission.
