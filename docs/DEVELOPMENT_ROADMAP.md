# CogniStream – Development Roadmap

**Project:** CogniStream – Developer Flow-State & Cognitive Load Analytics  
**Organization:** Infotact Solutions  
**Assignment Number:** ITS/DA/2679  
**Timeline:** 14 December 2026 – 14 January 2027 (32 Calendar Days)  

> **Status Note:** All milestones and daily targets below represent the **planned** schedule unless explicitly marked as completed in [PROJECT_STATUS.md](./PROJECT_STATUS.md).

---

## Milestone Overview

| Phase | Dates | Days | Planned Milestone | Status |
|---|---|---|---|---|
| **Week 1:** Foundation and Ingestion | 14–20 December 2026 | Days 1–7 | Initial ingestion foundation, working Airflow DAG, and React dashboard scaffold | In Progress |
| **Week 2:** Data Engineering and Base Metrics | 21–27 December 2026 | Days 8–14 | Working initial data pipeline, analytical database, baseline metrics, and dashboard | Planned |
| **Week 3:** Advanced Analytics | 28 December 2026–3 January 2027 | Days 15–21 | Core analytical engine implemented and validated | Planned |
| **Week 4:** Backend and Final Integration | 4–10 January 2027 | Days 22–28 | Complete, integrated, and demonstrable CogniStream application (`v1.0.0` RC) | Planned |
| **Final Buffer and Submission** | 11–14 January 2027 | Days 29–32 | QA, final documentation, viva/presentation prep, and final submission | Planned |

---

## Week 1: Foundation and Ingestion (14–20 December 2026)

### Day 1 – Project Foundation (14 December 2026)
- **Objectives:**
  - Audit the existing repository.
  - Review `README.md`.
  - Establish project documentation (`docs/DEVELOPMENT_ROADMAP.md`, `docs/PROJECT_STATUS.md`).
  - Define initial project scope.
  - Review requirements and architecture.
  - Verify repository configuration.
- **Expected Deliverables:** Repository context audit report; `docs/DEVELOPMENT_ROADMAP.md`; `docs/PROJECT_STATUS.md`; verified Git remote and branch configuration.
- **Dependencies:** GitHub repository created and cloned locally.

### Day 2 – Requirements and Architecture (15 December 2026)
- **Objectives:**
  - Finalize functional requirements.
  - Finalize non-functional requirements.
  - Define system components.
  - Define event schema.
  - Establish initial data dictionary.
  - Document project boundaries.
- **Expected Deliverables:** `docs/REQUIREMENTS.md`, `docs/ARCHITECTURE.md`, and `docs/DATA_DICTIONARY.md`.
- **Dependencies:** Day 1 project foundation and scope documentation.

### Day 3 – Environment Validation (16 December 2026)
- **Objectives:**
  - Validate Python.
  - Validate Node.js and npm.
  - Validate Git.
  - Validate Docker Desktop.
  - Validate Antigravity.
  - Configure project dependencies.
  - Create environment configuration templates.
  - Establish `.gitignore`.
- **Expected Deliverables:** Verified local toolchain report; `.gitignore`; `.env.example`; initial dependency configuration files.
- **Dependencies:** Day 2 system component definitions.

### Day 4 – Source Connectors (17 December 2026)
- **Objectives:**
  - Design Python extraction modules.
  - Implement GitHub source foundation.
  - Implement Slack event source foundation.
  - Implement IDE activity source foundation.
  - Validate source availability.
  - Document source limitations.
- **Expected Deliverables:** Modular Python extraction foundation under `ingestion/` for GitHub, Slack (simulated), and IDE/ActivityWatch sources, plus documented source limitations.
- **Dependencies:** Day 3 validated Python environment and configuration templates.

### Day 5 – Event Normalization (18 December 2026) — **Implemented & Tested (Pending Final Architect/Owner Approval)**
- **Objectives:**
  - Define unified event structure.
  - Create representative JSON fixtures.
  - Normalize timestamps.
  - Validate required fields.
  - Implement basic input validation.
  - Separate real and simulated events.
- **Expected Deliverables:** Unified event schema/model, representative JSON fixtures, normalization and validation utilities, and explicit real-vs-simulated event tagging.
- **Actual Status:** Implemented and offline-tested (`processing/` modules, `UnifiedEvent` model, HMAC pseudonymization, deterministic event IDs, batch quarantine, and `150/150` offline Pytest suite passing; pending final Architect/Owner approval).
- **Dependencies:** Day 2 data dictionary and Day 4 source connectors.

### Day 6 – Airflow Implementation (19 December 2026)
- **Objectives:**
  - Configure Apache Airflow.
  - Create the initial DAG.
  - Integrate source extraction tasks.
  - Configure logging and error handling.
  - Validate DAG execution.
  - Test retries and idempotency where applicable.
- **Expected Deliverables:** Airflow configuration and initial ingestion DAG under `airflow/` with verified task execution, logging, and retry handling.
- **Dependencies:** Day 3 Docker Desktop validation and Day 4–5 extraction/normalization modules.

### Day 7 – Frontend Scaffolding (20 December 2026)
- **Objectives:**
  - Initialize React.
  - Configure Tremor.
  - Establish dashboard layout.
  - Create reusable component structure.
  - Create initial navigation.
  - Complete Week 1 integration review.
- **Expected Deliverables:** React + Tremor application scaffold under `frontend/` with layout, navigation, and Week 1 integration review summary.
- **Dependencies:** Day 3 Node.js/npm validation.

**Week 1 Planned Milestone:** Initial ingestion foundation, working Airflow DAG, and React dashboard scaffold.

---

## Week 2: Data Engineering and Base Metrics (21–27 December 2026)

### Day 8 – ClickHouse Deployment (21 December 2026)
- **Objectives:**
  - Configure ClickHouse.
  - Establish database connectivity.
  - Validate local infrastructure.
  - Document database setup.
- **Expected Deliverables:** Running local ClickHouse instance (via Docker), verified Python connectivity, and database setup documentation.
- **Dependencies:** Day 3 Docker Desktop validation.

### Day 9 – Database Schema (22 December 2026)
- **Objectives:**
  - Design raw event tables.
  - Define column types.
  - Configure appropriate time-series storage.
  - Establish primary sorting and partitioning strategy.
  - Document schema decisions.
- **Expected Deliverables:** ClickHouse DDL scripts under `database/` and schema design documentation.
- **Dependencies:** Day 5 unified event structure and Day 8 ClickHouse deployment.

### Day 10 – Polars Transformations (23 December 2026)
- **Objectives:**
  - Load raw JSON events.
  - Clean and normalize data.
  - Standardize timestamps.
  - Handle missing values.
  - Implement deduplication.
  - Validate transformed records.
- **Expected Deliverables:** Polars transformation pipeline modules under `processing/` with unit tests covering cleaning, deduplication, and validation.
- **Dependencies:** Day 5 JSON fixtures and normalized event schema.

### Day 11 – Data Loading Pipeline (24 December 2026)
- **Objectives:**
  - Integrate Polars with ClickHouse.
  - Load normalized events.
  - Implement safe repeated ingestion.
  - Validate record counts.
  - Test failure handling.
- **Expected Deliverables:** Idempotent Polars-to-ClickHouse loader with verified record counts and failure-handling tests.
- **Dependencies:** Day 9 ClickHouse schema and Day 10 Polars transformations.

### Day 12 – Base Analytical Metrics (25 December 2026)
- **Objectives:**
  - Calculate total commits.
  - Calculate IDE activity duration using documented rules.
  - Calculate event counts.
  - Define baseline analytical queries.
  - Validate KPI calculations.
- **Expected Deliverables:** Baseline analytical queries, documented KPI definitions in `docs/METRICS.md`, and validated metric outputs.
- **Dependencies:** Day 11 populated ClickHouse tables.

### Day 13 – Initial Dashboard (26 December 2026)
- **Objectives:**
  - Create KPI cards.
  - Create basic charts.
  - Display baseline metrics.
  - Use clearly labelled sample data where real API integration is not ready.
  - Validate Tremor components.
- **Expected Deliverables:** Initial dashboard views with Tremor KPI cards and charts displaying baseline metrics (with explicit sample-data labels where applicable).
- **Dependencies:** Day 7 React + Tremor scaffold and Day 12 baseline metric definitions.

### Day 14 – Mid-Review Readiness (27 December 2026)
- **Objectives:**
  - Validate Airflow DAG execution.
  - Validate ClickHouse schema.
  - Validate Polars transformations.
  - Validate baseline metrics.
  - Validate dashboard components.
  - Prepare technical documentation.
  - Produce a mid-review status report.
- **Expected Deliverables:** End-to-end Week 1–2 verification results, updated technical documentation, and mid-review status report.
- **Dependencies:** Days 6–13 deliverables.

**Week 2 Planned Milestone:** A working initial data pipeline, analytical database, baseline metrics, and dashboard.

---

## Week 3: Advanced Analytics (28 December 2026–3 January 2027)

### Day 15 – Sessionization (28 December 2026)
- **Objectives:**
  - Define activity session boundaries.
  - Define inactivity thresholds.
  - Implement event grouping.
  - Validate chronological ordering.
  - Handle session edge cases.
- **Expected Deliverables:** Sessionization logic in `processing/` with documented inactivity thresholds and edge-case tests.
- **Dependencies:** Day 10–12 normalized events and baseline metrics.

### Day 16 – Flow-State Detection (29 December 2026)
- **Objectives:**
  - Define uninterrupted flow-block rules.
  - Implement continuous development session detection.
  - Evaluate the 90+ minute example from the project brief.
  - Validate interruption boundaries.
  - Document assumptions.
- **Expected Deliverables:** Flow-block detection module, documented flow-state proxy assumptions in `docs/METRICS.md`, and validation cases.
- **Dependencies:** Day 15 sessionization logic.

### Day 17 – Interruption Analysis (30 December 2026)
- **Objectives:**
  - Identify interruption events.
  - Categorize interruption sources.
  - Associate interruption events with developer sessions.
  - Calculate interruption frequency.
  - Validate classification.
- **Expected Deliverables:** Interruption classification and session-association analytics with validated frequency metrics.
- **Dependencies:** Day 15 sessionization and Day 4–5 Slack/CI/CD event sources.

### Day 18 – Context-Switching Analytics (31 December 2026)
- **Objectives:**
  - Identify activity transitions.
  - Calculate context-switching frequency.
  - Analyze transition categories.
  - Implement context-switching metrics.
  - Prepare visualization-ready aggregates.
- **Expected Deliverables:** Context-switching transition analyzer and aggregated analytical outputs ready for storage/API consumption.
- **Dependencies:** Day 15 sessionization.

### Day 19 – Recovery-Time Analysis (1 January 2027)
- **Objectives:**
  - Define recovery-time methodology.
  - Calculate recovery intervals.
  - Associate interruptions with subsequent activity.
  - Handle missing or ambiguous recovery events.
  - Document limitations.
- **Expected Deliverables:** Recovery-time calculation module, handling of ambiguous/missing recovery cases, and documented methodological limitations.
- **Dependencies:** Day 16 flow-state detection and Day 17 interruption analysis.

### Day 20 – Advanced Analytics Dashboard (2 January 2027)
- **Objectives:**
  - Create flow-session visualizations.
  - Create interruption charts.
  - Create context-switching visualizations.
  - Create trend and distribution charts.
  - Connect analytical results to dashboard components.
- **Expected Deliverables:** Advanced Tremor dashboard views for flow sessions, interruptions, context switching, and recovery trends.
- **Dependencies:** Day 13 initial dashboard and Days 16–19 analytical outputs.

### Day 21 – Analytical Validation (3 January 2027)
- **Objectives:**
  - Test sessionization.
  - Test interruption logic.
  - Test context-switching calculations.
  - Test recovery-time calculations.
  - Validate edge cases.
  - Update metric documentation.
  - Complete Week 3 review.
- **Expected Deliverables:** Pytest suite for all analytical modules, updated `docs/METRICS.md`, and Week 3 review summary.
- **Dependencies:** Days 15–20 implementations.

**Week 3 Planned Milestone:** The core analytical engine is implemented and validated.

---

## Week 4: Backend and Final Integration (4–10 January 2027)

### Day 22 – FastAPI Foundation (4 January 2027)
- **Objectives:**
  - Initialize FastAPI.
  - Configure application structure.
  - Establish ClickHouse connection.
  - Implement health-check endpoint.
  - Configure application settings.
- **Expected Deliverables:** FastAPI service scaffold under `backend/` with settings management, ClickHouse client integration, and `/health` endpoint.
- **Dependencies:** Day 8 ClickHouse deployment and Day 21 analytical tables/queries.

### Day 23 – API Development (5 January 2027)
- **Objectives:**
  - Implement aggregated metrics endpoints.
  - Implement flow-session endpoints.
  - Implement interruption endpoints.
  - Implement context-switching endpoints.
  - Add appropriate query validation.
- **Expected Deliverables:** Documented FastAPI endpoints with Pydantic request/query validation and response schemas.
- **Dependencies:** Day 22 FastAPI foundation and Week 3 analytical metrics.

### Day 24 – Frontend Backend Integration (6 January 2027)
- **Objectives:**
  - Connect React to FastAPI.
  - Replace temporary dashboard data with API responses.
  - Handle loading states.
  - Handle empty responses.
  - Handle API errors.
- **Expected Deliverables:** Live API-driven React + Tremor dashboard with loading, empty, and error states.
- **Dependencies:** Day 20 advanced dashboard and Day 23 FastAPI endpoints.

### Day 25 – Dashboard Refinement (7 January 2027)
- **Objectives:**
  - Improve dashboard layout.
  - Add useful filters.
  - Improve chart presentation.
  - Ensure responsive behavior.
  - Maintain consistent design.
- **Expected Deliverables:** Refined, responsive UI with interactive filters (e.g., date range, source/category) and consistent visual presentation.
- **Dependencies:** Day 24 frontend-backend integration.

### Day 26 – Performance and Security (8 January 2027)
- **Objectives:**
  - Review ClickHouse query performance.
  - Optimize expensive queries where necessary.
  - Validate API error handling.
  - Protect credentials.
  - Review CORS and configuration.
  - Validate environment-variable usage.
- **Expected Deliverables:** Query optimization notes, hardened CORS/env configuration, and verified API error handling.
- **Dependencies:** Day 23–25 integrated backend and frontend.

### Day 27 – Testing (9 January 2027)
- **Objectives:**
  - Execute backend tests.
  - Execute transformation tests.
  - Execute database integration tests.
  - Execute frontend tests.
  - Perform end-to-end validation.
  - Resolve identified defects.
- **Expected Deliverables:** Comprehensive test execution report (`docs/TESTING.md`) across Pytest, integration, API, and React test suites.
- **Dependencies:** Day 26 performance and security review.

### Day 28 – Release Candidate (10 January 2027)
- **Objectives:**
  - Start the complete application.
  - Validate the complete data flow.
  - Verify dashboard calculations.
  - Verify API responses.
  - Verify infrastructure startup.
  - Prepare release candidate `v1.0.0`.
- **Expected Deliverables:** Verified end-to-end system runbook and `v1.0.0` release candidate readiness.
- **Dependencies:** Day 27 passing test suite.

**Week 4 Planned Milestone:** A complete, integrated, and demonstrable CogniStream application.

---

## Final Buffer and Submission (11–14 January 2027)

### Day 29 – Final Quality Assurance (11 January 2027)
- **Objectives:**
  - Fix remaining defects.
  - Execute regression tests.
  - Perform final performance checks.
  - Validate the complete application.
- **Expected Deliverables:** Clean regression test pass and resolved defect log.
- **Dependencies:** Day 28 release candidate.

### Day 30 – Final Documentation (12 January 2027)
- **Objectives:**
  - Complete technical documentation.
  - Complete architecture diagrams.
  - Document installation.
  - Document execution procedures.
  - Complete project report.
- **Expected Deliverables:** Finalized `README.md`, `docs/` suite, installation/runbook instructions, and project report.
- **Dependencies:** Day 29 QA validation.

### Day 31 – Presentation and Viva (13 January 2027)
- **Objectives:**
  - Prepare final presentation.
  - Prepare demonstration.
  - Record project demo.
  - Review GitHub repository.
  - Prepare technical viva questions and answers.
- **Expected Deliverables:** Presentation deck/notes, recorded demo, and viva preparation guide.
- **Dependencies:** Day 30 completed documentation.

### Day 32 – Final Submission (14 January 2027)
- **Objectives:**
  - Perform final repository audit.
  - Verify release version.
  - Verify all deliverables.
  - Prepare final submission.
  - Produce final project completion report.
- **Expected Deliverables:** Final repository audit, verified `v1.0.0` release, and final project completion report.
- **Dependencies:** Day 31 presentation and demo readiness.

**Final Planned Objective:** Complete and submit the CogniStream project by 14 January 2027.
