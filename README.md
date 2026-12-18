# CogniStream – Developer Flow-State & Cognitive Load Analytics

**An End-to-End Data Analytics & Engineering Project**

## 1. Project Overview

CogniStream is a Developer Flow-State and Cognitive Load Analytics platform designed to analyze software developers' activity patterns, interruptions, and context switching.

Traditional software engineering productivity metrics primarily focus on commits, lines of code, and completed tasks. However, these metrics do not adequately explain interruptions and the friction developers experience during focused work.

CogniStream aims to provide analytical insights into developer workflows using activity-event data and measurable indicators of uninterrupted development.

## 2. Problem Statement

Engineering productivity is often measured using output-based metrics that overlook the friction involved in the development process.

Interruptions, frequent context switching, and poorly timed notifications can disrupt focused development sessions.

CogniStream aims to analyze these patterns and help engineering managers understand developer workflow interruptions and opportunities to improve the development environment.

## 3. Project Objectives

- Analyze developer activity patterns.
- Identify uninterrupted development sessions.
- Measure context-switching frequency.
- Identify potential interruption sources.
- Analyze recovery patterns following interruptions.
- Develop flow-state proxy metrics.
- Present actionable insights through an interactive analytics dashboard.

**Note:** The platform analyzes observable activity patterns. It does not directly measure or diagnose an individual's psychological cognitive load.

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Apache Airflow | Workflow orchestration |
| ClickHouse | OLAP database |
| Python | Data extraction and processing |
| Polars | Data transformation and analytics |
| FastAPI | Backend API layer |
| React | Frontend development |
| Tremor | Analytics dashboard components |

## 5. Proposed System Architecture

Data Sources  
↓  
Apache Airflow  
↓  
Python + Polars  
↓  
ClickHouse  
↓  
FastAPI  
↓  
React + Tremor Dashboard

This architecture represents the planned system design and will be refined during implementation.

## 6. Data Sources

CogniStream supports six source contracts with explicit real-versus-simulated provenance (`provenance_type` and `is_simulated`):

1. `github_api` (`real_api`, `is_simulated=False`) – Real GitHub REST API source.
2. `activitywatch` (`real_local`, `is_simulated=False`) – Real local ActivityWatch source, when installed and running.
3. `gh_archive` (`real_historical`, `is_simulated=False`) – Historical public GitHub event source.
4. `ide_sim` (`simulated_fixture`, `is_simulated=True`) – Simulated IDE fixture source and fallback when ActivityWatch is unavailable.
5. `slack_sim` (`simulated_fixture`, `is_simulated=True`) – Simulated Slack interruption fixtures.
6. `cicd_sim` (`simulated_fixture`, `is_simulated=True`) – Simulated CI/CD interruption fixtures.

The six-source ingestion and normalization foundation has been implemented and tested offline using mocked transports and deterministic fixtures; live ActivityWatch collection has not yet been tested because ActivityWatch is not installed locally. Simulated events remain visibly distinguished from real sources through `provenance_type` and `is_simulated`.

## 7. Core Analytical Modules

1. Event ingestion and processing.
2. Data cleaning and validation.
3. Timestamp normalization.
4. Duplicate detection.
5. Developer activity sessionization.
6. Uninterrupted flow block detection.
7. Context-switching analysis.
8. Interruption identification.
9. Recovery-time calculations.
10. Analytical summaries and dashboard visualizations.

## 8. Project Development Roadmap

| Phase | Planned Activities |
|---|---|
| Week 1 | Requirements, repository setup, data-source validation, schema design and initial ingestion |
| Week 2 | Data cleaning, Polars transformations, ClickHouse integration and initial dashboard |
| Week 3 | Flow-state analysis, interruption detection and context-switching metrics |
| Week 4 | FastAPI integration, frontend integration, testing and documentation |

## 9. Repository Structure

The project directory will gradually evolve into the following structure:

```text
cognistream-developer-flow-analytics/
│
├── README.md
├── docs/
├── ingestion/
├── processing/
├── airflow/
├── database/
├── backend/
├── frontend/
├── tests/
├── .gitignore
└── .env.example
```

Directories and modules will be created as their implementation requirements become clear.

## 10. Project Status & Current Capabilities

**Current Phase:** Week 1 – Foundation and Ingestion (Day 5 Implemented & Offline-Tested; Pending Final Architect/Owner Approval; Day 6 Airflow Next)

### Implemented & Offline-Tested (Days 1–5)
- **Six Supported Data Sources:**
  - `github_api` (`real_api`, `is_simulated=False`): GitHub REST API repository/user events, commits, and pull requests.
  - `activitywatch` (`real_local`, `is_simulated=False`): Local ActivityWatch REST API source for IDE/window/AFK activity when installed and running locally.
  - `gh_archive` (`real_historical`, `is_simulated=False`): Historical public GitHub event contract support.
  - `ide_sim` (`simulated_fixture`, `is_simulated=True`): Simulated IDE activity fixture source and fallback when local ActivityWatch is unavailable.
  - `slack_sim` (`simulated_fixture`, `is_simulated=True`): Simulated Slack notification/interruption fixtures.
  - `cicd_sim` (`simulated_fixture`, `is_simulated=True`): Simulated CI/CD build/pipeline interruption fixtures.
- **Ingestion Connectors (`ingestion/`):** Modular Python extraction foundation for `github_api`, `activitywatch` (with window-title/file-path sanitization), and deterministic JSON/NDJSON simulation fixtures (`ide_sim`, `slack_sim`, `cicd_sim`).
- **Event Normalization & Quarantine (`processing/`):** Strict UTC microsecond timestamp normalization, source-specific mapping, keyed HMAC-SHA-256 developer pseudonymization, deterministic event IDs (native IDs + 64-char SHA-256 fallback), deeply immutable 12-field `UnifiedEvent` Pydantic validation, provenance matrix enforcement, and privacy-safe `QuarantineRecord` batch isolation.
- **Real vs. Simulated Provenance:** Every normalized event enforces an explicit 1:1 `(source, provenance_type, is_simulated)` contract so simulated sources remain visibly distinguishable from real sources.

### Current Limitations & Deferred Components
- Apache Airflow DAGs (`airflow/`), ClickHouse schemas/loading (`database/`), Polars analytical transformations, FastAPI endpoints (`backend/`), and the React + Tremor dashboard (`frontend/`) are **not yet implemented** (planned for Days 6–28).
- All ingestion and normalization tests run offline against mocked HTTP transports and deterministic fixtures; live ActivityWatch collection has **not** been tested because ActivityWatch is not installed locally (`ide_sim` serves as fallback).

### Running Tests
```powershell
.\.venv\Scripts\python.exe -m pytest -v
.\.venv\Scripts\python.exe -m pip check
```

### Progress Checklist
- [x] GitHub repository created and remote configured.
- [x] Project documentation & architecture (`docs/`).
- [x] Requirements & unified event data dictionary (`docs/REQUIREMENTS.md`, `docs/DATA_DICTIONARY.md`).
- [x] Development environment validated (`.gitignore`, `.env.example`, Python `3.12.15` `.venv`).
- [x] Source connectors (`ingestion/`) and event normalization (`processing/`).
- [ ] Apache Airflow orchestration (`airflow/` – Planned Day 6).
- [ ] ClickHouse storage & Polars analytics (`database/`, `processing/` – Planned Week 2–3).
- [ ] FastAPI backend & React/Tremor dashboard (`backend/`, `frontend/` – Planned Week 1/4).
- [ ] Final testing and deployment.

## 11. Project Deliverables

The planned deliverables include:

- Functional end-to-end analytics application.
- Automated data ingestion workflows.
- Analytical data-processing pipelines.
- ClickHouse database integration.
- Interactive React and Tremor dashboard.
- Backend API integration.
- Technical documentation.
- Testing documentation.
- Final project report and demonstration.

## 12. Project Information

| Field | Details |
|---|---|
| Project | CogniStream |
| Organization | Infotact Solutions |
| Domain | Data Analytics |
| Assignment Number | ITS/DA/2679 |
| Project Start | 14 December 2026 |
| Planned Completion | 14 January 2027 |

---

**CogniStream – Understanding Developer Workflow Beyond Traditional Productivity Metrics.**