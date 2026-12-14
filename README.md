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

The initial data-source strategy includes:

- ActivityWatch – IDE and application activity.
- GitHub REST API – Repository activity.
- GH Archive – Historical public GitHub events.
- Simulated Slack events – Notification interruptions.
- Simulated CI/CD events – Build and deployment notifications.

Source availability and integration feasibility will be validated before implementation.

Simulated events will be clearly distinguished from genuinely collected data.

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

## 10. Project Status

**Current Phase:** Initial Project Setup – Day 1

- [x] GitHub repository created.
- [x] Local repository cloned.
- [x] Git remote configured and verified.
- [ ] Project documentation.
- [ ] Requirements finalization.
- [ ] Data-source validation.
- [ ] Development environment validation.
- [ ] Pipeline implementation.
- [ ] Dashboard development.
- [ ] Testing and final deployment.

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