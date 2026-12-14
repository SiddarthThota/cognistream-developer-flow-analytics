# CogniStream – Development Environment Setup & Readiness Audit

**Project:** CogniStream – Developer Flow-State & Cognitive Load Analytics  
**Organization:** Infotact Solutions (`ITS/DA/2679`)  
**Audit Date:** 14 December 2026 (Day 1 – Task 5)  
**Workspace Root:** `E:\CogniStream Developer flow Analytics\cognistream-developer-flow-analytics`

---

## 1. Development Environment Overview

| Component | Detected Version / State | Classification |
|---|---|---|
| **Operating System** | Windows 11 Home Single Language (Build `26100`, 64-bit) | **Verified** |
| **Python** | `3.13.14` (WindowsApps) | **Verified** |
| **pip** | `26.1.2` | **Verified** |
| **Python `venv` / `ensurepip`** | Available | **Verified** |
| **Node.js** | `v24.14.1` | **Verified** |
| **npm** | `11.11.0` | **Verified** |
| **Git** | `2.52.0.windows.1` | **Verified** |
| **Antigravity IDE & Terminal** | Active at repo root with file & shell access | **Verified** |
| **Docker Desktop & CLI** | `Docker 28.2.2`, `Compose v2.37.1-desktop.1` | **Installed but not verified** (Engine stopped) |
| **WSL2** | Version 2 (`Ubuntu-22.04`, `docker-desktop` stopped) | **Installed but not verified** (Stopped) |
| **ActivityWatch** | Not found in standard paths / port `5600` closed | **Missing / Requires user action** (optional local install) |
| **Project Config (`.gitignore`, `.env.example`, `.venv`)** | Not yet created (planned for Day 3) | **Missing** (Planned Day 3) |

---

## 2. Operating System Details

- **Edition:** Microsoft Windows 11 Home Single Language
- **Version / Build:** `10.0.26100` (Build `26100`)
- **Architecture:** 64-bit (`x64`)
- **Workspace Path:** `E:\CogniStream Developer flow Analytics\cognistream-developer-flow-analytics`

---

## 3. Python Status (**Verified**)

- **Executable:** `Python 3.13.14` (installed via `WindowsApps\PythonSoftwareFoundation.Python.3.13`).
- **Package Manager:** `pip 26.1.2`.
- **Virtual Environment Support:** `venv` and `ensurepip` modules are available.
- **Readiness:** Ready to create an isolated project virtual environment (`.venv`) on Day 3 without modifying global packages.

---

## 4. Node.js / npm Status (**Verified**)

- **Node.js:** `v24.14.1`
- **npm:** `11.11.0`
- **Readiness:** Ready for React + Vite + Tremor frontend scaffolding on Day 7.

---

## 5. Git Status (**Verified**)

- **Git Version:** `git version 2.52.0.windows.1`
- **Branch:** `main` (tracking `origin/main`, `0` commits yet)
- **Remote:** `origin` -> `https://github.com/SiddarthThota/cognistream-developer-flow-analytics.git`
- **Working Tree:** `README.md` and `docs/` are untracked; no commits have been created yet.

---

## 6. Docker Desktop Status (**Installed but not verified / Requires user action**)

- **Executable:** `C:\Program Files\Docker\Docker\Docker Desktop.exe` (`Exists: True`)
- **Docker CLI:** `Docker version 28.2.2, build e6534b4`
- **Docker Compose:** `Docker Compose version v2.37.1-desktop.1`
- **Docker Engine:** **Not running** (`docker info` failed to connect to `//./pipe/dockerDesktopLinuxEngine`).
- **Required Action:** User must launch Docker Desktop and verify `docker info` and container execution (e.g., `hello-world`) before Day 6 Airflow and Day 8 ClickHouse work.

---

## 7. WSL2 Status (**Installed but not verified**)

- **Default Version:** WSL `2`
- **Distributions:**
  - `Ubuntu-22.04` — State: `Stopped`, Version: `2`
  - `docker-desktop` — State: `Stopped`, Version: `2`
- **Assessment:** WSL2 is properly configured at version 2 and will start automatically when Docker Desktop is launched.

---

## 8. System Resource Observations

| Resource | Observed Value | Assessment |
|---|---|---|
| **CPU** | 12th Gen Intel Core i5-1235U (10 Cores / 12 Logical) | Sufficient for local containers, Polars, FastAPI, and React |
| **Total RAM** | `15.69 GB` | Adequate if services are sized carefully |
| **Free RAM (at audit)** | `2.45 GB` | **Constrained** during audit due to active desktop workload; free memory must be managed when running Docker + Airflow + ClickHouse |
| **Drive `C:` Free Space** | `15.33 GB` free (`253.19 GB` used) | **Low headroom** — Docker Desktop/WSL2 images default to `C:`; monitor disk usage or relocate Docker data root to `E:` |
| **Drive `E:` Free Space** | `162.42 GB` free (`23.13 GB` used) | **Ample** for repository, `.venv`, `node_modules`, fixtures, and project data |

---

## 9. Required Dependencies (Proposed — Not Yet Installed)

### Python (Local `.venv` — Day 3 / Week 1–4)
- **Data Processing:** `polars`
- **HTTP / API Client:** `httpx` or `requests` (GitHub REST API & ActivityWatch)
- **ClickHouse Driver:** `clickhouse-connect`
- **Backend API:** `fastapi`, `uvicorn[standard]`, `pydantic`, `pydantic-settings`
- **Configuration & Testing:** `python-dotenv`, `pytest`

### Node.js (`frontend/` — Day 7)
- `react`, `react-dom`, `vite` (or approved React build tool)
- `@tremor/react`, `tailwindcss` (version-matched to Tremor peer requirements)
- Frontend testing utilities (e.g., `vitest`, `@testing-library/react`)

### Docker Images (Day 6 & Day 8)
- `apache/airflow` (official image, version pinned on Day 6)
- `clickhouse/clickhouse-server` (official image, version pinned on Day 8)
- `postgres` (Airflow metadata DB in Docker Compose)

---

## 10. Known Compatibility & Resource Risks

1. **Drive `C:` Disk Space (`15.33 GB` free):** Pulling Airflow, Postgres, and ClickHouse images (~3–5 GB+) onto `C:` could leave <10 GB free. **Mitigation:** Consider moving Docker Desktop's disk image location to `E:` in Docker Desktop settings, and prune unused images regularly.
2. **RAM Pressure (`15.69 GB` total / `2.45 GB` free at audit):** Running Airflow + Postgres + ClickHouse + FastAPI + React + IDE simultaneously can exhaust RAM. **Mitigation:** Cap WSL2 memory in `.wslconfig` (if needed), use lightweight Airflow `LocalExecutor` in Docker Compose, and close heavy background apps during full-stack runs.
3. **Python `3.13.14` Wheel Compatibility:** Python 3.13 is newer than some older data-engineering packages. **Mitigation:** Airflow runs inside its official Docker container (independent of host Python 3.13); for local `.venv` packages (`polars`, `fastapi`, `clickhouse-connect`, `pytest`), verify clean wheel installation on Day 3.
4. **Node.js `v24.14.1` + Tremor Peer Dependencies:** Tremor versions often target specific React/Tailwind major versions. **Mitigation:** Verify compatible React/Tailwind/Tremor versions during Day 7 scaffolding.
5. **Windows + Airflow:** Native Airflow on Windows is unsupported; Docker Desktop + WSL2 is mandatory for Day 6.

---

## 11. Recommended Environment Configuration Strategy (Day 3)

- **Python Isolation:** Create `.venv/` in the repo root (excluded via `.gitignore`) so global Python remains clean.
- **Environment Variables:** Maintain `.env.example` in Git with placeholder keys (`GITHUB_TOKEN`, `CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `API_CORS_ORIGINS`, etc.) and keep real `.env` local-only.
- **`.gitignore`:** Exclude `.venv/`, `node_modules/`, `.env`, `__pycache__/`, `.pytest_cache/`, Docker volume data, and temporary logs.
- **Docker Compose:** Orchestrate Airflow + Postgres + ClickHouse cleanly with explicit memory limits and healthchecks.
- **Service Separation:** Keep `backend/` (`requirements.txt` / `pyproject.toml`) and `frontend/` (`package.json`) configurations cleanly separated.

---

## 12. Pending Installation or Configuration Actions

- **Requires User Action:**
  1. Launch **Docker Desktop** and confirm the Linux Engine starts cleanly (`docker info`).
  2. Review `C:` drive free space (`15.33 GB`) and optionally configure Docker Desktop to store WSL2 data on `E:`.
  3. Optionally install **ActivityWatch** if live local IDE tracking is desired (otherwise `ide_sim` fixtures will be used as fallback).
- **Planned for Day 3 (Implementation Phase):**
  1. Create `.gitignore` and `.env.example`.
  2. Create `.venv` and install/verify Python core dependencies.
  3. Verify Docker container execution (`docker run --rm hello-world`).
