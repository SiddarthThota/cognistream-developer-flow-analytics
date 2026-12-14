# CogniStream – Data Source Feasibility & Acquisition Strategy

**Project:** CogniStream – Developer Flow-State & Cognitive Load Analytics  
**Organization:** Infotact Solutions (`ITS/DA/2679`)  
**Date:** 14 December 2026 (Day 1 – Task 4)

---

## 1. Source Overview

CogniStream ingests observable developer activity events across five candidate source categories:

| Source | Category | Role in CogniStream | Current Verification Status (14 Dec 2026) |
|---|---|---|---|
| **GitHub REST API** | Code & VCS Activity | Primary source for commits, PRs, and repository events | **Verified Accessible (Public, Unauthenticated)**; PAT pending for higher rate limits |
| **ActivityWatch** | IDE & Application Activity | Primary source for active window/IDE sessions and AFK periods | **Pending Local Setup** (not installed/running locally yet) |
| **Slack Events** | Communication Interruptions | Notification/message interruption timestamps and categories | **Simulated (Authorized Private API Unavailable)** |
| **CI/CD Events** | Build & Pipeline Interruptions | Build/deployment notification timestamps and statuses | **Simulated Primary** (GitHub Actions public API optional if workflows exist) |
| **GH Archive** | Historical Public GitHub Events | Optional/supplemental historical volume for pipeline testing & benchmarking | **Verified Accessible** (`HTTP 200`, gzipped NDJSON) |

---

## 2. Accessibility Requirements

- **GitHub REST API:** Outbound HTTPS (`443`) to `api.github.com`. Public endpoints (`/users/{user}/events/public`, `/repos/{owner}/{repo}/commits`, `/repos/{owner}/{repo}/pulls`) are accessible without credentials.
- **ActivityWatch:** Local installation of ActivityWatch (`aw-server`, `aw-watcher-window`, `aw-watcher-afk`, and optionally `aw-watcher-vscode`) exposing HTTP REST API at `http://localhost:5600/api/0/`.
- **Slack Events:** Genuine Slack integration requires workspace admin approval, an installed Slack App, and OAuth/Bot tokens (`channels:history`, `im:history` or Socket Mode/Events API). Without workspace authorization, CogniStream uses local JSON simulation fixtures.
- **CI/CD Events:** Private CI/CD platforms (Jenkins, private GitHub Actions, GitLab CI) require service tokens or webhook receivers. Public GitHub Actions runs (`/repos/{owner}/{repo}/actions/runs`) are readable over HTTPS when workflows exist; otherwise, local JSON simulation fixtures are used.
- **GH Archive:** Outbound HTTPS (`443`) to `data.gharchive.org` for hourly `.json.gz` archives (e.g., `https://data.gharchive.org/YYYY-MM-DD-H.json.gz`). No authentication required.

---

## 3. Authentication Requirements

| Source | Authentication Mechanism | Env Variable (Planned) | Current Local State |
|---|---|---|---|
| **GitHub REST API** | Optional Personal Access Token (PAT) for 5,000 req/hr & private repos; unauthenticated = 60 req/hr | `GITHUB_TOKEN` | Not set (`False`) — unauthenticated public access verified |
| **ActivityWatch** | None (localhost-only REST API on port `5600`) | `ACTIVITYWATCH_URL` | Service not installed/running locally |
| **Slack (Real)** | OAuth 2.0 Bot Token / Signing Secret | `SLACK_BOT_TOKEN` | Not set (`False`) — using simulated events |
| **CI/CD (Real)** | Platform API token or GitHub PAT | `GITHUB_TOKEN` / CI token | Not set — using simulated events |
| **GH Archive** | None (public open dataset) | N/A | Public access verified |

> **Security Rule:** No credentials or tokens are stored in Git. All secrets will be injected via `.env` (excluded by `.gitignore`) and documented in `.env.example` on Day 3.

---

## 4. Available Event Fields

### A. GitHub REST API (`/events`, `/commits`, `/pulls`)
- `id`, `type` (e.g., `PushEvent`, `PullRequestEvent`, `CreateEvent`)
- `actor.login` (mapped to pseudonymous `developer_id`)
- `repo.name`, `payload.commits[].sha`, `payload.pull_request.number`
- `created_at` (ISO-8601 UTC, e.g., `2026-12-14T04:30:00Z`)

### B. ActivityWatch (`/api/0/buckets/{bucket_id}/events`)
- `id`, `timestamp` (ISO-8601 with offset or UTC), `duration` (seconds, float)
- `data.app` (application name, e.g., `Code.exe`), `data.title` (window title)
- `data.status` (in `aw-watcher-afk`: `"afk"` or `"not-afk"`)
- Optional VS Code watcher fields: `data.language`, `data.project`, `data.file`

### C. Simulated Slack Events (Fixture Schema)
- `event_id`, `timestamp` (UTC), `channel_type` (`public_channel`, `dm`, `mention`)
- `notification_category` (`direct_mention`, `thread_reply`, `channel_broadcast`, `urgent_alert`)
- `interruption_severity` (`low`, `medium`, `high`), `sender_role` (non-PII category)

### D. Simulated CI/CD Events (Fixture Schema)
- `event_id`, `timestamp` (UTC), `pipeline_name`, `repository`
- `status` (`queued`, `running`, `success`, `failed`), `trigger` (`push`, `pull_request`, `schedule`)
- `duration_seconds`

### E. GH Archive (`YYYY-MM-DD-H.json.gz`)
- Standard GitHub Event API payload per line (NDJSON): `id`, `type`, `actor`, `repo`, `payload`, `public`, `created_at`.

---

## 5. Data Formats

| Source | Transport / File Format | Compression | Timestamp Format |
|---|---|---|---|
| **GitHub REST API** | JSON (REST array/object) | HTTPS gzip | ISO-8601 UTC (`Z`) |
| **ActivityWatch** | JSON (REST array of events) | None (localhost HTTP) | ISO-8601 with timezone offset / UTC |
| **Simulated Slack** | JSON / NDJSON fixtures | None | ISO-8601 UTC (`Z`) |
| **Simulated CI/CD** | JSON / NDJSON fixtures | None | ISO-8601 UTC (`Z`) |
| **GH Archive** | NDJSON (1 JSON event per line) | `.json.gz` (gzip) | ISO-8601 UTC (`Z`) |

---

## 6. Limitations

1. **GitHub Unauthenticated Rate Limit:** Without `GITHUB_TOKEN`, the GitHub API is capped at **60 requests/hour** per IP; pagination and polling must respect `X-RateLimit-Remaining` and `ETag` caching.
2. **ActivityWatch Local Dependency:** ActivityWatch only records events while installed and running on the developer's workstation. Window titles may contain sensitive filenames/URLs, requiring sanitization/projection before storage.
3. **Slack & CI/CD Simulation:** Because private workspace Slack and enterprise CI/CD APIs are unavailable without organizational authorization, simulated events cannot reflect real-time team messaging dynamics and must be clearly labelled as simulated.
4. **GH Archive Volume & Scope:** Hourly archives are several megabytes compressed (e.g., `~4.28 MB` verified for `2026-12-13-15.json.gz`) and contain all public GitHub users—requiring filtering by target repositories/actors if used.
5. **Observable Proxy Constraint:** None of these sources directly measure cognitive load; they provide timestamped behavioral proxies only.

---

## 7. Real vs. Simulated Classification & Data Provenance Rules

Every event ingested into CogniStream **must** carry explicit provenance fields (`source`, `provenance_type`, and `is_simulated`):

| `source` | `provenance_type` | `is_simulated` | Description |
|---|---|---|---|
| `github_api` | `real_api` | `false` | Live/recent events fetched from `api.github.com` |
| `activitywatch` | `real_local` | `false` | Locally recorded IDE/window/AFK events from ActivityWatch |
| `gh_archive` | `real_historical` | `false` | Historical public GitHub events from `data.gharchive.org` |
| `slack_sim` | `simulated_fixture` | `true` | Generated/fixture Slack notification interruption events |
| `cicd_sim` | `simulated_fixture` | `true` | Generated/fixture CI/CD build/deployment events |
| `ide_sim` | `simulated_fixture` | `true` | Fallback IDE session fixtures used only if ActivityWatch is unavailable |

**Provenance Enforcement Rules:**
1. Simulated events must never be tagged with `is_simulated: false`.
2. Dashboard views and analytical exports must expose whether metrics include simulated interruption data.
3. No real API response may ever be fabricated or altered to look like live telemetry.

---

## 8. Unified Event Schema Proposal

### Field Specification

| Field | Type | Required | Description |
|---|---|---|---|
| `event_id` | `string` | **Mandatory** | Deterministic unique ID (e.g., `<source>:<native_id_or_hash>`) for idempotency |
| `source` | `string` | **Mandatory** | Origin identifier (`github_api`, `activitywatch`, `gh_archive`, `slack_sim`, `cicd_sim`, `ide_sim`) |
| `provenance_type` | `string` | **Mandatory** | `real_api`, `real_local`, `real_historical`, or `simulated_fixture` |
| `event_type` | `string` | **Mandatory** | Normalized event action (e.g., `commit_push`, `ide_active`, `afk_start`, `slack_mention`, `build_failed`) |
| `timestamp` | `string (ISO-8601 UTC)` | **Mandatory** | Event occurrence time standardized to UTC (`YYYY-MM-DDTHH:MM:SS.ffffffZ`) |
| `developer_id` | `string` | **Mandatory** | Pseudonymous developer identifier (e.g., `dev_01` or hashed handle) |
| `application` | `string` | Optional | Application or tool name (e.g., `vscode`, `github`, `slack`, `github_actions`) |
| `activity_category` | `string` | **Mandatory** | High-level category (`coding`, `vcs`, `interruption_chat`, `interruption_cicd`, `idle`) |
| `repository` | `string` | Optional | Repository identifier (`owner/repo`) when applicable |
| `duration_seconds` | `float` | Optional | Event duration in seconds (primarily for ActivityWatch/IDE intervals) |
| `is_simulated` | `boolean` | **Mandatory** | `true` for simulated/fixture events; `false` for genuine collected events |
| `metadata` | `object (JSON)` | Optional | Source-specific non-PII attributes (e.g., PR number, notification severity, build status) |

### Timestamp Standardization Rule
- All incoming timestamps (with or without local offsets such as `+05:30`) are parsed as timezone-aware datetimes, converted to **UTC**, and serialized in ISO-8601 format ending in `Z`.
- Events with unparseable or missing timestamps are rejected during normalization and logged.

### Representative JSON Examples (Illustrative Format Only)

**Example 1 — Genuine GitHub API Event (`is_simulated: false`):**
```json
{
  "event_id": "github_api:44109823115",
  "source": "github_api",
  "provenance_type": "real_api",
  "event_type": "commit_push",
  "timestamp": "2026-12-14T04:45:12.000000Z",
  "developer_id": "dev_siddarth",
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

**Example 2 — Simulated Slack Interruption Event (`is_simulated: true`):**
```json
{
  "event_id": "slack_sim:sim_20261214_001",
  "source": "slack_sim",
  "provenance_type": "simulated_fixture",
  "event_type": "slack_mention",
  "timestamp": "2026-12-14T05:12:30.000000Z",
  "developer_id": "dev_siddarth",
  "application": "slack",
  "activity_category": "interruption_chat",
  "repository": null,
  "duration_seconds": null,
  "is_simulated": true,
  "metadata": {
    "channel_type": "public_channel",
    "notification_category": "direct_mention",
    "interruption_severity": "medium"
  }
}
```

---

## 9. Source Feasibility Matrix

| Criterion | GitHub REST API | ActivityWatch | Slack Events | CI/CD Events | GH Archive |
|---|---|---|---|---|---|
| **Accessibility** | Verified (`HTTP 200`) | Pending local install | No private workspace auth | Public GH Actions only; private N/A | Verified (`HTTP 200`) |
| **Auth Complexity** | Low (optional PAT) | None (localhost) | High (Workspace OAuth) | Medium–High | None |
| **Schema Richness** | High (timestamps, repos, commits) | High (app, duration, AFK) | High (simulated) | Medium (simulated) | High (public GitHub) |
| **Data Mode for `v1.0.0`** | **Real API** | **Real Local** (with fixture fallback) | **Simulated Fixture** | **Simulated Fixture** | **Optional Real Historical** |
| **Overall Feasibility** | **High** | **Medium–High** (needs setup) | **High (via simulation)** | **High (via simulation)** | **Medium (optional)** |

---

## 10. Recommended Initial Source Priorities

1. **Priority 1 (Core Real Code Activity): GitHub REST API** — Already verified accessible; optionally add `GITHUB_TOKEN` in `.env` on Day 3 for 5,000 req/hr limit.
2. **Priority 2 (Core Interruption & Pipeline Simulation): Simulated Slack & CI/CD Fixtures** — Deterministic, reproducible JSON fixtures enabling full development and testing of interruption and recovery-time analytics without private API blockers.
3. **Priority 3 (Core IDE Activity): ActivityWatch Local Integration** — Install and validate ActivityWatch (`aw-server` + `aw-watcher-window` + `aw-watcher-afk`) during Day 3–4; maintain clearly labelled `ide_sim` fixtures as fallback for automated CI/testing environments.
4. **Priority 4 (Optional Historical Volume): GH Archive** — Defer until mandatory ingestion and core analytics are stable, or use selectively for historical batch benchmarking.
