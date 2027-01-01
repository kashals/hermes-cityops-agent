# Klang Valley City Mobility Operations Agent (Hermes Agent + FastMCP + sqlite-vec)

An autonomous smart-city operations analyst built with [NousResearch Hermes Agent](https://github.com/NousResearch/hermes-agent) connected as an MCP client to a custom Python **FastMCP** server (`cityops-mcp`). Designed for municipal traffic and transit command workflows (such as Greater Kuala Lumpur City OS operations), the agent ingests and cleans Malaysian public transport telemetry from `data.gov.my`, flags weekday-normalized corridor anomalies and telemetry dropouts, isolates station-to-station hourly bottlenecks, persists facts, entities, and incidents across restarts in a **`sqlite-vec` + SQLite FTS5 hybrid memory database**, deduplicates and updates evolving incidents in place, and writes shift-handover summaries for operations staff.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Public Open Data Sources (CC BY 4.0)"]
        D1["data.gov.my: ridership_headline.parquet"]
        D2["data.gov.my: ktmb/komuter_2026.parquet"]
    end

    subgraph Pipeline["ETL and Boundary Security"]
        ETL["cityops_mcp.etl: Schema Check, Deduplication, Gap Tagging"]
        SEC["cityops_mcp.security: Unicode and Prompt-Injection Sanitizer"]
    end

    subgraph Storage["Persistent Storage Volume (/app/data)"]
        ADB[("cityops_analytics.db (Cleaned Transit Tables and Audit Runs)")]
        MDB[("cityops_memory.db (sqlite-vec float384 + FTS5 BM25 + Revisions)")]
    end

    subgraph Server["Python FastMCP Server (Streamable HTTP and Stdio)"]
        RES["Resource: cityops://schema/catalog"]
        T1["Tool: detect_corridor_anomalies"]
        T2["Tool: analyze_station_od_flows"]
        T3["Tool: correlate_modal_shift"]
        T4["Tool: record_operational_finding"]
        T5["Tool: recall_operational_memory"]
        T6["Tool: get_data_health_snapshot"]
    end

    subgraph Client["Hermes Agent Container (MCP Client)"]
        HA["NousResearch/hermes-agent (Gemini 3.5 Flash Lite, 1M Context)"]
    end

    D1 --> ETL
    D2 --> ETL
    ETL --> SEC
    SEC --> ADB
    ADB --> RES
    ADB --> T1
    ADB --> T2
    ADB --> T3
    ADB --> T6
    MDB <--> T4
    MDB <--> T5
    RES <--> HA
    T1 <--> HA
    T2 <--> HA
    T3 <--> HA
    T4 <--> HA
    T5 <--> HA
    T6 <--> HA
```

*End-to-end architecture connecting `data.gov.my` Parquet ingestion, boundary sanitization, dual SQLite stores, FastMCP server endpoints, and Hermes Agent.*

### Multi-Session Restart, Recall, and Update Flow

```mermaid
sequenceDiagram
    participant Runner as Demo Runner
    participant ETL as cityops-etl
    participant MCP as cityops-mcp Server
    participant Mem as sqlite-vec and FTS5 DB
    participant Hermes as Hermes Agent

    Runner->>ETL: Ingest data with cutoff 2026-11-27
    Runner->>Hermes: Shift 1 Monitoring Prompt
    Hermes->>MCP: detect_corridor_anomalies and analyze_station_od_flows
    MCP-->>Hermes: Anomalies and KL Sentral OD flows
    Hermes->>MCP: record_operational_finding (incident_key, rev 1)
    MCP->>Mem: Upsert finding, entities, vector, and FTS5 index
    Runner->>MCP: Full process or container restart
    Runner->>ETL: Advance data feed to cutoff 2026-11-30
    Runner->>Hermes: Shift 2 Handover Prompt (new session)
    Hermes->>MCP: recall_operational_memory (hybrid RRF search)
    MCP->>Mem: Vector KNN + FTS5 BM25 fused via RRF
    Mem-->>Hermes: Shift 1 findings recovered from disk
    Hermes->>MCP: record_operational_finding (same incident_key, escalated)
    MCP->>Mem: Update finding in place (rev 2) and log finding_revisions
    Hermes-->>Runner: Shift 2 Executive Handover Summary
```

*Two-shift lifecycle demonstrating persistence across a full server restart, hybrid memory recall, and in-place revision tracking without duplicate records.*

### Persistent Memory Schema

```mermaid
erDiagram
    FINDINGS ||--o{ FINDING_ENTITIES : tags
    ENTITIES ||--o{ FINDING_ENTITIES : referenced_by
    FINDINGS ||--o{ FINDING_REVISIONS : tracks_history
    FINDINGS ||--|| FINDINGS_VEC : indexed_as_cosine_vector
    FINDINGS ||--|| FINDINGS_FTS : indexed_as_bm25_text

    FINDINGS {
        int finding_id PK
        text incident_key UK
        text finding_type
        text title
        text summary
        text severity
        text status
        int revision
        text created_at
        text updated_at
    }

    ENTITIES {
        text entity_id PK
        text entity_type
        text canonical_name
        text aliases_json
    }

    FINDING_REVISIONS {
        int revision_id PK
        int finding_id FK
        int revision
        text change_reason
        text previous_status
        text new_status
        text previous_severity
        text new_severity
        text changed_at
    }
```

*Relational and virtual-table layout of `cityops_memory.db` uniting canonical entities, findings, revision audit trails, `sqlite-vec` vectors, and SQLite FTS5.*

---

## Datasets, Selection Rationale, and Data Credits

| Dataset | Official Catalogue Link | Direct Storage Endpoint | Granularity | Licence and Attribution |
| :--- | :--- | :--- | :--- | :--- |
| **Daily Public Transport Ridership** (`ridership_headline`) | [data.gov.my/data-catalogue/ridership_headline](https://data.gov.my/data-catalogue/ridership_headline) | `https://storage.data.gov.my/transportation/ridership_headline.parquet` | Daily (14 rail and bus lines, 2019 to 2026) | CC BY 4.0 (Ministry of Transport Malaysia, Prasarana Malaysia, KTMB) |
| **Hourly Origin-Destination Ridership: Komuter** (`ridership_od_komuter`) | [data.gov.my/data-catalogue/ridership_od_komuter](https://data.gov.my/data-catalogue/ridership_od_komuter) | `https://storage.data.gov.my/transportation/ktmb/komuter_2026.parquet` | Hourly (`HH:00`) station-to-station OD pairs | CC BY 4.0 (KTMB via data.gov.my) |

Both datasets are free, read-only, require no API keys, and are also indexed under [PasarAPI](https://pasarapi.xyz/) (`https://pasarapi.xyz/api/gov`, `auth: none`).

**Why this dataset pair fits smart-city operations:**
1. **Macro-to-micro operational drilldown:** `ridership_headline` surfaces corridor-level ridership drops, telemetry zero-dropouts, and modal shifts across Klang Valley rail and bus networks (`rail_lrt_kj`, `rail_mrt_kajang`, `rail_mrt_pjy`, `rail_lrt_shah_alam`, `bus_rkl`, `bus_rkn`, `rail_komuter`). `ridership_od_komuter` lets the operator zoom directly into hourly station-to-station flows around major Klang Valley interchanges (`KL Sentral`, `Bandar Tasek Selatan`, `Subang Jaya`, `Mid Valley`) to pinpoint peak-hour congestion or sudden drop-offs where traffic signal adjustments or feeder bus dispatch help most.
2. **Verified reliability:** Live endpoint probing showed dynamic `api.data.gov.my` weather and GTFS-realtime routes returning HTTP 504 timeouts, whereas bulk Parquet files on `storage.data.gov.my` returned consistent HTTP 200 responses with low latency and zero authentication barriers.
3. **Real data quality edge cases:** The raw feeds naturally include structural pre-commission nulls (`rail_lrt_shah_alam` before launch), active-service zero-ridership telemetry dropouts (`bus_rkn` reporting `0` across late November 2026), and station string normalization needs, allowing realistic data cleaning without synthetic fabrication.

**Attribution:** Data sourced from [data.gov.my](https://data.gov.my/) (Ministry of Transport Malaysia, Prasarana Malaysia Berhad, and Keretapi Tanah Melayu Berhad) under the [Creative Commons Attribution 4.0 International Licence (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/), discovered via [PasarAPI](https://pasarapi.xyz/).

---

## Quickstart Setup

### Prerequisites

- Docker Desktop (with Docker Compose v2+) and a free or credit-backed tool-capable LLM API key with at least 64K context (default: `GEMINI_API_KEY` for `gemini-3.5-flash-lite` with 1M context; OpenRouter, Groq, and OpenAI-compatible local Ollama endpoints are also supported).
- For local Python execution and tests: Python 3.12+.

### Option 1: One-Command Docker Compose Setup (Recommended)

1. Copy the environment template and add your API key (never commit `.env`):
   ```bash
   cp .env.example .env
   ```
   Edit `.env` and set `GEMINI_API_KEY=...` (or uncomment `OPENROUTER_API_KEY` / `OPENAI_BASE_URL` for Ollama).

2. Build and start both `cityops-mcp` and `nousresearch/hermes-agent`, then run the scripted two-session restart demo:
   - **Windows (PowerShell):**
     ```powershell
     .\scripts\setup_and_demo.ps1
     ```
   - **macOS / Linux:**
     ```bash
     bash scripts/setup_and_demo.sh
     ```

3. Or run manually with Docker Compose:
   ```bash
   docker compose up -d --build
   python scripts/run_multi_session_demo.py --mode docker
   ```

4. Interactive Hermes Agent session connected to `cityops-mcp`:
   ```bash
   docker compose exec hermes hermes chat
   ```

### Option 2: Local Python Development and Offline Testing

```bash
python -m venv .venv
# Windows: .\.venv\Scripts\activate  |  macOS/Linux: source .venv/bin/activate
pip install -e ".[dev]"

# Run full unit, MCP protocol, hybrid memory, and prompt-injection tests
pytest -v

# Run lint and strict type checks
ruff check src tests scripts
mypy src

# Run live real-data ETL + Streamable HTTP restart verification locally
python scripts/run_multi_session_demo.py --mode local-http
```

---

## MCP Interface Design

The Python server (`src/cityops_mcp/server.py`, built with **FastMCP 4 / MCP SDK 2**) exposes **6 tools**, **1 schema/metadata resource**, and a `/health` readiness route over Streamable HTTP (`/mcp`) and `stdio`:

| Capability | Kind | Annotations | Purpose |
| :--- | :--- | :--- | :--- |
| `cityops://schema/catalog` | Resource | Read-only JSON | Machine-readable dataset URLs, CC BY 4.0 licence, column semantics, 14-line transit catalog, operational date bounds, and latest ETL audit reports |
| `detect_corridor_anomalies` | Tool | Read-only, Idempotent | Same-weekday rolling median + MAD robust z-score detection flagging `drop`, `surge`, `telemetry_zero_dropout`, and `missing_gap` with calibrated severities and stable `suggested_incident_key` values |
| `analyze_station_od_flows` | Tool | Read-only, Idempotent | Ranks hourly KTMB Komuter station-to-station pairs and hourly load profiles against trailing 14-day baselines |
| `correlate_modal_shift` | Tool | Read-only, Idempotent | Computes cross-line percentage deltas and Pearson co-movement to separate localized line outages/spillover from citywide demand suppression |
| `record_operational_finding` | Tool | Idempotent Upsert | Persists incidents, facts, or entity notes to `sqlite-vec` + FTS5 with two-stage deduplication and in-place revision tracking |
| `recall_operational_memory` | Tool | Read-only, Idempotent | Hybrid vector cosine (`sqlite-vec`) + BM25 (`FTS5`) search fused with Reciprocal Rank Fusion (RRF) and entity/type/status filtering |
| `get_data_health_snapshot` | Tool | Read-only, Idempotent | Reports ingested date watermarks, ETL cleaning counters, and memory store inventory |

---

## Key Design Decisions

1. **Weekday-Normalized Robust Anomaly Detection:** Urban transit ridership differs sharply between weekdays and weekends. Comparing against same-weekday trailing medians and MAD-scaled standard deviations (with a 5% / 50-trip noise floor and excluding active outages from future baselines) prevents routine Sunday lows from generating false alerts while still surfacing multi-day zero-dropouts.
2. **Domain-Aware Missing Value Handling and Schema Evolution:** `src/cityops_mcp/etl.py` inspects Arrow Parquet footers via `pyarrow.parquet.read_schema`, supports schema unification across evolving snapshots via `pyarrow.unify_schemas`, validates numeric Arrow column types, and streams batches. Rather than filling all missing values with zero, it computes each line's `commissioned_date` and separates **structural pre-launch nulls** (`is_pre_launch = 1`, preserved as `NULL`), **active-service missing gaps** (`ridership_raw = NULL`, weekday-median imputed only into `ridership_clean`), and **suspicious zero-dropouts** (`quality_flag = "zero_dropout_suspect"` when trailing 28-day median exceeds 500 trips).
3. **Offline Hybrid Vector + Lexical Memory (`sqlite-vec` + FTS5 RRF):** Dense semantic retrieval via `sqlite-vec` (`vec0`, 384-dim `BAAI/bge-small-en-v1.5` ONNX via `fastembed`, pre-cached in the Docker image) captures paraphrased operational context, while SQLite FTS5 BM25 preserves exact matches on line codes (`bus_rkn`), dates, and station names (`KL Sentral`). Scores are fused via Reciprocal Rank Fusion (k = 60, vector weight = 0.65, lexical weight = 0.35).
4. **Two-Stage Deduplication and Revision Audit Trail:** `record_operational_finding` resolves matches first by canonical `incident_key`, then by cosine similarity (>= 0.88) among active findings sharing at least one canonicalized transit entity (for example, normalizing `"KJ Line"` and `"rail_lrt_kj"` to `transit_line:rail_lrt_kj`). Unchanged re-submissions return `duplicate_ignored`; status, severity, metric, or summary updates increment `revision` in place and append an immutable audit row to `finding_revisions`.
5. **Defense-in-Depth Against Indirect Prompt Injection, SSRF, and HTTP Attacks:** `src/cityops_mcp/security.py` enforces an HTTPS port-443 host allowlist (`storage.data.gov.my`, `api.data.gov.my`, `pasarapi.xyz`) with userinfo rejection, DNS public-IP resolution checks, bounded manual redirect validation, and a streaming download size cap (`100 MiB`). Text sanitization strips invisible Unicode tag smuggling (`U+E0000..U+E007F`) and redacts instruction-override, role-hijack, tool-abuse, and markdown exfiltration payloads during ETL and memory writes. Search inputs are escaped before FTS5 execution, analytics SQL uses purely static parameterized queries, HTTP transport attaches defensive security headers (`SecurityHeadersMiddleware`) plus strict `Host`/`Origin` DNS-rebinding protection, storage errors return sanitized envelopes without leaking paths, and the `cityops-mcp` container runs non-root with `cap_drop: ALL` and `no-new-privileges:true`.
6. **Flat Boundary Tool Signatures, Pagination, and Dual Response Formats:** Tools expose flat top-level parameters validated internally through strict Pydantic v2 models (`extra="forbid"`) and return structured `ToolErrorEnvelope` responses on errors. List and search tools (`detect_corridor_anomalies`, `recall_operational_memory`) support offset pagination (`offset`, `has_more`, `next_offset`) and both `json` and `markdown` output formats, plus a 10-question stationary evaluation suite in [evals/cityops_evaluation.xml](evals/cityops_evaluation.xml).

---

## Limitations and Future Improvements

- **Batch Historical Cadence vs Live Telemetry:** Because `api.data.gov.my` real-time endpoints exhibited 504 timeouts during testing, ingestion relies on daily/hourly batch Parquet snapshots from `storage.data.gov.my`. With more time, I would add a resilient background worker polling GTFS-Realtime vehicle feeds and MET Malaysia flood/rainfall warnings with circuit-breaking fallback to cached state.
- **Public Holiday Calendar Context:** Major Malaysian public holidays (Hari Raya, Deepavali, Merdeka) currently register as `citywide_demand_suppression` via `correlate_modal_shift`. Integrating an official Malaysian holiday calendar table would let the detector automatically annotate expected holiday dips vs unexpected operational disruptions.
- **Single-Node SQLite Concurrency:** `sqlite-vec` with `journal_mode = DELETE` is ideal for portable single-node deployments and Docker Desktop volume reliability, but multi-replica city command centers would migrate the exact same repository interface to PostgreSQL + `pgvector` + `tsvector` with connection pooling and row-level tenant isolation.
- **Live LLM Evaluation Harness:** While unit, protocol, hybrid memory, and prompt-injection tests run deterministically offline, adding a CI evaluation suite that grades Hermes Agent tool selection accuracy against golden multi-turn transcripts would prevent prompt regressions.

---

## Demo Evidence and Video Walkthrough

- **Captured Multi-Session Demo Log:** See [logs/multi_session_demo.log](logs/multi_session_demo.log) for full output showing Shift 1 ingestion (`2026-11-27`), anomaly detection and memory persistence, full server process restart, Shift 2 data advance (`2026-11-30`), post-restart hybrid recall, and in-place revision escalation (`revision: 1 -> 2`).
- **Video Walkthrough:** *(Insert unlisted YouTube / Loom / Google Drive link here before submission.)* See [docs/video_walkthrough_guide.md](docs/video_walkthrough_guide.md) for the live demo runbook.

---

## AI Tools Used

- **AI Coding Assistant:** Google Antigravity (Gemini models) was used to accelerate scaffolding, test generation, and documentation drafting.
- **Verification Process:** All external dataset URLs, `NousResearch/hermes-agent` Docker/MCP schemas, PyArrow Parquet batching behavior, `sqlite-vec` virtual table queries, and security mitigations were independently verified via live endpoint probes, automated `pytest` suites, `ruff`, `mypy`, and end-to-end restart testing.