# 5-10 Minute Video Walkthrough Runbook (Tapway Submission)

Use this runbook to record an unlisted YouTube, Loom, or Google Drive walkthrough covering every prompt requirement cleanly within 7-8 minutes.

## Pre-Recording Checklist (2 minutes before recording)

1. Copy `.env.example` to `.env` and paste your `GEMINI_API_KEY`.
2. Pre-start the stack so Docker layers are cached and startup is instant during recording:
   ```powershell
   docker compose up -d --build
   docker compose ps
   ```
3. Open three tabs/windows ready to switch cleanly:
   - Terminal (PowerShell at the repository root)
   - `README.md` (rendered Mermaid architecture and ER diagrams) or `graphify-out/graph.html` (interactive codebase graph)
   - `logs/multi_session_demo.log` (or live output from running the demo script)

---

## Segment 1: Problem Framing and Architecture (0:00 - 2:00)

- **Context:** Explain why you framed the agent around **Greater Kuala Lumpur / Klang Valley City Mobility Operations** (aligned with Tapway's City OS work connecting transit corridors, interchange bottlenecks, and municipal response).
- **Datasets (data.gov.my, CC BY 4.0, indexed on PasarAPI):**
  1. `ridership_headline.parquet` (daily totals across 14 rail and bus lines from 2019 to 2026).
  2. `ktmb/komuter_2026.parquet` (hourly origin-destination flows across ~60 KTMB stations, 1.7M rows).
  - Mention why you chose `storage.data.gov.my` Parquet endpoints over `api.data.gov.my` REST routes (live probing caught HTTP 504 timeouts on dynamic endpoints, whereas Parquet bulk endpoints return fast HTTP 200 without keys and pair macro corridor drops with hourly station drilldowns).
- **Walk the Architecture Diagram:** Point to `README.md` (or `graphify-out/graph.html`):
  - `cityops-mcp` container (PyArrow ETL + FastMCP Streamable HTTP server + dual SQLite databases on persistent Docker volume).
  - `hermes` container (`nousresearch/hermes-agent:latest`) connecting as MCP client over `http://cityops-mcp:8000/mcp` using Gemini 3.5 Flash Lite (1M context window).

---

## Segment 2: Live System Demo Across Restart (2:00 - 5:30)

Run these commands live on camera:

1. Show containers healthy and MCP server live:
   ```powershell
   docker compose ps
   Invoke-RestMethod http://127.0.0.1:8000/health
   ```
   Point out `sqlite_vec_version`, `analytics_db_exists: true`, and `memory_db_exists: true`.

2. Show Hermes Agent connected to `cityops-mcp`:
   ```powershell
   docker compose exec hermes hermes mcp test cityops
   ```

3. Run the scripted two-session restart demo:
   ```powershell
   python scripts/run_multi_session_demo.py --mode docker
   ```
   Narrate the four beats as they run:
   - **Shift 1 (`cutoff 2026-11-27`):** Ingests real data up to Nov 27, flags late-November anomalies (`bus_rkn` zero-dropout and rail surges), inspects `KL Sentral` hourly Komuter OD pairs, and writes baseline findings (`revision = 1`) into `cityops_memory.db`.
   - **Full Restart:** Restarts both `cityops-mcp` and `hermes` containers (`docker compose restart`) and verifies `/health` still reports persisted memory findings.
   - **Shift 2 (`cutoff 2026-11-30`):** Advances feed by 3 days (`bus_rkn` stays at zero for Nov 28, 29, 30).
   - **Recall and In-Place Update:** Fresh Hermes session recalls Shift 1 incidents via `sqlite-vec` + FTS5 RRF hybrid search, escalates the continuing incident in place (`revision: 1 -> 2`, `open -> escalated`, `high -> critical`) without creating duplicates, and produces a Shift Handover Summary.

4. Run the full automated test suite (takes ~5 seconds):
   ```powershell
   .\.venv\Scripts\pytest.exe -v
   ```
   Highlight the 4 test categories: ETL cleaning & PyArrow schema unification, `sqlite-vec` + real `FastEmbedder` zero-keyword semantic recall, FastMCP tools + `cityops://schema/catalog` resource + pagination, and indirect prompt-injection / FTS5 / SSRF defenses.

---

## Segment 3: Key Design Decisions (5:30 - 7:15)

Highlight 4 engineering decisions concisely:

1. **Domain-Aware Cleaning vs Naive Imputation (`etl.py`):** Distinguishes structural pre-launch nulls (`rail_lrt_shah_alam` before 2026-06-29, kept `NULL`), active-service missing gaps (weekday-median imputed only in `ridership_clean` while preserving `ridership_raw`), and suspicious zero-dropouts (`bus_rkn` = 0 against a positive trailing median). Also validates Arrow schemas via `pq.read_schema` and `pa.unify_schemas`.
2. **Weekday-Normalized Robust Anomaly Detection (`analytics.py`):** Uses same-weekday trailing median + MAD scaling so normal Sunday lows never trigger false alerts, plus a 400-day historical baseline fallback so multi-month zero-dropouts do not mask themselves.
3. **Hybrid Vector + Lexical Memory with Revision History (`memory.py`):** Combines offline 384-dim `fastembed` (`BAAI/bge-small-en-v1.5`) in `sqlite-vec` (`vec0` cosine) with SQLite FTS5 BM25 fused via Reciprocal Rank Fusion (`k=60`). Two-stage deduplication (`incident_key` first, then semantic+entity overlap `>= 0.88` for keyless writes) prevents duplicate noise and records immutable transitions in `finding_revisions`.
4. **Prompt-Injection and Boundary Security (`security.py` + `SOUL.md`):** Strips Unicode Tag smuggling (`U+E0000..U+E007F`), redacts indirect instruction overrides in station names and memory summaries, escapes all FTS5 tokens, enforces an HTTPS host allowlist against SSRF, and wraps external outputs with untrusted-data framing.

---

## Segment 4: Limitations and Future Improvements (7:15 - 8:30)

1. **Live Streaming Ingestion:** Add a circuit-breaking Kafka/worker consumer for GTFS-Realtime vehicle positions and MET Malaysia flood alerts once `api.data.gov.my` endpoints stabilize, falling back gracefully to batch Parquet snapshots.
2. **Malaysian Holiday Calendar Integration:** Enrich `correlate_modal_shift` with official federal and state public holidays so planned holiday dips are auto-annotated instead of flagged as unexpected demand drops.
3. **Scale-Out Persistence:** Swap SQLite (`sqlite-vec`) behind the same repository interface to PostgreSQL + `pgvector` + `tsvector` with connection pooling and multi-tenant city isolation for high-concurrency City OS deployments.
4. **Continuous LLM Tool Evaluation:** Run `evals/cityops_evaluation.xml` in CI against Hermes Agent to track multi-hop tool accuracy and regression latency across model updates.