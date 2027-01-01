"""Scripted multi-session City Operations demo proving restart persistence, recall, and updates."""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import httpx
from fastmcp.client import Client

SHIFT_1_PROMPT = (
    "SHIFT 1 BRIEFING (Data window up to 2026-11-27): "
    "1) Inspect data health and recall any existing operational memory. "
    "2) Run detect_corridor_anomalies for 2026-11-15 to 2026-11-27 across all transit lines. "
    "3) Analyze KTM Komuter station OD flows around KL Sentral for 2026-11-20 to 2026-11-27 "
    "(hours 07..19) and correlate modal shift on the most severe anomaly date. "
    "4) Record the top anomalies and key station baseline facts into persistent memory using "
    "each anomaly's suggested_incident_key. "
    "5) Write a concise Shift 1 City Operations Summary."
)

SHIFT_2_PROMPT = (
    "SHIFT 2 HANDOVER BRIEFING (New data arrived through 2026-11-30 after server restart): "
    "1) First call recall_operational_memory to review ALL open or monitoring incidents from Shift 1. "
    "2) Run detect_corridor_anomalies for 2026-11-28 to 2026-11-30 and check KL Sentral hourly OD flows. "
    "3) For any Shift 1 incident that persisted, worsened, or resolved in the new 3-day window, call "
    "record_operational_finding with the SAME incident_key to update it in place (do not create duplicates), "
    "and record any newly detected incident. "
    "4) Write a Shift 2 Executive Handover Summary explicitly citing recalled revision numbers, status changes, "
    "and municipal traffic/feeder bus recommendations."
)


def _utc_stamp() -> str:
    return dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _run_cmd(cmd: list[str], cwd: Path, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        cmd,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"Command failed ({result.returncode}): {' '.join(cmd)}\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result


def _wait_for_health(url: str, timeout_s: float = 45.0) -> dict[str, object]:
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(url, timeout=3.0)
            if resp.status_code == 200:
                data: dict[str, object] = resp.json()
                return data
        except (httpx.HTTPError, OSError, ValueError) as exc:
            last_err = str(exc)
        time.sleep(1.0)
    raise TimeoutError(f"MCP server health endpoint {url} did not become ready: {last_err}")


def _run_docker_demo(repo_root: Path, provider: str, model: str) -> str:
    lines: list[str] = [
        f"=== Klang Valley CityOps Multi-Session Demo (Docker + Hermes Agent) [{_utc_stamp()}] ===",
        f"Provider: {provider} | Model: {model}",
        "",
    ]

    lines.append("[Step 1] Staging Shift 1 dataset cutoff (2026-11-27) inside cityops-mcp...")
    etl1 = _run_cmd(
        ["docker", "compose", "exec", "-T", "cityops-mcp", "cityops-etl", "--cutoff-date", "2026-11-27"],
        cwd=repo_root,
    )
    lines.append(etl1.stdout.strip())
    lines.append("")

    lines.append("[Step 2] Running Hermes Agent Session 1 (Shift 1 Monitoring)...")
    s1 = _run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "hermes",
            "hermes",
            "chat",
            "--provider",
            provider,
            "--model",
            model,
            "-Q",
            "-q",
            SHIFT_1_PROMPT,
        ],
        cwd=repo_root,
    )
    lines.append("--- HERMES SESSION 1 OUTPUT ---")
    lines.append(s1.stdout.strip())
    lines.append("")

    lines.append("[Step 3] Restarting cityops-mcp and hermes containers to prove persistent memory...")
    _run_cmd(["docker", "compose", "restart", "cityops-mcp", "hermes"], cwd=repo_root)
    health = _wait_for_health("http://127.0.0.1:8000/health", timeout_s=60.0)
    lines.append(f"Post-restart /health: {json.dumps(health)}")
    lines.append("")

    lines.append("[Step 4] Advancing data feed to Shift 2 cutoff (2026-11-30)...")
    etl2 = _run_cmd(
        ["docker", "compose", "exec", "-T", "cityops-mcp", "cityops-etl", "--cutoff-date", "2026-11-30"],
        cwd=repo_root,
    )
    lines.append(etl2.stdout.strip())
    lines.append("")

    lines.append("[Step 5] Running Hermes Agent Session 2 (Post-Restart Recall and In-Place Escalation)...")
    s2 = _run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "hermes",
            "hermes",
            "chat",
            "--provider",
            provider,
            "--model",
            model,
            "-Q",
            "-q",
            SHIFT_2_PROMPT,
        ],
        cwd=repo_root,
    )
    lines.append("--- HERMES SESSION 2 OUTPUT ---")
    lines.append(s2.stdout.strip())
    lines.append("")

    lines.append("[Step 6] Post-Session-2 Memory Database Audit...")
    audit = _run_cmd(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "cityops-mcp",
            "python",
            "-c",
            (
                "import sqlite3, json; c = sqlite3.connect('/app/data/cityops_memory.db'); "
                "c.row_factory = sqlite3.Row; "
                "print(json.dumps({"
                "'findings': [dict(r) for r in c.execute("
                "'SELECT finding_id, incident_key, title, severity, status, revision FROM findings')], "
                "'revisions': [dict(r) for r in c.execute("
                "'SELECT finding_id, revision, previous_status, new_status, previous_severity, "
                "new_severity, change_reason FROM finding_revisions')]"
                "}, indent=2))"
            ),
        ],
        cwd=repo_root,
    )
    lines.append(audit.stdout.strip())
    return "\n".join(lines) + "\n"


def _extract_mcp_text(result: object) -> str:
    content = getattr(result, "content", result)
    if isinstance(content, list) and content:
        return str(getattr(content[0], "text", content[0]))
    return str(content)


async def _run_mcp_protocol_session_1(mcp_url: str, log: list[str]) -> list[dict[str, object]]:
    async with Client(mcp_url) as client:
        catalog_raw = await client.read_resource("cityops://schema/catalog")
        catalog = json.loads(str(getattr(catalog_raw[0], "text", catalog_raw[0])))
        log.append(
            f"Session 1 Resource Check: {catalog['resource_uri']} | "
            f"datasets={len(catalog['datasets'])} | license={catalog['license']}"
        )

        anomalies_res = await client.call_tool(
            "detect_corridor_anomalies",
            {"start_date": "2026-11-15", "end_date": "2026-11-27", "z_threshold": 2.5, "max_results": 10},
        )
        anomalies = json.loads(_extract_mcp_text(anomalies_res))
        log.append(f"Session 1 Anomalies Detected (2026-11-15..2026-11-27): {anomalies['anomalies_found']}")

        od_res = await client.call_tool(
            "analyze_station_od_flows",
            {
                "start_date": "2026-11-20",
                "end_date": "2026-11-27",
                "station": "KL Sentral",
                "start_hour": 7,
                "end_hour": 19,
                "top_k": 5,
            },
        )
        od_data = json.loads(_extract_mcp_text(od_res))
        top_od = od_data["top_od_pairs"][0] if od_data["top_od_pairs"] else None
        log.append(
            f"Session 1 KL Sentral OD Total (Nov 20-27): {od_data['total_window_ridership']} | Top Pair: {top_od}"
        )

        recorded: list[dict[str, object]] = []
        seen_keys: set[str] = set()
        for item in anomalies["anomalies"]:
            ikey = str(item["suggested_incident_key"])
            if ikey in seen_keys:
                continue
            seen_keys.add(ikey)
            rec_res = await client.call_tool(
                "record_operational_finding",
                {
                    "finding_type": "incident",
                    "title": f"{item['line_name']} {item['anomaly_type']} ({item['date']})",
                    "summary": (
                        f"Shift 1 detected {item['anomaly_type']} on {item['line_name']} ({item['line_code']}) "
                        f"on {item['date']}: observed={item['observed_ridership']} vs baseline="
                        f"{item['expected_baseline']} ({item['pct_change']}%, z={item['z_score']})."
                    ),
                    "severity": item["severity"],
                    "status": "open",
                    "entities": [{"name": item["line_code"], "entity_type": "transit_line"}],
                    "incident_key": ikey,
                    "metric_snapshot": {
                        "first_date": item["date"],
                        "observed_ridership": item["observed_ridership"],
                        "expected_baseline": item["expected_baseline"],
                        "pct_change": item["pct_change"],
                    },
                    "change_reason": "Shift 1 initial anomaly detection",
                },
            )
            rec_payload = json.loads(_extract_mcp_text(rec_res))
            recorded.append(rec_payload)
            log.append(
                f"  Recorded [{rec_payload['action']}] id={rec_payload['finding']['finding_id']} "
                f"key={ikey} rev={rec_payload['finding']['revision']}"
            )
            if len(recorded) >= 4:
                break

        if top_od:
            fact_res = await client.call_tool(
                "record_operational_finding",
                {
                    "finding_type": "fact",
                    "title": "KL Sentral dominant Komuter interchange pair (Nov 2026)",
                    "summary": (
                        f"Top KL Sentral Komuter corridor during 2026-11-20..2026-11-27 is "
                        f"{top_od['origin']} -> {top_od['destination']} "
                        f"({top_od['total_ridership']} trips, peak at {top_od['peak_hour']})."
                    ),
                    "severity": "low",
                    "status": "monitoring",
                    "entities": [
                        {"name": "KL Sentral", "entity_type": "station"},
                        {"name": "rail_komuter", "entity_type": "transit_line"},
                    ],
                    "incident_key": "fact:kl_sentral:top_corridor:2026-11",
                },
            )
            fact_payload = json.loads(_extract_mcp_text(fact_res))
            log.append(f"  Recorded [{fact_payload['action']}] fact id={fact_payload['finding']['finding_id']}")
        return recorded


async def _run_mcp_protocol_session_2(mcp_url: str, log: list[str]) -> None:
    async with Client(mcp_url) as client:
        recalled_res = await client.call_tool(
            "recall_operational_memory",
            {"query": "anomalies zero dropout ridership outage KL Sentral", "top_k": 10},
        )
        recalled = json.loads(_extract_mcp_text(recalled_res))
        log.append(f"Session 2 Post-Restart Memory Recall: {recalled['total_hits']} persisted findings recovered")
        prior_by_key = {
            h["finding"]["incident_key"]: h["finding"] for h in recalled["hits"] if h["finding"].get("incident_key")
        }

        new_anomalies_res = await client.call_tool(
            "detect_corridor_anomalies",
            {"start_date": "2026-11-28", "end_date": "2026-11-30", "z_threshold": 2.5, "max_results": 10},
        )
        new_anomalies = json.loads(_extract_mcp_text(new_anomalies_res))
        log.append(f"Session 2 New Window Anomalies (2026-11-28..2026-11-30): {new_anomalies['anomalies_found']}")

        # Group continuing anomalies by suggested_incident_key to update prior shift records in place.
        grouped: dict[str, list[dict[str, object]]] = {}
        for item in new_anomalies["anomalies"]:
            grouped.setdefault(str(item["suggested_incident_key"]), []).append(item)

        for ikey, items in grouped.items():
            latest = items[0]
            dates = sorted({str(x["date"]) for x in items})
            prior = prior_by_key.get(ikey)
            if prior is not None:
                new_status = "escalated"
                new_severity = "critical" if prior["severity"] == "high" else "high"
                reason = f"Persisted across newly arrived dates {', '.join(dates)} after shift restart"
            else:
                new_status = "open"
                new_severity = str(latest["severity"])
                reason = f"Newly detected in Shift 2 across {', '.join(dates)}"

            upd_res = await client.call_tool(
                "record_operational_finding",
                {
                    "finding_type": "incident",
                    "title": f"{latest['line_name']} {latest['anomaly_type']} ({dates[0]}..{dates[-1]})",
                    "summary": (
                        f"Shift 2 observation for {latest['line_name']} ({latest['line_code']}): "
                        f"persisted across {len(dates)} new day(s) ({', '.join(dates)}), "
                        f"latest observed={latest['observed_ridership']} vs baseline={latest['expected_baseline']}."
                    ),
                    "severity": new_severity,
                    "status": new_status,
                    "entities": [{"name": str(latest["line_code"]), "entity_type": "transit_line"}],
                    "incident_key": ikey,
                    "metric_snapshot": {
                        "shift2_dates": ",".join(dates),
                        "latest_observed": latest["observed_ridership"],
                    },
                    "change_reason": reason,
                },
            )
            upd = json.loads(_extract_mcp_text(upd_res))
            log.append(
                f"  Shift 2 Upsert [{upd['action']}] id={upd['finding']['finding_id']} "
                f"key={ikey} rev={upd['finding']['revision']} status={upd['finding']['status']} "
                f"revisions_logged={len(upd['finding']['revisions'])}"
            )

        # Resolve any open Shift 1 incidents whose corridor returned to normal baseline in Shift 2.
        for ikey, prior in prior_by_key.items():
            if prior.get("finding_type") != "incident" or prior.get("status") == "resolved":
                continue
            if ikey in grouped:
                continue
            prior_entities = [
                {"name": e["canonical_name"], "entity_type": e["entity_type"]} for e in prior.get("entities", [])
            ]
            res_upd = await client.call_tool(
                "record_operational_finding",
                {
                    "finding_type": "incident",
                    "title": str(prior["title"]),
                    "summary": (
                        f"{prior['summary']} Shift 2 check (2026-11-28..2026-11-30) confirmed corridor "
                        "ridership returned within normal weekday/weekend baseline bounds."
                    ),
                    "severity": "low",
                    "status": "resolved",
                    "entities": prior_entities or [{"name": "rail_lrt_ampang", "entity_type": "transit_line"}],
                    "incident_key": ikey,
                    "metric_snapshot": {"resolved_window": "2026-11-28..2026-11-30"},
                    "change_reason": "Ridership stabilized within normal bounds in Shift 2",
                },
            )
            res_payload = json.loads(_extract_mcp_text(res_upd))
            log.append(
                f"  Shift 2 Resolve [{res_payload['action']}] id={res_payload['finding']['finding_id']} "
                f"key={ikey} rev={res_payload['finding']['revision']} status={res_payload['finding']['status']}"
            )

        modal_res = await client.call_tool(
            "correlate_modal_shift",
            {"target_date": "2026-11-30", "primary_line": "rail_lrt_ampang"},
        )
        modal = json.loads(_extract_mcp_text(modal_res))
        log.append(
            f"Session 2 Modal Correlation (2026-11-30 rail_lrt_ampang): "
            f"primary_pct={modal['primary_pct_change']}% pattern={modal['network_pattern']}"
        )

        health_res = await client.call_tool("get_data_health_snapshot", {})
        health = json.loads(_extract_mcp_text(health_res))
        log.append(
            f"Final Health Snapshot: headline_max={health['headline_max_date']} "
            f"komuter_max={health['komuter_od_max_date']} "
            f"findings={health['memory_findings_count']} "
            f"entities={health['memory_entities_count']} "
            f"revisions={health['memory_revisions_count']}"
        )


def _run_local_e2e_demo(repo_root: Path, data_dir: Path, port: int) -> str:
    python_exe = sys.executable
    env = {
        **os.environ,
        "CITYOPS_DATA_DIR": str(data_dir),
        "CITYOPS_EMBEDDER": os.getenv("CITYOPS_EMBEDDER", "fastembed"),
    }
    log: list[str] = [
        f"=== Klang Valley CityOps Multi-Session End-to-End Verification [{_utc_stamp()}] ===",
        f"Data directory: {data_dir} | Transport: Streamable HTTP (127.0.0.1:{port}/mcp)",
        "",
    ]

    log.append("[Step 1] Running real data.gov.my ETL for Shift 1 cutoff (2026-11-27)...")
    r1 = subprocess.run(
        [python_exe, "-m", "cityops_mcp.etl", "--cutoff-date", "2026-11-27", "--data-dir", str(data_dir)],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    log.append(r1.stdout.strip())
    log.append("")

    # Start HTTP MCP Server Process #1.
    proc1 = subprocess.Popen(
        [
            python_exe,
            "-m",
            "cityops_mcp.server",
            "--transport",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--data-dir",
            str(data_dir),
        ],
        cwd=str(repo_root),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        health1 = _wait_for_health(f"http://127.0.0.1:{port}/health", timeout_s=60.0)
        log.append(f"[Step 2] MCP Server Process #1 Healthy (PID {proc1.pid}): {json.dumps(health1)}")
        asyncio.run(_run_mcp_protocol_session_1(f"http://127.0.0.1:{port}/mcp", log))
    finally:
        proc1.terminate()
        proc1.wait(timeout=10)
    log.append(f"[Step 3] Terminated MCP Server Process #1 (PID {proc1.pid}) to simulate full restart.")
    log.append("")

    log.append("[Step 4] Advancing live data.gov.my ETL feed to Shift 2 cutoff (2026-11-30)...")
    r2 = subprocess.run(
        [python_exe, "-m", "cityops_mcp.etl", "--cutoff-date", "2026-11-30", "--data-dir", str(data_dir)],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    log.append(r2.stdout.strip())
    log.append("")

    # Start brand-new HTTP MCP Server Process #2 against the same persisted SQLite files.
    proc2 = subprocess.Popen(
        [
            python_exe,
            "-m",
            "cityops_mcp.server",
            "--transport",
            "http",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--data-dir",
            str(data_dir),
        ],
        cwd=str(repo_root),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        health2 = _wait_for_health(f"http://127.0.0.1:{port}/health", timeout_s=60.0)
        log.append(f"[Step 5] MCP Server Process #2 Healthy after restart (PID {proc2.pid}): {json.dumps(health2)}")
        asyncio.run(_run_mcp_protocol_session_2(f"http://127.0.0.1:{port}/mcp", log))
    finally:
        proc2.terminate()
        proc2.wait(timeout=10)

    log.append("")
    log.append("[Step 6] Persisted SQLite Memory Store Audit (cityops_memory.db):")
    conn = sqlite3.connect(data_dir / "cityops_memory.db")
    conn.row_factory = sqlite3.Row
    try:
        audit_payload = {
            "findings": [
                dict(r)
                for r in conn.execute(
                    "SELECT finding_id, incident_key, finding_type, title, severity, status, revision FROM findings"
                ).fetchall()
            ],
            "revisions": [
                dict(r)
                for r in conn.execute(
                    "SELECT finding_id, revision, previous_status, new_status, previous_severity, "
                    "new_severity, change_reason FROM finding_revisions"
                ).fetchall()
            ],
        }
        log.append(json.dumps(audit_payload, indent=2))
    finally:
        conn.close()

    return "\n".join(log) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Run multi-session CityOps restart & recall demo.")
    parser.add_argument(
        "--mode",
        choices=["docker", "local-http"],
        default="docker",
        help="'docker' invokes Hermes Agent + cityops-mcp containers; 'local-http' tests live HTTP restart locally.",
    )
    parser.add_argument("--provider", type=str, default=os.getenv("HERMES_PROVIDER", "gemini"))
    parser.add_argument("--model", type=str, default=os.getenv("HERMES_MODEL", "gemini-3.5-flash-lite"))
    parser.add_argument("--data-dir", type=Path, default=Path("./data"))
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--log-file", type=Path, default=Path("logs/multi_session_demo.log"))
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    if args.mode == "docker":
        transcript = _run_docker_demo(repo_root=repo_root, provider=args.provider, model=args.model)
    else:
        transcript = _run_local_e2e_demo(
            repo_root=repo_root,
            data_dir=(repo_root / args.data_dir).resolve(),
            port=args.port,
        )

    out_path = (repo_root / args.log_file).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(transcript, encoding="utf-8")
    print(transcript)
    print(f"Saved demo transcript to {out_path}")


if __name__ == "__main__":
    main()
