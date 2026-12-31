"""Protocol-level tests for all FastMCP tools, the schema resource, and validation errors."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from fastmcp import FastMCP
from fastmcp.client import Client

from cityops_mcp.config import Settings
from cityops_mcp.embedder import DeterministicHashEmbedder
from cityops_mcp.etl import run_etl
from cityops_mcp.server import create_server


def _extract_text(call_result: object) -> str:
    content = getattr(call_result, "content", call_result)
    if isinstance(content, list) and content:
        return str(getattr(content[0], "text", content[0]))
    return str(content)


async def test_mcp_exposes_six_tools_and_schema_catalog_resource(mcp_server: FastMCP) -> None:
    async with Client(mcp_server) as client:
        tools = await client.list_tools()
        tool_names = {t.name for t in tools}
        assert tool_names == {
            "detect_corridor_anomalies",
            "analyze_station_od_flows",
            "correlate_modal_shift",
            "record_operational_finding",
            "recall_operational_memory",
            "get_data_health_snapshot",
        }

        resources = await client.list_resources()
        uris = {str(r.uri) for r in resources}
        assert "cityops://schema/catalog" in uris

        raw_catalog = await client.read_resource("cityops://schema/catalog")
        catalog_text = str(getattr(raw_catalog[0], "text", raw_catalog[0]))
        catalog = json.loads(catalog_text)
        assert catalog["license"].startswith("CC BY 4.0")
        assert len(catalog["datasets"]) == 2
        assert len(catalog["transit_lines"]) == 14


async def test_detect_corridor_anomalies_flags_dropout_missing_gap_and_drop(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        res = await client.call_tool(
            "detect_corridor_anomalies",
            {
                "start_date": "2026-11-24",
                "end_date": "2026-11-30",
                "z_threshold": 2.5,
            },
        )
        payload = json.loads(_extract_text(res))
        found_keys = {(a["line_code"], a["date"], a["anomaly_type"]) for a in payload["anomalies"]}

        assert ("bus_rkn", "2026-11-28", "telemetry_zero_dropout") in found_keys
        assert ("rail_lrt_kj", "2026-11-24", "missing_gap") in found_keys
        assert ("rail_komuter", "2026-11-26", "drop") in found_keys
        # Pre-launch nulls must never be flagged as anomalies.
        assert all(a["line_code"] != "rail_lrt_shah_alam" for a in payload["anomalies"])


async def test_analyze_station_od_flows_returns_ranked_pairs_and_hourly_baseline_delta(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        res = await client.call_tool(
            "analyze_station_od_flows",
            {
                "start_date": "2026-11-26",
                "end_date": "2026-11-26",
                "station": "KL Sentral",
                "direction": "outbound",
                "start_hour": 7,
                "end_hour": 19,
                "top_k": 5,
            },
        )
        payload = json.loads(_extract_text(res))
        assert payload["total_window_ridership"] == 1860
        assert payload["top_od_pairs"][0]["origin"] == "KL Sentral"
        assert payload["top_od_pairs"][0]["destination"] == "Subang Jaya"
        assert payload["top_od_pairs"][0]["peak_hour"] == "18:00"
        assert payload["top_od_pairs"][0]["pct_change_vs_baseline"] > 90.0


async def test_correlate_modal_shift_identifies_spillover_on_bus_rkl(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        res = await client.call_tool(
            "correlate_modal_shift",
            {
                "target_date": "2026-11-26",
                "primary_line": "rail_komuter",
                "comparison_lines": ["bus_rkl", "rail_mrt_kajang", "rail_lrt_kj"],
            },
        )
        payload = json.loads(_extract_text(res))
        assert payload["primary_pct_change"] < -50.0
        assert payload["network_pattern"] == "localized_disruption_with_modal_spillover"
        bus_comp = next(c for c in payload["comparisons"] if c["line_code"] == "bus_rkl")
        assert bus_comp["interpretation"] == "potential_modal_spillover_increase"


async def test_record_and_recall_operational_memory_tools_end_to_end(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        rec = await client.call_tool(
            "record_operational_finding",
            {
                "finding_type": "incident",
                "title": "Rapid Bus Kuantan zero ridership dropout",
                "summary": "Zero ridership logged across Kuantan routes starting 2026-11-27.",
                "severity": "medium",
                "status": "open",
                "entities": [{"name": "bus_rkn", "entity_type": "transit_line"}],
                "incident_key": "anomaly:bus_rkn:telemetry_zero_dropout:2026-11",
            },
        )
        rec_payload = json.loads(_extract_text(rec))
        assert rec_payload["action"] == "created"

        recall = await client.call_tool(
            "recall_operational_memory",
            {
                "query": "Kuantan zero ridership dropout",
                "entity_filter": "bus_rkn",
                "top_k": 3,
            },
        )
        recall_payload = json.loads(_extract_text(recall))
        assert recall_payload["total_hits"] == 1
        assert recall_payload["hits"][0]["finding"]["incident_key"] == (
            "anomaly:bus_rkn:telemetry_zero_dropout:2026-11"
        )


async def test_get_data_health_snapshot_reports_tables_and_memory_counts(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        res = await client.call_tool("get_data_health_snapshot", {})
        payload = json.loads(_extract_text(res))
        assert payload["analytics_db_exists"] is True
        assert payload["headline_row_count"] > 0
        assert payload["komuter_od_row_count"] > 0
        assert len(payload["latest_etl_reports"]) == 2
    assert payload["sqlite_vec_version"].startswith("v")


async def test_tools_return_structured_validation_error_on_bad_inputs(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        bad_line = await client.call_tool(
            "detect_corridor_anomalies",
            {
                "start_date": "2026-11-20",
                "end_date": "2026-11-25",
                "lines": ["nonexistent_line_99"],
            },
        )
        err_line = json.loads(_extract_text(bad_line))
        assert err_line["code"] == "validation_error"
        assert "nonexistent_line_99" in err_line["error"]

        inverted_dates = await client.call_tool(
            "analyze_station_od_flows",
            {
                "start_date": "2026-11-30",
                "end_date": "2026-11-20",
            },
        )
        err_dates = json.loads(_extract_text(inverted_dates))
        assert err_dates["code"] == "validation_error"


async def test_detect_corridor_anomalies_supports_pagination_and_markdown_format(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        page1 = json.loads(
            _extract_text(
                await client.call_tool(
                    "detect_corridor_anomalies",
                    {
                        "start_date": "2026-11-24",
                        "end_date": "2026-11-30",
                        "max_results": 2,
                        "offset": 0,
                    },
                )
            )
        )
        assert page1["anomalies_found"] >= 3
        assert len(page1["anomalies"]) == 2
        assert page1["has_more"] is True
        assert page1["next_offset"] == 2

        page2 = json.loads(
            _extract_text(
                await client.call_tool(
                    "detect_corridor_anomalies",
                    {
                        "start_date": "2026-11-24",
                        "end_date": "2026-11-30",
                        "max_results": 2,
                        "offset": 2,
                    },
                )
            )
        )
        assert len(page2["anomalies"]) >= 1
        assert page1["anomalies"][0]["anomaly_id"] != page2["anomalies"][0]["anomaly_id"]

        md_text = _extract_text(
            await client.call_tool(
                "detect_corridor_anomalies",
                {
                    "start_date": "2026-11-24",
                    "end_date": "2026-11-30",
                    "response_format": "markdown",
                },
            )
        )
        assert "## Corridor Anomalies" in md_text
        assert "telemetry_zero_dropout" in md_text


async def test_recall_operational_memory_supports_pagination_and_markdown_format(
    mcp_server: FastMCP,
) -> None:
    async with Client(mcp_server) as client:
        for idx in range(3):
            await client.call_tool(
                "record_operational_finding",
                {
                    "finding_type": "fact",
                    "title": f"Klang Valley transit baseline note #{idx}",
                    "summary": f"Observed baseline metric #{idx} on Klang Valley transit network.",
                    "entities": [{"name": "bus_rkl", "entity_type": "transit_line"}],
                    "incident_key": f"fact:klang:baseline:{idx}",
                },
            )

        page = json.loads(
            _extract_text(
                await client.call_tool(
                    "recall_operational_memory",
                    {"query": "Klang Valley transit baseline", "top_k": 2, "offset": 0},
                )
            )
        )
        assert page["total_hits"] == 3
        assert len(page["hits"]) == 2
        assert page["has_more"] is True
        assert page["next_offset"] == 2

        md = _extract_text(
            await client.call_tool(
                "recall_operational_memory",
                {
                    "query": "Klang Valley transit baseline",
                    "top_k": 2,
                    "response_format": "markdown",
                },
            )
        )
        assert "## Operational Memory Recall" in md
        assert "Notice:" in md


async def test_detect_corridor_anomalies_surfaces_prolonged_multi_month_zero_dropout(
    tmp_path: Path,
    sample_komuter_od_parquet: Path,
) -> None:
    """Prolonged >42-day zero-dropouts retain a pre-outage baseline instead of going silent."""
    start = dt.date(2026, 8, 1)
    dates: list[str] = []
    bus_rkn: list[int] = []
    for offset in range(122):
        cur = start + dt.timedelta(days=offset)
        dates.append(cur.isoformat())
        # Healthy 3000/day in August, then 90+ consecutive days of 0 readings through November.
        bus_rkn.append(3000 if offset < 25 else 0)

    headline_path = tmp_path / "prolonged_dropout.parquet"
    pq.write_table(pa.table({"date": dates, "bus_rkn": bus_rkn}), headline_path)

    settings = Settings.from_env(data_dir_override=tmp_path / "prolonged_data")
    run_etl(
        settings=settings,
        headline_local_path=headline_path,
        komuter_local_path=sample_komuter_od_parquet,
    )
    server = create_server(settings=settings, embedder=DeterministicHashEmbedder(dimension=384))
    async with Client(server) as client:
        res = json.loads(
            _extract_text(
                await client.call_tool(
                    "detect_corridor_anomalies",
                    {
                        "start_date": "2026-11-28",
                        "end_date": "2026-11-30",
                        "lines": ["bus_rkn"],
                    },
                )
            )
        )
        assert res["anomalies_found"] == 3
        assert all(a["anomaly_type"] == "telemetry_zero_dropout" for a in res["anomalies"])
