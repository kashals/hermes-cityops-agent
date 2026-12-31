"""Dataset catalog metadata and operational data health reporting."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from cityops_mcp.config import (
    DATA_GOV_MY_ATTRIBUTION,
    DATA_GOV_MY_LICENSE,
    HEADLINE_PARQUET_URL,
    KOMUTER_OD_PARQUET_URL,
    TRANSIT_LINE_CATALOG,
)
from cityops_mcp.models import CleaningAuditReport, DataHealthSnapshot


def connect_analytics(db_path: Path) -> sqlite3.Connection:
    if not db_path.exists():
        raise FileNotFoundError(
            f"Analytics database not found at {db_path}. Run `cityops-etl` first to ingest datasets."
        )
    conn = sqlite3.connect(db_path, timeout=15.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout = 15000")
    return conn


def get_latest_etl_reports(db_path: Path) -> list[CleaningAuditReport]:
    if not db_path.exists():
        return []
    conn = connect_analytics(db_path)
    try:
        rows = conn.execute(
            """
            SELECT r.*
            FROM etl_audit_runs r
            INNER JOIN (
                SELECT dataset_name, MAX(run_id) AS max_id
                FROM etl_audit_runs
                GROUP BY dataset_name
            ) latest ON r.run_id = latest.max_id
            ORDER BY r.dataset_name
            """
        ).fetchall()
    finally:
        conn.close()

    return [
        CleaningAuditReport(
            dataset_name=str(r["dataset_name"]),
            source_url=str(r["source_url"]),
            cutoff_date=str(r["cutoff_date"]) if r["cutoff_date"] is not None else None,
            rows_raw=int(r["rows_raw"]),
            rows_loaded=int(r["rows_loaded"]),
            duplicates_removed=int(r["duplicates_removed"]),
            pre_launch_nulls_preserved=int(r["pre_launch_nulls_preserved"]),
            in_service_missing_imputed=int(r["in_service_missing_imputed"]),
            zero_dropouts_flagged=int(r["zero_dropouts_flagged"]),
            rows_quarantined=int(r["rows_quarantined"]),
            injection_payloads_sanitized=int(r["injection_payloads_sanitized"]),
            min_date=str(r["min_date"]) if r["min_date"] is not None else None,
            max_date=str(r["max_date"]) if r["max_date"] is not None else None,
            ingested_at=str(r["ingested_at"]),
        )
        for r in rows
    ]


def get_catalog_metadata(db_path: Path) -> dict[str, object]:
    commissioned_map: dict[str, str | None] = {}
    headline_bounds: tuple[str | None, str | None, int] = (None, None, 0)
    komuter_bounds: tuple[str | None, str | None, int] = (None, None, 0)

    if db_path.exists():
        conn = connect_analytics(db_path)
        try:
            for row in conn.execute("SELECT line_code, commissioned_date FROM transit_lines").fetchall():
                commissioned_map[str(row["line_code"])] = (
                    str(row["commissioned_date"]) if row["commissioned_date"] is not None else None
                )
            hb = conn.execute(
                "SELECT MIN(date) AS min_d, MAX(date) AS max_d, COUNT(*) AS cnt FROM headline_ridership"
            ).fetchone()
            if hb:
                headline_bounds = (
                    str(hb["min_d"]) if hb["min_d"] else None,
                    str(hb["max_d"]) if hb["max_d"] else None,
                    int(hb["cnt"]),
                )
            kb = conn.execute(
                "SELECT MIN(date) AS min_d, MAX(date) AS max_d, COUNT(*) AS cnt FROM komuter_od_hourly"
            ).fetchone()
            if kb:
                komuter_bounds = (
                    str(kb["min_d"]) if kb["min_d"] else None,
                    str(kb["max_d"]) if kb["max_d"] else None,
                    int(kb["cnt"]),
                )
        finally:
            conn.close()

    line_entries: list[dict[str, object]] = [
        {
            "line_code": meta.code,
            "line_name": meta.name,
            "operator": meta.operator,
            "mode": meta.mode,
            "corridor": meta.corridor,
            "commissioned_date": commissioned_map.get(code),
        }
        for code, meta in sorted(TRANSIT_LINE_CATALOG.items())
    ]

    return {
        "resource_uri": "cityops://schema/catalog",
        "domain": "Greater Kuala Lumpur / Klang Valley Smart-City Mobility Operations",
        "license": DATA_GOV_MY_LICENSE,
        "attribution": DATA_GOV_MY_ATTRIBUTION,
        "datasets": [
            {
                "name": "ridership_headline",
                "catalogue_url": "https://data.gov.my/data-catalogue/ridership_headline",
                "pasarapi_index": "https://pasarapi.xyz/api/gov",
                "storage_url": HEADLINE_PARQUET_URL,
                "table": "headline_ridership",
                "granularity": "daily",
                "row_count": headline_bounds[2],
                "min_date": headline_bounds[0],
                "max_date": headline_bounds[1],
                "columns": {
                    "date": "ISO date string (YYYY-MM-DD)",
                    "weekday": "Integer weekday (0=Monday .. 6=Sunday)",
                    "line_code": "Transit line identifier from transit_lines catalog",
                    "ridership_raw": "Raw daily tap-in count (NULL preserved for missing records)",
                    "ridership_clean": "Cleaned count with weekday-median imputation for active gaps",
                    "is_pre_launch": "1 if date precedes line commissioned_date, else 0",
                    "quality_flag": "ok | pre_launch_null | missing_imputed | zero_dropout_suspect",
                },
            },
            {
                "name": "ridership_od_komuter",
                "catalogue_url": "https://data.gov.my/data-catalogue/ridership_od_komuter",
                "pasarapi_index": "https://pasarapi.xyz/api/gov",
                "storage_url": KOMUTER_OD_PARQUET_URL,
                "table": "komuter_od_hourly",
                "granularity": "hourly",
                "row_count": komuter_bounds[2],
                "min_date": komuter_bounds[0],
                "max_date": komuter_bounds[1],
                "columns": {
                    "date": "ISO date string (YYYY-MM-DD)",
                    "weekday": "Integer weekday (0=Monday .. 6=Sunday)",
                    "hour": "Integer hour of day (0..23)",
                    "origin": "Sanitized canonical origin KTMB station name",
                    "destination": "Sanitized canonical destination KTMB station name",
                    "ridership": "Deduplicated hourly trip count for (date, hour, origin, destination)",
                },
            },
        ],
        "transit_lines": line_entries,
        "latest_etl_reports": [r.model_dump() for r in get_latest_etl_reports(db_path)],
    }


def get_health_snapshot(
    db_path: Path,
    memory_counts: tuple[int, int, int],
    memory_db_exists: bool,
    sqlite_vec_version: str | None = None,
) -> DataHealthSnapshot:
    headline_count, headline_min, headline_max = 0, None, None
    komuter_count, komuter_min, komuter_max = 0, None, None

    if db_path.exists():
        conn = connect_analytics(db_path)
        try:
            hb = conn.execute(
                "SELECT COUNT(*) AS cnt, MIN(date) AS min_d, MAX(date) AS max_d FROM headline_ridership"
            ).fetchone()
            if hb:
                headline_count = int(hb["cnt"])
                headline_min = str(hb["min_d"]) if hb["min_d"] else None
                headline_max = str(hb["max_d"]) if hb["max_d"] else None
            kb = conn.execute(
                "SELECT COUNT(*) AS cnt, MIN(date) AS min_d, MAX(date) AS max_d FROM komuter_od_hourly"
            ).fetchone()
            if kb:
                komuter_count = int(kb["cnt"])
                komuter_min = str(kb["min_d"]) if kb["min_d"] else None
                komuter_max = str(kb["max_d"]) if kb["max_d"] else None
        finally:
            conn.close()

    return DataHealthSnapshot(
        analytics_db_exists=db_path.exists(),
        memory_db_exists=memory_db_exists,
        headline_row_count=headline_count,
        headline_min_date=headline_min,
        headline_max_date=headline_max,
        komuter_od_row_count=komuter_count,
        komuter_od_min_date=komuter_min,
        komuter_od_max_date=komuter_max,
        memory_findings_count=memory_counts[0],
        memory_entities_count=memory_counts[1],
        memory_revisions_count=memory_counts[2],
        sqlite_vec_version=sqlite_vec_version,
        latest_etl_reports=get_latest_etl_reports(db_path),
    )
