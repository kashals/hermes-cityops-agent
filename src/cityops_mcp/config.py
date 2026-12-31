"""Centralized runtime settings and transit catalog constants."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class TransitLineMeta:
    code: str
    name: str
    operator: str
    mode: str
    corridor: str
    aliases: tuple[str, ...]


TRANSIT_LINE_CATALOG: dict[str, TransitLineMeta] = {
    "bus_rkl": TransitLineMeta(
        code="bus_rkl",
        name="Rapid Bus Kuala Lumpur",
        operator="Prasarana Malaysia",
        mode="bus",
        corridor="Klang Valley Arterial Bus",
        aliases=("rapid bus kl", "rkl", "rapidkl bus", "bus kl"),
    ),
    "bus_rkn": TransitLineMeta(
        code="bus_rkn",
        name="Rapid Bus Kuantan",
        operator="Prasarana Malaysia",
        mode="bus",
        corridor="Kuantan Municipal Bus",
        aliases=("rapid bus kuantan", "rkn", "kuantan bus"),
    ),
    "bus_rpn": TransitLineMeta(
        code="bus_rpn",
        name="Rapid Bus Penang",
        operator="Prasarana Malaysia",
        mode="bus",
        corridor="Penang Urban Bus",
        aliases=("rapid bus penang", "rpn", "penang bus"),
    ),
    "rail_lrt_ampang": TransitLineMeta(
        code="rail_lrt_ampang",
        name="LRT Ampang / Sri Petaling Line",
        operator="Rapid Rail",
        mode="rail",
        corridor="Klang Valley Urban Rail",
        aliases=("lrt ampang", "ampang line", "sri petaling line"),
    ),
    "rail_lrt_kj": TransitLineMeta(
        code="rail_lrt_kj",
        name="LRT Kelana Jaya Line",
        operator="Rapid Rail",
        mode="rail",
        corridor="Klang Valley Urban Rail",
        aliases=("lrt kelana jaya", "kelana jaya line", "kj line", "lrt kj"),
    ),
    "rail_lrt_shah_alam": TransitLineMeta(
        code="rail_lrt_shah_alam",
        name="LRT Shah Alam Line (LRT3)",
        operator="Rapid Rail",
        mode="rail",
        corridor="Klang Valley Western Rail",
        aliases=("lrt shah alam", "lrt3", "shah alam line"),
    ),
    "rail_mrt_kajang": TransitLineMeta(
        code="rail_mrt_kajang",
        name="MRT Kajang Line",
        operator="Rapid Rail",
        mode="rail",
        corridor="Klang Valley Mass Rapid Transit",
        aliases=("mrt kajang", "kajang line", "sbk line"),
    ),
    "rail_mrt_pjy": TransitLineMeta(
        code="rail_mrt_pjy",
        name="MRT Putrajaya Line",
        operator="Rapid Rail",
        mode="rail",
        corridor="Klang Valley Mass Rapid Transit",
        aliases=("mrt putrajaya", "putrajaya line", "pyl", "mrt2"),
    ),
    "rail_monorail": TransitLineMeta(
        code="rail_monorail",
        name="KL Monorail",
        operator="Rapid Rail",
        mode="rail",
        corridor="Kuala Lumpur City Centre",
        aliases=("monorail", "kl monorail"),
    ),
    "rail_komuter": TransitLineMeta(
        code="rail_komuter",
        name="KTM Komuter Klang Valley",
        operator="KTMB",
        mode="rail",
        corridor="Klang Valley Commuter Rail",
        aliases=("ktm komuter", "komuter", "ktmb komuter", "komuter klang valley"),
    ),
    "rail_komuter_utara": TransitLineMeta(
        code="rail_komuter_utara",
        name="KTM Komuter Utara",
        operator="KTMB",
        mode="rail",
        corridor="Northern Corridor Commuter Rail",
        aliases=("komuter utara", "northern komuter"),
    ),
    "rail_ets": TransitLineMeta(
        code="rail_ets",
        name="KTM Electric Train Service (ETS)",
        operator="KTMB",
        mode="rail",
        corridor="Peninsular Intercity Rail",
        aliases=("ets", "ktm ets"),
    ),
    "rail_intercity": TransitLineMeta(
        code="rail_intercity",
        name="KTM Intercity",
        operator="KTMB",
        mode="rail",
        corridor="Peninsular Intercity Rail",
        aliases=("intercity", "ktm intercity"),
    ),
    "rail_tebrau": TransitLineMeta(
        code="rail_tebrau",
        name="Shuttle Tebrau (JB Sentral - Woodlands)",
        operator="KTMB",
        mode="rail",
        corridor="Johor-Singapore Cross-Border",
        aliases=("shuttle tebrau", "tebrau"),
    ),
}

KLANG_VALLEY_CORE_LINES: tuple[str, ...] = (
    "bus_rkl",
    "rail_lrt_ampang",
    "rail_lrt_kj",
    "rail_lrt_shah_alam",
    "rail_mrt_kajang",
    "rail_mrt_pjy",
    "rail_monorail",
    "rail_komuter",
)

HEADLINE_PARQUET_URL = "https://storage.data.gov.my/transportation/ridership_headline.parquet"
HEADLINE_CSV_URL = "https://storage.data.gov.my/transportation/ridership_headline.csv"
KOMUTER_OD_PARQUET_URL = "https://storage.data.gov.my/transportation/ktmb/komuter_2026.parquet"
KOMUTER_OD_CSV_URL = "https://storage.data.gov.my/transportation/ktmb/komuter_2026.csv"

DATA_GOV_MY_LICENSE = "CC BY 4.0 (Creative Commons Attribution 4.0 International)"
DATA_GOV_MY_ATTRIBUTION = (
    "Public transport ridership data sourced from data.gov.my "
    "(Ministry of Transport Malaysia, Prasarana Malaysia, KTMB) and indexed via PasarAPI."
)


@dataclass(frozen=True, slots=True)
class Settings:
    data_dir: Path
    analytics_db_path: Path
    memory_db_path: Path
    raw_dir: Path
    headline_parquet_url: str
    headline_csv_url: str
    komuter_od_parquet_url: str
    komuter_od_csv_url: str
    embedder_backend: str
    embedding_model: str
    embedding_dim: int
    semantic_dedup_threshold: float
    mcp_host: str
    mcp_port: int

    @classmethod
    def from_env(cls, data_dir_override: Path | None = None) -> Settings:
        data_dir = (
            data_dir_override.resolve()
            if data_dir_override is not None
            else Path(os.getenv("CITYOPS_DATA_DIR", "./data")).resolve()
        )
        return cls(
            data_dir=data_dir,
            analytics_db_path=data_dir / "cityops_analytics.db",
            memory_db_path=data_dir / "cityops_memory.db",
            raw_dir=data_dir / "raw",
            headline_parquet_url=os.getenv("CITYOPS_HEADLINE_PARQUET_URL", HEADLINE_PARQUET_URL),
            headline_csv_url=os.getenv("CITYOPS_HEADLINE_CSV_URL", HEADLINE_CSV_URL),
            komuter_od_parquet_url=os.getenv("CITYOPS_KOMUTER_PARQUET_URL", KOMUTER_OD_PARQUET_URL),
            komuter_od_csv_url=os.getenv("CITYOPS_KOMUTER_CSV_URL", KOMUTER_OD_CSV_URL),
            embedder_backend=os.getenv("CITYOPS_EMBEDDER", "fastembed").strip().lower(),
            embedding_model=os.getenv("CITYOPS_EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5").strip(),
            embedding_dim=int(os.getenv("CITYOPS_EMBEDDING_DIM", "384")),
            semantic_dedup_threshold=float(os.getenv("CITYOPS_SEMANTIC_DEDUP_THRESHOLD", "0.88")),
            mcp_host=os.getenv("CITYOPS_MCP_HOST", "0.0.0.0"),
            mcp_port=int(os.getenv("CITYOPS_MCP_PORT", "8000")),
        )
