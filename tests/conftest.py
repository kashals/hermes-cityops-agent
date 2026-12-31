"""Shared pytest fixtures building deterministic Parquet/CSV transit datasets and isolated DBs."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastmcp import FastMCP

from cityops_mcp.config import Settings
from cityops_mcp.embedder import DeterministicHashEmbedder
from cityops_mcp.etl import run_etl
from cityops_mcp.memory import HybridMemoryStore
from cityops_mcp.server import create_server


@pytest.fixture
def sample_headline_parquet(tmp_path: Path) -> Path:
    """Writes a 45-day realistic headline ridership Parquet with edge cases."""
    start = dt.date(2026, 10, 15)
    dates: list[str] = []
    bus_rkl: list[int | None] = []
    bus_rkn: list[int | None] = []
    rail_lrt_kj: list[int | None] = []
    rail_mrt_kajang: list[int | None] = []
    rail_lrt_shah_alam: list[int | None] = []
    rail_komuter: list[int | None] = []

    for offset in range(47):
        cur = start + dt.timedelta(days=offset)
        d_str = cur.isoformat()
        is_weekend = cur.weekday() >= 5
        dates.append(d_str)

        # Structural pre-launch nulls on rail_lrt_shah_alam prior to 2026-11-15.
        shah_val: int | None = None if d_str < "2026-11-15" else (24_000 if is_weekend else 35_000)
        rkl_val: int | None = 150_000 if is_weekend else 220_000
        rkn_val: int | None = 2_800 if is_weekend else 3_600
        kj_val: int | None = 170_000 if is_weekend else 265_000
        mrt_val: int | None = 210_000 if is_weekend else 290_000
        kom_val: int | None = 12_500 if is_weekend else 22_500

        # Active-service missing gap on rail_lrt_kj on 2026-11-24.
        if d_str == "2026-11-24":
            kj_val = None

        # Telemetry zero-dropout on bus_rkn across 2026-11-27..2026-11-30.
        if d_str >= "2026-11-27":
            rkn_val = 0

        # Sharp drop on rail_komuter with modal spillover onto bus_rkl on 2026-11-26.
        if d_str == "2026-11-26":
            kom_val = 8_500
            rkl_val = 258_000

        bus_rkl.append(rkl_val)
        bus_rkn.append(rkn_val)
        rail_lrt_kj.append(kj_val)
        rail_mrt_kajang.append(mrt_val)
        rail_lrt_shah_alam.append(shah_val)
        rail_komuter.append(kom_val)

    # Inject an exact duplicate date row and a negative corrupted row to test cleaning.
    dates.extend(["2026-11-25", "not-a-date"])
    bus_rkl.extend([220_000, 100])
    bus_rkn.extend([3_600, 100])
    rail_lrt_kj.extend([265_000, 100])
    rail_mrt_kajang.extend([290_000, 100])
    rail_lrt_shah_alam.extend([35_000, 100])
    rail_komuter.extend([22_500, -50])

    table = pa.table(
        {
            "date": dates,
            "bus_rkl": bus_rkl,
            "bus_rkn": bus_rkn,
            "rail_lrt_kj": rail_lrt_kj,
            "rail_mrt_kajang": rail_mrt_kajang,
            "rail_lrt_shah_alam": rail_lrt_shah_alam,
            "rail_komuter": rail_komuter,
        }
    )
    out = tmp_path / "headline_sample.parquet"
    pq.write_table(table, out)
    return out


@pytest.fixture
def sample_komuter_od_parquet(tmp_path: Path) -> Path:
    """Writes hourly KTMB Komuter OD Parquet with duplicates, whitespace quirks, and surge."""
    start = dt.date(2026, 11, 10)
    dates: list[str] = []
    times: list[str] = []
    origins: list[str] = []
    destinations: list[str] = []
    riderships: list[int] = []

    for offset in range(21):
        d_str = (start + dt.timedelta(days=offset)).isoformat()
        multiplier = 2 if d_str == "2026-11-26" else 1
        for hr, base_vol in [(8, 420), (18, 510)]:
            dates.append(d_str)
            times.append(f"{hr:02d}:00")
            origins.append("  kl sentral ")
            destinations.append("Subang Jaya")
            riderships.append(base_vol * multiplier)

            dates.append(d_str)
            times.append(f"{hr:02d}:00")
            origins.append("Bandar Tasek Selatan")
            destinations.append("KL Sentral")
            riderships.append(300)

    # Exact duplicate OD record + negative malformed row + bad hour row.
    dates.extend(["2026-11-26", "2026-11-26", "2026-11-26"])
    times.extend(["08:00", "08:00", "25:00"])
    origins.extend(["KL Sentral", "KL Sentral", "KL Sentral"])
    destinations.extend(["Subang Jaya", "Klang", "Klang"])
    riderships.extend([840, -10, 50])

    table = pa.table(
        {
            "date": dates,
            "time": times,
            "origin": origins,
            "destination": destinations,
            "ridership": riderships,
        }
    )
    out = tmp_path / "komuter_od_sample.parquet"
    pq.write_table(table, out)
    return out


@pytest.fixture
def populated_settings(
    tmp_path: Path,
    sample_headline_parquet: Path,
    sample_komuter_od_parquet: Path,
) -> Settings:
    data_dir = tmp_path / "cityops_data"
    settings = Settings.from_env(data_dir_override=data_dir)
    run_etl(
        settings=settings,
        headline_local_path=sample_headline_parquet,
        komuter_local_path=sample_komuter_od_parquet,
    )
    return settings


@pytest.fixture
def memory_store(tmp_path: Path) -> HybridMemoryStore:
    return HybridMemoryStore(
        db_path=tmp_path / "memory.db",
        embedder=DeterministicHashEmbedder(dimension=384),
        semantic_dedup_threshold=0.88,
    )


@pytest.fixture
def mcp_server(populated_settings: Settings) -> FastMCP:
    return create_server(
        settings=populated_settings,
        embedder=DeterministicHashEmbedder(dimension=384),
    )
