"""Unit tests for data.gov.my ETL schema checks, missing values, duplicates, and cutoff windows."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from cityops_mcp.config import Settings
from cityops_mcp.etl import inspect_and_unify_parquet_schemas, run_etl


def test_headline_etl_removes_duplicate_dates_and_quarantines_malformed_rows(
    tmp_path: Path,
    sample_headline_parquet: Path,
    sample_komuter_od_parquet: Path,
) -> None:
    settings = Settings.from_env(data_dir_override=tmp_path / "data")
    reports = run_etl(
        settings=settings,
        headline_local_path=sample_headline_parquet,
        komuter_local_path=sample_komuter_od_parquet,
    )
    headline_report = reports[0]
    assert headline_report.dataset_name == "ridership_headline"
    assert headline_report.duplicates_removed == 1
    assert headline_report.rows_quarantined == 1
    assert headline_report.min_date == "2026-10-15"
    assert headline_report.max_date == "2026-11-30"


def test_headline_etl_distinguishes_pre_launch_nulls_from_active_missing_gaps(
    tmp_path: Path,
    sample_headline_parquet: Path,
    sample_komuter_od_parquet: Path,
) -> None:
    settings = Settings.from_env(data_dir_override=tmp_path / "data")
    reports = run_etl(
        settings=settings,
        headline_local_path=sample_headline_parquet,
        komuter_local_path=sample_komuter_od_parquet,
    )
    headline_report = reports[0]
    assert headline_report.pre_launch_nulls_preserved == 31
    assert headline_report.in_service_missing_imputed == 1
    assert headline_report.zero_dropouts_flagged == 4

    conn = sqlite3.connect(settings.analytics_db_path)
    conn.row_factory = sqlite3.Row
    try:
        pre_row = conn.execute(
            "SELECT ridership_raw, ridership_clean, is_pre_launch, quality_flag "
            "FROM headline_ridership WHERE line_code = 'rail_lrt_shah_alam' AND date = '2026-11-01'"
        ).fetchone()
        assert pre_row["ridership_raw"] is None
        assert pre_row["ridership_clean"] is None
        assert pre_row["is_pre_launch"] == 1
        assert pre_row["quality_flag"] == "pre_launch_null"

        gap_row = conn.execute(
            "SELECT ridership_raw, ridership_clean, quality_flag "
            "FROM headline_ridership WHERE line_code = 'rail_lrt_kj' AND date = '2026-11-24'"
        ).fetchone()
        assert gap_row["ridership_raw"] is None
        assert gap_row["ridership_clean"] == 265_000
        assert gap_row["quality_flag"] == "missing_imputed"

        dropout_row = conn.execute(
            "SELECT ridership_raw, quality_flag "
            "FROM headline_ridership WHERE line_code = 'bus_rkn' AND date = '2026-11-28'"
        ).fetchone()
        assert dropout_row["ridership_raw"] == 0
        assert dropout_row["quality_flag"] == "zero_dropout_suspect"
    finally:
        conn.close()


def test_komuter_od_etl_deduplicates_normalizes_stations_and_quarantines_invalid_rows(
    tmp_path: Path,
    sample_headline_parquet: Path,
    sample_komuter_od_parquet: Path,
) -> None:
    settings = Settings.from_env(data_dir_override=tmp_path / "data")
    reports = run_etl(
        settings=settings,
        headline_local_path=sample_headline_parquet,
        komuter_local_path=sample_komuter_od_parquet,
    )
    od_report = reports[1]
    assert od_report.dataset_name == "ridership_od_komuter"
    assert od_report.duplicates_removed == 1
    assert od_report.rows_quarantined == 2

    conn = sqlite3.connect(settings.analytics_db_path)
    try:
        distinct_origins = {row[0] for row in conn.execute("SELECT DISTINCT origin FROM komuter_od_hourly").fetchall()}
        assert "KL Sentral" in distinct_origins
        assert "  kl sentral " not in distinct_origins
    finally:
        conn.close()


def test_etl_cutoff_date_bounds_both_datasets_for_staged_ingestion(
    tmp_path: Path,
    sample_headline_parquet: Path,
    sample_komuter_od_parquet: Path,
) -> None:
    settings = Settings.from_env(data_dir_override=tmp_path / "data")
    reports = run_etl(
        settings=settings,
        cutoff_date="2026-11-27",
        headline_local_path=sample_headline_parquet,
        komuter_local_path=sample_komuter_od_parquet,
    )
    assert reports[0].max_date == "2026-11-27"
    assert reports[1].max_date == "2026-11-27"


def test_etl_rejects_parquet_missing_required_od_columns(
    tmp_path: Path,
    sample_headline_parquet: Path,
) -> None:
    bad_od = tmp_path / "bad_od.parquet"
    pq.write_table(pa.table({"date": ["2026-11-20"], "origin": ["KL Sentral"]}), bad_od)
    settings = Settings.from_env(data_dir_override=tmp_path / "data")

    with pytest.raises(ValueError, match="missing required columns"):
        run_etl(
            settings=settings,
            headline_local_path=sample_headline_parquet,
            komuter_local_path=bad_od,
        )


def test_parquet_schema_unification_handles_new_line_column_evolution(tmp_path: Path) -> None:
    old_file = tmp_path / "headline_2025.parquet"
    new_file = tmp_path / "headline_2026.parquet"
    pq.write_table(pa.table({"date": ["2025-12-31"], "rail_lrt_kj": [250_000]}), old_file)
    pq.write_table(
        pa.table({"date": ["2026-11-30"], "rail_lrt_kj": [270_000], "rail_lrt_shah_alam": [36_000]}),
        new_file,
    )
    unified = inspect_and_unify_parquet_schemas([old_file, new_file])
    assert set(unified.names) == {"date", "rail_lrt_kj", "rail_lrt_shah_alam"}


def test_etl_rejects_parquet_with_non_numeric_ridership_column(
    tmp_path: Path,
    sample_headline_parquet: Path,
) -> None:
    bad_types = tmp_path / "bad_types.parquet"
    pq.write_table(
        pa.table(
            {
                "date": ["2026-11-20"],
                "time": ["08:00"],
                "origin": ["KL Sentral"],
                "destination": ["Subang Jaya"],
                "ridership": ["not-an-integer"],
            }
        ),
        bad_types,
    )
    settings = Settings.from_env(data_dir_override=tmp_path / "data")
    with pytest.raises(ValueError, match="non-numeric Arrow type"):
        run_etl(
            settings=settings,
            headline_local_path=sample_headline_parquet,
            komuter_local_path=bad_types,
        )
