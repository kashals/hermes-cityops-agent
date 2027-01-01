"""Idempotent download and domain-aware cleaning pipeline for data.gov.my transit datasets."""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import logging
import re
import sqlite3
import statistics
from collections import defaultdict
from collections.abc import Iterator, Sequence
from pathlib import Path
from urllib.parse import urljoin, urlparse

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from cityops_mcp.config import DEFAULT_MAX_DOWNLOAD_BYTES, TRANSIT_LINE_CATALOG, Settings
from cityops_mcp.models import CleaningAuditReport
from cityops_mcp.security import (
    normalize_station_name,
    validate_dataset_url,
    verify_host_resolves_public,
)

logger = logging.getLogger(__name__)

_HOUR_RE = re.compile(r"^(\d{1,2}):\d{2}(?::\d{2})?$")
_REQUIRED_OD_COLUMNS = frozenset({"date", "time", "origin", "destination", "ridership"})


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.UTC).replace(microsecond=0).isoformat()


def _parse_date_value(raw: object) -> str | None:
    if raw is None:
        return None
    if isinstance(raw, dt.datetime):
        return raw.date().isoformat()
    if isinstance(raw, dt.date):
        return raw.isoformat()
    text = str(raw).strip()
    if not text:
        return None
    # Strip trailing timestamp portion if present (e.g. "2026-01-01 00:00:00").
    date_part = text.split(" ")[0].split("T")[0]
    try:
        return dt.date.fromisoformat(date_part).isoformat()
    except ValueError:
        return None


def _parse_non_negative_int(raw: object) -> tuple[int | None, bool]:
    """Returns (parsed_int_or_none, is_invalid). Empty strings map to (None, False)."""
    if raw is None:
        return None, False
    if isinstance(raw, bool):
        return None, True
    if isinstance(raw, int):
        return (raw, False) if raw >= 0 else (None, True)
    if isinstance(raw, float):
        if raw != raw or raw < 0:
            return None, raw < 0
        return int(round(raw)), False
    text = str(raw).strip()
    if not text or text.lower() in {"na", "nan", "null", "none"}:
        return None, False
    try:
        val = float(text)
    except ValueError:
        return None, True
    if val != val or val < 0:
        return None, True
    return int(round(val)), False


def _parse_hour(raw: object) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, dt.time):
        return raw.hour
    text = str(raw).strip()
    match = _HOUR_RE.match(text)
    if not match:
        return None
    hour = int(match.group(1))
    return hour if 0 <= hour <= 23 else None


def inspect_and_unify_parquet_schemas(paths: Sequence[Path]) -> pa.Schema:
    """Reads each Parquet footer schema explicitly and unifies them via pa.unify_schemas."""
    if not paths:
        raise ValueError("At least one Parquet path is required for schema inspection.")
    file_schemas = [pq.read_schema(p) for p in paths]
    try:
        return pa.unify_schemas(file_schemas)
    except pa.ArrowInvalid as exc:
        raise ValueError(
            f"Incompatible Parquet schemas across {[p.name for p in paths]} (pyarrow {pa.__version__}): {exc}"
        ) from exc


def _validate_od_arrow_schema(file_path: Path) -> None:
    schema = pq.read_schema(file_path)
    missing_cols = _REQUIRED_OD_COLUMNS - set(schema.names)
    if missing_cols:
        raise ValueError(
            f"Komuter OD dataset {file_path.name} missing required columns: "
            f"{sorted(missing_cols)} (pyarrow {pa.__version__})"
        )
    ridership_type = schema.field("ridership").type
    if not (pa.types.is_integer(ridership_type) or pa.types.is_floating(ridership_type)):
        raise ValueError(
            f"Komuter OD column 'ridership' has non-numeric Arrow type {ridership_type} "
            f"in {file_path.name} (pyarrow {pa.__version__})"
        )


_MAX_REDIRECTS = 3
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})


def _stream_verified_download(
    client: httpx.Client,
    start_url: str,
    target: Path,
    max_download_bytes: int,
) -> str:
    current_url = start_url
    for hop in range(_MAX_REDIRECTS + 1):
        safe_url = validate_dataset_url(current_url)
        host = (urlparse(safe_url).hostname or "").lower()
        verify_host_resolves_public(host)

        with client.stream("GET", safe_url) as resp:
            if resp.status_code in _REDIRECT_STATUSES:
                if hop == _MAX_REDIRECTS:
                    raise ValueError(f"Dataset download exceeded maximum of {_MAX_REDIRECTS} redirects.")
                location = resp.headers.get("location")
                if not location:
                    raise ValueError(f"Redirect response from {safe_url} omitted Location header.")
                current_url = urljoin(safe_url, location)
                continue

            resp.raise_for_status()
            declared_length = resp.headers.get("content-length")
            if declared_length is not None:
                try:
                    declared_int = int(declared_length)
                except ValueError:
                    declared_int = -1
                if declared_int > max_download_bytes:
                    raise ValueError(
                        f"Dataset payload size ({declared_int} bytes) exceeds limit ({max_download_bytes} bytes)."
                    )

            tmp = target.with_suffix(target.suffix + ".part")
            bytes_written = 0
            try:
                with tmp.open("wb") as handle:
                    for chunk in resp.iter_bytes(chunk_size=65_536):
                        bytes_written += len(chunk)
                        if bytes_written > max_download_bytes:
                            raise ValueError(
                                f"Dataset download exceeded maximum allowed size ({max_download_bytes} bytes)."
                            )
                        handle.write(chunk)
                tmp.replace(target)
            except BaseException:
                tmp.unlink(missing_ok=True)
                raise
            return safe_url

    raise ValueError(f"Dataset download failed redirect validation for {start_url}.")


def _download_file(
    primary_url: str,
    fallback_url: str | None,
    dest_path: Path,
    force_refresh: bool = False,
    max_download_bytes: int = DEFAULT_MAX_DOWNLOAD_BYTES,
) -> tuple[Path, str]:
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    if dest_path.exists() and dest_path.stat().st_size > 0 and not force_refresh:
        return dest_path, primary_url

    safe_primary = validate_dataset_url(primary_url)
    urls_to_try: list[tuple[str, Path]] = [(safe_primary, dest_path)]
    if fallback_url:
        safe_fallback = validate_dataset_url(fallback_url)
        fallback_suffix = ".csv" if safe_fallback.endswith(".csv") else dest_path.suffix
        urls_to_try.append((safe_fallback, dest_path.with_suffix(fallback_suffix)))

    last_error: Exception | None = None
    with httpx.Client(timeout=45.0, follow_redirects=False, headers={"User-Agent": "cityops-mcp/0.1"}) as client:
        for url, target in urls_to_try:
            for attempt in range(3):
                try:
                    final_url = _stream_verified_download(
                        client=client,
                        start_url=url,
                        target=target,
                        max_download_bytes=max_download_bytes,
                    )
                    return target, final_url
                except (httpx.HTTPError, OSError) as exc:
                    last_error = exc
                    logger.warning("Download attempt %d failed for %s: %s", attempt + 1, url, exc)
    raise RuntimeError(f"Unable to download dataset from {primary_url}") from last_error


def init_analytics_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        PRAGMA journal_mode = DELETE;
        PRAGMA synchronous = NORMAL;
        PRAGMA busy_timeout = 15000;

        CREATE TABLE IF NOT EXISTS transit_lines (
            line_code TEXT PRIMARY KEY,
            line_name TEXT NOT NULL,
            operator TEXT NOT NULL,
            mode TEXT NOT NULL,
            corridor TEXT NOT NULL,
            commissioned_date TEXT
        );

        CREATE TABLE IF NOT EXISTS headline_ridership (
            date TEXT NOT NULL,
            weekday INTEGER NOT NULL,
            line_code TEXT NOT NULL,
            ridership_raw INTEGER,
            ridership_clean INTEGER,
            is_pre_launch INTEGER NOT NULL DEFAULT 0,
            quality_flag TEXT NOT NULL,
            PRIMARY KEY (date, line_code)
        );
        CREATE INDEX IF NOT EXISTS idx_headline_line_date
            ON headline_ridership (line_code, date);
        CREATE INDEX IF NOT EXISTS idx_headline_date
            ON headline_ridership (date);

        CREATE TABLE IF NOT EXISTS komuter_od_hourly (
            date TEXT NOT NULL,
            weekday INTEGER NOT NULL,
            hour INTEGER NOT NULL,
            origin TEXT NOT NULL,
            destination TEXT NOT NULL,
            ridership INTEGER NOT NULL,
            PRIMARY KEY (date, hour, origin, destination)
        );
        CREATE INDEX IF NOT EXISTS idx_komuter_date_hour
            ON komuter_od_hourly (date, hour);
        CREATE INDEX IF NOT EXISTS idx_komuter_origin_date
            ON komuter_od_hourly (origin, date);
        CREATE INDEX IF NOT EXISTS idx_komuter_dest_date
            ON komuter_od_hourly (destination, date);

        CREATE TABLE IF NOT EXISTS etl_audit_runs (
            run_id INTEGER PRIMARY KEY AUTOINCREMENT,
            dataset_name TEXT NOT NULL,
            source_url TEXT NOT NULL,
            cutoff_date TEXT,
            rows_raw INTEGER NOT NULL,
            rows_loaded INTEGER NOT NULL,
            duplicates_removed INTEGER NOT NULL,
            pre_launch_nulls_preserved INTEGER NOT NULL,
            in_service_missing_imputed INTEGER NOT NULL,
            zero_dropouts_flagged INTEGER NOT NULL,
            rows_quarantined INTEGER NOT NULL,
            injection_payloads_sanitized INTEGER NOT NULL,
            min_date TEXT,
            max_date TEXT,
            ingested_at TEXT NOT NULL
        );
        """
    )


def _iter_tabular_rows(file_path: Path) -> tuple[list[str], list[dict[str, object]]]:
    if file_path.suffix.lower() == ".parquet":
        schema = pq.read_schema(file_path)
        columns = list(schema.names)
        rows: list[dict[str, object]] = []
        pf = pq.ParquetFile(file_path)
        for batch in pf.iter_batches(batch_size=50_000):
            rows.extend(batch.to_pylist())
        return columns, rows

    with file_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        columns = list(reader.fieldnames or [])
        return columns, [dict(row) for row in reader]


def clean_and_load_headline(
    conn: sqlite3.Connection,
    file_path: Path,
    source_url: str,
    cutoff_date: str | None = None,
) -> CleaningAuditReport:
    columns, raw_rows = _iter_tabular_rows(file_path)
    if "date" not in columns:
        raise ValueError(f"Headline dataset {file_path.name} missing required 'date' column.")

    known_lines = [col for col in columns if col in TRANSIT_LINE_CATALOG]
    if not known_lines:
        raise ValueError(f"Headline dataset {file_path.name} contains no recognized transit line columns.")

    rows_raw = len(raw_rows)
    duplicates_removed = 0
    rows_quarantined = 0

    # Keyed by (date, line_code) -> latest valid reading (int | None).
    deduped: dict[tuple[str, str], int | None] = {}
    seen_dates: set[str] = set()

    for raw in raw_rows:
        parsed_date = _parse_date_value(raw.get("date"))
        if parsed_date is None:
            rows_quarantined += 1
            continue
        if cutoff_date is not None and parsed_date > cutoff_date:
            continue

        is_duplicate_date = parsed_date in seen_dates
        if is_duplicate_date:
            duplicates_removed += 1
        seen_dates.add(parsed_date)

        for line_code in known_lines:
            val, invalid = _parse_non_negative_int(raw.get(line_code))
            if invalid:
                rows_quarantined += 1
                continue
            key = (parsed_date, line_code)
            if key not in deduped or val is not None:
                deduped[key] = val

    sorted_dates = sorted(seen_dates)
    commissioned_dates: dict[str, str | None] = {}
    for line_code in known_lines:
        first_positive = next(
            (d for d in sorted_dates if (deduped.get((d, line_code)) or 0) > 0),
            None,
        )
        commissioned_dates[line_code] = first_positive

    pre_launch_nulls_preserved = 0
    in_service_missing_imputed = 0
    zero_dropouts_flagged = 0
    cleaned_records: list[tuple[str, int, str, int | None, int | None, int, str]] = []

    for line_code in known_lines:
        commissioned = commissioned_dates[line_code]
        history_by_weekday: dict[int, list[int]] = defaultdict(list)
        recent_positives: list[int] = []

        for d_str in sorted_dates:
            d_obj = dt.date.fromisoformat(d_str)
            weekday = d_obj.weekday()
            raw_val = deduped.get((d_str, line_code))

            if raw_val is None:
                if commissioned is None or d_str < commissioned:
                    pre_launch_nulls_preserved += 1
                    cleaned_records.append((d_str, weekday, line_code, None, None, 1, "pre_launch_null"))
                else:
                    weekday_window = history_by_weekday[weekday][-4:]
                    fallback_window = recent_positives[-14:]
                    sample = weekday_window if len(weekday_window) >= 2 else fallback_window
                    imputed = int(round(statistics.median(sample))) if sample else None
                    in_service_missing_imputed += 1
                    cleaned_records.append((d_str, weekday, line_code, None, imputed, 0, "missing_imputed"))
                continue

            if raw_val == 0:
                trailing_positive_median = (
                    statistics.median(recent_positives[-28:]) if len(recent_positives) >= 7 else 0.0
                )
                if commissioned is not None and d_str >= commissioned and trailing_positive_median >= 500:
                    zero_dropouts_flagged += 1
                    cleaned_records.append((d_str, weekday, line_code, 0, 0, 0, "zero_dropout_suspect"))
                else:
                    cleaned_records.append((d_str, weekday, line_code, 0, 0, 0, "ok"))
                continue

            history_by_weekday[weekday].append(raw_val)
            recent_positives.append(raw_val)
            cleaned_records.append((d_str, weekday, line_code, raw_val, raw_val, 0, "ok"))

    with conn:
        conn.execute("DELETE FROM headline_ridership")
        conn.executemany(
            """
            INSERT INTO headline_ridership
                (date, weekday, line_code, ridership_raw, ridership_clean, is_pre_launch, quality_flag)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            cleaned_records,
        )
        for line_code, meta in TRANSIT_LINE_CATALOG.items():
            conn.execute(
                """
                INSERT INTO transit_lines (line_code, line_name, operator, mode, corridor, commissioned_date)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(line_code) DO UPDATE SET
                    commissioned_date = excluded.commissioned_date
                """,
                (
                    meta.code,
                    meta.name,
                    meta.operator,
                    meta.mode,
                    meta.corridor,
                    commissioned_dates.get(line_code),
                ),
            )

    report = CleaningAuditReport(
        dataset_name="ridership_headline",
        source_url=source_url,
        cutoff_date=cutoff_date,
        rows_raw=rows_raw,
        rows_loaded=len(cleaned_records),
        duplicates_removed=duplicates_removed,
        pre_launch_nulls_preserved=pre_launch_nulls_preserved,
        in_service_missing_imputed=in_service_missing_imputed,
        zero_dropouts_flagged=zero_dropouts_flagged,
        rows_quarantined=rows_quarantined,
        injection_payloads_sanitized=0,
        min_date=sorted_dates[0] if sorted_dates else None,
        max_date=sorted_dates[-1] if sorted_dates else None,
        ingested_at=_utc_now_iso(),
    )
    _save_audit_report(conn, report)
    return report


def clean_and_load_komuter_od(
    conn: sqlite3.Connection,
    file_path: Path,
    source_url: str,
    cutoff_date: str | None = None,
) -> CleaningAuditReport:
    batches: Iterator[list[dict[str, object]]]
    if file_path.suffix.lower() == ".parquet":
        _validate_od_arrow_schema(file_path)
        batches = (batch.to_pylist() for batch in pq.ParquetFile(file_path).iter_batches(batch_size=50_000))
    else:
        with file_path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            missing_cols = _REQUIRED_OD_COLUMNS - set(reader.fieldnames or [])
            if missing_cols:
                raise ValueError(f"Komuter OD CSV missing required columns: {sorted(missing_cols)}")
            batches = iter([[dict(row) for row in reader]])

    rows_raw = 0
    rows_quarantined = 0
    duplicates_removed = 0
    injection_payloads_sanitized = 0
    min_date: str | None = None
    max_date: str | None = None

    # Deduplicate by composite key (date, hour, origin, destination); keep max reading on conflict.
    deduped: dict[tuple[str, int, str, str], int] = {}
    weekday_cache: dict[str, int] = {}
    # Memoize station normalization (~60 unique KTMB stations across 1.5M+ hourly rows).
    station_cache: dict[str, tuple[str, bool]] = {}
    date_cache: dict[object, str | None] = {}
    hour_cache: dict[object, int | None] = {}

    for batch in batches:
        for raw in batch:
            rows_raw += 1
            raw_date = raw.get("date")
            if raw_date in date_cache:
                parsed_date = date_cache[raw_date]
            else:
                parsed_date = _parse_date_value(raw_date)
                date_cache[raw_date] = parsed_date

            raw_time = raw.get("time")
            if raw_time in hour_cache:
                hour = hour_cache[raw_time]
            else:
                hour = _parse_hour(raw_time)
                hour_cache[raw_time] = hour

            ridership, invalid_num = _parse_non_negative_int(raw.get("ridership"))

            if parsed_date is None or hour is None or invalid_num or ridership is None:
                rows_quarantined += 1
                continue
            if cutoff_date is not None and parsed_date > cutoff_date:
                continue

            origin_raw = raw.get("origin")
            dest_raw = raw.get("destination")
            if origin_raw is None or dest_raw is None:
                rows_quarantined += 1
                continue

            origin_key = str(origin_raw)
            if origin_key in station_cache:
                origin, origin_flagged = station_cache[origin_key]
            else:
                origin, origin_flagged = normalize_station_name(origin_key)
                station_cache[origin_key] = (origin, origin_flagged)

            dest_key = str(dest_raw)
            if dest_key in station_cache:
                destination, dest_flagged = station_cache[dest_key]
            else:
                destination, dest_flagged = normalize_station_name(dest_key)
                station_cache[dest_key] = (destination, dest_flagged)
            if origin_flagged:
                injection_payloads_sanitized += 1
            if dest_flagged:
                injection_payloads_sanitized += 1
            if not origin or not destination:
                rows_quarantined += 1
                continue

            key = (parsed_date, hour, origin, destination)
            if key in deduped:
                duplicates_removed += 1
                if ridership > deduped[key]:
                    deduped[key] = ridership
            else:
                deduped[key] = ridership

            if min_date is None or parsed_date < min_date:
                min_date = parsed_date
            if max_date is None or parsed_date > max_date:
                max_date = parsed_date

    records: list[tuple[str, int, int, str, str, int]] = []
    for (d_str, hour, origin, destination), ridership in deduped.items():
        weekday = weekday_cache.get(d_str)
        if weekday is None:
            weekday = dt.date.fromisoformat(d_str).weekday()
            weekday_cache[d_str] = weekday
        records.append((d_str, weekday, hour, origin, destination, ridership))

    with conn:
        conn.execute("DROP INDEX IF EXISTS idx_komuter_date_hour")
        conn.execute("DROP INDEX IF EXISTS idx_komuter_origin_date")
        conn.execute("DROP INDEX IF EXISTS idx_komuter_dest_date")
        conn.execute("DELETE FROM komuter_od_hourly")
        conn.executemany(
            """
            INSERT INTO komuter_od_hourly (date, weekday, hour, origin, destination, ridership)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            records,
        )
        conn.execute("CREATE INDEX idx_komuter_date_hour ON komuter_od_hourly (date, hour)")
        conn.execute("CREATE INDEX idx_komuter_origin_date ON komuter_od_hourly (origin, date)")
        conn.execute("CREATE INDEX idx_komuter_dest_date ON komuter_od_hourly (destination, date)")

    report = CleaningAuditReport(
        dataset_name="ridership_od_komuter",
        source_url=source_url,
        cutoff_date=cutoff_date,
        rows_raw=rows_raw,
        rows_loaded=len(records),
        duplicates_removed=duplicates_removed,
        pre_launch_nulls_preserved=0,
        in_service_missing_imputed=0,
        zero_dropouts_flagged=0,
        rows_quarantined=rows_quarantined,
        injection_payloads_sanitized=injection_payloads_sanitized,
        min_date=min_date,
        max_date=max_date,
        ingested_at=_utc_now_iso(),
    )
    _save_audit_report(conn, report)
    return report


def _save_audit_report(conn: sqlite3.Connection, report: CleaningAuditReport) -> None:
    with conn:
        conn.execute(
            """
            INSERT INTO etl_audit_runs (
                dataset_name, source_url, cutoff_date, rows_raw, rows_loaded,
                duplicates_removed, pre_launch_nulls_preserved, in_service_missing_imputed,
                zero_dropouts_flagged, rows_quarantined, injection_payloads_sanitized,
                min_date, max_date, ingested_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                report.dataset_name,
                report.source_url,
                report.cutoff_date,
                report.rows_raw,
                report.rows_loaded,
                report.duplicates_removed,
                report.pre_launch_nulls_preserved,
                report.in_service_missing_imputed,
                report.zero_dropouts_flagged,
                report.rows_quarantined,
                report.injection_payloads_sanitized,
                report.min_date,
                report.max_date,
                report.ingested_at,
            ),
        )


def run_etl(
    settings: Settings,
    cutoff_date: str | None = None,
    force_refresh: bool = False,
    headline_local_path: Path | None = None,
    komuter_local_path: Path | None = None,
) -> list[CleaningAuditReport]:
    if cutoff_date is not None:
        dt.date.fromisoformat(cutoff_date)

    settings.data_dir.mkdir(parents=True, exist_ok=True)
    settings.raw_dir.mkdir(parents=True, exist_ok=True)

    if headline_local_path is not None:
        headline_path, headline_url = headline_local_path, f"file://{headline_local_path}"
    else:
        headline_path, headline_url = _download_file(
            settings.headline_parquet_url,
            settings.headline_csv_url,
            settings.raw_dir / "ridership_headline.parquet",
            force_refresh=force_refresh,
            max_download_bytes=settings.max_download_bytes,
        )

    if komuter_local_path is not None:
        komuter_path, komuter_url = komuter_local_path, f"file://{komuter_local_path}"
    else:
        komuter_path, komuter_url = _download_file(
            settings.komuter_od_parquet_url,
            settings.komuter_od_csv_url,
            settings.raw_dir / "komuter_2026.parquet",
            force_refresh=force_refresh,
            max_download_bytes=settings.max_download_bytes,
        )

    conn = sqlite3.connect(settings.analytics_db_path, timeout=15.0)
    try:
        init_analytics_schema(conn)
        headline_report = clean_and_load_headline(conn, headline_path, headline_url, cutoff_date=cutoff_date)
        komuter_report = clean_and_load_komuter_od(conn, komuter_path, komuter_url, cutoff_date=cutoff_date)
        return [headline_report, komuter_report]
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Download and clean data.gov.my Klang Valley transit datasets.")
    parser.add_argument(
        "--cutoff-date", type=str, default=None, help="Optional inclusive ISO date ceiling (YYYY-MM-DD)."
    )
    parser.add_argument("--refresh", action="store_true", help="Force re-download of raw Parquet files.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Override CITYOPS_DATA_DIR.")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings.from_env(data_dir_override=args.data_dir)
    reports = run_etl(settings=settings, cutoff_date=args.cutoff_date, force_refresh=args.refresh)
    for rep in reports:
        print(rep.model_dump_json(indent=2))


if __name__ == "__main__":
    main()
