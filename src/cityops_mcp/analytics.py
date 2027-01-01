"""City mobility analytics queries over cleaned Klang Valley transit datasets."""

from __future__ import annotations

import datetime as dt
import json
import math
import sqlite3
import statistics
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from cityops_mcp.catalog import connect_analytics
from cityops_mcp.config import (
    DATA_GOV_MY_ATTRIBUTION,
    KLANG_VALLEY_CORE_LINES,
    TRANSIT_LINE_CATALOG,
)
from cityops_mcp.models import (
    AnalyzeStationOdInput,
    AnalyzeStationOdResponse,
    AnomalyType,
    CorrelateModalShiftInput,
    CorrelateModalShiftResponse,
    CorridorAnomaly,
    DetectAnomaliesInput,
    DetectAnomaliesResponse,
    HourlyLoadBucket,
    LineCoMovement,
    SeverityLevel,
    StationOdPair,
)
from cityops_mcp.security import UNTRUSTED_DATA_NOTICE

_WEEKDAY_NAMES: Final[tuple[str, ...]] = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
_SEVERITY_RANK: Final[dict[SeverityLevel, int]] = {
    SeverityLevel.CRITICAL: 4,
    SeverityLevel.HIGH: 3,
    SeverityLevel.MEDIUM: 2,
    SeverityLevel.LOW: 1,
}

_SQL_HEADLINE_HISTORY: Final[str] = """
SELECT date, weekday, line_code, ridership_raw, ridership_clean,
       is_pre_launch, quality_flag
FROM headline_ridership
WHERE line_code IN (SELECT value FROM json_each(?))
  AND date >= ?
  AND date <= ?
ORDER BY line_code, date
"""

_SQL_MODAL_SERIES: Final[str] = """
SELECT date, weekday, line_code, ridership_raw, ridership_clean, quality_flag
FROM headline_ridership
WHERE line_code IN (SELECT value FROM json_each(?))
  AND date >= ?
  AND date <= ?
ORDER BY date ASC
"""

_OD_WHERE_PREDICATE: Final[str] = """
WHERE date >= :start_date
  AND date <= :end_date
  AND hour >= :start_hour
  AND hour <= :end_hour
  AND (
      :station_pat = ''
      OR (:direction = 'outbound' AND origin LIKE :station_pat ESCAPE '\\' COLLATE NOCASE)
      OR (:direction = 'inbound' AND destination LIKE :station_pat ESCAPE '\\' COLLATE NOCASE)
      OR (:direction = 'both' AND (
          origin LIKE :station_pat ESCAPE '\\' COLLATE NOCASE
          OR destination LIKE :station_pat ESCAPE '\\' COLLATE NOCASE
      ))
  )
"""

_SQL_OD_TOTAL: Final[str] = "SELECT COALESCE(SUM(ridership), 0) AS total FROM komuter_od_hourly " + _OD_WHERE_PREDICATE
_SQL_OD_TOP_PAIRS: Final[str] = (
    "SELECT origin, destination, SUM(ridership) AS total_ridership FROM komuter_od_hourly "
    + _OD_WHERE_PREDICATE
    + " GROUP BY origin, destination ORDER BY total_ridership DESC LIMIT :top_k"
)
_SQL_OD_PAIR_PEAKS: Final[str] = (
    "SELECT origin, destination, hour, SUM(ridership) AS hr_total FROM komuter_od_hourly "
    + _OD_WHERE_PREDICATE
    + " GROUP BY origin, destination, hour"
)
_SQL_OD_DISTINCT_DAYS: Final[str] = (
    "SELECT COUNT(DISTINCT date) AS n_days FROM komuter_od_hourly " + _OD_WHERE_PREDICATE
)
_SQL_OD_BASE_PAIRS: Final[str] = (
    "SELECT origin, destination, SUM(ridership) AS total_ridership FROM komuter_od_hourly "
    + _OD_WHERE_PREDICATE
    + " GROUP BY origin, destination"
)
_SQL_OD_HOURLY: Final[str] = (
    "SELECT hour, SUM(ridership) AS total_ridership FROM komuter_od_hourly "
    + _OD_WHERE_PREDICATE
    + " GROUP BY hour ORDER BY hour ASC"
)


@dataclass(frozen=True, slots=True)
class _DayEvaluationContext:
    date_str: str
    weekday: int
    line_code: str
    line_name: str
    operator: str
    quality_flag: str
    raw_val: int | None
    baseline_med: float
    scale: float


@dataclass(frozen=True, slots=True)
class _OdQuerySnapshot:
    total_ridership: int
    od_rows: list[sqlite3.Row]
    peak_rows: list[sqlite3.Row]
    hourly_rows: list[sqlite3.Row]
    base_days: int
    base_od_rows: list[sqlite3.Row]
    base_hr_rows: list[sqlite3.Row]


def _robust_scale(values: list[int], median_val: float) -> float:
    abs_devs = [abs(v - median_val) for v in values]
    mad = statistics.median(abs_devs) if abs_devs else 0.0
    mad_sigma = 1.4826 * mad
    std_sigma = statistics.pstdev(values) if len(values) >= 2 else 0.0
    floor_sigma = max(median_val * 0.05, 50.0)
    return max(mad_sigma, std_sigma * 0.75, floor_sigma)


def _calibrate_severity(pct_change: float, abs_z: float, anomaly_type: AnomalyType, baseline: float) -> SeverityLevel:
    if anomaly_type == AnomalyType.TELEMETRY_ZERO_DROPOUT:
        if baseline >= 25_000:
            return SeverityLevel.CRITICAL
        return SeverityLevel.HIGH if baseline >= 1_500 else SeverityLevel.MEDIUM
    if anomaly_type == AnomalyType.MISSING_GAP:
        return SeverityLevel.HIGH if baseline >= 50_000 else SeverityLevel.MEDIUM
    if abs(pct_change) >= 60.0 or abs_z >= 5.0:
        return SeverityLevel.CRITICAL
    if abs(pct_change) >= 35.0 or abs_z >= 3.5:
        return SeverityLevel.HIGH
    if abs(pct_change) >= 18.0 or abs_z >= 2.5:
        return SeverityLevel.MEDIUM
    return SeverityLevel.LOW


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) < 4 or len(xs) != len(ys):
        return None
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True))
    den_x = math.sqrt(sum((x - mx) ** 2 for x in xs))
    den_y = math.sqrt(sum((y - my) ** 2 for y in ys))
    if den_x == 0.0 or den_y == 0.0:
        return None
    return round(num / (den_x * den_y), 4)


def _escape_like(term: str) -> str:
    return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _select_baseline_samples(
    history: list[tuple[dt.date, int, int]],
    recent: list[tuple[dt.date, int, int]],
    weekday: int,
    quality_flag: str,
) -> list[int]:
    same_weekday = [hv for _, hw, hv in recent if hw == weekday]
    same_day_type = [hv for _, hw, hv in recent if (hw >= 5) == (weekday >= 5)]
    samples = same_weekday if len(same_weekday) >= 3 else (same_day_type or [hv for _, _, hv in recent])
    # Retain pre-outage readings when a line has suffered a multi-month dropout beyond baseline_window_days.
    if len(samples) < 3 and quality_flag in {"zero_dropout_suspect", "missing_imputed"}:
        return [hv for _, _, hv in history[-28:] if hv > 0]
    return samples


def _evaluate_day(ctx: _DayEvaluationContext, z_threshold: float) -> CorridorAnomaly | None:
    if ctx.quality_flag == "zero_dropout_suspect":
        a_type = AnomalyType.TELEMETRY_ZERO_DROPOUT
        z_val = round((0.0 - ctx.baseline_med) / ctx.scale, 2)
        pct = -100.0
        observed: int | None = 0
    elif ctx.quality_flag == "missing_imputed":
        a_type = AnomalyType.MISSING_GAP
        z_val = -4.0
        pct = -100.0
        observed = None
    elif ctx.raw_val is not None:
        z_val = round((ctx.raw_val - ctx.baseline_med) / ctx.scale, 2)
        if abs(z_val) < z_threshold:
            return None
        a_type = AnomalyType.DROP if z_val < 0 else AnomalyType.SURGE
        pct = round(((ctx.raw_val - ctx.baseline_med) / ctx.baseline_med) * 100.0, 2)
        observed = ctx.raw_val
    else:
        return None

    severity = _calibrate_severity(pct, abs(z_val), a_type, ctx.baseline_med)
    return CorridorAnomaly(
        anomaly_id=f"{ctx.line_code}:{ctx.date_str}:{a_type.value}",
        date=ctx.date_str,
        weekday=_WEEKDAY_NAMES[ctx.weekday],
        line_code=ctx.line_code,
        line_name=ctx.line_name,
        operator=ctx.operator,
        observed_ridership=observed,
        expected_baseline=round(ctx.baseline_med, 1),
        pct_change=pct,
        z_score=z_val,
        anomaly_type=a_type,
        severity=severity,
        suggested_incident_key=f"anomaly:{ctx.line_code}:{a_type.value}:{ctx.date_str[:7]}",
    )


def _scan_line_anomalies(
    line_code: str,
    line_rows: list[sqlite3.Row],
    params: DetectAnomaliesInput,
) -> list[CorridorAnomaly]:
    meta = TRANSIT_LINE_CATALOG[line_code]
    history: list[tuple[dt.date, int, int]] = []
    detected: list[CorridorAnomaly] = []

    for row in line_rows:
        date_str = str(row["date"])
        date_obj = dt.date.fromisoformat(date_str)
        weekday = int(row["weekday"])
        is_pre_launch = int(row["is_pre_launch"]) == 1
        quality_flag = str(row["quality_flag"])
        raw_val = int(row["ridership_raw"]) if row["ridership_raw"] is not None else None
        clean_val = int(row["ridership_clean"]) if row["ridership_clean"] is not None else None

        cutoff_lb = date_obj - dt.timedelta(days=params.baseline_window_days)
        recent = [(hd, hw, hv) for hd, hw, hv in history if hd >= cutoff_lb and hv > 0]

        if params.start_date <= date_str <= params.end_date and not is_pre_launch:
            samples = _select_baseline_samples(history, recent, weekday, quality_flag)
            if len(samples) >= 3:
                baseline_med = float(statistics.median(samples))
                day_ctx = _DayEvaluationContext(
                    date_str=date_str,
                    weekday=weekday,
                    line_code=line_code,
                    line_name=meta.name,
                    operator=meta.operator,
                    quality_flag=quality_flag,
                    raw_val=raw_val,
                    baseline_med=baseline_med,
                    scale=_robust_scale(samples, baseline_med),
                )
                anomaly = _evaluate_day(day_ctx, params.z_threshold)
                if anomaly is not None:
                    detected.append(anomaly)

        # Feed only healthy readings into trailing baseline so ongoing outages do not mask themselves.
        if quality_flag == "ok" and clean_val is not None and clean_val > 0:
            history.append((date_obj, weekday, clean_val))

    return detected


def _build_od_bind_params(
    start_date: str,
    end_date: str,
    params: AnalyzeStationOdInput,
) -> dict[str, object]:
    station_pat = f"%{_escape_like(params.station.strip())}%" if params.station else ""
    return {
        "start_date": start_date,
        "end_date": end_date,
        "start_hour": params.start_hour,
        "end_hour": params.end_hour,
        "station_pat": station_pat,
        "direction": params.direction.value,
    }


def _fetch_od_snapshot(
    conn: sqlite3.Connection,
    target_bind: dict[str, object],
    base_bind: dict[str, object],
    top_k: int,
) -> _OdQuerySnapshot:
    tot_row = conn.execute(_SQL_OD_TOTAL, target_bind).fetchone()
    total_ridership = int(tot_row["total"]) if tot_row else 0
    od_rows = conn.execute(_SQL_OD_TOP_PAIRS, {**target_bind, "top_k": top_k}).fetchall()
    peak_rows = conn.execute(_SQL_OD_PAIR_PEAKS, target_bind).fetchall()
    hourly_rows = conn.execute(_SQL_OD_HOURLY, target_bind).fetchall()

    base_days_row = conn.execute(_SQL_OD_DISTINCT_DAYS, base_bind).fetchone()
    base_days = int(base_days_row["n_days"]) if base_days_row else 0
    base_od_rows = conn.execute(_SQL_OD_BASE_PAIRS, base_bind).fetchall() if base_days > 0 else []
    base_hr_rows = conn.execute(_SQL_OD_HOURLY, base_bind).fetchall() if base_days > 0 else []

    return _OdQuerySnapshot(
        total_ridership=total_ridership,
        od_rows=od_rows,
        peak_rows=peak_rows,
        hourly_rows=hourly_rows,
        base_days=base_days,
        base_od_rows=base_od_rows,
        base_hr_rows=base_hr_rows,
    )


def _scale_baseline_maps(
    snapshot: _OdQuerySnapshot,
    window_days: int,
) -> tuple[dict[tuple[str, str], float], dict[int, float]]:
    if snapshot.base_days <= 0:
        return {}, {}
    factor = window_days / snapshot.base_days
    base_od = {
        (str(row["origin"]), str(row["destination"])): float(row["total_ridership"]) * factor
        for row in snapshot.base_od_rows
    }
    base_hr = {int(row["hour"]): float(row["total_ridership"]) * factor for row in snapshot.base_hr_rows}
    return base_od, base_hr


def _build_top_od_pairs(
    od_rows: list[sqlite3.Row],
    peak_rows: list[sqlite3.Row],
    base_od: dict[tuple[str, str], float],
) -> list[StationOdPair]:
    peaks: dict[tuple[str, str], tuple[int, int]] = {}
    for row in peak_rows:
        pair = (str(row["origin"]), str(row["destination"]))
        hr, vol = int(row["hour"]), int(row["hr_total"])
        if pair not in peaks or vol > peaks[pair][1]:
            peaks[pair] = (hr, vol)

    pairs: list[StationOdPair] = []
    for row in od_rows:
        orig, dest, vol = str(row["origin"]), str(row["destination"]), int(row["total_ridership"])
        pk_hr, pk_vol = peaks.get((orig, dest), (0, 0))
        base_val = base_od.get((orig, dest))
        pct = round(((vol - base_val) / base_val) * 100.0, 2) if base_val and base_val > 0 else None
        pairs.append(
            StationOdPair(
                origin=orig,
                destination=dest,
                total_ridership=vol,
                peak_hour=f"{pk_hr:02d}:00",
                peak_hour_ridership=pk_vol,
                baseline_avg_ridership=round(base_val, 1) if base_val is not None else None,
                pct_change_vs_baseline=pct,
            )
        )
    return pairs


def _build_hourly_profile(
    hourly_rows: list[sqlite3.Row],
    base_hr: dict[int, float],
) -> list[HourlyLoadBucket]:
    profile: list[HourlyLoadBucket] = []
    for row in hourly_rows:
        hr, vol = int(row["hour"]), int(row["total_ridership"])
        base_val = base_hr.get(hr)
        pct = round(((vol - base_val) / base_val) * 100.0, 2) if base_val and base_val > 0 else None
        profile.append(
            HourlyLoadBucket(
                hour=f"{hr:02d}:00",
                total_ridership=vol,
                baseline_avg_ridership=round(base_val, 1) if base_val is not None else None,
                pct_change_vs_baseline=pct,
            )
        )
    return profile


def _collect_healthy_prior_readings(
    line_series: dict[str, tuple[int, int | None, int | None, str]],
    target_date: str,
    target_weekday: int,
) -> list[int]:
    same_weekday: list[int] = []
    all_prior: list[int] = []
    for date_str, (wd, _, clean_val, qf) in line_series.items():
        if date_str >= target_date or qf != "ok" or not clean_val or clean_val <= 0:
            continue
        all_prior.append(clean_val)
        if wd == target_weekday:
            same_weekday.append(clean_val)
    return same_weekday if len(same_weekday) >= 2 else all_prior


def _compute_line_delta(
    line_series: dict[str, tuple[int, int | None, int | None, str]],
    target_date: str,
    target_weekday: int,
) -> tuple[int | None, float, float]:
    entry = line_series.get(target_date)
    target_val = entry[1] if entry else None
    base_vals = _collect_healthy_prior_readings(line_series, target_date, target_weekday)
    baseline = float(statistics.median(base_vals)) if base_vals else 0.0
    if target_val is None or baseline <= 0.0:
        return target_val, round(baseline, 1), 0.0
    pct_change = round(((target_val - baseline) / baseline) * 100.0, 2)
    return target_val, round(baseline, 1), pct_change


def _paired_clean_values(
    primary_map: dict[str, tuple[int, int | None, int | None, str]],
    comp_map: dict[str, tuple[int, int | None, int | None, str]],
    corr_start: str,
) -> tuple[list[float], list[float]]:
    xs: list[float] = []
    ys: list[float] = []
    for date_str, (_, _, primary_clean, _) in primary_map.items():
        if date_str < corr_start or primary_clean is None:
            continue
        comp_entry = comp_map.get(date_str)
        if comp_entry is not None and comp_entry[2] is not None:
            xs.append(float(primary_clean))
            ys.append(float(comp_entry[2]))
    return xs, ys


def _classify_co_movement(primary_pct: float, comp_pct: float) -> str:
    if primary_pct <= -15.0 and comp_pct >= 5.0:
        return "potential_modal_spillover_increase"
    if primary_pct <= -15.0 and comp_pct <= -15.0:
        return "concurrent_network_drop"
    if primary_pct >= 15.0 and comp_pct >= 15.0:
        return "concurrent_network_surge"
    return "normal_variance"


def _classify_network_pattern(
    primary_pct: float,
    concurrent_drops: int,
    opposite_moves: int,
    comparison_count: int,
) -> str:
    if primary_pct <= -20.0 and concurrent_drops >= max(2, comparison_count // 2):
        return "citywide_demand_suppression"
    if primary_pct <= -20.0 and opposite_moves >= 1:
        return "localized_disruption_with_modal_spillover"
    if primary_pct <= -20.0:
        return "isolated_line_drop_or_telemetry_outage"
    if primary_pct >= 20.0:
        return "demand_surge_event"
    return "baseline_within_normal_band"


class CityOpsAnalytics:
    def __init__(self, analytics_db_path: Path) -> None:
        self._db_path = analytics_db_path

    def detect_corridor_anomalies(self, params: DetectAnomaliesInput) -> DetectAnomaliesResponse:
        start_dt = dt.date.fromisoformat(params.start_date)
        # Load up to 400 days of prior history so prolonged multi-month zero-dropouts retain a pre-outage baseline.
        extended_days = max(params.baseline_window_days, 400)
        lookback_start = (start_dt - dt.timedelta(days=extended_days)).isoformat()
        target_lines = params.lines if params.lines is not None else sorted(TRANSIT_LINE_CATALOG)

        conn = connect_analytics(self._db_path)
        try:
            rows = conn.execute(
                _SQL_HEADLINE_HISTORY,
                (json.dumps(target_lines), lookback_start, params.end_date),
            ).fetchall()
        finally:
            conn.close()

        by_line: dict[str, list[sqlite3.Row]] = defaultdict(list)
        for row in rows:
            by_line[str(row["line_code"])].append(row)

        anomalies: list[CorridorAnomaly] = []
        for line_code in target_lines:
            line_rows = by_line.get(line_code)
            if line_rows:
                anomalies.extend(_scan_line_anomalies(line_code, line_rows, params))

        anomalies.sort(key=lambda a: (_SEVERITY_RANK[a.severity], abs(a.z_score)), reverse=True)
        paged = anomalies[params.offset : params.offset + params.max_results]
        next_off = params.offset + len(paged)
        has_more = next_off < len(anomalies)
        return DetectAnomaliesResponse(
            start_date=params.start_date,
            end_date=params.end_date,
            lines_evaluated=len(target_lines),
            anomalies_found=len(anomalies),
            offset=params.offset,
            has_more=has_more,
            next_offset=next_off if has_more else None,
            anomalies=paged,
            data_provenance=DATA_GOV_MY_ATTRIBUTION,
        )

    def analyze_station_od_flows(self, params: AnalyzeStationOdInput) -> AnalyzeStationOdResponse:
        start_dt = dt.date.fromisoformat(params.start_date)
        end_dt = dt.date.fromisoformat(params.end_date)
        window_days = (end_dt - start_dt).days + 1
        base_end = (start_dt - dt.timedelta(days=1)).isoformat()
        base_start = (start_dt - dt.timedelta(days=14)).isoformat()

        target_bind = _build_od_bind_params(params.start_date, params.end_date, params)
        base_bind = _build_od_bind_params(base_start, base_end, params)

        conn = connect_analytics(self._db_path)
        try:
            snapshot = _fetch_od_snapshot(conn, target_bind, base_bind, params.top_k)
        finally:
            conn.close()

        base_od, base_hr = _scale_baseline_maps(snapshot, window_days)
        return AnalyzeStationOdResponse(
            start_date=params.start_date,
            end_date=params.end_date,
            station_filter=params.station,
            direction=params.direction,
            total_window_ridership=snapshot.total_ridership,
            top_od_pairs=_build_top_od_pairs(snapshot.od_rows, snapshot.peak_rows, base_od),
            hourly_profile=_build_hourly_profile(snapshot.hourly_rows, base_hr),
            untrusted_data_notice=UNTRUSTED_DATA_NOTICE,
        )

    def correlate_modal_shift(self, params: CorrelateModalShiftInput) -> CorrelateModalShiftResponse:
        target_dt = dt.date.fromisoformat(params.target_date)
        baseline_start = (target_dt - dt.timedelta(days=28)).isoformat()
        corr_start = (target_dt - dt.timedelta(days=params.window_days)).isoformat()
        target_wd = target_dt.weekday()

        comp_lines = (
            [c for c in params.comparison_lines if c != params.primary_line]
            if params.comparison_lines is not None
            else [c for c in KLANG_VALLEY_CORE_LINES if c != params.primary_line]
        )
        all_lines = [params.primary_line, *comp_lines]

        conn = connect_analytics(self._db_path)
        try:
            rows = conn.execute(
                _SQL_MODAL_SERIES,
                (json.dumps(all_lines), baseline_start, params.target_date),
            ).fetchall()
        finally:
            conn.close()

        series: dict[str, dict[str, tuple[int, int | None, int | None, str]]] = defaultdict(dict)
        for row in rows:
            series[str(row["line_code"])][str(row["date"])] = (
                int(row["weekday"]),
                int(row["ridership_raw"]) if row["ridership_raw"] is not None else None,
                int(row["ridership_clean"]) if row["ridership_clean"] is not None else None,
                str(row["quality_flag"]),
            )

        _, _, primary_pct = _compute_line_delta(series.get(params.primary_line, {}), params.target_date, target_wd)
        primary_map = series.get(params.primary_line, {})
        comparisons: list[LineCoMovement] = []
        concurrent_drops = 0
        opposite_moves = 0

        for code in comp_lines:
            comp_map = series.get(code, {})
            target_val, baseline, comp_pct = _compute_line_delta(comp_map, params.target_date, target_wd)
            if baseline <= 0.0:
                continue
            xs, ys = _paired_clean_values(primary_map, comp_map, corr_start)
            interpretation = _classify_co_movement(primary_pct, comp_pct)
            if interpretation == "potential_modal_spillover_increase":
                opposite_moves += 1
            elif interpretation == "concurrent_network_drop":
                concurrent_drops += 1
            comparisons.append(
                LineCoMovement(
                    line_code=code,
                    line_name=TRANSIT_LINE_CATALOG[code].name,
                    target_ridership=target_val,
                    baseline_ridership=baseline,
                    pct_change=comp_pct,
                    pearson_correlation=_pearson(xs, ys),
                    interpretation=interpretation,
                )
            )

        pattern = _classify_network_pattern(primary_pct, concurrent_drops, opposite_moves, len(comparisons))
        return CorrelateModalShiftResponse(
            target_date=params.target_date,
            primary_line=params.primary_line,
            primary_pct_change=primary_pct,
            network_pattern=pattern,
            comparisons=comparisons,
        )
