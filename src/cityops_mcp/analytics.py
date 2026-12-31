"""City mobility analytics queries over cleaned Klang Valley transit datasets."""

from __future__ import annotations

import datetime as dt
import math
import sqlite3
import statistics
from collections import defaultdict
from pathlib import Path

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
    FlowDirection,
    HourlyLoadBucket,
    LineCoMovement,
    SeverityLevel,
    StationOdPair,
)
from cityops_mcp.security import UNTRUSTED_DATA_NOTICE

_WEEKDAY_NAMES = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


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
            placeholders = ",".join("?" for _ in target_lines)
            rows = conn.execute(
                f"""
                SELECT date, weekday, line_code, ridership_raw, ridership_clean,
                       is_pre_launch, quality_flag
                FROM headline_ridership
                WHERE line_code IN ({placeholders})
                  AND date >= ?
                  AND date <= ?
                ORDER BY line_code, date
                """,
                [*target_lines, lookback_start, params.end_date],
            ).fetchall()
        finally:
            conn.close()

        by_line: dict[str, list[sqlite3.Row]] = defaultdict(list)
        for row in rows:
            by_line[str(row["line_code"])].append(row)

        anomalies: list[CorridorAnomaly] = []

        for line_code in target_lines:
            line_rows = by_line.get(line_code, [])
            if not line_rows:
                continue
            meta = TRANSIT_LINE_CATALOG[line_code]
            history: list[tuple[dt.date, int, int]] = []

            for row in line_rows:
                d_str = str(row["date"])
                d_obj = dt.date.fromisoformat(d_str)
                weekday = int(row["weekday"])
                is_pre_launch = int(row["is_pre_launch"]) == 1
                quality_flag = str(row["quality_flag"])
                raw_val = int(row["ridership_raw"]) if row["ridership_raw"] is not None else None
                clean_val = int(row["ridership_clean"]) if row["ridership_clean"] is not None else None

                cutoff_lb = d_obj - dt.timedelta(days=params.baseline_window_days)
                recent = [(hd, hw, hv) for hd, hw, hv in history if hd >= cutoff_lb and hv > 0]

                if params.start_date <= d_str <= params.end_date and not is_pre_launch:
                    same_wd = [hv for _, hw, hv in recent if hw == weekday]
                    same_type = [hv for _, hw, hv in recent if (hw >= 5) == (weekday >= 5)]
                    samples = same_wd if len(same_wd) >= 3 else (same_type or [hv for _, _, hv in recent])
                    if len(samples) < 3 and quality_flag in {"zero_dropout_suspect", "missing_imputed"}:
                        samples = [hv for _, _, hv in history[-28:] if hv > 0]

                    if len(samples) >= 3:
                        baseline_med = float(statistics.median(samples))
                        scale = _robust_scale(samples, baseline_med)
                        anomaly = self._evaluate_day(
                            d_str=d_str,
                            weekday=weekday,
                            line_code=line_code,
                            line_name=meta.name,
                            operator=meta.operator,
                            quality_flag=quality_flag,
                            raw_val=raw_val,
                            baseline_med=baseline_med,
                            scale=scale,
                            z_threshold=params.z_threshold,
                        )
                        if anomaly is not None:
                            anomalies.append(anomaly)

                # Feed only healthy readings into trailing baseline so ongoing outages do not mask themselves.
                if quality_flag == "ok" and clean_val is not None and clean_val > 0:
                    history.append((d_obj, weekday, clean_val))

        rank = {
            SeverityLevel.CRITICAL: 4,
            SeverityLevel.HIGH: 3,
            SeverityLevel.MEDIUM: 2,
            SeverityLevel.LOW: 1,
        }
        anomalies.sort(key=lambda a: (rank[a.severity], abs(a.z_score)), reverse=True)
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

    @staticmethod
    def _evaluate_day(
        *,
        d_str: str,
        weekday: int,
        line_code: str,
        line_name: str,
        operator: str,
        quality_flag: str,
        raw_val: int | None,
        baseline_med: float,
        scale: float,
        z_threshold: float,
    ) -> CorridorAnomaly | None:
        if quality_flag == "zero_dropout_suspect":
            a_type = AnomalyType.TELEMETRY_ZERO_DROPOUT
            z_val = round((0.0 - baseline_med) / scale, 2)
            pct = -100.0
            observed: int | None = 0
        elif quality_flag == "missing_imputed":
            a_type = AnomalyType.MISSING_GAP
            z_val = -4.0
            pct = -100.0
            observed = None
        elif raw_val is not None:
            z_val = round((raw_val - baseline_med) / scale, 2)
            if abs(z_val) < z_threshold:
                return None
            a_type = AnomalyType.DROP if z_val < 0 else AnomalyType.SURGE
            pct = round(((raw_val - baseline_med) / baseline_med) * 100.0, 2)
            observed = raw_val
        else:
            return None

        sev = _calibrate_severity(pct, abs(z_val), a_type, baseline_med)
        return CorridorAnomaly(
            anomaly_id=f"{line_code}:{d_str}:{a_type.value}",
            date=d_str,
            weekday=_WEEKDAY_NAMES[weekday],
            line_code=line_code,
            line_name=line_name,
            operator=operator,
            observed_ridership=observed,
            expected_baseline=round(baseline_med, 1),
            pct_change=pct,
            z_score=z_val,
            anomaly_type=a_type,
            severity=sev,
            suggested_incident_key=f"anomaly:{line_code}:{a_type.value}:{d_str[:7]}",
        )

    def analyze_station_od_flows(self, params: AnalyzeStationOdInput) -> AnalyzeStationOdResponse:
        start_dt = dt.date.fromisoformat(params.start_date)
        end_dt = dt.date.fromisoformat(params.end_date)
        window_days = (end_dt - start_dt).days + 1
        base_end = (start_dt - dt.timedelta(days=1)).isoformat()
        base_start = (start_dt - dt.timedelta(days=14)).isoformat()

        clauses = ["date >= ?", "date <= ?", "hour >= ?", "hour <= ?"]
        filter_args: list[object] = []

        if params.station:
            like_pat = f"%{_escape_like(params.station.strip())}%"
            if params.direction == FlowDirection.OUTBOUND:
                clauses.append("origin LIKE ? ESCAPE '\\' COLLATE NOCASE")
                filter_args.append(like_pat)
            elif params.direction == FlowDirection.INBOUND:
                clauses.append("destination LIKE ? ESCAPE '\\' COLLATE NOCASE")
                filter_args.append(like_pat)
            else:
                clauses.append(
                    "(origin LIKE ? ESCAPE '\\' COLLATE NOCASE OR destination LIKE ? ESCAPE '\\' COLLATE NOCASE)"
                )
                filter_args.extend([like_pat, like_pat])

        where_sql = " AND ".join(clauses)
        target_args = [params.start_date, params.end_date, params.start_hour, params.end_hour, *filter_args]
        base_args = [base_start, base_end, params.start_hour, params.end_hour, *filter_args]

        conn = connect_analytics(self._db_path)
        try:
            tot_row = conn.execute(
                f"SELECT COALESCE(SUM(ridership), 0) AS total FROM komuter_od_hourly WHERE {where_sql}",
                target_args,
            ).fetchone()
            total_ridership = int(tot_row["total"]) if tot_row else 0

            od_rows = conn.execute(
                f"""
                SELECT origin, destination, SUM(ridership) AS total_ridership
                FROM komuter_od_hourly
                WHERE {where_sql}
                GROUP BY origin, destination
                ORDER BY total_ridership DESC
                LIMIT ?
                """,
                [*target_args, params.top_k],
            ).fetchall()

            peak_rows = conn.execute(
                f"""
                SELECT origin, destination, hour, SUM(ridership) AS hr_total
                FROM komuter_od_hourly
                WHERE {where_sql}
                GROUP BY origin, destination, hour
                """,
                target_args,
            ).fetchall()

            base_days_row = conn.execute(
                f"SELECT COUNT(DISTINCT date) AS n_days FROM komuter_od_hourly WHERE {where_sql}",
                base_args,
            ).fetchone()
            base_days = int(base_days_row["n_days"]) if base_days_row else 0

            base_od: dict[tuple[str, str], float] = {}
            base_hr: dict[int, float] = {}
            if base_days > 0:
                for row in conn.execute(
                    f"""
                    SELECT origin, destination, SUM(ridership) AS total_ridership
                    FROM komuter_od_hourly
                    WHERE {where_sql}
                    GROUP BY origin, destination
                    """,
                    base_args,
                ).fetchall():
                    base_od[(str(row["origin"]), str(row["destination"]))] = (
                        float(row["total_ridership"]) / base_days
                    ) * window_days
                for row in conn.execute(
                    f"""
                    SELECT hour, SUM(ridership) AS total_ridership
                    FROM komuter_od_hourly
                    WHERE {where_sql}
                    GROUP BY hour
                    """,
                    base_args,
                ).fetchall():
                    base_hr[int(row["hour"])] = (float(row["total_ridership"]) / base_days) * window_days

            hourly_rows = conn.execute(
                f"""
                SELECT hour, SUM(ridership) AS total_ridership
                FROM komuter_od_hourly
                WHERE {where_sql}
                GROUP BY hour
                ORDER BY hour ASC
                """,
                target_args,
            ).fetchall()
        finally:
            conn.close()

        peaks: dict[tuple[str, str], tuple[int, int]] = {}
        for row in peak_rows:
            pair = (str(row["origin"]), str(row["destination"]))
            hr, vol = int(row["hour"]), int(row["hr_total"])
            if pair not in peaks or vol > peaks[pair][1]:
                peaks[pair] = (hr, vol)

        top_pairs: list[StationOdPair] = []
        for row in od_rows:
            orig, dest, vol = str(row["origin"]), str(row["destination"]), int(row["total_ridership"])
            pk_hr, pk_vol = peaks.get((orig, dest), (0, 0))
            base_val = base_od.get((orig, dest))
            pct = round(((vol - base_val) / base_val) * 100.0, 2) if base_val and base_val > 0 else None
            top_pairs.append(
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

        hourly_profile: list[HourlyLoadBucket] = []
        for row in hourly_rows:
            hr, vol = int(row["hour"]), int(row["total_ridership"])
            base_val = base_hr.get(hr)
            pct = round(((vol - base_val) / base_val) * 100.0, 2) if base_val and base_val > 0 else None
            hourly_profile.append(
                HourlyLoadBucket(
                    hour=f"{hr:02d}:00",
                    total_ridership=vol,
                    baseline_avg_ridership=round(base_val, 1) if base_val is not None else None,
                    pct_change_vs_baseline=pct,
                )
            )

        return AnalyzeStationOdResponse(
            start_date=params.start_date,
            end_date=params.end_date,
            station_filter=params.station,
            direction=params.direction,
            total_window_ridership=total_ridership,
            top_od_pairs=top_pairs,
            hourly_profile=hourly_profile,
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
            placeholders = ",".join("?" for _ in all_lines)
            rows = conn.execute(
                f"""
                SELECT date, weekday, line_code, ridership_raw, ridership_clean, quality_flag
                FROM headline_ridership
                WHERE line_code IN ({placeholders})
                  AND date >= ?
                  AND date <= ?
                ORDER BY date ASC
                """,
                [*all_lines, baseline_start, params.target_date],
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

        def _delta(code: str) -> tuple[int | None, float, float]:
            lmap = series.get(code, {})
            entry = lmap.get(params.target_date)
            t_val = entry[1] if entry else None
            same_wd = [
                cv
                for d, (wd, _, cv, qf) in lmap.items()
                if d < params.target_date and wd == target_wd and qf == "ok" and cv and cv > 0
            ]
            fallback = [
                cv for d, (_, _, cv, qf) in lmap.items() if d < params.target_date and qf == "ok" and cv and cv > 0
            ]
            base_vals = same_wd if len(same_wd) >= 2 else fallback
            base = float(statistics.median(base_vals)) if base_vals else 0.0
            if t_val is None or base <= 0.0:
                return t_val, round(base, 1), 0.0
            return t_val, round(base, 1), round(((t_val - base) / base) * 100.0, 2)

        _, _, primary_pct = _delta(params.primary_line)
        primary_map = series.get(params.primary_line, {})
        comparisons: list[LineCoMovement] = []
        concurrent_drops = 0
        opposite_moves = 0

        for code in comp_lines:
            t_val, base, pct = _delta(code)
            if base <= 0.0:
                continue
            xs, ys = [], []
            cmap = series.get(code, {})
            for d_s, (_, _, p_clean, _) in primary_map.items():
                if d_s < corr_start or p_clean is None:
                    continue
                ce = cmap.get(d_s)
                if ce is not None and ce[2] is not None:
                    xs.append(float(p_clean))
                    ys.append(float(ce[2]))
            corr = _pearson(xs, ys)
            if primary_pct <= -15.0 and pct >= 5.0:
                interp = "potential_modal_spillover_increase"
                opposite_moves += 1
            elif primary_pct <= -15.0 and pct <= -15.0:
                interp = "concurrent_network_drop"
                concurrent_drops += 1
            elif primary_pct >= 15.0 and pct >= 15.0:
                interp = "concurrent_network_surge"
            else:
                interp = "normal_variance"
            comparisons.append(
                LineCoMovement(
                    line_code=code,
                    line_name=TRANSIT_LINE_CATALOG[code].name,
                    target_ridership=t_val,
                    baseline_ridership=base,
                    pct_change=pct,
                    pearson_correlation=corr,
                    interpretation=interp,
                )
            )

        if primary_pct <= -20.0 and concurrent_drops >= max(2, len(comparisons) // 2):
            pattern = "citywide_demand_suppression"
        elif primary_pct <= -20.0 and opposite_moves >= 1:
            pattern = "localized_disruption_with_modal_spillover"
        elif primary_pct <= -20.0:
            pattern = "isolated_line_drop_or_telemetry_outage"
        elif primary_pct >= 20.0:
            pattern = "demand_surge_event"
        else:
            pattern = "baseline_within_normal_band"

        return CorrelateModalShiftResponse(
            target_date=params.target_date,
            primary_line=params.primary_line,
            primary_pct_change=primary_pct,
            network_pattern=pattern,
            comparisons=comparisons,
        )
