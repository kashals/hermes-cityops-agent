"""Strict Pydantic v2 domain schemas shared across ETL, analytics, memory, and MCP tools."""

from __future__ import annotations

from datetime import date
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from cityops_mcp.config import TRANSIT_LINE_CATALOG


class StrictModel(BaseModel):
    model_config = ConfigDict(
        str_strip_whitespace=True,
        validate_assignment=True,
        extra="forbid",
    )


class AnomalyType(StrEnum):
    DROP = "drop"
    SURGE = "surge"
    TELEMETRY_ZERO_DROPOUT = "telemetry_zero_dropout"
    MISSING_GAP = "missing_gap"


class SeverityLevel(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class FindingType(StrEnum):
    INCIDENT = "incident"
    FACT = "fact"
    ENTITY_NOTE = "entity_note"


class FindingStatus(StrEnum):
    OPEN = "open"
    ESCALATED = "escalated"
    MONITORING = "monitoring"
    RESOLVED = "resolved"


class EntityType(StrEnum):
    TRANSIT_LINE = "transit_line"
    STATION = "station"
    CORRIDOR = "corridor"
    REGION = "region"


class FlowDirection(StrEnum):
    INBOUND = "inbound"
    OUTBOUND = "outbound"
    BOTH = "both"


class ResponseFormat(StrEnum):
    JSON = "json"
    MARKDOWN = "markdown"


class UpsertAction(StrEnum):
    CREATED = "created"
    UPDATED = "updated"
    DUPLICATE_IGNORED = "duplicate_ignored"


class CleaningAuditReport(StrictModel):
    dataset_name: str
    source_url: str
    cutoff_date: str | None
    rows_raw: int
    rows_loaded: int
    duplicates_removed: int
    pre_launch_nulls_preserved: int
    in_service_missing_imputed: int
    zero_dropouts_flagged: int
    rows_quarantined: int
    injection_payloads_sanitized: int
    min_date: str | None
    max_date: str | None
    ingested_at: str


class DetectAnomaliesInput(StrictModel):
    start_date: str = Field(..., description="Inclusive ISO start date (YYYY-MM-DD), e.g. '2026-11-20'")
    end_date: str = Field(..., description="Inclusive ISO end date (YYYY-MM-DD), e.g. '2026-11-30'")
    lines: list[str] | None = Field(
        default=None,
        description="Optional list of transit line codes (e.g. ['rail_komuter', 'bus_rkl', 'bus_rkn'])",
        max_length=20,
    )
    z_threshold: float = Field(
        default=2.5,
        ge=1.0,
        le=10.0,
        description="Absolute robust z-score threshold for flagging drops or surges",
    )
    baseline_window_days: int = Field(
        default=42,
        ge=14,
        le=180,
        description="Trailing lookback window in days for same-weekday baseline calculation",
    )
    max_results: int = Field(default=30, ge=1, le=200)
    offset: int = Field(default=0, ge=0, le=5000)

    @field_validator("start_date", "end_date")
    @classmethod
    def validate_iso_date(cls, value: str) -> str:
        date.fromisoformat(value)
        return value

    @field_validator("lines")
    @classmethod
    def validate_lines(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        invalid = [code for code in value if code not in TRANSIT_LINE_CATALOG]
        if invalid:
            valid_codes = ", ".join(sorted(TRANSIT_LINE_CATALOG))
            raise ValueError(f"Unknown transit line code(s): {invalid}. Valid codes: {valid_codes}")
        return value

    @model_validator(mode="after")
    def validate_range(self) -> DetectAnomaliesInput:
        if date.fromisoformat(self.start_date) > date.fromisoformat(self.end_date):
            raise ValueError("start_date must be on or before end_date")
        return self


class CorridorAnomaly(StrictModel):
    anomaly_id: str
    date: str
    weekday: str
    line_code: str
    line_name: str
    operator: str
    observed_ridership: int | None
    expected_baseline: float
    pct_change: float
    z_score: float
    anomaly_type: AnomalyType
    severity: SeverityLevel
    suggested_incident_key: str


class DetectAnomaliesResponse(StrictModel):
    start_date: str
    end_date: str
    lines_evaluated: int
    anomalies_found: int
    offset: int = 0
    has_more: bool = False
    next_offset: int | None = None
    anomalies: list[CorridorAnomaly]
    data_provenance: str


class AnalyzeStationOdInput(StrictModel):
    start_date: str = Field(..., description="Inclusive ISO start date (YYYY-MM-DD)")
    end_date: str = Field(..., description="Inclusive ISO end date (YYYY-MM-DD)")
    station: str | None = Field(
        default=None,
        max_length=120,
        description="Optional station name filter (e.g. 'KL Sentral', 'Bandar Tasek Selatan', 'Subang Jaya')",
    )
    direction: FlowDirection = Field(default=FlowDirection.BOTH)
    start_hour: int = Field(default=0, ge=0, le=23)
    end_hour: int = Field(default=23, ge=0, le=23)
    top_k: int = Field(default=10, ge=1, le=50)

    @field_validator("start_date", "end_date")
    @classmethod
    def validate_iso_date(cls, value: str) -> str:
        date.fromisoformat(value)
        return value

    @model_validator(mode="after")
    def validate_bounds(self) -> AnalyzeStationOdInput:
        if date.fromisoformat(self.start_date) > date.fromisoformat(self.end_date):
            raise ValueError("start_date must be on or before end_date")
        if self.start_hour > self.end_hour:
            raise ValueError("start_hour must be less than or equal to end_hour")
        return self


class StationOdPair(StrictModel):
    origin: str
    destination: str
    total_ridership: int
    peak_hour: str
    peak_hour_ridership: int
    baseline_avg_ridership: float | None
    pct_change_vs_baseline: float | None


class HourlyLoadBucket(StrictModel):
    hour: str
    total_ridership: int
    baseline_avg_ridership: float | None
    pct_change_vs_baseline: float | None


class AnalyzeStationOdResponse(StrictModel):
    start_date: str
    end_date: str
    station_filter: str | None
    direction: FlowDirection
    total_window_ridership: int
    top_od_pairs: list[StationOdPair]
    hourly_profile: list[HourlyLoadBucket]
    untrusted_data_notice: str


class CorrelateModalShiftInput(StrictModel):
    target_date: str = Field(..., description="Target ISO date (YYYY-MM-DD) to analyze modal spillover")
    primary_line: str = Field(..., description="Primary transit line code (e.g. 'rail_komuter', 'bus_rkn')")
    comparison_lines: list[str] | None = Field(default=None, max_length=14)
    window_days: int = Field(default=14, ge=7, le=60)

    @field_validator("target_date")
    @classmethod
    def validate_date(cls, value: str) -> str:
        date.fromisoformat(value)
        return value

    @field_validator("primary_line")
    @classmethod
    def validate_primary(cls, value: str) -> str:
        if value not in TRANSIT_LINE_CATALOG:
            raise ValueError(f"Unknown primary_line '{value}'.")
        return value

    @field_validator("comparison_lines")
    @classmethod
    def validate_comparisons(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        invalid = [code for code in value if code not in TRANSIT_LINE_CATALOG]
        if invalid:
            raise ValueError(f"Unknown comparison_lines: {invalid}")
        return value


class LineCoMovement(StrictModel):
    line_code: str
    line_name: str
    target_ridership: int | None
    baseline_ridership: float
    pct_change: float
    pearson_correlation: float | None
    interpretation: str


class CorrelateModalShiftResponse(StrictModel):
    target_date: str
    primary_line: str
    primary_pct_change: float
    network_pattern: str
    comparisons: list[LineCoMovement]


class EntityInput(StrictModel):
    name: str = Field(..., min_length=1, max_length=120)
    entity_type: EntityType = Field(default=EntityType.TRANSIT_LINE)


class EntityRecord(StrictModel):
    entity_id: str
    entity_type: EntityType
    canonical_name: str


class RecordFindingInput(StrictModel):
    finding_type: FindingType = Field(default=FindingType.INCIDENT)
    title: str = Field(..., min_length=3, max_length=200)
    summary: str = Field(..., min_length=10, max_length=4000)
    severity: SeverityLevel = Field(default=SeverityLevel.MEDIUM)
    status: FindingStatus = Field(default=FindingStatus.OPEN)
    entities: list[EntityInput] = Field(..., min_length=1, max_length=15)
    incident_key: str | None = Field(
        default=None,
        max_length=160,
        description=(
            "Stable canonical key for idempotent updates (e.g. 'anomaly:bus_rkn:telemetry_zero_dropout:2026-11')"
        ),
    )
    metric_snapshot: dict[str, str | int | float | bool | None] | None = Field(default=None)
    change_reason: str = Field(default="initial observation", max_length=400)


class FindingRevisionRecord(StrictModel):
    revision: int
    change_reason: str
    previous_status: FindingStatus
    new_status: FindingStatus
    previous_severity: SeverityLevel
    new_severity: SeverityLevel
    changed_at: str


class FindingRecord(StrictModel):
    finding_id: int
    incident_key: str | None
    finding_type: FindingType
    title: str
    summary: str
    severity: SeverityLevel
    status: FindingStatus
    revision: int
    entities: list[EntityRecord]
    metric_snapshot: dict[str, str | int | float | bool | None]
    created_at: str
    updated_at: str
    revisions: list[FindingRevisionRecord]


class MemoryUpsertResult(StrictModel):
    action: UpsertAction
    matched_by: str | None
    similarity_score: float | None
    security_warnings: list[str]
    finding: FindingRecord


class RecallMemoryInput(StrictModel):
    query: str = Field(..., min_length=2, max_length=500)
    finding_types: list[FindingType] | None = Field(default=None)
    entity_filter: str | None = Field(default=None, max_length=120)
    status_filter: FindingStatus | None = Field(default=None)
    top_k: int = Field(default=5, ge=1, le=25)
    offset: int = Field(default=0, ge=0, le=500)


class MemorySearchHit(StrictModel):
    rrf_score: float
    vector_similarity: float | None
    fts_rank: int | None
    vector_rank: int | None
    finding: FindingRecord


class RecallMemoryResponse(StrictModel):
    query: str
    total_hits: int
    offset: int = 0
    has_more: bool = False
    next_offset: int | None = None
    hits: list[MemorySearchHit]
    untrusted_data_notice: str


class DataHealthSnapshot(StrictModel):
    analytics_db_exists: bool
    memory_db_exists: bool
    headline_row_count: int
    headline_min_date: str | None
    headline_max_date: str | None
    komuter_od_row_count: int
    komuter_od_min_date: str | None
    komuter_od_max_date: str | None
    memory_findings_count: int
    memory_entities_count: int
    memory_revisions_count: int
    sqlite_vec_version: str | None = None
    latest_etl_reports: list[CleaningAuditReport]


class ToolErrorEnvelope(StrictModel):
    error: str
    code: str
    suggestion: str
