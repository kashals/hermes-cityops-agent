"""Response formatting and sanitized error envelopes for MCP tools."""

from __future__ import annotations

from pydantic import ValidationError

from cityops_mcp.models import (
    DetectAnomaliesResponse,
    RecallMemoryResponse,
    ToolErrorEnvelope,
)


def error_json(code: str, error: str, suggestion: str) -> str:
    return ToolErrorEnvelope(code=code, error=error, suggestion=suggestion).model_dump_json(indent=2)


def storage_error_json(operation: str) -> str:
    return error_json(
        code="storage_error",
        error=f"Operational storage is unavailable during {operation}.",
        suggestion="Check container logs and verify SQLite volume permissions before retrying.",
    )


def format_validation_error(exc: ValidationError) -> str:
    parts = [f"{'.'.join(str(x) for x in err['loc'])}: {err['msg']}" for err in exc.errors()]
    return error_json(
        code="validation_error",
        error="; ".join(parts),
        suggestion="Check cityops://schema/catalog for valid date formats, transit line codes, and parameter bounds.",
    )


def render_anomalies_markdown(resp: DetectAnomaliesResponse) -> str:
    lines = [
        f"## Corridor Anomalies ({resp.start_date} to {resp.end_date})",
        f"Lines evaluated: {resp.lines_evaluated} | Total anomalies: {resp.anomalies_found} | "
        f"Offset: {resp.offset} | Has more: {resp.has_more}",
        "",
    ]
    if not resp.anomalies:
        lines.append("No anomalies detected in this window.")
        return "\n".join(lines)
    for anomaly in resp.anomalies:
        lines.append(
            f"- **{anomaly.date} ({anomaly.weekday}) | {anomaly.line_name} (`{anomaly.line_code}`)** "
            f"[{anomaly.severity.value.upper()} / {anomaly.anomaly_type.value}]: "
            f"observed={anomaly.observed_ridership}, baseline={anomaly.expected_baseline}, "
            f"delta={anomaly.pct_change}%, z={anomaly.z_score}, key=`{anomaly.suggested_incident_key}`"
        )
    return "\n".join(lines)


def render_memory_markdown(resp: RecallMemoryResponse) -> str:
    lines = [
        f"## Operational Memory Recall (`{resp.query}`)",
        f"Total hits: {resp.total_hits} | Offset: {resp.offset} | Has more: {resp.has_more}",
        "",
    ]
    if not resp.hits:
        lines.append("No matching findings in memory.")
        return "\n".join(lines)
    for hit in resp.hits:
        finding = hit.finding
        entity_labels = ", ".join(f"{e.canonical_name} ({e.entity_id})" for e in finding.entities)
        lines.append(
            f"- **#{finding.finding_id} {finding.title}** "
            f"[rev={finding.revision}, {finding.status.value}, {finding.severity.value}] "
            f"(rrf={hit.rrf_score}, vec_sim={hit.vector_similarity}, fts_rank={hit.fts_rank})\n"
            f"  Key: `{finding.incident_key}` | Entities: {entity_labels}\n"
            f"  Summary: {finding.summary}"
        )
    lines.append("")
    lines.append(f"Notice: {resp.untrusted_data_notice}")
    return "\n".join(lines)
