"""Tests for sqlite-vec + FTS5 hybrid memory, restart persistence, deduplication, and updates."""

from __future__ import annotations

from pathlib import Path

from cityops_mcp.embedder import DeterministicHashEmbedder, FastEmbedder
from cityops_mcp.memory import HybridMemoryStore
from cityops_mcp.models import (
    EntityInput,
    EntityType,
    FindingStatus,
    FindingType,
    RecallMemoryInput,
    RecordFindingInput,
    SeverityLevel,
    UpsertAction,
)


def test_memory_persists_facts_entities_and_incidents_across_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "persistent_memory.db"
    embedder = DeterministicHashEmbedder(dimension=384)

    store_session_1 = HybridMemoryStore(db_path=db_path, embedder=embedder)
    created = store_session_1.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.INCIDENT,
            title="Rapid Bus Kuantan zero ridership telemetry outage",
            summary="Rapid Bus Kuantan reported 0 trips on 2026-11-27 versus 3600 weekday baseline.",
            severity=SeverityLevel.MEDIUM,
            status=FindingStatus.OPEN,
            entities=[EntityInput(name="bus_rkn", entity_type=EntityType.TRANSIT_LINE)],
            incident_key="anomaly:bus_rkn:telemetry_zero_dropout:2026-11",
            metric_snapshot={"observed": 0, "baseline": 3600, "date": "2026-11-27"},
        )
    )
    assert created.action == UpsertAction.CREATED
    assert created.finding.revision == 1
    assert created.finding.entities[0].entity_id == "transit_line:bus_rkn"
    assert created.finding.entities[0].canonical_name == "Rapid Bus Kuantan"

    # Re-instantiate store from disk to simulate full server/container restart.
    del store_session_1
    store_session_2 = HybridMemoryStore(db_path=db_path, embedder=embedder)
    recalled = store_session_2.recall(RecallMemoryInput(query="Rapid Bus Kuantan zero telemetry outage", top_k=3))
    assert recalled.total_hits == 1
    assert recalled.hits[0].finding.incident_key == "anomaly:bus_rkn:telemetry_zero_dropout:2026-11"
    assert recalled.hits[0].vector_rank == 1
    assert recalled.hits[0].fts_rank == 1


def test_memory_suppresses_exact_duplicate_finding(memory_store: HybridMemoryStore) -> None:
    payload = RecordFindingInput(
        finding_type=FindingType.INCIDENT,
        title="KTM Komuter ridership drop at KL Sentral",
        summary="Morning commuter trips dropped 62 percent at KL Sentral interchange.",
        severity=SeverityLevel.HIGH,
        status=FindingStatus.OPEN,
        entities=[
            EntityInput(name="rail_komuter", entity_type=EntityType.TRANSIT_LINE),
            EntityInput(name="kl sentral", entity_type=EntityType.STATION),
        ],
        incident_key="anomaly:rail_komuter:drop:2026-11-26",
    )
    first = memory_store.upsert_finding(payload)
    second = memory_store.upsert_finding(payload)

    assert first.action == UpsertAction.CREATED
    assert second.action == UpsertAction.DUPLICATE_IGNORED
    assert second.matched_by == "incident_key"
    assert second.finding.finding_id == first.finding.finding_id
    assert second.finding.revision == 1
    assert memory_store.get_counts()[0] == 1


def test_memory_updates_existing_finding_in_place_and_tracks_revisions(
    memory_store: HybridMemoryStore,
) -> None:
    first = memory_store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.INCIDENT,
            title="Rapid Bus Kuantan telemetry dropout",
            summary="First day of zero ridership reported on 2026-11-27.",
            severity=SeverityLevel.MEDIUM,
            status=FindingStatus.OPEN,
            entities=[EntityInput(name="bus_rkn", entity_type=EntityType.TRANSIT_LINE)],
            incident_key="anomaly:bus_rkn:telemetry_zero_dropout:2026-11",
            metric_snapshot={"days_at_zero": 1},
        )
    )
    updated = memory_store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.INCIDENT,
            title="Rapid Bus Kuantan telemetry dropout (multi-day outage)",
            summary="Zero ridership persisted through 2026-11-30 (4 consecutive days). Escalated to depot ops.",
            severity=SeverityLevel.HIGH,
            status=FindingStatus.ESCALATED,
            entities=[EntityInput(name="bus_rkn", entity_type=EntityType.TRANSIT_LINE)],
            incident_key="anomaly:bus_rkn:telemetry_zero_dropout:2026-11",
            metric_snapshot={"days_at_zero": 4},
            change_reason="Outage persisted across 3 additional days in shift 2",
        )
    )

    assert updated.action == UpsertAction.UPDATED
    assert updated.finding.finding_id == first.finding.finding_id
    assert updated.finding.revision == 2
    assert updated.finding.status == FindingStatus.ESCALATED
    assert updated.finding.severity == SeverityLevel.HIGH
    assert len(updated.finding.revisions) == 1
    assert updated.finding.revisions[0].previous_status == FindingStatus.OPEN
    assert updated.finding.revisions[0].new_status == FindingStatus.ESCALATED
    assert memory_store.get_counts()[0] == 1
    assert memory_store.get_counts()[2] == 1


def test_memory_deduplicates_semantically_similar_finding_without_incident_key(
    memory_store: HybridMemoryStore,
) -> None:
    first = memory_store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.INCIDENT,
            title="KL Sentral peak hour Komuter crowding alert",
            summary="KL Sentral to Subang Jaya evening peak ridership doubled above baseline.",
            severity=SeverityLevel.MEDIUM,
            status=FindingStatus.OPEN,
            entities=[EntityInput(name="KL Sentral", entity_type=EntityType.STATION)],
        )
    )
    second = memory_store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.INCIDENT,
            title="KL Sentral peak hour Komuter crowding alert",
            summary="KL Sentral to Subang Jaya evening peak ridership doubled above baseline; feeder bus dispatched.",
            severity=SeverityLevel.HIGH,
            status=FindingStatus.MONITORING,
            entities=[EntityInput(name="kl sentral", entity_type=EntityType.STATION)],
            change_reason="Feeder bus mitigation logged",
        )
    )

    assert second.action == UpsertAction.UPDATED
    assert second.matched_by == "semantic_entity_match"
    assert second.finding.finding_id == first.finding.finding_id
    assert second.finding.revision == 2
    assert memory_store.get_counts()[0] == 1


def test_memory_entity_alias_normalization_and_metadata_filtering(
    memory_store: HybridMemoryStore,
) -> None:
    memory_store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.FACT,
            title="LRT Kelana Jaya weekday baseline fact",
            summary="Normal weekday ridership on Kelana Jaya Line averages 265000 trips.",
            severity=SeverityLevel.LOW,
            status=FindingStatus.MONITORING,
            entities=[EntityInput(name="KJ Line", entity_type=EntityType.TRANSIT_LINE)],
        )
    )
    memory_store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.INCIDENT,
            title="Rapid Bus Kuantan outage",
            summary="Zero ridership readings across Kuantan fleet.",
            severity=SeverityLevel.HIGH,
            status=FindingStatus.OPEN,
            entities=[EntityInput(name="bus_rkn", entity_type=EntityType.TRANSIT_LINE)],
        )
    )

    recalled = memory_store.recall(
        RecallMemoryInput(
            query="weekday ridership baseline",
            finding_types=[FindingType.FACT],
            entity_filter="rail_lrt_kj",
            top_k=5,
        )
    )
    assert recalled.total_hits == 1
    assert recalled.hits[0].finding.entities[0].entity_id == "transit_line:rail_lrt_kj"
    assert recalled.hits[0].finding.finding_type == FindingType.FACT


def test_sqlite_vec_version_and_dense_semantic_paraphrase_recall_with_fastembed(
    tmp_path: Path,
) -> None:
    store = HybridMemoryStore(
        db_path=tmp_path / "semantic_memory.db",
        embedder=FastEmbedder(model_name="BAAI/bge-small-en-v1.5", dimension=384),
    )
    vec_ver = store.get_vec_version()
    assert vec_ver is not None and vec_ver.startswith("v")

    store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.INCIDENT,
            title="Rapid Bus Kuantan faregate zero telemetry blackout",
            summary="Kuantan municipal buses reported zero passenger validations across four days.",
            severity=SeverityLevel.HIGH,
            status=FindingStatus.OPEN,
            entities=[EntityInput(name="bus_rkn", entity_type=EntityType.TRANSIT_LINE)],
            incident_key="anomaly:bus_rkn:telemetry_zero_dropout:2026-11",
        )
    )
    store.upsert_finding(
        RecordFindingInput(
            finding_type=FindingType.FACT,
            title="KL Monorail evening downtown tourist traffic",
            summary="Bukit Bintang monorail ridership peaks on Saturday nights.",
            severity=SeverityLevel.LOW,
            status=FindingStatus.MONITORING,
            entities=[EntityInput(name="rail_monorail", entity_type=EntityType.TRANSIT_LINE)],
        )
    )

    # Zero exact keyword overlap with title/summary ("coach ticketing sensor failure").
    recalled = store.recall(RecallMemoryInput(query="coach ticketing sensor failure reporting nothing", top_k=2))
    assert recalled.total_hits >= 1
    assert recalled.hits[0].finding.incident_key == "anomaly:bus_rkn:telemetry_zero_dropout:2026-11"
    assert recalled.hits[0].vector_similarity is not None
    assert recalled.hits[0].vector_similarity > 0.55
