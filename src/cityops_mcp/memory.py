"""Persistent hybrid memory store using sqlite-vec cosine search and SQLite FTS5 BM25 with RRF."""

from __future__ import annotations

import datetime as dt
import json
import re
import sqlite3
from dataclasses import dataclass
from pathlib import Path

import sqlite_vec

from cityops_mcp.config import TRANSIT_LINE_CATALOG
from cityops_mcp.embedder import Embedder
from cityops_mcp.models import (
    EntityInput,
    EntityRecord,
    EntityType,
    FindingRecord,
    FindingRevisionRecord,
    FindingStatus,
    FindingType,
    MemorySearchHit,
    MemoryUpsertResult,
    RecallMemoryInput,
    RecallMemoryResponse,
    RecordFindingInput,
    SeverityLevel,
    UpsertAction,
)
from cityops_mcp.security import (
    UNTRUSTED_DATA_NOTICE,
    escape_fts5_query,
    normalize_station_name,
    sanitize_untrusted_text,
)

_SLUG_RE = re.compile(r"[^a-z0-9]+")
_RRF_K = 60.0
_RRF_VEC_WEIGHT = 0.65
_RRF_FTS_WEIGHT = 0.35


@dataclass(frozen=True, slots=True)
class _PreparedFinding:
    finding_type: FindingType
    title: str
    summary: str
    severity: SeverityLevel
    status: FindingStatus
    change_reason: str
    incident_key: str | None
    entities: list[EntityRecord]
    raw_names: list[str]
    entity_ids: frozenset[str]
    snapshot: dict[str, str | int | float | bool | None]
    query_vec: list[float]
    query_blob: bytes
    security_warnings: list[str]


@dataclass(frozen=True, slots=True)
class _DedupMatch:
    finding_id: int
    matched_by: str
    similarity_score: float


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.UTC).replace(microsecond=0).isoformat()


def _slugify(raw: str) -> str:
    return _SLUG_RE.sub("_", raw.lower()).strip("_")


def _build_line_alias_map() -> dict[str, tuple[str, str]]:
    mapping: dict[str, tuple[str, str]] = {}
    for code, meta in TRANSIT_LINE_CATALOG.items():
        mapping[code.lower()] = (code, meta.name)
        mapping[meta.name.lower()] = (code, meta.name)
        for alias in meta.aliases:
            mapping[alias.lower()] = (code, meta.name)
    return mapping


_LINE_ALIAS_MAP = _build_line_alias_map()


def canonicalize_entity(entity: EntityInput) -> tuple[EntityRecord, bool]:
    sanitized = sanitize_untrusted_text(entity.name, max_length=120)
    raw_lower = sanitized.text.lower().strip()

    if entity.entity_type == EntityType.TRANSIT_LINE and raw_lower in _LINE_ALIAS_MAP:
        code, canonical_name = _LINE_ALIAS_MAP[raw_lower]
        return (
            EntityRecord(
                entity_id=f"transit_line:{code}",
                entity_type=EntityType.TRANSIT_LINE,
                canonical_name=canonical_name,
            ),
            sanitized.injection_flagged,
        )

    if entity.entity_type == EntityType.STATION:
        station_name, flagged = normalize_station_name(entity.name)
        slug = _slugify(station_name) or "unknown_station"
        return (
            EntityRecord(
                entity_id=f"station:{slug}",
                entity_type=EntityType.STATION,
                canonical_name=station_name or "Unknown Station",
            ),
            flagged,
        )

    slug = _slugify(sanitized.text) or "unknown"
    return (
        EntityRecord(
            entity_id=f"{entity.entity_type.value}:{slug}",
            entity_type=entity.entity_type,
            canonical_name=sanitized.text or "Unknown Entity",
        ),
        sanitized.injection_flagged,
    )


def _canonicalize_filter_token(raw_filter: str) -> str:
    cleaned = sanitize_untrusted_text(raw_filter, max_length=120).text.strip()
    lower = cleaned.lower()
    if lower in _LINE_ALIAS_MAP:
        return f"transit_line:{_LINE_ALIAS_MAP[lower][0]}"
    if ":" in lower:
        return lower
    return _slugify(cleaned)


def _matches_recall_filters(
    finding: FindingRecord,
    params: RecallMemoryInput,
    entity_token: str | None,
) -> bool:
    if params.finding_types and finding.finding_type not in params.finding_types:
        return False
    if params.status_filter and finding.status != params.status_filter:
        return False
    if entity_token:
        return any(
            entity_token in ent.entity_id.lower() or entity_token in _slugify(ent.canonical_name)
            for ent in finding.entities
        )
    return True


def _query_vector_candidates(
    conn: sqlite3.Connection,
    query_vec: list[float],
    candidate_k: int,
) -> tuple[dict[int, int], dict[int, float]]:
    vec_ranks: dict[int, int] = {}
    vec_sims: dict[int, float] = {}
    if not any(v != 0.0 for v in query_vec):
        return vec_ranks, vec_sims

    query_blob = sqlite_vec.serialize_float32(query_vec)
    vec_rows = conn.execute(
        """
        SELECT finding_id, distance
        FROM findings_vec
        WHERE embedding MATCH ?
          AND k = ?
        """,
        (query_blob, candidate_k),
    ).fetchall()
    for rank_idx, row in enumerate(vec_rows, start=1):
        if row["distance"] is None:
            continue
        fid = int(row["finding_id"])
        vec_ranks[fid] = rank_idx
        vec_sims[fid] = round(max(0.0, 1.0 - float(row["distance"])), 4)
    return vec_ranks, vec_sims


def _query_fts_candidates(
    conn: sqlite3.Connection,
    fts_query: str,
    candidate_k: int,
) -> dict[int, int]:
    if not fts_query:
        return {}
    fts_rows = conn.execute(
        """
        SELECT rowid AS finding_id, bm25(findings_fts) AS bm25_score
        FROM findings_fts
        WHERE findings_fts MATCH ?
        ORDER BY bm25_score ASC
        LIMIT ?
        """,
        (fts_query, candidate_k),
    ).fetchall()
    return {int(row["finding_id"]): rank_idx for rank_idx, row in enumerate(fts_rows, start=1)}


class HybridMemoryStore:
    def __init__(
        self,
        db_path: Path,
        embedder: Embedder,
        semantic_dedup_threshold: float = 0.88,
    ) -> None:
        self._db_path = db_path
        self._embedder = embedder
        self._semantic_dedup_threshold = semantic_dedup_threshold
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            self._init_schema(conn)
        finally:
            conn.close()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, timeout=15.0)
        conn.row_factory = sqlite3.Row
        conn.enable_load_extension(True)
        try:
            sqlite_vec.load(conn)
        finally:
            conn.enable_load_extension(False)
        conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 15000")
        return conn

    def _init_schema(self, conn: sqlite3.Connection) -> None:
        dim = self._embedder.dimension
        if isinstance(dim, bool) or not isinstance(dim, int) or not (1 <= dim <= 4096):
            raise ValueError(f"Invalid embedding dimension {dim!r}; expected integer in 1..4096.")
        conn.executescript(
            f"""
            CREATE TABLE IF NOT EXISTS entities (
                entity_id TEXT PRIMARY KEY,
                entity_type TEXT NOT NULL,
                canonical_name TEXT NOT NULL,
                aliases_json TEXT NOT NULL DEFAULT '[]'
            );

            CREATE TABLE IF NOT EXISTS findings (
                finding_id INTEGER PRIMARY KEY AUTOINCREMENT,
                incident_key TEXT UNIQUE,
                finding_type TEXT NOT NULL,
                title TEXT NOT NULL,
                summary TEXT NOT NULL,
                severity TEXT NOT NULL,
                status TEXT NOT NULL,
                metric_snapshot_json TEXT NOT NULL DEFAULT '{{}}',
                revision INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_findings_type_status
                ON findings (finding_type, status);

            CREATE TABLE IF NOT EXISTS finding_entities (
                finding_id INTEGER NOT NULL,
                entity_id TEXT NOT NULL,
                PRIMARY KEY (finding_id, entity_id),
                FOREIGN KEY (finding_id) REFERENCES findings(finding_id) ON DELETE CASCADE,
                FOREIGN KEY (entity_id) REFERENCES entities(entity_id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS idx_finding_entities_entity
                ON finding_entities (entity_id);

            CREATE TABLE IF NOT EXISTS finding_revisions (
                revision_id INTEGER PRIMARY KEY AUTOINCREMENT,
                finding_id INTEGER NOT NULL,
                revision INTEGER NOT NULL,
                change_reason TEXT NOT NULL,
                previous_status TEXT NOT NULL,
                new_status TEXT NOT NULL,
                previous_severity TEXT NOT NULL,
                new_severity TEXT NOT NULL,
                previous_summary TEXT NOT NULL,
                new_summary TEXT NOT NULL,
                changed_at TEXT NOT NULL,
                FOREIGN KEY (finding_id) REFERENCES findings(finding_id) ON DELETE CASCADE
            );

            CREATE VIRTUAL TABLE IF NOT EXISTS findings_vec USING vec0(
                finding_id INTEGER PRIMARY KEY,
                embedding float[{dim}] distance_metric=cosine
            );

            CREATE VIRTUAL TABLE IF NOT EXISTS findings_fts USING fts5(
                title,
                summary,
                entity_names,
                tokenize='porter unicode61'
            );
            """
        )

    def _compose_embed_text(self, title: str, summary: str, entities: list[EntityRecord]) -> str:
        ent_names = ", ".join(f"{e.canonical_name} ({e.entity_id})" for e in entities)
        return f"{title}. {summary}. Entities: {ent_names}"

    def _prepare_finding(self, params: RecordFindingInput) -> _PreparedFinding:
        security_warnings: list[str] = []
        clean_title = sanitize_untrusted_text(params.title, max_length=200)
        clean_summary = sanitize_untrusted_text(params.summary, max_length=4000)
        clean_reason = sanitize_untrusted_text(params.change_reason, max_length=400)
        for field_name, sanitized in (
            ("title", clean_title),
            ("summary", clean_summary),
            ("change_reason", clean_reason),
        ):
            if sanitized.injection_flagged:
                security_warnings.append(f"Sanitized suspicious pattern in {field_name}: {sanitized.matched_rules}")

        canonical_entities: list[EntityRecord] = []
        raw_names: list[str] = []
        seen_eids: set[str] = set()
        for ent_in in params.entities:
            canon, flagged = canonicalize_entity(ent_in)
            if flagged:
                security_warnings.append(f"Sanitized suspicious pattern in entity name '{ent_in.name[:40]}'")
            if canon.entity_id not in seen_eids:
                seen_eids.add(canon.entity_id)
                canonical_entities.append(canon)
                raw_names.append(sanitize_untrusted_text(ent_in.name, max_length=120).text)

        incident_key = (
            sanitize_untrusted_text(params.incident_key, max_length=160).text if params.incident_key else None
        )
        embed_text = self._compose_embed_text(clean_title.text, clean_summary.text, canonical_entities)
        query_vec = self._embedder.embed([embed_text])[0]
        return _PreparedFinding(
            finding_type=params.finding_type,
            title=clean_title.text,
            summary=clean_summary.text,
            severity=params.severity,
            status=params.status,
            change_reason=clean_reason.text,
            incident_key=incident_key,
            entities=canonical_entities,
            raw_names=raw_names,
            entity_ids=frozenset(seen_eids),
            snapshot=params.metric_snapshot or {},
            query_vec=query_vec,
            query_blob=sqlite_vec.serialize_float32(query_vec),
            security_warnings=security_warnings,
        )

    def _find_existing_match(self, conn: sqlite3.Connection, prepared: _PreparedFinding) -> _DedupMatch | None:
        if prepared.incident_key:
            key_row = conn.execute(
                "SELECT finding_id FROM findings WHERE incident_key = ?",
                (prepared.incident_key,),
            ).fetchone()
            if key_row is not None:
                return _DedupMatch(
                    finding_id=int(key_row["finding_id"]),
                    matched_by="incident_key",
                    similarity_score=1.0,
                )
        return self._find_semantic_match(conn, prepared)

    def _find_semantic_match(self, conn: sqlite3.Connection, prepared: _PreparedFinding) -> _DedupMatch | None:
        if not prepared.entity_ids or not any(v != 0.0 for v in prepared.query_vec):
            return None

        vec_rows = conn.execute(
            """
            WITH knn AS (
                SELECT finding_id, distance
                FROM findings_vec
                WHERE embedding MATCH ?
                  AND k = 10
            )
            SELECT knn.finding_id, knn.distance, f.finding_type, f.status, f.incident_key
            FROM knn
            INNER JOIN findings f ON f.finding_id = knn.finding_id
            ORDER BY knn.distance ASC
            """,
            (prepared.query_blob,),
        ).fetchall()

        for vr in vec_rows:
            if not self._is_semantic_dedup_candidate(vr, prepared):
                continue
            sim = max(0.0, 1.0 - float(vr["distance"]))
            if sim < self._semantic_dedup_threshold:
                continue
            cand_id = int(vr["finding_id"])
            cand_eids = {
                str(r["entity_id"])
                for r in conn.execute(
                    "SELECT entity_id FROM finding_entities WHERE finding_id = ?",
                    (cand_id,),
                ).fetchall()
            }
            if cand_eids & prepared.entity_ids:
                return _DedupMatch(
                    finding_id=cand_id,
                    matched_by="semantic_entity_match",
                    similarity_score=round(sim, 4),
                )
        return None

    @staticmethod
    def _is_semantic_dedup_candidate(row: sqlite3.Row, prepared: _PreparedFinding) -> bool:
        if str(row["finding_type"]) != prepared.finding_type.value:
            return False
        if str(row["status"]) == FindingStatus.RESOLVED.value:
            return False
        # Preserve caller-supplied distinct incident keys so separate incidents on the same entity do not collide.
        if (
            prepared.incident_key is not None
            and row["incident_key"] is not None
            and str(row["incident_key"]) != prepared.incident_key
        ):
            return False
        return row["distance"] is not None

    def _upsert_entities(self, conn: sqlite3.Connection, entities: list[EntityRecord], raw_names: list[str]) -> None:
        for ent, raw_name in zip(entities, raw_names, strict=True):
            existing = conn.execute(
                "SELECT aliases_json FROM entities WHERE entity_id = ?",
                (ent.entity_id,),
            ).fetchone()
            if existing is None:
                aliases = sorted({ent.canonical_name, raw_name} - {""})
                conn.execute(
                    """
                    INSERT INTO entities (entity_id, entity_type, canonical_name, aliases_json)
                    VALUES (?, ?, ?, ?)
                    """,
                    (ent.entity_id, ent.entity_type.value, ent.canonical_name, json.dumps(aliases)),
                )
            else:
                loaded = set(json.loads(str(existing["aliases_json"])))
                if raw_name:
                    loaded.add(raw_name)
                conn.execute(
                    "UPDATE entities SET aliases_json = ? WHERE entity_id = ?",
                    (json.dumps(sorted(loaded)), ent.entity_id),
                )

    def _reindex_finding(
        self,
        conn: sqlite3.Connection,
        finding: FindingRecord,
        vector: list[float],
    ) -> None:
        vec_blob = sqlite_vec.serialize_float32(vector)
        entity_names_text = " ".join(f"{e.canonical_name} {e.entity_id}" for e in finding.entities)
        conn.execute("DELETE FROM findings_vec WHERE finding_id = ?", (finding.finding_id,))
        conn.execute(
            "INSERT INTO findings_vec (finding_id, embedding) VALUES (?, ?)",
            (finding.finding_id, vec_blob),
        )
        conn.execute("DELETE FROM findings_fts WHERE rowid = ?", (finding.finding_id,))
        conn.execute(
            "INSERT INTO findings_fts (rowid, title, summary, entity_names) VALUES (?, ?, ?, ?)",
            (finding.finding_id, finding.title, finding.summary, entity_names_text),
        )

    def _load_finding(self, conn: sqlite3.Connection, finding_id: int) -> FindingRecord:
        row = conn.execute("SELECT * FROM findings WHERE finding_id = ?", (finding_id,)).fetchone()
        if row is None:
            raise KeyError(f"Finding {finding_id} not found")

        ent_rows = conn.execute(
            """
            SELECT e.entity_id, e.entity_type, e.canonical_name
            FROM entities e
            INNER JOIN finding_entities fe ON fe.entity_id = e.entity_id
            WHERE fe.finding_id = ?
            ORDER BY e.entity_id
            """,
            (finding_id,),
        ).fetchall()

        rev_rows = conn.execute(
            """
            SELECT revision, change_reason, previous_status, new_status,
                   previous_severity, new_severity, changed_at
            FROM finding_revisions
            WHERE finding_id = ?
            ORDER BY revision ASC
            """,
            (finding_id,),
        ).fetchall()

        raw_snapshot = json.loads(str(row["metric_snapshot_json"]))
        snapshot: dict[str, str | int | float | bool | None] = {str(k): v for k, v in raw_snapshot.items()}

        return FindingRecord(
            finding_id=int(row["finding_id"]),
            incident_key=str(row["incident_key"]) if row["incident_key"] is not None else None,
            finding_type=FindingType(str(row["finding_type"])),
            title=str(row["title"]),
            summary=str(row["summary"]),
            severity=SeverityLevel(str(row["severity"])),
            status=FindingStatus(str(row["status"])),
            revision=int(row["revision"]),
            entities=[
                EntityRecord(
                    entity_id=str(er["entity_id"]),
                    entity_type=EntityType(str(er["entity_type"])),
                    canonical_name=str(er["canonical_name"]),
                )
                for er in ent_rows
            ],
            metric_snapshot=snapshot,
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
            revisions=[
                FindingRevisionRecord(
                    revision=int(rr["revision"]),
                    change_reason=str(rr["change_reason"]),
                    previous_status=FindingStatus(str(rr["previous_status"])),
                    new_status=FindingStatus(str(rr["new_status"])),
                    previous_severity=SeverityLevel(str(rr["previous_severity"])),
                    new_severity=SeverityLevel(str(rr["new_severity"])),
                    changed_at=str(rr["changed_at"]),
                )
                for rr in rev_rows
            ],
        )

    def _apply_finding_update(
        self,
        conn: sqlite3.Connection,
        match: _DedupMatch,
        prepared: _PreparedFinding,
        now: str,
    ) -> MemoryUpsertResult:
        existing = self._load_finding(conn, match.finding_id)
        existing_eids = {e.entity_id for e in existing.entities}
        merged_eids = existing_eids | set(prepared.entity_ids)
        merged_snapshot = {**existing.metric_snapshot, **prepared.snapshot}

        no_material_change = (
            existing.title == prepared.title
            and existing.summary == prepared.summary
            and existing.severity == prepared.severity
            and existing.status == prepared.status
            and existing.metric_snapshot == merged_snapshot
            and merged_eids == existing_eids
        )
        if no_material_change:
            return MemoryUpsertResult(
                action=UpsertAction.DUPLICATE_IGNORED,
                matched_by=match.matched_by,
                similarity_score=match.similarity_score,
                security_warnings=prepared.security_warnings,
                finding=existing,
            )

        new_rev = existing.revision + 1
        conn.execute(
            """
            INSERT INTO finding_revisions (
                finding_id, revision, change_reason,
                previous_status, new_status,
                previous_severity, new_severity,
                previous_summary, new_summary, changed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                match.finding_id,
                new_rev,
                prepared.change_reason,
                existing.status.value,
                prepared.status.value,
                existing.severity.value,
                prepared.severity.value,
                existing.summary,
                prepared.summary,
                now,
            ),
        )
        conn.execute(
            """
            UPDATE findings
            SET title = ?, summary = ?, severity = ?, status = ?,
                metric_snapshot_json = ?, revision = ?, updated_at = ?
            WHERE finding_id = ?
            """,
            (
                prepared.title,
                prepared.summary,
                prepared.severity.value,
                prepared.status.value,
                json.dumps(merged_snapshot, sort_keys=True),
                new_rev,
                now,
                match.finding_id,
            ),
        )
        for eid in merged_eids - existing_eids:
            conn.execute(
                "INSERT OR IGNORE INTO finding_entities (finding_id, entity_id) VALUES (?, ?)",
                (match.finding_id, eid),
            )

        updated = self._load_finding(conn, match.finding_id)
        updated_vec = self._embedder.embed(
            [self._compose_embed_text(updated.title, updated.summary, updated.entities)]
        )[0]
        self._reindex_finding(conn, updated, updated_vec)
        return MemoryUpsertResult(
            action=UpsertAction.UPDATED,
            matched_by=match.matched_by,
            similarity_score=match.similarity_score,
            security_warnings=prepared.security_warnings,
            finding=updated,
        )

    def _insert_new_finding(
        self,
        conn: sqlite3.Connection,
        prepared: _PreparedFinding,
        now: str,
    ) -> MemoryUpsertResult:
        cur = conn.execute(
            """
            INSERT INTO findings (
                incident_key, finding_type, title, summary, severity, status,
                metric_snapshot_json, revision, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            """,
            (
                prepared.incident_key,
                prepared.finding_type.value,
                prepared.title,
                prepared.summary,
                prepared.severity.value,
                prepared.status.value,
                json.dumps(prepared.snapshot, sort_keys=True),
                now,
                now,
            ),
        )
        if cur.lastrowid is None:
            raise RuntimeError("SQLite INSERT into findings did not return a rowid.")
        new_id = int(cur.lastrowid)
        for ent in prepared.entities:
            conn.execute(
                "INSERT OR IGNORE INTO finding_entities (finding_id, entity_id) VALUES (?, ?)",
                (new_id, ent.entity_id),
            )
        created = self._load_finding(conn, new_id)
        self._reindex_finding(conn, created, prepared.query_vec)
        return MemoryUpsertResult(
            action=UpsertAction.CREATED,
            matched_by=None,
            similarity_score=None,
            security_warnings=prepared.security_warnings,
            finding=created,
        )

    def upsert_finding(self, params: RecordFindingInput) -> MemoryUpsertResult:
        prepared = self._prepare_finding(params)
        now = _utc_now_iso()
        conn = self._connect()
        try:
            match = self._find_existing_match(conn, prepared)
            with conn:
                self._upsert_entities(conn, prepared.entities, prepared.raw_names)
                if match is not None:
                    return self._apply_finding_update(conn, match, prepared, now)
                return self._insert_new_finding(conn, prepared, now)
        finally:
            conn.close()

    def recall(self, params: RecallMemoryInput) -> RecallMemoryResponse:
        clean_query = sanitize_untrusted_text(params.query, max_length=500).text
        query_vec = self._embedder.embed([clean_query])[0]
        fts_query = escape_fts5_query(clean_query)
        candidate_k = min(max((params.offset + params.top_k) * 4, 20), 200)
        entity_token = _canonicalize_filter_token(params.entity_filter) if params.entity_filter else None

        conn = self._connect()
        try:
            vec_ranks, vec_sims = _query_vector_candidates(conn, query_vec, candidate_k)
            fts_ranks = _query_fts_candidates(conn, fts_query, candidate_k)
            scored: list[MemorySearchHit] = []
            for fid in set(vec_ranks) | set(fts_ranks):
                finding = self._load_finding(conn, fid)
                if not _matches_recall_filters(finding, params, entity_token):
                    continue
                rrf = (_RRF_VEC_WEIGHT / (_RRF_K + vec_ranks[fid]) if fid in vec_ranks else 0.0) + (
                    _RRF_FTS_WEIGHT / (_RRF_K + fts_ranks[fid]) if fid in fts_ranks else 0.0
                )
                scored.append(
                    MemorySearchHit(
                        rrf_score=round(rrf, 6),
                        vector_similarity=vec_sims.get(fid),
                        fts_rank=fts_ranks.get(fid),
                        vector_rank=vec_ranks.get(fid),
                        finding=finding,
                    )
                )
        finally:
            conn.close()

        scored.sort(key=lambda h: (h.rrf_score, h.vector_similarity or 0.0), reverse=True)
        paged_hits = scored[params.offset : params.offset + params.top_k]
        next_off = params.offset + len(paged_hits)
        has_more = next_off < len(scored)
        return RecallMemoryResponse(
            query=clean_query,
            total_hits=len(scored),
            offset=params.offset,
            has_more=has_more,
            next_offset=next_off if has_more else None,
            hits=paged_hits,
            untrusted_data_notice=UNTRUSTED_DATA_NOTICE,
        )

    def get_counts(self) -> tuple[int, int, int]:
        if not self._db_path.exists():
            return (0, 0, 0)
        conn = self._connect()
        try:
            f_cnt = int(conn.execute("SELECT COUNT(*) FROM findings").fetchone()[0])
            e_cnt = int(conn.execute("SELECT COUNT(*) FROM entities").fetchone()[0])
            r_cnt = int(conn.execute("SELECT COUNT(*) FROM finding_revisions").fetchone()[0])
            return (f_cnt, e_cnt, r_cnt)
        finally:
            conn.close()

    def get_vec_version(self) -> str | None:
        conn = self._connect()
        try:
            row = conn.execute("SELECT vec_version()").fetchone()
            return str(row[0]) if row else None
        finally:
            conn.close()
