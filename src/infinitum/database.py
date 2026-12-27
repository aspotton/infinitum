from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import lzma
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np

from .models import Event, Memory, Observation, RequestContext, TopicSummary, new_id, utc_now
from .text import _PHRASE_MAX_CHARS

log = logging.getLogger(__name__)

# Evidence kinds that carry full authority; paraphrases and derived
# observations count half as much as direct evidence.
_FULL_WEIGHT_EVIDENCE = frozenset({"user_assertion", "tool_verified", "manual_admin"})

# IN-list chunk size for the evidence aggregate. SQLite's
# SQLITE_MAX_VARIABLE_NUMBER is 999 before 3.32.0 and 32766 from 3.32.0, so a
# constant <= 999 is safe on every runtime of this project's vintage (Python
# 3.12 ships libsqlite3 >= 3.40; the host CLI is 3.45.1). Matches the chunk-500
# precedent in list_memories_by_ids_active / _rows_to_memories; never build an
# unbounded IN (memory_context_affinity's single IN is the anti-pattern).
_EVIDENCE_IN_CHUNK = 500

# Evidence feature saturation point: raw summed per-session weights at/above
# this value clamp the feature to 1.0. Eight corroborating full-weight
# sessions is the "fully corroborated" design point for a bounded feature.
_EVIDENCE_SATURATION = 8.0

# Event content longer than this many characters is stored lzma-compressed
# (preset 1) in events.content_blob behind a one-byte codec header. SQL
# length() counts UTF-16 code units, so it is always >= Python str len — the
# migration selector is therefore a SAFE SUPERSET of the write path: extra
# lossless compression is harmless, and nothing above the write threshold is
# ever missed.
_EVENT_CONTENT_COMPRESS_THRESHOLD = 2048
_LZMA_HEADER = b"\x01"

# One migration batch covers at most this many rows and this many raw content
# bytes. ponytail: fixed row/byte budget keeps a batch's self._lock hold
# sub-second — lzma CPU time is spent holding the lock and every foreground DB
# op queues behind it (the timing test, not the byte budget, is the authority);
# re-measure before raising either cap. ponytail: tail-scan ceiling — near the
# end of a multi-GB store the selector scans sparse ids inside one bounded
# transaction (total cost one extra table pass); upgrade path = scan-window
# cursor (unfiltered `WHERE id > ? ORDER BY id LIMIT N`) if stores ever reach
# millions of rows.
_EVENT_COMPRESSION_BATCH_ROWS = 200
_EVENT_COMPRESSION_BATCH_BYTES = 8 * 1024 * 1024

# ponytail: no config key; add one only when someone needs shorter retention.
_DONE_JOB_RETENTION_DAYS = 7

# Batch cap for the deterministic episodic retirement sweep (worker tick owns
# periodicity, so this drains ~200/min). ponytail: fixed batch; upgrade path =
# larger batch or a dedicated maintenance job if stores ever outgrow that rate.
_EPISODIC_RETIRE_BATCH = 200

# Meta key prefix for the per-topic consolidation checkpoint: one ISO timestamp
# of the last completed consolidation pass, written by MemoryConsolidator via
# set_meta_value and read by ensure_consolidation_jobs for cadence.
_CONSOLIDATION_META_PREFIX = "consolidation:last:"

# Floor used when a topic has no checkpoint yet; mirrors _EPOCH_ISO in
# consolidation.py so churn ranking matches the run-time churn floor.
_CONSOLIDATION_EPOCH = "0001-01-01T00:00:00+00:00"

# Ceiling for one full active-memory scan. Single home for the cap: the
# retriever's whole-corpus path passes it explicitly and every other caller
# takes it as the list_active_memories default. An order of magnitude above the
# parity scale fixtures, where a complete scan still costs tens of milliseconds
# warm (see parity/scan_bench.py), so hitting it means a store is genuinely past
# what a per-request scan should read. Mirrored by scanLimit in
# internal/store/search.go so both runtimes truncate at the same row.
ACTIVE_SCAN_LIMIT = 50000


def _encode_event_content(text: str) -> bytes:
    """Codec convention shared by add_event and the batch migrator (no drift)."""
    return _LZMA_HEADER + lzma.compress(text.encode("utf-8"), preset=1)


def _non_ws_length_sql(col: str) -> str:
    """SQL LENGTH() of ``col`` with only the six ASCII whitespace chars stripped.

    Used by the N2 candidate phrase/topic windows. Non-whitespace length is
    always <= the normalize_text() length, so the 4x-window derivation (a
    zero-token-intersection gate clear needs SequenceMatcher ratio >= 0.4,
    forcing max_len <= 4*min_len) stays sound against ASCII tab/space-padded
    content. Residual hole: Unicode whitespace beyond these six chars (rare in
    extractor prose; probe-counted in the N2 plan).
    """
    expr = col
    for ch in ("char(9)", "char(10)", "char(11)", "char(12)", "char(13)", "char(32)"):
        expr = f"REPLACE({expr},{ch},'')"
    return f"LENGTH({expr})"


def _decode_event_content(payload: bytes) -> str:
    """Reconstruct event content; a foreign/corrupt blob fails loud by design."""
    if payload[:1] != _LZMA_HEADER:
        raise ValueError("unknown event content codec")
    return lzma.decompress(payload[1:]).decode("utf-8")


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt else None


def _observation_fingerprint(memory_id: str, evidence_type: str, source_ids: list[str]) -> str:
    """Stable identity of one observation.

    The same memory, evidence kind, and exact source-event set can never be
    recorded twice: replays collide on this UNIQUE value and change no row.
    """

    payload = f"{memory_id}|{evidence_type}|{'|'.join(sorted(source_ids))}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _legacy_fingerprint(memory_id: str) -> str:
    """Identity of the one backfilled evidence row for a pre-migration memory.

    A deliberately different formula from :func:`_observation_fingerprint` so a
    legacy row can never collide with (nor block) a future real observation.
    """

    return hashlib.sha256(f"legacy|{memory_id}".encode()).hexdigest()


def _evidence_feature(raw: float) -> float:
    """Normalize summed per-session evidence into the bounded [0, 1] feature.

    The single shared formula ``min(1, log1p(raw) / log1p(8))``: logarithmic so
    corroboration saturates instead of rewarding raw repetition, clamped so a
    many-session memory cannot dominate an explicit correction. Deliberately
    Python-side — SQLite has no log1p and ln()/log() are an optional compile
    feature (and base-10), so the SQL only ever returns the raw aggregate.
    """

    return min(1.0, math.log1p(raw) / math.log1p(_EVIDENCE_SATURATION))


def _dt(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


class Database:
    """Small async facade around a single SQLite connection.

    SQLite work is serialized through an asyncio lock and executed in a worker
    thread. This keeps the V0.1 dependency surface small while remaining safe
    for normal single-process FastAPI use.
    """

    def __init__(self, path: str):
        self.path = Path(path)
        self._conn: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()
        self.fts_enabled = False

    async def connect(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        await asyncio.to_thread(self._connect_sync)
        await self.initialize()

    def _connect_sync(self) -> None:
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA synchronous=NORMAL")

    async def close(self) -> None:
        if self._conn is not None:
            async with self._lock:
                await asyncio.to_thread(self._conn.close)
            self._conn = None

    async def initialize(self) -> None:
        schema = """
        CREATE TABLE IF NOT EXISTS events (
            id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            user_id TEXT,
            project_id TEXT,
            cwd TEXT,
            request_id TEXT,
            event_type TEXT NOT NULL,
            role TEXT,
            content TEXT NOT NULL DEFAULT '',
            metadata_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_events_session_created
            ON events(session_id, created_at);
        CREATE INDEX IF NOT EXISTS idx_events_request
            ON events(request_id);

        CREATE TABLE IF NOT EXISTS memories (
            id TEXT PRIMARY KEY,
            memory_type TEXT NOT NULL,
            topic TEXT NOT NULL DEFAULT 'general',
            content TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            importance REAL NOT NULL DEFAULT 0.5,
            confidence REAL NOT NULL DEFAULT 0.7,
            observation_count INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            last_accessed_at TEXT,
            superseded_by TEXT,
            valid_from TEXT,
            valid_until TEXT,
            observed_at TEXT,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            FOREIGN KEY(superseded_by) REFERENCES memories(id)
        );
        CREATE INDEX IF NOT EXISTS idx_memories_status_updated
            ON memories(status, updated_at);
        CREATE INDEX IF NOT EXISTS idx_memories_topic_status
            ON memories(topic, status);

        CREATE TABLE IF NOT EXISTS memory_sources (
            memory_id TEXT NOT NULL,
            event_id TEXT NOT NULL,
            PRIMARY KEY(memory_id, event_id),
            FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE,
            FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE
        );

        -- First-class evidence records. memories.observation_count remains a
        -- cached counter; these rows are the ground it derives from. The
        -- UNIQUE fingerprint makes reprocessing the same interaction
        -- idempotent (INSERT OR IGNORE -> no new row, no count bump).
        CREATE TABLE IF NOT EXISTS memory_observations (
            id TEXT PRIMARY KEY,
            memory_id TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            session_id TEXT,
            evidence_type TEXT NOT NULL,
            evidence_weight REAL NOT NULL DEFAULT 1.0,
            confidence REAL,
            fingerprint TEXT NOT NULL UNIQUE,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_memory_observations_memory
            ON memory_observations(memory_id);

        CREATE TABLE IF NOT EXISTS memory_observation_sources (
            observation_id TEXT NOT NULL,
            event_id TEXT NOT NULL,
            PRIMARY KEY(observation_id, event_id),
            FOREIGN KEY(observation_id) REFERENCES memory_observations(id) ON DELETE CASCADE,
            FOREIGN KEY(event_id) REFERENCES events(id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS memory_embeddings (
            memory_id TEXT PRIMARY KEY,
            model TEXT NOT NULL,
            dim INTEGER NOT NULL,
            vector BLOB NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS topics (
            topic TEXT PRIMARY KEY,
            summary TEXT NOT NULL,
            memory_count INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );

        -- Incremental topic-summary maintenance. Each row records a memory that
        -- changed since the last successful summary refresh. This is separate
        -- from the job queue so failed/retried summary calls never lose dirty
        -- state and new changes can accumulate while a summary is running.
        CREATE TABLE IF NOT EXISTS topic_updates (
            topic TEXT NOT NULL,
            memory_id TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY(topic, memory_id),
            FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS idx_topic_updates_topic_created
            ON topic_updates(topic, created_at);

        CREATE TABLE IF NOT EXISTS requests (
            id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            user_id TEXT,
            project_id TEXT,
            cwd TEXT,
            query TEXT NOT NULL DEFAULT '',
            model TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS request_memories (
            request_id TEXT NOT NULL,
            memory_id TEXT NOT NULL,
            rank INTEGER NOT NULL,
            score REAL NOT NULL,
            tokens INTEGER NOT NULL,
            PRIMARY KEY(request_id, memory_id),
            FOREIGN KEY(request_id) REFERENCES requests(id) ON DELETE CASCADE,
            FOREIGN KEY(memory_id) REFERENCES memories(id) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            job_type TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            run_after TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            locked_at TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_jobs_pending
            ON jobs(status, run_after, created_at);

        -- Single-row-per-key runtime bookkeeping (migration cursors, done
        -- flags). Tables in this block auto-create on every boot, so no
        -- probe migration is needed for it.
        CREATE TABLE IF NOT EXISTS meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """
        await self.executescript(schema)
        await self._ensure_request_context_columns()
        await self._ensure_temporal_columns()
        await self._ensure_event_content_blob_column()
        await self._initialize_fts()
        await self._backfill_observations()

    async def _ensure_request_context_columns(self) -> None:
        """Upgrade V0.1.3-and-earlier databases in place.

        CREATE TABLE IF NOT EXISTS does not add columns to an existing SQLite
        table, so header-aware provenance requires a tiny idempotent migration.
        Nullable columns preserve all existing rows as legacy/global context.
        """

        async with self._lock:
            await asyncio.to_thread(self._ensure_request_context_columns_sync)

    def _ensure_request_context_columns_sync(self) -> None:
        assert self._conn is not None
        for table in ("events", "requests"):
            rows = self._conn.execute(f"PRAGMA table_info({table})").fetchall()
            existing = {row["name"] for row in rows}
            for column in ("user_id", "project_id", "cwd"):
                if column not in existing:
                    self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} TEXT")
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_user_created ON events(user_id, created_at)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_events_project_created ON events(project_id, created_at)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_requests_user_created ON requests(user_id, created_at)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_requests_project_created ON requests(project_id, created_at)"
        )
        self._conn.commit()

    async def _ensure_temporal_columns(self) -> None:
        """Upgrade pre-temporal databases in place with the temporal columns.

        Same PRAGMA-probe pattern as _ensure_request_context_columns: the
        CREATE block only affects fresh databases, so an existing memories
        table needs additive nullable ALTERs that preserve every existing row
        (new columns read back NULL).
        """

        async with self._lock:
            await asyncio.to_thread(self._ensure_temporal_columns_sync)

    def _ensure_temporal_columns_sync(self) -> None:
        assert self._conn is not None
        rows = self._conn.execute("PRAGMA table_info(memories)").fetchall()
        existing = {row["name"] for row in rows}
        for column in ("valid_from", "valid_until", "observed_at"):
            if column not in existing:
                self._conn.execute(f"ALTER TABLE memories ADD COLUMN {column} TEXT")
        self._conn.commit()

    async def _ensure_event_content_blob_column(self) -> None:
        """Upgrade pre-compression databases in place with the events blob column.

        Same PRAGMA-probe pattern as _ensure_temporal_columns: the CREATE block
        only affects fresh databases, so an existing events table needs one
        additive nullable ALTER that preserves every existing row (the new
        column reads back NULL).
        """

        async with self._lock:
            await asyncio.to_thread(self._ensure_event_content_blob_column_sync)

    def _ensure_event_content_blob_column_sync(self) -> None:
        assert self._conn is not None
        rows = self._conn.execute("PRAGMA table_info(events)").fetchall()
        existing = {row["name"] for row in rows}
        if "content_blob" not in existing:
            self._conn.execute("ALTER TABLE events ADD COLUMN content_blob BLOB")
        self._conn.commit()

    async def _backfill_observations(self) -> None:
        """Give every observation-less memory one legacy evidence row.

        Memories created before the observations tables existed have no
        fingerprint rows; this records one 'legacy' observation per such memory
        so every memory has at least one traceable evidence record. The NOT
        EXISTS probe plus the memory_id index make repeat boots O(missing rows)
        (zero after the first), and a crash between runs re-derives the exact
        same set, so initialize() is safe to call any number of times.
        memories.observation_count is a cached counter: it is preserved here,
        incremented only when a fresh observation row is inserted by
        _record_observation, and NEVER recomputed from these rows.
        """

        async with self._lock:
            await asyncio.to_thread(self._backfill_observations_sync)

    def _backfill_observations_sync(self) -> None:
        assert self._conn is not None
        # SQLite has no sha256; register the Python helper for the SELECT side.
        self._conn.create_function(
            "_infinitum_legacy_fp", 1, _legacy_fingerprint, deterministic=True
        )
        # 'legacy' is not in _FULL_WEIGHT_EVIDENCE, so it takes the half weight.
        self._conn.execute(
            "INSERT OR IGNORE INTO memory_observations"
            "(id, memory_id, observed_at, evidence_type, evidence_weight, confidence, fingerprint) "
            "SELECT 'obs_' || lower(hex(randomblob(16))), m.id, m.created_at, "
            "'legacy', ?, m.confidence, "
            "_infinitum_legacy_fp(m.id) FROM memories AS m "
            "WHERE NOT EXISTS (SELECT 1 FROM memory_observations WHERE memory_id = m.id)",
            (1.0 if "legacy" in _FULL_WEIGHT_EVIDENCE else 0.5,),
        )
        # Mirror provenance once: only legacy rows that have no evidence links
        # yet, so later reinforce-attached sources are never back-annotated
        # onto the migration row.
        self._conn.execute(
            "INSERT OR IGNORE INTO memory_observation_sources(observation_id, event_id) "
            "SELECT mo.id, ms.event_id FROM memory_observations AS mo "
            "JOIN memory_sources AS ms ON ms.memory_id = mo.memory_id "
            "WHERE mo.evidence_type = 'legacy' AND NOT EXISTS "
            "(SELECT 1 FROM memory_observation_sources WHERE observation_id = mo.id)"
        )
        self._conn.commit()

    async def _initialize_fts(self) -> None:
        fts = """
        CREATE VIRTUAL TABLE IF NOT EXISTS memories_fts USING fts5(
            memory_id UNINDEXED,
            content,
            topic,
            tokenize='unicode61'
        );
        """
        try:
            await self.executescript(fts)
            self.fts_enabled = True
            # Repair/synchronize the index at startup; memory counts are expected
            # to be modest in V0.1 and this keeps triggers unnecessary.
            async with self._lock:
                await asyncio.to_thread(self._rebuild_fts_sync)
        except sqlite3.OperationalError:
            self.fts_enabled = False

    def _rebuild_fts_sync(self) -> None:
        assert self._conn is not None
        self._conn.execute("DELETE FROM memories_fts")
        self._conn.execute(
            "INSERT INTO memories_fts(memory_id, content, topic) "
            "SELECT id, content, topic FROM memories WHERE status='active'"
        )
        self._conn.commit()

    async def _refresh_fts_memory(self, memory_id: str) -> None:
        if not self.fts_enabled:
            return
        async with self._lock:
            await asyncio.to_thread(self._refresh_fts_memory_sync, memory_id)

    def _refresh_fts_memory_sync(self, memory_id: str) -> None:
        assert self._conn is not None
        self._conn.execute("DELETE FROM memories_fts WHERE memory_id=?", (memory_id,))
        row = self._conn.execute(
            "SELECT id, content, topic FROM memories WHERE id=? AND status='active'", (memory_id,)
        ).fetchone()
        if row:
            self._conn.execute(
                "INSERT INTO memories_fts(memory_id, content, topic) VALUES (?, ?, ?)",
                (row["id"], row["content"], row["topic"]),
            )
        self._conn.commit()

    async def executescript(self, script: str) -> None:
        async with self._lock:
            await asyncio.to_thread(self._executescript_sync, script)

    def _executescript_sync(self, script: str) -> None:
        assert self._conn is not None
        self._conn.executescript(script)
        self._conn.commit()

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        """Run one statement and return sqlite3's changed-row count."""
        async with self._lock:
            return await asyncio.to_thread(self._execute_sync, sql, params)

    def _execute_sync(self, sql: str, params: tuple[Any, ...]) -> int:
        assert self._conn is not None
        cursor = self._conn.execute(sql, params)
        self._conn.commit()
        return cursor.rowcount

    async def fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
        async with self._lock:
            return await asyncio.to_thread(self._fetchone_sync, sql, params)

    def _fetchone_sync(self, sql: str, params: tuple[Any, ...]) -> sqlite3.Row | None:
        assert self._conn is not None
        return self._conn.execute(sql, params).fetchone()

    async def fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        async with self._lock:
            return await asyncio.to_thread(self._fetchall_sync, sql, params)

    def _fetchall_sync(self, sql: str, params: tuple[Any, ...]) -> list[sqlite3.Row]:
        assert self._conn is not None
        return list(self._conn.execute(sql, params).fetchall())

    # Events -----------------------------------------------------------------
    async def add_event(self, event: Event) -> Event:
        """Persist one event, transparently lzma-compressing large content."""
        if len(event.content) > _EVENT_CONTENT_COMPRESS_THRESHOLD:
            content: str = ""
            content_blob: bytes | None = _encode_event_content(event.content)
        else:
            content, content_blob = event.content, None
        await self.execute(
            "INSERT INTO events(id, session_id, user_id, project_id, cwd, request_id, event_type, role, content, metadata_json, created_at, content_blob) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                event.id,
                event.session_id,
                event.user_id,
                event.project_id,
                event.cwd,
                event.request_id,
                event.event_type,
                event.role,
                content,
                json.dumps(event.metadata, separators=(",", ":")),
                _iso(event.created_at),
                content_blob,
            ),
        )
        return event

    async def list_events(
        self,
        limit: int = 100,
        session_id: str | None = None,
        user_id: str | None = None,
        project_id: str | None = None,
        before: tuple[str, str] | None = None,
    ) -> list[Event]:
        """List events newest-first; before=(created_at, id) keyset, ISO strings compared."""
        clauses: list[str] = []
        params: list[Any] = []
        if session_id:
            clauses.append("session_id=?")
            params.append(session_id)
        if user_id:
            clauses.append("user_id=?")
            params.append(user_id)
        if project_id:
            clauses.append("project_id=?")
            params.append(project_id)
        if before is not None:
            clauses.append("(created_at, id) < (?, ?)")
            params.extend(before)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        rows = await self.fetchall(
            f"SELECT * FROM events {where} ORDER BY created_at DESC, id DESC LIMIT ?",
            tuple(params),
        )
        return [self._row_to_event(r) for r in rows]

    def _row_to_event(self, row: sqlite3.Row) -> Event:
        content = (
            _decode_event_content(row["content_blob"])
            if row["content_blob"] is not None
            else row["content"]
        )
        return Event(
            id=row["id"],
            session_id=row["session_id"],
            user_id=row["user_id"],
            project_id=row["project_id"],
            cwd=row["cwd"],
            request_id=row["request_id"],
            event_type=row["event_type"],
            role=row["role"],
            content=content,
            metadata=json.loads(row["metadata_json"] or "{}"),
            created_at=_dt(row["created_at"]),
        )

    async def compress_events_batch(self) -> int:
        """Compress one bounded batch of pre-compression event rows; return count."""
        async with self._lock:
            return await asyncio.to_thread(self._compress_events_batch_sync)

    def _compress_events_batch_sync(self) -> int:
        assert self._conn is not None
        # Done-flag and cursor reads sit ABOVE BEGIN IMMEDIATE: self._lock already
        # serializes every writer in the process, so they need no read transaction.
        if self._conn.execute(
            "SELECT 1 FROM meta WHERE key='event_compression_done'"
        ).fetchone():
            return 0
        cursor_row = self._conn.execute(
            "SELECT value FROM meta WHERE key='event_compression_cursor'"
        ).fetchone()
        cursor = cursor_row["value"] if cursor_row else ""
        self._conn.execute("BEGIN IMMEDIATE")
        # ponytail: the LIMIT-bounded fetch materializes rows before the byte
        # check, so a pathological store of many >8 MB rows refetches heavily per
        # 8 MB processed; upgrade path = two-query id-then-content fetch.
        rows = self._conn.execute(
            "SELECT id, content FROM events WHERE content_blob IS NULL"
            " AND length(content) > ? AND id > ? ORDER BY id LIMIT ?",
            (_EVENT_CONTENT_COMPRESS_THRESHOLD, cursor, _EVENT_COMPRESSION_BATCH_ROWS),
        ).fetchall()
        if not rows:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES('event_compression_done', '1')"
                " ON CONFLICT(key) DO UPDATE SET value=excluded.value"
            )
            self._conn.commit()
            return 0
        processed = 0
        raw_bytes = 0
        last_id = ""
        for row in rows:
            self._conn.execute(
                "UPDATE events SET content='', content_blob=? WHERE id=?",
                (_encode_event_content(row["content"]), row["id"]),
            )
            processed += 1
            last_id = row["id"]
            raw_bytes += len(row["content"])
            # The byte budget is checked AFTER processing a row: the first fetched
            # row is always done, so even a single >8 MB row makes progress and a
            # caller's while-loop can never stall. Rows fetched but not processed
            # still match the selector and are redone next batch.
            if raw_bytes >= _EVENT_COMPRESSION_BATCH_BYTES:
                break
        self._conn.execute(
            "INSERT INTO meta(key, value) VALUES('event_compression_cursor', ?)"
            " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (last_id,),
        )
        self._conn.commit()
        return processed

    # Memories ---------------------------------------------------------------
    async def _record_observation(
        self,
        memory_id: str,
        *,
        evidence_type: str,
        confidence: float | None,
        source_ids: list[str],
        session_id: str | None = None,
    ) -> bool:
        """INSERT OR IGNORE one fingerprint-keyed observation row.

        Returns True only when a genuinely new row was written. Replays of the
        same memory/evidence-kind/source-event set collide on the UNIQUE
        fingerprint and change nothing.
        """

        observation_id = new_id("obs")
        weight = 1.0 if evidence_type in _FULL_WEIGHT_EVIDENCE else 0.5
        inserted = await self.execute(
            "INSERT OR IGNORE INTO memory_observations(id, memory_id, observed_at, session_id, "
            "evidence_type, evidence_weight, confidence, fingerprint) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                observation_id,
                memory_id,
                _iso(utc_now()),
                session_id,
                evidence_type,
                weight,
                confidence,
                _observation_fingerprint(memory_id, evidence_type, source_ids),
            ),
        )
        if not inserted:
            return False
        for event_id in source_ids:
            await self.execute(
                "INSERT OR IGNORE INTO memory_observation_sources(observation_id, event_id) "
                "VALUES (?, ?)",
                (observation_id, event_id),
            )
        return True

    async def create_memory(
        self,
        memory: Memory,
        *,
        evidence_type: str = "user_assertion",
        session_id: str | None = None,
    ) -> Memory:
        # observed_at is the earliest moment the memory's evidence was seen;
        # derive it from source events unless it was already carried in.
        observed_at = memory.observed_at
        if observed_at is None and memory.source_event_ids:
            placeholders = ",".join("?" for _ in memory.source_event_ids)
            row = await self.fetchone(
                f"SELECT MIN(created_at) AS m FROM events WHERE id IN ({placeholders})",
                tuple(memory.source_event_ids),
            )
            observed_at = row["m"] if row else None
        await self.execute(
            "INSERT INTO memories(id, memory_type, topic, content, status, importance, confidence, "
            "observation_count, created_at, updated_at, last_accessed_at, superseded_by, metadata_json, "
            "valid_from, valid_until, observed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                memory.id,
                memory.memory_type,
                memory.topic,
                memory.content,
                memory.status,
                memory.importance,
                memory.confidence,
                memory.observation_count,
                _iso(memory.created_at),
                _iso(memory.updated_at),
                _iso(memory.last_accessed_at),
                memory.superseded_by,
                json.dumps(memory.metadata, separators=(",", ":")),
                memory.valid_from,
                memory.valid_until,
                observed_at,
            ),
        )
        for event_id in memory.source_event_ids:
            await self.add_memory_source(memory.id, event_id)
        # Creation is the memory's first observation; observation_count stays
        # whatever the caller carried in (1 by default), it is a counter not a
        # derivation of these rows.
        await self._record_observation(
            memory.id,
            evidence_type=evidence_type,
            confidence=memory.confidence,
            source_ids=memory.source_event_ids,
            session_id=session_id,
        )
        await self._refresh_fts_memory(memory.id)
        return memory

    async def add_memory_source(self, memory_id: str, event_id: str) -> None:
        await self.execute(
            "INSERT OR IGNORE INTO memory_sources(memory_id, event_id) VALUES (?, ?)",
            (memory_id, event_id),
        )

    async def get_memory(self, memory_id: str) -> Memory | None:
        row = await self.fetchone("SELECT * FROM memories WHERE id=?", (memory_id,))
        return await self._row_to_memory(row) if row else None

    async def list_memories(
        self,
        limit: int = 100,
        status: str | None = None,
        topic: str | None = None,
        before: tuple[str, str] | None = None,
    ) -> list[Memory]:
        """Keyset page from a prior page's last row (updated_at, id); ISO row-value compare."""
        clauses: list[str] = []
        params: list[Any] = []
        if status:
            clauses.append("status=?")
            params.append(status)
        if topic:
            clauses.append("topic=?")
            params.append(topic)
        if before is not None:
            clauses.append("(updated_at, id) < (?, ?)")
            params.extend(before)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        rows = await self.fetchall(
            f"SELECT * FROM memories {where} ORDER BY updated_at DESC, id DESC LIMIT ?",
            tuple(params),
        )
        return await self._rows_to_memories(rows)

    async def list_active_memories(self, limit: int = ACTIVE_SCAN_LIMIT) -> list[Memory]:
        result, _ = await self.scan_active_memories(limit=limit)
        return result

    async def scan_active_memories(
        self, limit: int = ACTIVE_SCAN_LIMIT
    ) -> tuple[list[Memory], bool]:
        """Active-memory scan plus a truncated flag: did rows exist past the cap?

        One probe row beyond ``limit`` is fetched and dropped, so completeness
        costs no second count query and the caller never infers truncation from a
        row count an exactly-full store also produces. The warning keeps the
        looser "scan filled the limit" condition — an exactly-full scan is worth
        logging too — while the flag stays the strict "rows left unread"
        statement the retrieval trace and the Go runtime report.
        """
        rows = await self.list_memories(limit=limit + 1, status="active")
        truncated = len(rows) > limit
        result = rows[:limit]
        if len(result) == limit:
            log.warning(
                "active memory scan hit limit=%d; results are truncated past the cap"
                " - see N2 candidate retrieval",
                limit,
            )
        return result, truncated

    async def list_active_topic_memories(self, topic: str, limit: int = 100) -> list[Memory]:
        return await self.list_memories(limit=limit, status="active", topic=topic)

    async def count_active_topic_memories(self, topic: str) -> int:
        row = await self.fetchone(
            "SELECT COUNT(*) AS n FROM memories WHERE status='active' AND topic=?", (topic,)
        )
        return int(row["n"]) if row else 0

    async def count_active(self) -> int:
        """Scalar count of active memories (N2 fast-path dispatch check, todo 4)."""
        row = await self.fetchone(
            "SELECT COUNT(*) AS n FROM memories WHERE status='active'"
        )
        return int(row["n"]) if row else 0

    async def list_memories_by_ids(self, memory_ids: list[str]) -> list[Memory]:
        if not memory_ids:
            return []
        placeholders = ",".join("?" for _ in memory_ids)
        rows = await self.fetchall(
            f"SELECT * FROM memories WHERE id IN ({placeholders})", tuple(memory_ids)
        )
        by_id = {r["id"]: r for r in rows}
        ordered = [by_id[memory_id] for memory_id in memory_ids if memory_id in by_id]
        return await self._rows_to_memories(ordered)

    async def list_memories_by_ids_active(self, memory_ids: list[str]) -> list[Memory]:
        """Batched active-filtered id fetch (chunks of 500); empty input -> [].

        Candidate arms can surface archived/superseded ids, so retrieval loads
        candidate unions through this method and NOT list_memories_by_ids,
        which deliberately carries no status filter (Metis E4).
        """
        result: list[Memory] = []
        for start in range(0, len(memory_ids), 500):
            chunk = memory_ids[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            rows = await self.fetchall(
                f"SELECT * FROM memories WHERE id IN ({placeholders}) AND status='active'",
                tuple(chunk),
            )
            result.extend(await self._rows_to_memories(rows))
        return result

    async def _rows_to_memories(self, rows: list[sqlite3.Row]) -> list[Memory]:
        """Convert memory rows to Memory objects with ONE batched sources read.

        Kills the per-row memory_sources N+1 (chunked IN-queries of 500,
        ordered by event_id - the same per-memory ascending order the old
        per-row query produced). Output is field-equal to _row_to_memory.
        """
        ids = [row["id"] for row in rows]
        sources_by_id: dict[str, list[str]] = {memory_id: [] for memory_id in ids}
        for start in range(0, len(ids), 500):
            chunk = ids[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            src_rows = await self.fetchall(
                f"SELECT memory_id, event_id FROM memory_sources WHERE memory_id IN ({placeholders})"
                " ORDER BY event_id",
                tuple(chunk),
            )
            for src in src_rows:
                sources_by_id[src["memory_id"]].append(src["event_id"])
        return [
            Memory(
                id=row["id"],
                memory_type=row["memory_type"],
                topic=row["topic"],
                content=row["content"],
                status=row["status"],
                importance=float(row["importance"]),
                confidence=float(row["confidence"]),
                observation_count=int(row["observation_count"]),
                created_at=_dt(row["created_at"]),
                updated_at=_dt(row["updated_at"]),
                last_accessed_at=_dt(row["last_accessed_at"]),
                superseded_by=row["superseded_by"],
                metadata=json.loads(row["metadata_json"] or "{}"),
                source_event_ids=sources_by_id[row["id"]],
                valid_from=row["valid_from"],
                valid_until=row["valid_until"],
                observed_at=row["observed_at"],
            )
            for row in rows
        ]

    async def _row_to_memory(self, row: sqlite3.Row) -> Memory:
        return (await self._rows_to_memories([row]))[0]

    async def list_observations(self, memory_id: str) -> list[Observation]:
        """Every evidence row recorded for one memory, oldest first."""
        rows = await self.fetchall(
            "SELECT * FROM memory_observations WHERE memory_id=? ORDER BY observed_at, id",
            (memory_id,),
        )
        observations: list[Observation] = []
        for row in rows:
            sources = await self.fetchall(
                "SELECT event_id FROM memory_observation_sources WHERE observation_id=?"
                " ORDER BY event_id",
                (row["id"],),
            )
            observations.append(
                Observation(
                    id=row["id"],
                    memory_id=row["memory_id"],
                    observed_at=_dt(row["observed_at"]),
                    session_id=row["session_id"],
                    evidence_type=row["evidence_type"],
                    evidence_weight=float(row["evidence_weight"]),
                    confidence=row["confidence"],
                    fingerprint=row["fingerprint"],
                    metadata=json.loads(row["metadata_json"] or "{}"),
                    source_event_ids=[s["event_id"] for s in sources],
                )
            )
        return observations

    async def get_evidence_scores(self, memory_ids: list[str]) -> dict[str, float]:
        """Bounded per-memory corroboration feature from the evidence ledger.

        ``raw = SUM`` over distinct sessions of ``MAX(evidence_weight)`` per
        session, where the session key is ``COALESCE(session_id, observation
        id)``: a row with no session (deliberate for consolidation/admin
        writes, or an event whose session was lost) counts as exactly one
        episode, never phantom corroboration. Several observations inside one
        session collapse to their strongest weight, so same-session replays
        and paraphrase storms cannot inflate the feature. Normalization to
        [0, 1] happens only in :func:`_evidence_feature`; the SQL stays free
        of any math function (chunked IN per ``_EVIDENCE_IN_CHUNK``, keyed on
        ``idx_memory_observations_memory``). Chunking cannot shift a value:
        every row belongs to exactly one memory, so the per-memory GROUP BY
        is chunk-independent by construction.
        """
        if not memory_ids:
            return {}
        features: dict[str, float] = {}
        for start in range(0, len(memory_ids), _EVIDENCE_IN_CHUNK):
            chunk = memory_ids[start : start + _EVIDENCE_IN_CHUNK]
            placeholders = ",".join("?" for _ in chunk)
            rows = await self.fetchall(
                "SELECT memory_id, SUM(max_weight) AS raw FROM ("
                "SELECT memory_id, COALESCE(session_id, id) AS session_key,"
                " MAX(evidence_weight) AS max_weight"
                f" FROM memory_observations WHERE memory_id IN ({placeholders})"
                " GROUP BY memory_id, session_key"
                ") GROUP BY memory_id",
                tuple(chunk),
            )
            for row in rows:
                features[row["memory_id"]] = _evidence_feature(float(row["raw"]))
        return features

    async def backfill_observation_session_ids(self) -> int:
        """Attribute every session-less evidence row to its source event's session.

        Data-only startup migration for rows written before the learner started
        threading ``session_id`` through ``_record_observation``: each NULL row
        inherits the session of its earliest linked source event
        (``memory_observation_sources`` -> ``events.session_id``, which is
        NOT NULL), tie-broken by event id so the choice is deterministic when
        an observation cites several events from different sessions.

        The correlated-subquery form is deliberately used instead of
        ``UPDATE ... FROM`` because the latter needs SQLite >= 3.33.0 while this
        runs on every build. Rows with no linked event stay NULL on purpose:
        the evidence feature counts them as one episode each via
        ``COALESCE(session_id, observation id)``. The ``WHERE session_id IS
        NULL`` guard plus the EXISTS filter make a re-run write exactly zero
        rows, and nothing in the statement touches ``events`` or ``memories``,
        so immutable evidence and ``updated_at`` (freshness decay, the
        memory-state watermark) are unaffected. Returns the changed-row count.
        """

        return await self.execute(
            "UPDATE memory_observations SET session_id = ("
            "SELECT e.session_id FROM memory_observation_sources AS os"
            " JOIN events AS e ON e.id = os.event_id"
            " WHERE os.observation_id = memory_observations.id"
            " ORDER BY e.created_at, e.id LIMIT 1)"
            " WHERE session_id IS NULL AND EXISTS"
            "(SELECT 1 FROM memory_observation_sources AS os2"
            " WHERE os2.observation_id = memory_observations.id)"
        )

    async def archive_memory(self, memory_id: str) -> bool:
        row = await self.fetchone("SELECT id FROM memories WHERE id=?", (memory_id,))
        if not row:
            return False
        await self.execute(
            "UPDATE memories SET status='archived', updated_at=? WHERE id=?",
            (_iso(utc_now()), memory_id),
        )
        await self._refresh_fts_memory(memory_id)
        return True

    async def supersede_memory(self, old_id: str, new_id: str) -> None:
        now = _iso(utc_now())
        # Closing validity is a derived-state transition: an explicit past
        # valid_until survives (COALESCE), otherwise "now" ends the old fact.
        await self.execute(
            "UPDATE memories SET status='superseded', superseded_by=?, updated_at=?, "
            "valid_until=COALESCE(valid_until, ?) WHERE id=?",
            (new_id, now, now, old_id),
        )
        await self._refresh_fts_memory(old_id)

    async def reinforce_memory(
        self,
        memory_id: str,
        *,
        confidence: float,
        importance: float,
        source_event_ids: list[str],
        reinforcement_metadata: dict[str, Any] | None = None,
        evidence_type: str = "user_assertion",
        session_id: str | None = None,
        content: str | None = None,
    ) -> Memory | None:
        """Reinforce an existing memory, optionally refining its wording.

        Refine semantics (issue #34): passing ``content`` replaces the stored
        wording in place; the memory id, observation chain, and validity window
        are preserved. A replayed refine (all source events already attached)
        converges content ONLY — no confidence/importance merge, no observation
        row, no ``last_reinforcement`` metadata write: crash-replay convergence,
        not double-counting. The content-only path still bumps ``updated_at``
        and thus advances the memory-state watermark — the normal "a memory was
        written" semantic the session-pin cache already relies on, not a new
        mechanism. Leaving ``content`` None keeps this byte-identical to a plain
        reinforcement.
        """
        memory = await self.get_memory(memory_id)
        if not memory:
            return None

        # observation_count is intended to represent distinct supporting
        # observations, not worker retries. If this exact source interaction has
        # already been attached to the memory, make reinforcement idempotent.
        existing_sources = set(memory.source_event_ids)
        new_source_ids = [
            event_id for event_id in source_event_ids if event_id not in existing_sources
        ]
        # Record the evidence row before the early return so replayed payloads
        # collide on the UNIQUE fingerprint instead of writing anything.
        observed_new = await self._record_observation(
            memory_id,
            evidence_type=evidence_type,
            confidence=memory.confidence,
            source_ids=source_event_ids,
            session_id=session_id,
        )
        if source_event_ids and not new_source_ids:
            if content is not None and content != memory.content:
                # Replayed refine: converge the wording ONLY. No count bump, no
                # confidence/importance merge, no observation row (the
                # fingerprint call above inserted zero).
                await self.execute(
                    "UPDATE memories SET content=?, updated_at=? WHERE id=?",
                    (content, _iso(utc_now()), memory_id),
                )
                await self._refresh_fts_memory(memory_id)
                return await self.get_memory(memory_id)
            return memory

        # Increment gate: observation_count == 1 (creation) + the number of
        # genuinely new observation rows since creation. The fingerprint makes
        # replays insert zero rows, so a reprocessed job never inflates it.
        count = memory.observation_count + (1 if observed_new else 0)
        # More evidence should make confidence converge upward without allowing a
        # single noisy candidate to overwrite established state.
        new_conf = min(1.0, memory.confidence + (confidence - memory.confidence) / count + 0.02)
        new_importance = min(1.0, max(memory.importance, importance) + 0.01)
        metadata = dict(memory.metadata)
        if reinforcement_metadata:
            metadata["last_reinforcement"] = {
                **reinforcement_metadata,
                "at": _iso(utc_now()),
            }
        # Refine in place on the same row: id, observation chain, and validity
        # window untouched. Without a genuine wording change this is exactly the
        # prior reinforcement UPDATE.
        refine = content is not None and content != memory.content
        await self.execute(
            "UPDATE memories SET "
            + ("content=?, " if refine else "")
            + "observation_count=?, confidence=?, importance=?, "
            "metadata_json=?, updated_at=? WHERE id=?",
            (
                *([content] if refine else []),
                count,
                new_conf,
                new_importance,
                json.dumps(metadata, separators=(",", ":")),
                _iso(utc_now()),
                memory_id,
            ),
        )
        for event_id in new_source_ids if source_event_ids else source_event_ids:
            await self.add_memory_source(memory_id, event_id)
        await self._refresh_fts_memory(memory_id)
        return await self.get_memory(memory_id)

    async def touch_memories(self, memory_ids: list[str]) -> None:
        if not memory_ids:
            return
        now = _iso(utc_now())
        placeholders = ",".join("?" for _ in memory_ids)
        await self.execute(
            f"UPDATE memories SET last_accessed_at=? WHERE id IN ({placeholders})",
            tuple([now, *memory_ids]),
        )

    async def memory_state_watermark(self) -> str:
        """Single invalidation watermark for session-pinned compiled blocks.

        Deliberately has NO status filter: archive/supersede bump updated_at on
        every row, so archiving a non-newest memory still moves the watermark
        instead of pinning a block that contains an archived memory forever.
        All stored ISO strings share the +00:00 offset, so the lexicographic MAX
        is also the chronological one. Returns "" when both tables are empty.
        """
        row = await self.fetchone(
            "SELECT MAX(u) AS w FROM ("
            "SELECT updated_at AS u FROM memories "
            "UNION ALL SELECT updated_at AS u FROM topics"
            ") AS w"
        )
        return row["w"] if row and row["w"] is not None else ""

    async def build_retrieval_candidates(
        self,
        *,
        terms: list[str],
        qnorm: str,
        limit: int,
        extra_predicate_sql: str = "",
        extra_params: tuple = (),
    ) -> list[str] | None:
        """SQL candidate arms for N2 candidate-union retrieval.

        Returns deduped candidate memory ids, or None meaning the caller MUST
        full-scan: FTS disabled/erroring, any single arm hitting ``limit``
        rows, or the deduped union exceeding ``limit`` (degeneracy). A
        legitimate empty shortlist is [], never None. The semantic arm lives
        on the retrieval (numpy) side; the caller unions its ids on top.

        ``extra_predicate_sql`` is the N7 eligibility seam (AGENTS invariants
        9-10): when provided it is ANDed verbatim (parenthesized) into EVERY
        arm's WHERE, with ``extra_params`` bound after each arm's own
        qnorm/term params, so a future scope predicate filters eligibility
        BEFORE ranking, never post-ranked results.
        """
        if not self.fts_enabled:
            return None
        guard = f" AND ({extra_predicate_sql})" if extra_predicate_sql else ""
        candidates: list[str] = []

        # Arm (a): FTS5 MATCH over ALL query tokens, reusing fts_memory_ids'
        # per-term sanitize-then-quote approach (quote chars blanked, the
        # remaining fragments quoted as phrases so embedded operator chars
        # cannot break the query or alter matching semantics; a fragment-less
        # term is skipped, not fatal). Joined back to memories so status and
        # the eligibility seam filter before ranking. The +0.15 bonus call
        # (fts_memory_ids) stays a separate, byte-identical query.
        fragments: list[str] = []
        for term in terms:
            fragments.extend(term.replace("\"", " ").split())
        if fragments:
            fts_query = " OR ".join(f'"{f}"' for f in fragments)
            try:
                rows = await self.fetchall(
                    "SELECT m.id FROM memories m JOIN memories_fts ON memories_fts.memory_id=m.id"
                    f" WHERE memories_fts MATCH ? AND m.status='active'{guard} LIMIT ?",
                    (fts_query, *extra_params, limit),
                )
            except sqlite3.OperationalError:
                return None
            if len(rows) >= limit:
                return None
            candidates.extend(r["id"] for r in rows)

        # Arm (c): high-authority rows the scorer admits on importance alone
        # with zero lexical/semantic signal (EVIDENCE-DOMINANCE coverage).
        rows = await self.fetchall(
            "SELECT m.id FROM memories m WHERE m.status='active'"
            " AND m.memory_type IN ('goal','decision') AND m.importance >= 0.85"
            f"{guard} LIMIT ?",
            (*extra_params, limit),
        )
        if len(rows) >= limit:
            return None
        candidates.extend(r["id"] for r in rows)

        # Arms (d)/(e): phrase window over content, mirrored over topic. A
        # zero-token-intersection gate clear requires SequenceMatcher ratio
        # >= 0.4, forcing max_len <= 4*min_len; measuring on the
        # whitespace-stripped length keeps that derivation sound against
        # ASCII-padded content. The >_PHRASE_MAX_CHARS OR mirrors the
        # prefix-truncation blind spot in lexical_similarity (text.py:49) -
        # rows past 8192 chars are lexical-opaque to the scorer and must
        # always be candidates regardless of the window.
        for col in ("m.content", "m.topic"):
            rows = await self.fetchall(
                f"SELECT m.id FROM memories m WHERE m.status='active'"
                f" AND ({_non_ws_length_sql(col)} <= 4 * LENGTH(?) OR LENGTH({col}) > {_PHRASE_MAX_CHARS})"
                f"{guard} LIMIT ?",
                (qnorm, *extra_params, limit),
            )
            if len(rows) >= limit:
                return None
            candidates.extend(r["id"] for r in rows)

        union = list(dict.fromkeys(candidates))
        if len(union) > limit:
            return None
        return union

    async def fts_memory_ids(self, query: str, limit: int = 100) -> list[str]:
        if not self.fts_enabled or not query.strip():
            return []
        # Use OR semantics to make memory recall broad. Quote-free tokens avoid
        # exposing arbitrary FTS syntax from the caller.
        terms = [t for t in query.replace("\"", " ").split() if t]
        if not terms:
            return []
        fts_query = " OR ".join(f'"{t}"' for t in terms[:20])
        try:
            rows = await self.fetchall(
                "SELECT memory_id FROM memories_fts WHERE memories_fts MATCH ? LIMIT ?",
                (fts_query, limit),
            )
            return [r["memory_id"] for r in rows]
        except sqlite3.OperationalError:
            return []

    async def memory_context_affinity(
        self, memory_ids: list[str], context: RequestContext | None
    ) -> dict[str, tuple[float, float, float]]:
        """Return exact user/project/CWD provenance matches for memories.

        A canonical global memory may have many source events. A match is true
        when *any* supporting event was observed in the current context. This is
        deliberately an affinity signal only; it never filters memory access.
        """

        if not memory_ids or context is None or context.is_empty:
            return {}
        placeholders = ",".join("?" for _ in memory_ids)
        rows = await self.fetchall(
            f"SELECT ms.memory_id, "
            "MAX(CASE WHEN e.user_id=? THEN 1 ELSE 0 END) AS user_match, "
            "MAX(CASE WHEN e.project_id=? THEN 1 ELSE 0 END) AS project_match, "
            "MAX(CASE WHEN e.cwd=? THEN 1 ELSE 0 END) AS cwd_match "
            "FROM memory_sources ms JOIN events e ON e.id=ms.event_id "
            f"WHERE ms.memory_id IN ({placeholders}) GROUP BY ms.memory_id",
            tuple([context.user_id, context.project_id, context.cwd, *memory_ids]),
        )
        return {
            row["memory_id"]: (
                float(row["user_match"] or 0),
                float(row["project_match"] or 0),
                float(row["cwd_match"] or 0),
            )
            for row in rows
        }

    # Embeddings -------------------------------------------------------------
    async def embeddings_watermark(self) -> tuple[str | None, int]:
        """Invalidation watermark for the embedding table alone (N2 todo 5).

        ``(MAX(updated_at), COUNT(*))`` over ``memory_embeddings``. Deliberately
        separate from ``memory_state_watermark``: embedding writes must not move
        that one (compiler.py:136-137), yet the retriever's vector-matrix cache
        must invalidate whenever any vector is inserted or replaced. The COUNT
        term catches a same-timestamp write that leaves MAX unmoved; the
        ``set_embedding`` upsert refreshes ``updated_at`` even on the ON
        CONFLICT path, so a replaced vector always moves MAX. Returns
        ``(None, 0)`` when the table is empty.
        """
        row = await self.fetchone(
            "SELECT MAX(updated_at) AS w, COUNT(*) AS n FROM memory_embeddings"
        )
        return (row["w"], int(row["n"])) if row is not None else (None, 0)

    async def set_embedding(self, memory_id: str, model: str, vector: np.ndarray) -> None:
        arr = np.asarray(vector, dtype=np.float32)
        await self.execute(
            "INSERT INTO memory_embeddings(memory_id, model, dim, vector, updated_at) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(memory_id) DO UPDATE SET model=excluded.model, dim=excluded.dim, "
            "vector=excluded.vector, updated_at=excluded.updated_at",
            (memory_id, model, int(arr.shape[0]), arr.tobytes(), _iso(utc_now())),
        )

    async def get_embeddings(self, memory_ids: list[str] | None = None) -> dict[str, tuple[str, np.ndarray]]:
        if memory_ids:
            placeholders = ",".join("?" for _ in memory_ids)
            rows = await self.fetchall(
                f"SELECT memory_id, model, dim, vector FROM memory_embeddings WHERE memory_id IN ({placeholders})",
                tuple(memory_ids),
            )
        else:
            rows = await self.fetchall("SELECT memory_id, model, dim, vector FROM memory_embeddings")
        result: dict[str, tuple[str, np.ndarray]] = {}
        for row in rows:
            vec = np.frombuffer(row["vector"], dtype=np.float32, count=int(row["dim"])).copy()
            result[row["memory_id"]] = (row["model"], vec)
        return result

    async def vector_backfill_probe(
        self, model: str, cursor: str, limit: int
    ) -> list[str]:
        """Active memory ids with no embedding row for ``model``, past ``cursor``.

        Startup-backfill selector (N2 todo 6): the LEFT JOIN is conditioned on
        ``e.model`` so rows vectorized under a different model count as
        vectorless and heal via the ``set_embedding`` upsert on a model change.
        ``id > cursor ORDER BY id`` copies the event-compression cursor
        pattern; an empty result means the pass is done, not an error.
        """
        rows = await self.fetchall(
            "SELECT m.id FROM memories m"
            " LEFT JOIN memory_embeddings e ON e.memory_id=m.id AND e.model=?"
            " WHERE m.status='active' AND e.memory_id IS NULL AND m.id > ?"
            " ORDER BY m.id LIMIT ?",
            (model, cursor, limit),
        )
        return [row["id"] for row in rows]

    # Topics -----------------------------------------------------------------
    async def upsert_topic(self, summary: TopicSummary) -> None:
        await self.execute(
            "INSERT INTO topics(topic, summary, memory_count, updated_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(topic) DO UPDATE SET summary=excluded.summary, "
            "memory_count=excluded.memory_count, updated_at=excluded.updated_at",
            (summary.topic, summary.summary, summary.memory_count, _iso(summary.updated_at)),
        )

    async def list_topics(
        self, limit: int = 100, before: tuple[str, str] | None = None
    ) -> list[TopicSummary]:
        """Keyset page from a prior last row (updated_at, topic); topic is the tiebreaker."""
        clauses: list[str] = []
        params: list[Any] = []
        if before is not None:
            clauses.append("(updated_at, topic) < (?, ?)")
            params.extend(before)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        rows = await self.fetchall(
            f"SELECT * FROM topics {where} ORDER BY updated_at DESC, topic DESC LIMIT ?",
            tuple(params),
        )
        return [
            TopicSummary(
                topic=r["topic"],
                summary=r["summary"],
                memory_count=int(r["memory_count"]),
                updated_at=_dt(r["updated_at"]),
            )
            for r in rows
        ]

    async def get_topic(self, topic: str) -> TopicSummary | None:
        row = await self.fetchone("SELECT * FROM topics WHERE topic=?", (topic,))
        if not row:
            return None
        return TopicSummary(
            topic=row["topic"],
            summary=row["summary"],
            memory_count=int(row["memory_count"]),
            updated_at=_dt(row["updated_at"]),
        )

    async def list_topic_counts(self) -> list[tuple[str, int, str]]:
        """Active-memory counts per topic: (topic, count, earliest created_at ISO).

        Ordered by count descending then topic ascending — the deterministic
        representative rule shared by learner canonicalization and the startup
        backfill clustering.
        """
        rows = await self.fetchall(
            "SELECT topic, COUNT(*) AS c, MIN(created_at) AS earliest"
            " FROM memories WHERE status='active' GROUP BY topic"
            " ORDER BY c DESC, topic ASC"
        )
        return [(r["topic"], int(r["c"]), str(r["earliest"])) for r in rows]

    async def rename_topics(
        self,
        mapping: dict[str, str],
        *,
        model: str = "",
        debounce_seconds: float = 0.0,
        min_memories: int = 0,
    ) -> int:
        """Retag variant topic slugs to canonical ones in ONE transaction.

        For each variant != canonical pair in the mapping: memories rows are
        retagged (the ``updated_at`` bump is INTENTIONAL — it drives later
        consolidation reconciliation), ``topic_updates`` rows move merge-safely
        (a ``(topic, memory_id)`` PK collision just means the canonical side
        already holds the dirty row), pending/running job payloads have their
        top-level ``$.topic`` rewritten via ``json_set`` — never a blind string
        REPLACE, so content mentioning the slug survives byte-identical — while
        failed/done jobs stay untouched, ``consolidation:last:`` checkpoints
        merge into the canonical key via MIN (oldest wins = most overdue), and
        ``topics`` rows are deleted ONLY for mapping-key topics left with zero
        active memories; survivor counts refresh from the live counts and
        topics absent from the mapping are NEVER touched.

        Canonical topics that actually gained rows AND reach ``min_memories``
        active memories are marked dirty for a summary rebuild (a
        ``refresh_topic_summary`` job is enqueued only when ``model`` is
        given); below-threshold and lost topics are never marked. ``running``
        job rows are rewritten because only the pre-worker startup backfill may
        call this, so any running row is a crashed leftover whose stale payload
        would otherwise requeue and stamp a phantom checkpoint. Idempotent:
        re-applying an already-applied mapping (or ``{}``) writes nothing and
        skips even the post-commit FTS rebuild, which runs once because
        memories_fts indexes ``topic`` and stale variant tokens would poison
        FTS candidate generation. Returns the number of memories rows moved.
        """
        async with self._lock:
            moved = await asyncio.to_thread(
                self._rename_topics_sync,
                mapping,
                model,
                debounce_seconds,
                min_memories,
            )
        if moved and self.fts_enabled:
            # _rebuild_fts_sync commits internally, so it can only run after
            # the rename transaction committed — same to_thread+lock pattern
            # as its startup caller in _initialize_fts.
            async with self._lock:
                await asyncio.to_thread(self._rebuild_fts_sync)
        return moved

    def _rename_topics_sync(
        self,
        mapping: dict[str, str],
        model: str,
        debounce_seconds: float,
        min_memories: int,
    ) -> int:
        assert self._conn is not None
        pairs = [(variant, canonical) for variant, canonical in mapping.items() if variant != canonical]
        if not pairs:
            return 0
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        moved = 0
        gained_by_canonical: dict[str, list[str]] = {}
        self._conn.execute("BEGIN IMMEDIATE")
        for variant, canonical in pairs:
            gained = [
                r["id"]
                for r in self._conn.execute(
                    "SELECT id FROM memories WHERE topic=?", (variant,)
                ).fetchall()
            ]
            if gained:
                self._conn.execute(
                    "UPDATE memories SET topic=?, updated_at=? WHERE topic=?",
                    (canonical, now_iso, variant),
                )
                moved += len(gained)
                gained_by_canonical.setdefault(canonical, []).extend(gained)
            self._conn.execute(
                "INSERT OR IGNORE INTO topic_updates(topic, memory_id, created_at)"
                " SELECT ?, memory_id, created_at FROM topic_updates WHERE topic=?",
                (canonical, variant),
            )
            self._conn.execute(
                "DELETE FROM topic_updates WHERE topic=?", (variant,)
            )
            self._conn.execute(
                "UPDATE jobs SET payload_json=json_set(payload_json, '$.topic', ?)"
                " WHERE status IN ('pending','running')"
                " AND json_extract(payload_json, '$.topic')=?",
                (canonical, variant),
            )
            checkpoint = self._conn.execute(
                "SELECT value FROM meta WHERE key=?",
                (_CONSOLIDATION_META_PREFIX + variant,),
            ).fetchone()
            if checkpoint:
                self._conn.execute(
                    "INSERT INTO meta(key, value) VALUES(?, ?)"
                    " ON CONFLICT(key) DO UPDATE SET value=MIN(meta.value, excluded.value)",
                    (_CONSOLIDATION_META_PREFIX + canonical, checkpoint["value"]),
                )
                self._conn.execute(
                    "DELETE FROM meta WHERE key=?",
                    (_CONSOLIDATION_META_PREFIX + variant,),
                )
        counts = {
            r["topic"]: int(r["c"])
            for r in self._conn.execute(
                "SELECT topic, COUNT(*) AS c FROM memories"
                " WHERE status='active' GROUP BY topic"
            ).fetchall()
        }
        for variant in {v for v, _ in pairs}:
            if not counts.get(variant):
                self._conn.execute("DELETE FROM topics WHERE topic=?", (variant,))
        for canonical in {c for _, c in pairs}:
            self._conn.execute(
                "UPDATE topics SET memory_count=? WHERE topic=? AND memory_count<>?",
                (counts.get(canonical, 0), canonical, counts.get(canonical, 0)),
            )
        threshold = max(1, min_memories)
        for canonical, gained_ids in gained_by_canonical.items():
            if counts.get(canonical, 0) < threshold:
                continue
            for memory_id in dict.fromkeys(gained_ids):
                self._conn.execute(
                    "INSERT INTO topic_updates(topic, memory_id, created_at)"
                    " VALUES(?, ?, ?)"
                    " ON CONFLICT(topic, memory_id) DO UPDATE SET created_at=excluded.created_at",
                    (canonical, memory_id, now_iso),
                )
            if not model:
                continue
            dirty_row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM topic_updates WHERE topic=?", (canonical,)
            ).fetchone()
            dirty = int(dirty_row["n"]) if dirty_row else 0
            due = (
                now
                if dirty >= threshold
                else datetime.fromtimestamp(now.timestamp() + max(0.0, debounce_seconds), timezone.utc)
            )
            self._ensure_topic_summary_job_sync(canonical, model, due)
        self._conn.commit()
        return moved

    # Incremental topic-summary dirty state ----------------------------------
    async def mark_topic_dirty(
        self,
        topic: str,
        memory_ids: list[str],
        *,
        model: str,
        debounce_seconds: float,
        update_threshold: int,
    ) -> None:
        if not topic or not memory_ids:
            return
        async with self._lock:
            await asyncio.to_thread(
                self._mark_topic_dirty_sync,
                topic,
                memory_ids,
                model,
                debounce_seconds,
                update_threshold,
            )

    def _mark_topic_dirty_sync(
        self,
        topic: str,
        memory_ids: list[str],
        model: str,
        debounce_seconds: float,
        update_threshold: int,
    ) -> None:
        assert self._conn is not None
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        self._conn.execute("BEGIN IMMEDIATE")
        for memory_id in dict.fromkeys(memory_ids):
            self._conn.execute(
                "INSERT INTO topic_updates(topic, memory_id, created_at) VALUES (?, ?, ?) "
                "ON CONFLICT(topic, memory_id) DO UPDATE SET created_at=excluded.created_at",
                (topic, memory_id, now_iso),
            )
        count_row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM topic_updates WHERE topic=?", (topic,)
        ).fetchone()
        dirty_count = int(count_row["n"]) if count_row else 0
        due = now if dirty_count >= max(1, update_threshold) else datetime.fromtimestamp(
            now.timestamp() + max(0.0, debounce_seconds), timezone.utc
        )
        self._ensure_topic_summary_job_sync(topic, model, due)
        self._conn.commit()

    def _ensure_topic_summary_job_sync(self, topic: str, model: str, due: datetime) -> None:
        assert self._conn is not None
        rows = self._conn.execute(
            "SELECT id, status, payload_json FROM jobs "
            "WHERE job_type='refresh_topic_summary' AND status IN ('pending','running')"
        ).fetchall()
        pending_id: str | None = None
        running = False
        for row in rows:
            try:
                payload = json.loads(row["payload_json"] or "{}")
            except Exception:
                continue
            if payload.get("topic") != topic:
                continue
            if row["status"] == "pending":
                pending_id = row["id"]
                break
            if row["status"] == "running":
                running = True
        payload_json = json.dumps({"topic": topic, "model": model}, separators=(",", ":"))
        if pending_id:
            # Debounce: each new change pushes a not-yet-due summary later,
            # except hitting the update threshold above makes it immediately due.
            self._conn.execute(
                "UPDATE jobs SET payload_json=?, run_after=? WHERE id=?",
                (payload_json, due.isoformat(), pending_id),
            )
            return
        if running:
            # Dirty rows remain. The running job will schedule a follow-up after
            # it clears only the exact update IDs it successfully summarized.
            return
        job_id = new_id("job")
        now_iso = datetime.now(timezone.utc).isoformat()
        self._conn.execute(
            "INSERT INTO jobs(id, job_type, status, payload_json, created_at, run_after, attempts) "
            "VALUES (?, 'refresh_topic_summary', 'pending', ?, ?, ?, 0)",
            (job_id, payload_json, now_iso, due.isoformat()),
        )

    async def ensure_topic_summary_job(
        self,
        topic: str,
        *,
        model: str,
        debounce_seconds: float,
        update_threshold: int,
    ) -> None:
        async with self._lock:
            await asyncio.to_thread(
                self._ensure_topic_summary_job_if_dirty_sync,
                topic,
                model,
                debounce_seconds,
                update_threshold,
            )

    def _ensure_topic_summary_job_if_dirty_sync(
        self,
        topic: str,
        model: str,
        debounce_seconds: float,
        update_threshold: int,
    ) -> None:
        assert self._conn is not None
        self._conn.execute("BEGIN IMMEDIATE")
        row = self._conn.execute(
            "SELECT COUNT(*) AS n FROM topic_updates WHERE topic=?", (topic,)
        ).fetchone()
        count = int(row["n"]) if row else 0
        if count:
            now = datetime.now(timezone.utc)
            due = now if count >= max(1, update_threshold) else datetime.fromtimestamp(
                now.timestamp() + max(0.0, debounce_seconds), timezone.utc
            )
            self._ensure_topic_summary_job_sync(topic, model, due)
        self._conn.commit()

    async def recover_dirty_topic_summary_jobs(
        self,
        *,
        default_model: str = "",
    ) -> int:
        """Requeue dirty topics that have no pending/running summary job.

        Failed summary jobs intentionally leave ``topic_updates`` intact. A code
        upgrade or process restart should therefore be able to resume those
        topics without waiting for another interaction to touch the same topic.
        The most recent summary-job payload is used to recover the model when
        learning.model is not explicitly configured.
        """

        async with self._lock:
            return await asyncio.to_thread(
                self._recover_dirty_topic_summary_jobs_sync, default_model
            )

    def _recover_dirty_topic_summary_jobs_sync(self, default_model: str) -> int:
        assert self._conn is not None
        topics = [
            str(row["topic"])
            for row in self._conn.execute(
                "SELECT DISTINCT topic FROM topic_updates ORDER BY topic"
            ).fetchall()
        ]
        if not topics:
            return 0

        job_rows = self._conn.execute(
            "SELECT status, payload_json, created_at FROM jobs "
            "WHERE job_type='refresh_topic_summary' ORDER BY created_at DESC"
        ).fetchall()
        recovered = 0
        now = datetime.now(timezone.utc)
        self._conn.execute("BEGIN IMMEDIATE")
        for topic in topics:
            model = default_model
            for row in job_rows:
                try:
                    payload = json.loads(row["payload_json"] or "{}")
                except Exception:
                    continue
                if payload.get("topic") != topic:
                    continue
                if not model:
                    model = str(payload.get("model") or "")
                # A pending/running job already owns this topic.
                if row["status"] in {"pending", "running"}:
                    model = ""
                break
            if not model:
                continue
            self._ensure_topic_summary_job_sync(topic, model, now)
            recovered += 1
        self._conn.commit()
        return recovered

    async def get_topic_updates(self, topic: str, limit: int = 24) -> list[tuple[str, str]]:
        rows = await self.fetchall(
            "SELECT memory_id, created_at FROM topic_updates WHERE topic=? ORDER BY created_at LIMIT ?",
            (topic, limit),
        )
        return [(r["memory_id"], r["created_at"]) for r in rows]

    async def clear_topic_updates(self, topic: str, updates: list[tuple[str, str]]) -> None:
        if not updates:
            return
        # Delete only the exact revision that was summarized. If the same memory
        # was reinforced again while the LLM call was running, mark_topic_dirty
        # refreshed created_at and this DELETE intentionally leaves it dirty.
        async with self._lock:
            await asyncio.to_thread(self._clear_topic_updates_sync, topic, updates)

    def _clear_topic_updates_sync(self, topic: str, updates: list[tuple[str, str]]) -> None:
        assert self._conn is not None
        self._conn.execute("BEGIN IMMEDIATE")
        for memory_id, created_at in updates:
            self._conn.execute(
                "DELETE FROM topic_updates WHERE topic=? AND memory_id=? AND created_at=?",
                (topic, memory_id, created_at),
            )
        self._conn.commit()

    async def count_topic_updates(self, topic: str) -> int:
        row = await self.fetchone(
            "SELECT COUNT(*) AS n FROM topic_updates WHERE topic=?", (topic,)
        )
        return int(row["n"]) if row else 0

    # Requests / retrieval audit --------------------------------------------
    async def add_request(
        self,
        request_id: str,
        session_id: str,
        query: str,
        model: str,
        context: RequestContext | None = None,
    ) -> None:
        context = context or RequestContext()
        await self.execute(
            "INSERT INTO requests(id, session_id, user_id, project_id, cwd, query, model, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                request_id,
                session_id,
                context.user_id,
                context.project_id,
                context.cwd,
                query,
                model,
                _iso(utc_now()),
            ),
        )

    async def add_request_memory(
        self, request_id: str, memory_id: str, rank: int, score: float, tokens: int
    ) -> None:
        await self.execute(
            "INSERT OR REPLACE INTO request_memories(request_id, memory_id, rank, score, tokens) "
            "VALUES (?, ?, ?, ?, ?)",
            (request_id, memory_id, rank, score, tokens),
        )

    # Jobs -------------------------------------------------------------------
    async def enqueue_job(self, job_type: str, payload: dict[str, Any]) -> str:
        job_id = new_id("job")
        now = utc_now()
        await self.execute(
            "INSERT INTO jobs(id, job_type, status, payload_json, created_at, run_after, attempts) "
            "VALUES (?, ?, 'pending', ?, ?, ?, 0)",
            (job_id, job_type, json.dumps(payload), _iso(now), _iso(now)),
        )
        return job_id

    async def claim_job(self, *, stale_cutoff: str | None = None) -> dict[str, Any] | None:
        async with self._lock:
            return await asyncio.to_thread(self._claim_job_sync, stale_cutoff)

    def _claim_job_sync(self, stale_cutoff: str | None = None) -> dict[str, Any] | None:
        assert self._conn is not None
        now = datetime.now(timezone.utc).isoformat()
        self._conn.execute("BEGIN IMMEDIATE")
        # The cutoff binds locked_at ONLY; run_after always binds now, so a
        # stale cutoff never delays pending jobs. NULL locked_at on a running
        # row fails closed (NULL < cutoff is NULL) by design: no COALESCE.
        if stale_cutoff is None:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE status='pending' AND run_after<=? ORDER BY created_at LIMIT 1",
                (now,),
            ).fetchone()
        else:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE run_after<=? AND (status='pending' OR "
                "(status='running' AND locked_at<?)) ORDER BY created_at LIMIT 1",
                (now, stale_cutoff),
            ).fetchone()
        if not row:
            self._conn.commit()
            return None
        self._conn.execute(
            "UPDATE jobs SET status='running', attempts=attempts+1, locked_at=? WHERE id=?",
            (now, row["id"]),
        )
        self._conn.commit()
        return {
            "id": row["id"],
            "job_type": row["job_type"],
            "payload": json.loads(row["payload_json"]),
            "attempts": int(row["attempts"]) + 1,
        }

    async def finish_job(self, job_id: str) -> None:
        await self.execute("UPDATE jobs SET status='done', locked_at=NULL WHERE id=?", (job_id,))

    async def fail_job(self, job_id: str, error: str, *, retry: bool, delay_seconds: float = 5.0) -> None:
        if retry:
            run_after = datetime.now(timezone.utc).timestamp() + delay_seconds
            run_dt = datetime.fromtimestamp(run_after, timezone.utc)
            await self.execute(
                "UPDATE jobs SET status='pending', last_error=?, run_after=?, locked_at=NULL WHERE id=?",
                (error[:4000], _iso(run_dt), job_id),
            )
        else:
            await self.execute(
                "UPDATE jobs SET status='failed', last_error=?, locked_at=NULL WHERE id=?",
                (error[:4000], job_id),
            )

    async def purge_done_jobs(self, retention_days: int = _DONE_JOB_RETENTION_DAYS) -> int:
        """Delete ``done`` job rows older than the retention window; return rowcount.

        The cutoff reuses ``_iso`` so the bound has the identical tz-aware
        shape jobs.created_at is written with, keeping the TEXT ``<``
        chronological. Purging a done ``refresh_topic_summary`` row can drop
        the model-hint row that ``_recover_dirty_topic_summary_jobs_sync``
        reads as a fallback (its done-row scan), so with ``learning.model``
        unset a dirty topic degrades to requeueing only on a later
        interaction — accepted. Startup ordering is safe by construction:
        that recovery runs inside ``build_runtime``, before any lifespan
        maintenance task can purge.
        """

        cutoff = _iso(utc_now() - timedelta(days=retention_days))
        return await self.execute(
            "DELETE FROM jobs WHERE status='done' AND created_at < ?", (cutoff,)
        )

    async def recover_interrupted_jobs(self) -> int:
        """Requeue every ``running`` job row.

        All ``running`` rows are orphans when this is called: the call site is
        ``build_runtime``, which fully completes before ``LearningWorker.start()``
        creates its task, so no worker can hold one of these locks yet. ``attempts``
        and ``run_after`` stay untouched — the poison-loop ceiling of
        ``learning.max_attempts`` and any retry backoff must survive the restart,
        and the old ``run_after`` is already due.
        """

        async with self._lock:
            return await asyncio.to_thread(self._recover_interrupted_jobs_sync)

    def _recover_interrupted_jobs_sync(self) -> int:
        assert self._conn is not None
        self._conn.execute("BEGIN IMMEDIATE")
        cursor = self._conn.execute(
            "UPDATE jobs SET status='pending', locked_at=NULL, "
            "last_error='interrupted mid-flight; requeued after restart' "
            "WHERE status='running'"
        )
        self._conn.commit()
        return cursor.rowcount

    # Periodic consolidation --------------------------------------------------
    async def get_meta_value(self, key: str) -> str | None:
        row = await self.fetchone("SELECT value FROM meta WHERE key=?", (key,))
        return str(row["value"]) if row else None

    async def set_meta_value(self, key: str, value: str) -> None:
        await self.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?)"
            " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    async def increment_meta_value(self, key: str) -> int:
        """Increment an integer meta counter in one statement; return the new value.

        For diagnostic counters only (e.g. ``episodic_skips_total``). SQLite
        CAST semantics mean a non-integer seed reads as 0 before the +1.
        """

        await self.execute(
            "INSERT INTO meta(key, value) VALUES(?, '1')"
            " ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1",
            (key,),
        )
        row = await self.fetchone("SELECT value FROM meta WHERE key=?", (key,))
        return int(row["value"]) if row else 0

    # Diagnostics (GET /status read side) --------------------------------------
    async def get_store_stats(self, window_days: int = 7) -> dict[str, Any]:
        """Aggregate the active memory store for read-only diagnostics.

        Plain GROUP BY/COUNT scans over the bounded memories table; no new
        indexes. ``episodic_share`` is rounded to 2 decimals and is 0.0 for
        an empty store (no ZeroDivision).
        """

        cutoff = _iso(utc_now() - timedelta(days=window_days))
        by_type = {
            str(row["memory_type"]): int(row["n"])
            for row in await self.fetchall(
                "SELECT memory_type, COUNT(*) AS n FROM memories"
                " WHERE status='active' GROUP BY memory_type"
            )
        }
        active_total = sum(by_type.values())
        row = await self.fetchone(
            "SELECT COUNT(DISTINCT topic) AS topics,"
            " SUM(CASE WHEN created_at>=? THEN 1 ELSE 0 END) AS created_7d"
            " FROM memories WHERE status='active'",
            (cutoff,),
        )
        return {
            "active_total": active_total,
            "active_by_type": by_type,
            "active_topics": int(row["topics"] or 0),
            "episodic_share": (
                round(by_type.get("episodic", 0) / active_total, 2) if active_total else 0.0
            ),
            "created_7d": int(row["created_7d"] or 0),
        }

    async def get_job_status_counts(self) -> dict[str, int]:
        """Counts of jobs grouped by status (pending/running/failed exposed)."""

        return {
            str(row["status"]): int(row["n"])
            for row in await self.fetchall(
                "SELECT status, COUNT(*) AS n FROM jobs GROUP BY status"
            )
        }

    async def get_consolidation_stats(self, window_days: int = 7) -> dict[str, Any]:
        """consolidation.pass event aggregates inside the window via json_extract."""

        cutoff = _iso(utc_now() - timedelta(days=window_days))
        row = await self.fetchone(
            "SELECT COUNT(*) AS passes,"
            " COALESCE(SUM(json_extract(metadata_json,'$.no_op')), 0) AS no_ops,"
            " COALESCE(SUM(json_extract(metadata_json,'$.merged')), 0) AS merges"
            " FROM events"
            " WHERE event_type='consolidation.pass' AND created_at>=?",
            (cutoff,),
        )
        return {
            "passes": int(row["passes"]),
            "no_ops": int(row["no_ops"]),
            "merges": int(row["merges"]),
        }

    async def list_active_topic_memories_oldest(
        self, topic: str, limit: int = 100
    ) -> list[Memory]:
        """Oldest-first topic page; rotated processing moves survivors out of the window."""
        rows = await self.fetchall(
            "SELECT * FROM memories WHERE status='active' AND topic=?"
            " ORDER BY updated_at ASC, id ASC LIMIT ?",
            (topic, limit),
        )
        return await self._rows_to_memories(rows)

    async def count_active_topic_memories_updated_since(
        self, topic: str, since_iso: str
    ) -> int:
        row = await self.fetchone(
            "SELECT COUNT(*) AS n FROM memories"
            " WHERE status='active' AND topic=? AND (created_at > ? OR updated_at > ?)",
            (topic, since_iso, since_iso),
        )
        return int(row["n"]) if row else 0

    async def ensure_consolidation_jobs(
        self,
        interval_seconds: float,
        batch_cap: int,
        model: str,
        min_changed: int = 0,
    ) -> int:
        """Enqueue due consolidate_topic jobs; at most batch_cap per sweep.

        Due means the topic has active memories, no pending/running
        consolidate_topic job, no checkpoint newer than now-interval, and at
        least min_changed memories changed since its checkpoint (0 = no churn
        floor). Topics with no checkpoint compare against the epoch, so their
        churn is the lifetime active count. Due topics are ranked by churn
        descending (most-changed first, using the same created/updated-since-
        checkpoint formula as count_active_topic_memories_updated_since), ties
        broken alphabetically.
        """
        async with self._lock:
            return await asyncio.to_thread(
                self._ensure_consolidation_jobs_sync,
                interval_seconds,
                batch_cap,
                model,
                min_changed,
            )

    def _ensure_consolidation_jobs_sync(
        self,
        interval_seconds: float,
        batch_cap: int,
        model: str,
        min_changed: int = 0,
    ) -> int:
        assert self._conn is not None
        now = datetime.now(timezone.utc)
        cutoff = (now - timedelta(seconds=max(0.0, interval_seconds))).isoformat()
        now_iso = now.isoformat()
        self._conn.execute("BEGIN IMMEDIATE")
        rows = self._conn.execute(
            "SELECT topic FROM ("
            " SELECT m.topic AS topic,"
            " SUM(CASE WHEN m.created_at > COALESCE(mt.value, ?)"
            " OR m.updated_at > COALESCE(mt.value, ?)"
            " THEN 1 ELSE 0 END) AS churn"
            " FROM memories m"
            " LEFT JOIN jobs j ON j.job_type='consolidate_topic'"
            " AND j.status IN ('pending','running')"
            " AND json_extract(j.payload_json, '$.topic') = m.topic"
            " LEFT JOIN meta mt ON mt.key = ? || m.topic"
            " WHERE m.status='active' AND j.id IS NULL"
            " AND (mt.key IS NULL OR mt.value <= ?)"
            " GROUP BY m.topic HAVING churn >= ?"
            " ORDER BY churn DESC, m.topic LIMIT ?)",
            (_CONSOLIDATION_EPOCH, _CONSOLIDATION_EPOCH,
             _CONSOLIDATION_META_PREFIX, cutoff, min_changed, batch_cap),
        ).fetchall()
        enqueued = 0
        for row in rows:
            self._conn.execute(
                "INSERT INTO jobs(id, job_type, status, payload_json, created_at, run_after, attempts) "
                "VALUES (?, 'consolidate_topic', 'pending', ?, ?, ?, 0)",
                (
                    new_id("job"),
                    json.dumps({"topic": row["topic"], "model": model}, separators=(",", ":")),
                    now_iso,
                    now_iso,
                ),
            )
            enqueued += 1
        self._conn.commit()
        return enqueued

    # Periodic episodic retirement --------------------------------------------
    async def retire_stale_episodic(self, cutoff_iso: str, limit: int) -> list[tuple[str, str]]:
        """Archive aged, never-reinforced episodic rows in one bounded batch.

        Deterministic maintenance (invariant 2): no LLM involvement. The window
        is the complement of the learner's episodic duplicate-skip recency
        guard for observation_count < 2 rows: active episodic memories whose
        updated_at AND (last_accessed_at or created_at) both fall at or before
        the cutoff. The COALESCE is load-bearing — never-injected rows have
        last_accessed_at NULL, and a bare last_accessed_at comparison would
        silently exclude exactly the never-accessed cohort this retires.
        Returns the (id, topic) pairs archived so the caller can mark topics
        dirty.
        """
        async with self._lock:
            return await asyncio.to_thread(
                self._retire_stale_episodic_sync, cutoff_iso, limit
            )

    def _retire_stale_episodic_sync(
        self, cutoff_iso: str, limit: int
    ) -> list[tuple[str, str]]:
        assert self._conn is not None
        self._conn.execute("BEGIN IMMEDIATE")
        rows = self._conn.execute(
            "SELECT id, topic FROM memories"
            " WHERE status='active' AND memory_type='episodic'"
            " AND observation_count < 2"
            " AND updated_at <= ? AND COALESCE(last_accessed_at, created_at) <= ?"
            " LIMIT ?",
            (cutoff_iso, cutoff_iso, limit),
        ).fetchall()
        if not rows:
            self._conn.commit()
            return []
        ids = [str(row["id"]) for row in rows]
        placeholders = ",".join("?" for _ in ids)
        self._conn.execute(
            f"UPDATE memories SET status='archived', updated_at=? WHERE id IN ({placeholders})",
            (_iso(utc_now()), *ids),
        )
        if self.fts_enabled:
            # Mirrors archive_memory's FTS semantics (it refreshes by removing
            # non-active rows); inlined as a delete so the whole batch stays in
            # this one transaction, and archived rows can never re-enter FTS.
            for memory_id in ids:
                self._conn.execute(
                    "DELETE FROM memories_fts WHERE memory_id=?", (memory_id,)
                )
        self._conn.commit()
        return [(str(row["id"]), str(row["topic"])) for row in rows]
