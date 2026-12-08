"""Evidence-row session provenance: learner threading + startup backfill.

``memory_observations.session_id`` is the episode key the roadmap N4 evidence
feature counts over. Two halves keep it populated: the learner carries the
learn_interaction payload's session onto every observation it writes, and a
one-time startup backfill attributes rows written before that threading existed
from their linked source events. Out-of-band writers (manual admin creates,
consolidation passes) stay NULL on purpose: no session exists to attribute, and
the feature counts such rows as one episode each via
``COALESCE(session_id, observation id)``.
"""

import json
import sqlite3
import tempfile
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

from infinitum.app import create_app
from infinitum.config import AppConfig
from infinitum.database import Database
from infinitum.embeddings import EmbeddingClient
from infinitum.learning import MemoryLearner
from infinitum.models import Event, Memory, MemoryCandidate, ScoredMemory
from infinitum.retrieval import MemoryRetriever
from infinitum.runtime import backfill_observation_sessions, build_runtime
from infinitum.upstream import UpstreamClient

LEARN_SESSION = "ses_learn"
EARLY = "2020-01-01T00:00:00+00:00"
LATE = "2024-01-01T00:00:00+00:00"


async def _learner(tmp: str):
    cfg = AppConfig()
    cfg.memory.database_path = f"{tmp}/runtime.db"
    db = Database(cfg.memory.database_path)
    await db.connect()
    embeddings = EmbeddingClient(cfg.embeddings)
    upstream = UpstreamClient(cfg)
    retriever = MemoryRetriever(db, embeddings, cfg)
    learner = MemoryLearner(db, retriever, embeddings, upstream, cfg)
    return cfg, db, embeddings, upstream, learner


async def _db(tmp: str) -> Database:
    db = Database(f"{tmp}/runtime.db")
    await db.connect()
    return db


async def _add_event(db: Database, session_id: str, content: str) -> Event:
    event = Event(session_id=session_id, event_type="message.user", role="user", content=content)
    await db.add_event(event)
    return event


async def _sessions_of(db: Database, memory_id: str) -> list[str | None]:
    rows = await db.fetchall(
        "SELECT session_id FROM memory_observations WHERE memory_id=? ORDER BY observed_at, id",
        (memory_id,),
    )
    return [row["session_id"] for row in rows]


def _envelope(candidates: list[dict]) -> dict:
    return {
        "choices": [
            {
                "finish_reason": "stop",
                "message": {
                    "role": "assistant",
                    "content": json.dumps({"memories": candidates}),
                    "tool_calls": None,
                },
            }
        ]
    }


def _payload(source_ids: list[str], session_id: str | None = LEARN_SESSION) -> dict:
    payload = {
        "request_id": "req_1",
        "model": "memory-model",
        "user_text": "We standardized on pg17 for the primary database.",
        "assistant_text": "Noted: pg17 is the primary database.",
        "source_event_ids": source_ids,
        "request_context": {},
    }
    if session_id is not None:
        payload["session_id"] = session_id
    return payload


# --- A: learner threading --------------------------------------------------


async def test_learn_create_path_observation_carries_payload_session_id():
    with tempfile.TemporaryDirectory() as tmp:
        _cfg, db, embeddings, upstream, learner = await _learner(tmp)
        try:
            event = await _add_event(db, "s1", "we standardized on pg17")
            learner.retriever.search = AsyncMock(return_value=[])
            upstream.learning_chat_completion = AsyncMock(
                return_value=_envelope(
                    [
                        {
                            "memory_type": "decision",
                            "topic": "database",
                            "content": "the primary database is pg17",
                            "importance": 0.7,
                            "confidence": 0.8,
                            "operation_hint": "new",
                        }
                    ]
                )
            )
            await learner.learn(_payload([event.id]))

            rows = await db.fetchall("SELECT memory_id, session_id FROM memory_observations")
            assert len(rows) == 1
            assert rows[0]["session_id"] == LEARN_SESSION
        finally:
            await upstream.close()
            await embeddings.close()
            await db.close()


async def test_learn_reinforce_and_refine_paths_carry_payload_session_id():
    """Both reinforcement call sites (:402 plain, :602 refine) are threaded."""

    with tempfile.TemporaryDirectory() as tmp:
        _cfg, db, embeddings, upstream, learner = await _learner(tmp)
        try:
            seed_event = await _add_event(db, "s1", "we use postgres for the primary db")
            seed = await db.create_memory(
                Memory(
                    memory_type="fact",
                    topic="database",
                    content="we use postgres for the primary db",
                    source_event_ids=[seed_event.id],
                )
            )
            # Seed observation keeps the deliberate-NULL default (direct db call).
            assert await _sessions_of(db, seed.id) == [None]

            scored = [
                ScoredMemory(
                    memory=seed,
                    score=0.8,
                    semantic_score=0.95,
                    lexical_score=0.9,
                    topic_score=0.9,
                    freshness_score=1.0,
                )
            ]
            e2 = await _add_event(db, "s2", "postgres is still our primary db")
            learner.retriever.search = AsyncMock(return_value=scored)
            upstream.learning_chat_completion = AsyncMock(
                return_value=_envelope(
                    [
                        {
                            "memory_type": "fact",
                            "topic": "database",
                            "content": "we use postgres for the primary db",
                            "importance": 0.6,
                            "confidence": 0.9,
                            "operation_hint": "reinforce",
                            "reinforces_memory_id": seed.id,
                        }
                    ]
                )
            )
            await learner.learn(_payload([e2.id]))
            assert await _sessions_of(db, seed.id) == [None, LEARN_SESSION]

            # Unmarked single-target supersede -> refine in place (:602).
            e3 = await _add_event(db, "s3", "postgres 17 is our primary db now")
            upstream.learning_chat_completion = AsyncMock(
                return_value=_envelope(
                    [
                        {
                            "memory_type": "fact",
                            "topic": "database",
                            "content": "postgres 17 is our primary db now",
                            "importance": 0.6,
                            "confidence": 0.9,
                            "operation_hint": "supersede",
                            "supersedes_memory_ids": [seed.id],
                            "explicit_correction": False,
                        }
                    ]
                )
            )
            await learner.learn(_payload([e3.id]))
            assert (await db.get_memory(seed.id)).status == "active"
            assert await _sessions_of(db, seed.id) == [None, LEARN_SESSION, LEARN_SESSION]
        finally:
            await upstream.close()
            await embeddings.close()
            await db.close()


async def test_apply_without_session_id_keeps_prior_null_attribution():
    """Backward compat: payloads/paths with no session must not fail or guess."""

    with tempfile.TemporaryDirectory() as tmp:
        _cfg, db, embeddings, upstream, learner = await _learner(tmp)
        try:
            event = await _add_event(db, "s1", "staging runs in eu-central-1")
            learner.retriever.search = AsyncMock(return_value=[])
            candidate = MemoryCandidate(topic="regions", content="staging runs in eu-central-1")
            affected = await learner._apply(candidate, [event.id], set())
            assert await _sessions_of(db, next(iter(affected))) == [None]

            affected2 = await learner._apply(
                MemoryCandidate(topic="regions", content="staging runs in eu-central-1 again"),
                [],
                set(),
                session_id="ses_explicit",
            )
            assert await _sessions_of(db, next(iter(affected2))) == ["ses_explicit"]
        finally:
            await upstream.close()
            await embeddings.close()
            await db.close()


async def test_learn_payload_without_session_id_still_learns_with_null_observation():
    with tempfile.TemporaryDirectory() as tmp:
        _cfg, db, embeddings, upstream, learner = await _learner(tmp)
        try:
            event = await _add_event(db, "s1", "we ship fortnightly on tuesdays")
            learner.retriever.search = AsyncMock(return_value=[])
            upstream.learning_chat_completion = AsyncMock(
                return_value=_envelope(
                    [
                        {
                            "memory_type": "procedure",
                            "topic": "releases",
                            "content": "releases ship fortnightly on tuesdays",
                            "importance": 0.5,
                            "confidence": 0.7,
                            "operation_hint": "new",
                        }
                    ]
                )
            )
            await learner.learn(_payload([event.id], session_id=None))

            rows = await db.fetchall("SELECT session_id FROM memory_observations")
            assert [row["session_id"] for row in rows] == [None]
        finally:
            await upstream.close()
            await embeddings.close()
            await db.close()


async def test_manual_admin_observation_stays_deliberately_null():
    with tempfile.TemporaryDirectory() as tmp:
        cfg = AppConfig()
        cfg.memory.database_path = f"{tmp}/runtime.db"
        cfg.learning.enabled = False
        with TestClient(create_app(cfg)) as client:
            response = client.post("/memory", json={"content": "Backups run nightly at 03:00."})
            assert response.status_code == 200
            memory_id = response.json()["id"]
            rows = await client.app.state.runtime.db.fetchall(
                "SELECT session_id, evidence_type FROM memory_observations WHERE memory_id=?",
                (memory_id,),
            )
        assert [row["evidence_type"] for row in rows] == ["manual_admin"]
        assert [row["session_id"] for row in rows] == [None]


# --- B: startup backfill ---------------------------------------------------


async def _seed_null_sessions(db: Database) -> dict[str, str]:
    """Three observations with NULL sessions: two linked (one to two events),
    one linkless. Returns {memory_id: expected_session_id}."""
    early = await _add_event(db, "ses_early", "we chose postgres for the primary db")
    late = await _add_event(db, "ses_late", "postgres is our primary db")
    await db.execute("UPDATE events SET created_at=? WHERE id=?", (EARLY, early.id))
    await db.execute("UPDATE events SET created_at=? WHERE id=?", (LATE, late.id))
    lone = await _add_event(db, "ses_lone", "staging runs in eu-central-1")
    await db.execute("UPDATE events SET created_at=? WHERE id=?", (LATE, lone.id))

    two_sources = await db.create_memory(
        Memory(
            memory_type="fact",
            topic="database",
            content="we use postgres for the primary db",
            source_event_ids=[late.id, early.id],
        )
    )
    one_source = await db.create_memory(
        Memory(
            memory_type="fact",
            topic="regions",
            content="staging runs in eu-central-1",
            source_event_ids=[lone.id],
        )
    )
    linkless = await db.create_memory(Memory(memory_type="fact", topic="misc", content="orphan"))

    assert await _sessions_of(db, two_sources.id) == [None]
    assert await _sessions_of(db, one_source.id) == [None]
    assert await _sessions_of(db, linkless.id) == [None]
    return {
        two_sources.id: "ses_early",  # earliest linked event wins, not insert order
        one_source.id: "ses_lone",
        linkless.id: None,  # no evidence to attribute from: stays NULL
    }


async def _session_map(db: Database) -> dict[str, str | None]:
    rows = await db.fetchall("SELECT id, session_id FROM memory_observations ORDER BY id")
    return {row["id"]: row["session_id"] for row in rows}


async def test_backfill_attributes_rows_from_their_earliest_source_event():
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            expected = await _seed_null_sessions(db)
            before = await _session_map(db)

            filled = await backfill_observation_sessions(db)

            after = await _session_map(db)
            assert filled == len([s for s in expected.values() if s is not None])
            assert sorted(after) == sorted(before)
            by_memory = {
                row["memory_id"]: row["session_id"]
                for row in await db.fetchall(
                    "SELECT memory_id, session_id FROM memory_observations"
                )
            }
            assert by_memory == expected
            assert await db.get_meta_value("observation_session_backfill_done") == "1"

            # A second pass writes zero rows: the WHERE guard excludes everything.
            assert await db.backfill_observation_session_ids() == 0
            assert await _session_map(db) == after
        finally:
            await db.close()


async def test_backfill_is_data_only_and_never_touches_events_or_memories():
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            await _seed_null_sessions(db)
            events_before = await db.fetchall("SELECT * FROM events ORDER BY id")
            memories_before = await db.fetchall(
                "SELECT id, updated_at, created_at, observation_count FROM memories ORDER BY id"
            )

            await backfill_observation_sessions(db)

            assert await db.fetchall("SELECT * FROM events ORDER BY id") == events_before
            assert await db.fetchall(
                "SELECT id, updated_at, created_at, observation_count FROM memories ORDER BY id"
            ) == memories_before
        finally:
            await db.close()


async def test_backfill_breaks_created_at_ties_by_event_id():
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            a = await _add_event(db, "ses_a", "first evidence")
            b = await _add_event(db, "ses_b", "second evidence")
            await db.execute(
                "UPDATE events SET created_at=? WHERE id IN (?,?)", (EARLY, a.id, b.id)
            )
            memory = await db.create_memory(
                Memory(
                    memory_type="fact",
                    topic="tie",
                    content="two same-instant sources",
                    source_event_ids=[a.id, b.id],
                )
            )

            await backfill_observation_sessions(db)

            expected = "ses_a" if a.id < b.id else "ses_b"
            assert await _sessions_of(db, memory.id) == [expected]
        finally:
            await db.close()


async def test_backfill_is_no_op_on_a_fully_attributed_store():
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            event = await _add_event(db, "s1", "we use uuid7 identifiers")
            memory = await db.create_memory(
                Memory(
                    memory_type="fact",
                    topic="identifiers",
                    content="the project uses uuid7 identifiers",
                    source_event_ids=[event.id],
                ),
                session_id="ses_threaded",
            )
            before = await _session_map(db)

            assert await db.backfill_observation_session_ids() == 0
            assert await _session_map(db) == before
            assert await _sessions_of(db, memory.id) == ["ses_threaded"]
        finally:
            await db.close()


def _dump(path: str) -> dict[str, list[str]]:
    """Whole-database snapshot (FTS shadow tables excluded) as sorted reprs."""
    conn = sqlite3.connect(path)
    tables = [
        r[0]
        for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
            " AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%_fts%'"
        ).fetchall()
    ]
    out = {t: sorted(repr(r) for r in conn.execute(f'SELECT * FROM "{t}"').fetchall()) for t in tables}
    conn.close()
    return out


async def test_second_build_runtime_and_crash_resume_write_zero_rows():
    with tempfile.TemporaryDirectory() as tmp:
        path = f"{tmp}/runtime.db"
        cfg = AppConfig()
        cfg.memory.database_path = path
        db = Database(path)
        await db.connect()
        expected = await _seed_null_sessions(db)
        await db.close()

        runtime = await build_runtime(cfg)
        await runtime.db.close()
        dump_after_first = _dump(path)
        assert repr(("observation_session_backfill_done", "1")) in dump_after_first["meta"]

        runtime2 = await build_runtime(cfg)  # done-flag short-circuit
        await runtime2.db.close()
        assert _dump(path) == dump_after_first

        db = Database(path)
        await db.connect()
        by_memory = {
            row["memory_id"]: row["session_id"]
            for row in await db.fetchall("SELECT memory_id, session_id FROM memory_observations")
        }
        assert by_memory == expected

        # Crash-resume: the stamp is written last, so losing it re-runs the whole
        # pass; the session_id IS NULL guard makes that re-run write zero rows.
        await db.execute("DELETE FROM meta WHERE key='observation_session_backfill_done'")
        await backfill_observation_sessions(db)
        await db.close()
        assert _dump(path) == dump_after_first
