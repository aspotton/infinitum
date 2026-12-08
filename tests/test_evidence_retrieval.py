"""N4: the bounded per-session evidence feature in retrieval ranking.

Covers the contract seams: the aggregate formula (Python-side log1p, per-session
MAX with COALESCE(session_id, observation id)), exact score identity at the
dormant 0.0 weight with the ledger never loaded, corroboration outranking a
single legacy row, replay idempotency through the UNIQUE fingerprint, the
relevance gate never admitting an evidence-only memory, the chunked IN-list
beyond SQLite's 999-variable floor, config round-trip, and scan-path parity at
a nonzero weight.
"""

import inspect
import math
import os
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from infinitum import retrieval as retrieval_mod
from infinitum.config import AppConfig, load_config
from infinitum.database import Database, _EVIDENCE_IN_CHUNK, _evidence_feature
from infinitum.embeddings import EmbeddingClient
from infinitum.models import Event, Memory
from infinitum.retrieval import MemoryRetriever

_PINNED_TS = "2026-12-01T00:00:00+00:00"


async def _db(tmp: str) -> Database:
    db = Database(f"{tmp}/runtime.db")
    await db.connect()
    return db


def _retriever(db: Database, cfg: AppConfig) -> MemoryRetriever:
    return MemoryRetriever(db, EmbeddingClient(cfg.embeddings), cfg)


async def _add_event(db: Database, session_id: str, content: str) -> Event:
    event = Event(session_id=session_id, event_type="message.user", role="user", content=content)
    await db.add_event(event)
    return event


async def _insert_observation(
    db: Database,
    memory_id: str,
    *,
    session_id: str | None,
    evidence_type: str,
    weight: float,
    fingerprint: str,
) -> None:
    await db.execute(
        "INSERT INTO memory_observations(id, memory_id, observed_at, session_id, "
        "evidence_type, evidence_weight, confidence, fingerprint) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            f"obs-{fingerprint[:12]}",
            memory_id,
            _PINNED_TS,
            session_id,
            evidence_type,
            weight,
            0.8,
            fingerprint,
        ),
    )


async def test_feature_formula_is_log_bounded_and_clamped():
    assert _evidence_feature(0.0) == 0.0
    assert _evidence_feature(1.0) == math.log1p(1.0) / math.log1p(8.0) < 1.0
    # Exact clamp at and above saturation; monotone below it.
    assert _evidence_feature(8.0) == 1.0
    assert _evidence_feature(100.0) == 1.0
    values = [_evidence_feature(raw) for raw in (0.5, 1.0, 2.0, 4.0, 7.0, 8.0)]
    assert values == sorted(values)


async def test_corroborated_memory_outranks_single_legacy_row():
    content = "The primary database is postgres with weekly logical backups."
    query = "postgres primary database backups"
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        cfg = AppConfig()
        try:
            # A: the same full-weight evidence across three distinct sessions.
            events_a = [await _add_event(db, f"s{i}", content) for i in (1, 2, 3)]
            mem_a = await db.create_memory(
                Memory(topic="database", content=content, source_event_ids=[events_a[0].id]),
                session_id="s1",
            )
            await db.reinforce_memory(
                mem_a.id, confidence=0.9, importance=0.7,
                source_event_ids=[events_a[1].id], session_id="s2",
            )
            await db.reinforce_memory(
                mem_a.id, confidence=0.9, importance=0.7,
                source_event_ids=[events_a[2].id], session_id="s3",
            )
            # B: one legacy backfill-style row (weight 0.5, no session).
            event_b = await _add_event(db, "s9", content)
            mem_b = await db.create_memory(
                Memory(topic="database", content=content, source_event_ids=[event_b.id])
            )
            await db.execute(
                "UPDATE memory_observations SET session_id=NULL, evidence_type='legacy',"
                " evidence_weight=0.5 WHERE memory_id=?",
                (mem_b.id,),
            )
            # Pin every other scoring input so the two rows tie by construction.
            for memory_id in (mem_a.id, mem_b.id):
                await db.execute(
                    "UPDATE memories SET importance=0.9, confidence=0.9, created_at=?,"
                    " updated_at=? WHERE id=?",
                    (_PINNED_TS, _PINNED_TS, memory_id),
                )
            retriever = _retriever(db, cfg)

            scores = await db.get_evidence_scores([mem_a.id, mem_b.id])
            assert scores[mem_a.id] == _evidence_feature(3.0)
            assert scores[mem_b.id] == _evidence_feature(0.5)
            assert scores[mem_a.id] > scores[mem_b.id]

            # Dormant weight: EXACT equality (not approx) between the two rows.
            assert cfg.retrieval_weights.evidence == 0.0
            results = await retriever.search(query, limit=10)
            by_id = {item.memory.id: item for item in results}
            assert mem_a.id in by_id and mem_b.id in by_id
            assert by_id[mem_a.id].score == by_id[mem_b.id].score
            assert by_id[mem_a.id].evidence_score == 0.0

            cfg.retrieval_weights.evidence = 0.08
            results = await retriever.search(query, limit=10)
            assert results[0].memory.id == mem_a.id
            assert results[0].score > results[1].score
            assert results[0].evidence_score == _evidence_feature(3.0)
            assert results[1].evidence_score == _evidence_feature(0.5)
        finally:
            await db.close()


async def test_replayed_evidence_leaves_feature_unchanged():
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            e1 = await _add_event(db, "s1", "we run the queue on redis seven")
            e2 = await _add_event(db, "s2", "redis is still the queue, verified")
            memory = await db.create_memory(
                Memory(
                    topic="queueing",
                    content="the queue runs on redis",
                    source_event_ids=[e1.id],
                ),
                session_id="s1",
            )
            await db.reinforce_memory(
                memory.id, confidence=0.8, importance=0.6,
                source_event_ids=[e2.id], session_id="s2",
            )
            before = await db.get_evidence_scores([memory.id])
            assert before == {memory.id: _evidence_feature(2.0)}
            # Exact replays of the same payloads collide on the fingerprint.
            await db.reinforce_memory(
                memory.id, confidence=0.8, importance=0.6,
                source_event_ids=[e2.id], session_id="s2",
            )
            await db.reinforce_memory(
                memory.id, confidence=0.8, importance=0.6,
                source_event_ids=[e1.id], session_id="s1",
            )
            after = await db.get_evidence_scores([memory.id])
            assert after == before
            assert len(await db.list_observations(memory.id)) == 2
        finally:
            await db.close()


async def test_same_session_evidence_collapses_to_max_weight():
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            # create_memory records one session-less full-weight observation.
            memory = await db.create_memory(
                Memory(topic="routing", content="ingress uses envoy at the edge")
            )
            await _insert_observation(
                db, memory.id, session_id="sx", evidence_type="user_assertion",
                weight=1.0, fingerprint="fp-a",
            )
            await _insert_observation(
                db, memory.id, session_id="sx", evidence_type="assistant_inference",
                weight=0.5, fingerprint="fp-b",
            )
            await _insert_observation(
                db, memory.id, session_id=None, evidence_type="legacy",
                weight=0.5, fingerprint="fp-c",
            )
            scores = await db.get_evidence_scores([memory.id])
            # 1.0 (own-key creation) + 1.0 (session sx keeps only its MAX)
            # + 0.5 (the session-less legacy row, its own episode).
            assert scores == {memory.id: _evidence_feature(2.5)}
        finally:
            await db.close()


async def test_evidence_never_qualifies_a_zero_signal_memory():
    zero_signal = "We installed new stainless steel sinks in the kitchen last spring."
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        cfg = AppConfig()
        try:
            events = [await _add_event(db, f"k{i}", zero_signal) for i in range(8)]
            memory = await db.create_memory(
                Memory(memory_type="fact", topic="kitchen inventory", content=zero_signal,
                       importance=0.5, confidence=0.95, source_event_ids=[events[0].id]),
                session_id="k0",
            )
            for i, event in enumerate(events[1:], start=1):
                await db.reinforce_memory(
                    memory.id, confidence=0.95, importance=0.5,
                    source_event_ids=[event.id], session_id=f"k{i}",
                )
            assert (await db.get_evidence_scores([memory.id]))[memory.id] == 1.0
            retriever = _retriever(db, cfg)
            # Anti-vacuity: the memory is live and retrievable on its own words.
            own = await retriever.search(zero_signal, limit=10)
            assert memory.id in {item.memory.id for item in own}
            for weight in (0.03, 0.06, 0.10, 0.15, 0.20):
                cfg.retrieval_weights.evidence = weight
                results = await retriever.search("pasta sauce", limit=10)
                assert memory.id not in {item.memory.id for item in results}
        finally:
            await db.close()


async def test_get_evidence_scores_chunks_beyond_the_sqlite_variable_floor():
    assert _EVIDENCE_IN_CHUNK <= 999
    n = 1100
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            ids = []
            for index in range(n):
                memory = await db.create_memory(
                    Memory(topic=f"topic {index}", content=f"fact number {index}"),
                    session_id=f"sess-{index}",
                )
                ids.append(memory.id)
            await _insert_observation(
                db, ids[500], session_id="extra-session", evidence_type="user_assertion",
                weight=1.0, fingerprint="fp-across-chunks",
            )
            scores = await db.get_evidence_scores(ids)
            assert len(scores) == n
            one = _evidence_feature(1.0)
            assert all(value == one for key, value in scores.items() if key != ids[500])
            # A memory living exactly on a chunk boundary still sees both rows.
            assert scores[ids[500]] == _evidence_feature(2.0)
            assert await db.get_evidence_scores([]) == {}
            # Values are chunk-independent: a subset answer equals the full one.
            subset = await db.get_evidence_scores(ids[450:600])
            assert subset == {key: scores[key] for key in ids[450:600]}
        finally:
            await db.close()


def test_evidence_aggregate_sql_is_free_of_math_functions():
    # SQLite log1p does not exist and ln/log are an optional compile feature
    # (log() is base-10 anyway): the transform must stay in _evidence_feature.
    source = inspect.getsource(Database.get_evidence_scores)
    assert not re.search(r"\b(log1p|ln|log)\s*\(", source)
    assert "COALESCE(session_id, id)" in source


def test_evidence_weight_defaults_dormant_and_round_trips():
    cfg = AppConfig()
    assert cfg.retrieval_weights.evidence == 0.0
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "config.yaml"
        path.write_text("retrieval_weights:\n  evidence: 0.08\n")
        loaded = load_config(path)
        assert loaded.retrieval_weights.evidence == 0.08
        os.environ["TEST_EVIDENCE_WEIGHT"] = "0.06"
        env_path = Path(tmp) / "env.yaml"
        env_path.write_text("retrieval_weights:\n  evidence: ${TEST_EVIDENCE_WEIGHT}\n")
        assert load_config(env_path).retrieval_weights.evidence == 0.06
    with pytest.raises(ValidationError):
        AppConfig.model_validate(
            {"retrieval_weights": {
                "semantic": 0, "lexical": 0, "importance": 0, "confidence": 0,
                "freshness": 0, "topic": 0, "evidence": 0,
            }}
        )


async def test_ledger_is_never_loaded_at_the_dormant_weight():
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        cfg = AppConfig()
        try:
            event = await _add_event(db, "s1", "the build artifact lives in s3 bucket infinity")
            await db.create_memory(
                Memory(topic="artifacts", content="the build artifact lives in s3",
                       source_event_ids=[event.id]),
                session_id="s1",
            )
            calls: list[list[str]] = []
            original = db.get_evidence_scores

            async def spy(memory_ids: list[str]) -> dict[str, float]:
                calls.append(memory_ids)
                return await original(memory_ids)

            db.get_evidence_scores = spy
            retriever = _retriever(db, cfg)
            results = await retriever.search("s3 build artifact", limit=10)
            assert results and calls == []
            cfg.retrieval_weights.evidence = 0.08
            await retriever.search("s3 build artifact", limit=10)
            assert len(calls) == 1  # exactly one aggregate load per search
        finally:
            await db.close()


async def test_scan_paths_agree_at_nonzero_evidence_weight(monkeypatch: pytest.MonkeyPatch):
    frozen = datetime.now(UTC)

    class Frozen(datetime):
        @classmethod
        def now(cls, tz=None):  # type: ignore[no-untyped-def]
            return frozen if tz is None else frozen.astimezone(tz)

    monkeypatch.setattr(retrieval_mod, "datetime", Frozen)
    with tempfile.TemporaryDirectory() as tmp:
        db = await _db(tmp)
        try:
            contents = [
                ("gateway", "the api gateway terminates tls at the edge"),
                ("gateway", "edge traffic terminates tls on the api gateway"),
                ("gateway", "tls termination happens at the gateway layer"),
                ("backups", "nightly pgbackman backups run at three am"),
                ("backups", "the cluster ships WAL logs to cold storage"),
            ]
            for index, (topic, content) in enumerate(contents):
                event = await _add_event(db, f"s{index}", content)
                memory = await db.create_memory(
                    Memory(topic=topic, content=content, source_event_ids=[event.id]),
                    session_id=f"s{index}",
                )
                if index in (1, 3):
                    second = await _add_event(db, f"t{index}", content)
                    await db.reinforce_memory(
                        memory.id, confidence=0.8, importance=0.6,
                        source_event_ids=[second.id], session_id=f"t{index}",
                    )
                if index == 2:
                    await _insert_observation(
                        db, memory.id, session_id=None, evidence_type="legacy",
                        weight=0.5, fingerprint=f"fp-parity-{index}",
                    )
            query = "tls gateway edge termination"
            cfg_full = AppConfig()
            cfg_full.memory.full_scan_threshold = 10**9
            cfg_full.retrieval_weights.evidence = 0.08
            cfg_cand = AppConfig()
            cfg_cand.memory.full_scan_threshold = 1
            cfg_cand.retrieval_weights.evidence = 0.08
            fast = _retriever(db, cfg_cand)
            used: list[bool] = []
            original = db.build_retrieval_candidates

            async def arms_probe(**kwargs):
                used.append(True)
                return await original(**kwargs)

            db.build_retrieval_candidates = arms_probe
            fast_results = await fast.search(query, limit=10)
            assert used, "candidate fast path never ran"
            slow_results = await _retriever(db, cfg_full).search(query, limit=10)
            assert fast_results, "fast path returned nothing (vacuous parity)"
            assert [(i.memory.id, i.score) for i in fast_results] == [
                (i.memory.id, i.score) for i in slow_results
            ]
        finally:
            await db.close()
