"""Cross-check the opt-in Go consolidation worker on isolated stores and loopback HTTP."""

import argparse
import asyncio
import contextlib
import json
import sqlite3
import struct
import threading
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, patch

from infinitum.config import AppConfig
from infinitum.consolidation import MemoryConsolidator
from infinitum.database import Database
from infinitum.models import Event, Memory

from . import learning as L
from .compare import require
from .reference import verify

TOPIC = "juniper-deployment"
MODEL = "scripted-consolidator"
A = "The team decided to use SQLite for persistence"
B = "The analytics pipeline runs on the spark cluster every night"
CANON = "Juniper uses SQLite for persistence."
STATEMENTS = [A, A + " layer", B, B + " at midnight"]
CHOICES = [
    dict(cluster_id=0, survivor_id="mem-a", canonical_content=CANON, conflict=False),
    dict(cluster_id=1, survivor_id="mem-c", canonical_content="", conflict=True),
]


def response(entries):
    return L.text_answer(json.dumps({"clusters": entries}))


async def seed(path, texts=STATEMENTS):
    db = Database(str(path))
    await db.connect()
    try:
        for i, text in enumerate(texts):
            key = chr(97+i)
            at = L.CLOCK - timedelta(days=2, minutes=20-i)
            event = Event(id=f"evt-{key}", session_id=f"session-{key}", event_type="message.user",
                          role="user", content=text, created_at=at)
            await db.add_event(event)
            await db.create_memory(Memory(id=f"mem-{key}", topic=TOPIC, content=text,
                                          created_at=at, updated_at=at, source_event_ids=[event.id]),
                                   session_id=event.session_id)
    finally:
        await db.close()
    return path


async def reference(path):
    db = Database(str(path))
    await db.connect()
    try:
        cfg = AppConfig()
        cfg.learning.consolidation_min_changed_memories = 2
        upstream = AsyncMock()
        upstream.learning_chat_completion.return_value = response(CHOICES)
        with patch("infinitum.database.utc_now", return_value=L.CLOCK), \
                patch("infinitum.consolidation.utc_now", return_value=L.CLOCK):
            result = await MemoryConsolidator(db, upstream, cfg).consolidate_topic(TOPIC, MODEL)
        require(result["merged"] == result["conflicts"] == 1 and result["clusters"] == 2, str(result))
        upstream.learning_chat_completion.assert_awaited_once()
        return upstream.learning_chat_completion.await_args.kwargs["messages"]
    finally:
        await db.close()


class Script(L.Control):
    def __init__(self, *answers):
        super().__init__()
        self.assistant = "Noted."
        self.answers = list(answers)
        self.prompts = []
        self.started = threading.Event()
        self.release = threading.Event()
        self.hold = False

    def consolidate(self, body):
        require(body["model"] == MODEL and body["max_tokens"] == 2048 and not body["stream"], str(body))
        self.prompts.append(body["messages"])
        self.started.set()
        if self.hold and len(self.prompts) == 1:
            require(self.release.wait(20), "provider never released")
        require(self.answers, "unexpected extra proposal")
        return self.answers.pop(0)

    def learn(self, body):
        return L.answer(L.candidate(A, TOPIC, operation_hint="reinforce",
                                    confidence=0.7, reinforces_memory_id="mem-a"))

    def summary(self, body):
        return L.text_answer(CANON)


def serve(binary, tmp, db, script, *, enabled=True, full=False, vectors=False, **overrides):
    class Handler(L.scripted_handler(script)):
        def _answer(self, kind, body):
            if kind == "chat" and "conservative memory consolidator" in body["messages"][0]["content"]:
                return self._json(script.consolidate(body))
            return super()._answer(kind, body)

    flags = [*L.FLAGS, "--learn-evolve", "--job-workers", "2"]
    if enabled:
        flags.append("--consolidate")
    if full:
        flags.extend(["--topic-summaries", "--maintenance"])
    return L.service([binary], tmp, handler=Handler, serve_args=flags, record_db=db,
                     embeddings=L.MODEL if vectors else None, learning={
        "model": MODEL, "consolidation": True, "consolidation_min_changed_memories": 2,
        "upstream_idle_grace_seconds": 0, "poll_interval_seconds": .02, "timeout_seconds": 15,
        "topic_summary_debounce_seconds": 0, "topic_summary_min_memories": 1, **overrides})


def state(port):
    return L.status(port)["jobs"]["consolidation"]


def passed(port, n=1):
    return L.wait_for("committed consolidation", lambda: state(port), lambda x: x["passes"] == n)


def inspect(path):
    """Compare evidence by stable fingerprints and exclude generated observation IDs."""
    with contextlib.closing(sqlite3.connect(path)) as db:
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "integrity check")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "foreign key violation")
        rows = db.execute("SELECT id,status,content,confidence,importance,observation_count,superseded_by,"
                          "valid_until,updated_at,metadata_json FROM memories ORDER BY id")
        memories = [(*r[:-1], json.loads(r[-1])) for r in rows]
        audits = [(k, text, json.loads(meta)) for k, text, meta in db.execute(
            "SELECT event_type,content,metadata_json FROM events WHERE session_id='consolidation' ORDER BY rowid")]
        return dict(memories=memories, audits=audits, sources=db.execute(
            "SELECT memory_id,event_id FROM memory_sources ORDER BY 1,2").fetchall(),
            observations=db.execute(
                "SELECT o.memory_id,o.fingerprint,o.session_id,o.evidence_type,o.evidence_weight,"
                "o.confidence,s.event_id FROM memory_observations o LEFT JOIN memory_observation_sources s "
                "ON o.id=s.observation_id ORDER BY 1,2,7").fetchall(),
            checkpoint=db.execute("SELECT * FROM meta WHERE key LIKE 'consolidation:last:%'").fetchall(),
            fts=db.execute("SELECT memory_id,content FROM memories_fts ORDER BY 1").fetchall())


async def projected_jobs(path, reference):
    # Each Python run owns a fresh copy so an earlier floor cannot block later ones.
    expected = {}
    for floor in (2, 4, 6, 8):
        replica = reference / f"floor-{floor}.db"
        L.copy(path, replica)
        db = Database(str(replica))
        await db.connect()
        try:
            expected[str(floor)] = await db.ensure_consolidation_jobs(
                interval_seconds=604800, batch_cap=2000, model=MODEL, min_changed=floor)
        finally:
            await db.close()
    return expected


def eligibility(binary, tmp):
    # Reproduce the aggregate counts of the trial with invented topic sizes.
    # The distribution among the 210 multi-memory topics is unknown.
    db = asyncio.run(seed(tmp / "fragments.db", []))
    stamp = L.CLOCK.isoformat()
    sizes = [1] * 1331 + [2] * 9 + [3] * 200 + [6]
    with contextlib.closing(sqlite3.connect(db)) as conn, conn:
        conn.executemany(
            "INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at) VALUES(?,'fact',?,?,?,?)",
            ((f"item-{i}-{j}", f"hidden-topic-{i}", "hidden-fact", stamp, stamp)
             for i, size in enumerate(sizes) for j in range(size)))
    expected = asyncio.run(projected_jobs(db, tmp))
    require(expected == {"2": 210, "4": 1, "6": 1, "8": 0}, str(expected))
    script = Script()
    with serve(binary, tmp, db, script, consolidation_min_changed_memories=8) as (port, _):
        stats = L.wait_for("eligibility sweep", lambda: state(port), lambda s: s["sweeps"] > 0)
        report = stats["eligibility"]
        require(report["as_of"] and report["active_memories"] == 1955 and report["topics"] == 1541
                and report["singleton_topics"] == report["one_active_memory"] == 1331
                and report["below_min_changed"] == 210 and report["min_changed"] == 8
                and report["interval_seconds"] == 604800 and report["eligible_now"] == 0
                and report["max_changed_outside_interval_with_multiple_memories"] == 6
                and report["eligible_at_min_changed"] == expected, str(stats))
        require("hidden-" not in json.dumps(L.status(port)), "topic or content leaked into status")
        require(state(port)["eligibility"] == report and not stats["enqueued"], "unexpected selection")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        require(not script.prompts and not conn.execute("SELECT 1 FROM jobs").fetchone(),
                "threshold projections triggered work")
    print("PASS 1,955 synthetic memories, 1,541 topics, no eligible jobs at eight, projections agree with Python")


def compare(binary, tmp):
    db = asyncio.run(seed(tmp / "go.db"))
    ref = tmp / "ref.db"
    L.copy(db, ref)
    messages = asyncio.run(reference(ref))
    script = Script(response(CHOICES))
    with serve(binary, tmp, db, script, full=True) as (port, _):
        stats = passed(port)
        require(stats["merged"] == stats["conflicts"] == 1 and stats["clusters"] == 2, str(stats))
        require(stats["eligibility"]["eligible_now"] == 1 and stats["eligibility"]["active_memories"] == 4,
                "expected the pre-enqueue snapshot to survive completion")
        require(script.prompts == [messages], "proposal prompt differs from Python")
        status = L.status(port)
        require(status["consolidation_enabled"] and status["active_memories"] == 3 and
                status["consolidation_7d"] == {"passes": 1, "no_ops": 0, "merges": 1}, str(status))
        L.wait_for("survivor summary", lambda: L.status(port)["jobs"]["summaries"],
                   lambda x: x["done"] == x["written"] == 1)
    expected, actual = inspect(ref), inspect(db)
    for key in expected:
        require(expected[key] == actual[key], f"{key} differs: {expected[key]} vs {actual[key]}")
    with serve(binary, tmp, db, script) as (port, _):
        stats = L.wait_for("restart sweep", lambda: state(port), lambda x: x["sweeps"] == 1)
        require(stats["eligibility"]["interval"] == 1 and stats["eligibility"]["active_memories"] == 3,
                "restart did not observe the fresh checkpoint")
        require(not stats["enqueued"] and not stats["queue"]["pending"] and len(script.prompts) == 1, str(stats))
    require(inspect(db) == actual, "restart duplicated evidence")
    print("PASS Python prompt, survivor, predecessor, event audits, evidence fingerprints, FTS and checkpoint")


def rotate(binary, tmp):
    db = asyncio.run(seed(tmp / "rotate.db", [*STATEMENTS[:2], "Juniper has an office in Oslo.", *STATEMENTS[2:]]))
    second = dict(CHOICES[0], survivor_id="mem-d", canonical_content=B)
    tool = {"choices": [{"message": {"content": "", "tool_calls": [
        {"function": {"name": "emit", "arguments": json.dumps({"clusters": [second]})}}]}}]}
    script = Script(response(CHOICES[:1]), tool, response([]))
    with serve(binary, tmp, db, script, consolidation_max_memories_per_pass=3) as (port, _):
        stats = passed(port, 3)
        require(stats["merged"] == stats["continuations"] == 2 and stats["no_ops"] == 0, str(stats))
        require(len(script.prompts) == 2 and "mem-d" not in str(script.prompts[0])
                and "mem-d" in str(script.prompts[1]), "bounded rotation failed")
    events = inspect(db)["audits"]
    require([r[2]["changed"] for r in events] == [5, 0, 0], str(events))
    print("PASS oversized topic continued below churn floor, structured reply parsed, empty cluster pass made no call")


def recover(binary, tmp):
    db = asyncio.run(seed(tmp / "recover.db", STATEMENTS[:2]))
    paused = Script(response(CHOICES[:1]))
    paused.hold = True
    try:
        with serve(binary, tmp, db, paused) as (port, _):
            require(paused.started.wait(8) and state(port)["queue"]["running"] == 1, "claim not in flight")
            reply = L.chat(port, "hello", session="quiet", learning="off", memory="off")
            require(reply.status_code == 200, "provider blocked the foreground")
    finally:
        paused.release.set()
    require(not inspect(db)["checkpoint"], "interrupted claim advanced checkpoint")
    script = Script(L.text_answer("invalid"), response(CHOICES[:1]))
    with serve(binary, tmp, db, script, enabled=False) as (port, _):
        status = L.status(port)
        require(not status["consolidation_enabled"] and "consolidation" not in status["jobs"], "YAML opt-in")
    with serve(binary, tmp, db, script) as (port, _):
        stats = passed(port)
        require(stats["queue"]["recovered"] == stats["merged"] == stats["retries"] == 1 and
                not stats["failures"] and len(script.prompts) == 2, str(stats))
    require(len(inspect(db)["audits"]) == 1, "failed attempt left audit or duplicate merge")
    print("PASS foreground remained available, interrupted claim paused then recovered and bad JSON retried once")


def overlap(binary, tmp):
    db = asyncio.run(seed(tmp / "overlap.db", STATEMENTS[:2]))
    script = Script(response(CHOICES[:1]), response(CHOICES[:1]))
    script.hold = True
    with serve(binary, tmp, db, script) as (port, _):
        try:
            require(script.started.wait(8), "missing delayed proposal")
            reply = L.chat(port, A, session="confirmation")
            require(reply.status_code == 200, "confirmation failed")
            L.wait_for("concurrent confirmation", lambda: L.status(port)["jobs"]["learning"],
                       lambda x: x["reinforced"] == 1)
        finally:
            script.release.set()
        stats = passed(port)
        require(stats["stale"] == stats["retries"] == stats["merged"] == 1 and len(script.prompts) == 2, str(stats))
        require("observation_count=2" in str(script.prompts[1]), "retry reused stale page")
    require(len(inspect(db)["audits"]) == 1, "stale answer committed")
    print("PASS overlapping reinforcement rejected stale proposal and retried with updated evidence")


def semantic(binary, tmp):
    db = asyncio.run(seed(tmp / "semantic.db", ["Juniper uses SQLite.", "Local data is in a file."]))
    vector = struct.pack("<8f", 1, 0, 0, 0, 0, 0, 0, 0)
    with contextlib.closing(sqlite3.connect(db)) as conn, conn:
        for key in ("mem-a", "mem-b"):
            conn.execute("INSERT INTO memory_embeddings VALUES(?,?,8,?,?)",
                         (key, L.MODEL, vector, L.CLOCK.isoformat()))
    script = Script(response(CHOICES[:1]))
    with serve(binary, tmp, db, script, full=True, vectors=True) as (port, _):
        stats = passed(port)
        require(stats["merged"] == 1 and len(script.prompts) == 1, str(stats))
        L.wait_for("rewritten survivor backfill", lambda: L.status(port)["jobs"]["maintenance"],
                   lambda m: m["backfill"] == "done" and m["embeddings_backfilled"] == 1)
        require(script.embed_seen == [CANON], str(script.embed_seen))
        require(L.status(port)["active_vectors_by_dimension"] == {"8": 1}, "stale vector coverage")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        stored = dict(conn.execute("SELECT memory_id,vector FROM memory_embeddings"))
        require(stored["mem-a"] != vector and stored["mem-b"] == vector, "wrong vector replaced")
    print("PASS semantic-only cluster used stored vectors and maintenance embedded the rewritten survivor")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory(prefix="infinitum-consolidation-") as directory:
        for check in (eligibility, compare, rotate, semantic, recover, overlap):
            check(args.binary.resolve(), Path(directory))


if __name__ == "__main__":
    main()
