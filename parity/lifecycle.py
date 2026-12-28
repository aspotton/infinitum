"""Verify opt-in maintenance against Python on disposable copies and loopback providers."""

import argparse
import asyncio
import contextlib
import sqlite3
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from infinitum.database import Database
from infinitum.learning import embedding_backfill_sweep

from . import db_diff
from . import learning as L
from .compare import require
from .reference import verify

CUTOFF = L.CLOCK - timedelta(days=30)
LARGE = "猫" * 2049
PROBE = "Which database do the reports use?"


def serve(binary, tmp, db, control, *, enabled=True, vectors=True, days=30, summaries=False,
          pinned=True, grace=0):
    flags = ["--learn-evolve", "--job-workers", "2"]
    if pinned:
        flags.extend(L.FLAGS)
    if enabled:
        flags.append("--maintenance")
    if summaries:
        flags.append("--topic-summaries")
    control.assistant = "Noted."
    return L.service([binary], tmp, record_db=db, handler=L.scripted_handler(control),
                     embeddings=L.MODEL if vectors else None, serve_args=flags,
                     learning={"upstream_idle_grace_seconds": grace, "poll_interval_seconds": 0.02,
                               "topic_summary_min_memories": 1, "topic_summary_debounce_seconds": 0},
                     extra_config={"memory": {"episodic_retention_days": days}})


def settled(port, backfill="done"):
    return L.wait_for("startup sweeps", lambda: L.status(port)["jobs"]["maintenance"],
                      lambda m: m["cleanup"] == m["compression"] == "done" and m["backfill"] == backfill)


def seed(tmp, name):
    path = L.fresh(tmp, name)
    stamp = CUTOFF.isoformat()
    with contextlib.closing(sqlite3.connect(path)) as db, db:
        for key, n, access in [("retire", 1, None), ("reinforced", 2, None),
                               ("recent", 1, (CUTOFF + timedelta(microseconds=1)).isoformat())]:
            db.execute("INSERT INTO memories(id,memory_type,content,topic,observation_count,"
                       "created_at,updated_at,last_accessed_at) VALUES(?,'episodic',?,'test',?,?,?,?)",
                       (key, "Episode " + key, n, stamp, stamp, access))
            db.execute("INSERT INTO memories_fts(memory_id,content,topic) VALUES(?,?,'test')",
                       (key, "Episode " + key))
        db.execute("INSERT INTO topics VALUES('test','obsolete',3,?)", (stamp,))
        db.execute("UPDATE memory_embeddings SET model='previous' WHERE memory_id='seed-warehouse'")
        for key, text in [("long", LARGE), ("small", LARGE[:-1])]:
            db.execute("INSERT INTO events(id,session_id,event_type,content,created_at) "
                       "VALUES(?,'legacy','message.user',?,?)", (key, text, stamp))
        for key, status in [("go", "done"), ("python", "done"), ("broken", "failed")]:
            db.execute("INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after) "
                       "VALUES(?,'learn_interaction',?,'{}',?,?)", (key, status, stamp, stamp))
            if key != "python":
                db.execute("INSERT INTO meta VALUES(?,'1')", ("go_learn_eligible|" + key,))
    return path


class Provider:
    async def embed(self, text):
        return db_diff._vector(text)


async def decoded(path, reference=False):
    db = Database(str(path))
    await db.connect()
    try:
        if reference:
            retired = await db.retire_stale_episodic(CUTOFF.isoformat(), 200)
            require(retired == [("retire", "test")], f"reference retired {retired}")
            while await db.compress_events_batch():
                pass
            await embedding_backfill_sweep(db, Provider(), db_diff._config(path, 1))
        events = {e.id: e.content for e in await db.list_events(session_id="legacy")}
        require(events == {"long": LARGE, "small": LARGE[:-1]}, "legacy event text changed")
        vectors = {k: (model, v.tobytes()) for k, (model, v) in (await db.get_embeddings()).items()}
        statuses = [tuple(r) for r in await db.fetchall("SELECT id,status FROM memories ORDER BY id")]
        return statuses, events, vectors
    finally:
        await db.close()


def compare(binary, tmp):
    db = seed(tmp, "compare")
    ref = tmp / "reference.db"
    L.copy(db, ref)
    expected = asyncio.run(decoded(ref, reference=True))
    script = L.Control()
    with serve(binary, tmp, db, script, summaries=True) as (port, _):
        m = settled(port)
        stats = L.wait_for("retirement summary", lambda: L.status(port)["jobs"]["summaries"],
                           lambda v: v["done"] == 1 and not v["queue"]["dirty"])
        require(m["retirement_runs"] == m["archived"] == m["purged_jobs"] == m["compressed_events"] == 1
                and m["embeddings_backfilled"] == 3 and not m["failures"], str(m))
        require(stats["fallbacks"] == 1 and not script.calls["summary"], str(stats))
        require(L.status(port)["active_vectors_by_dimension"] == {"8": 4}, "stale dimension cache")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        require(conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "integrity")
        require(not conn.execute("PRAGMA foreign_key_check").fetchall(), "foreign keys")
        require(conn.execute("SELECT id FROM jobs WHERE job_type='learn_interaction' ORDER BY id").fetchall()
                == [("broken",), ("python",)], "cleanup scope")
        require(conn.execute("SELECT id FROM events WHERE content_blob IS NOT NULL AND content=''").fetchall()
                == [("long",)], "compression boundary")
        require(not conn.execute("SELECT 1 FROM memories_fts WHERE memory_id='retire'").fetchall(), "stale FTS")
        summary, count = conn.execute("SELECT summary,memory_count FROM topics WHERE topic='test'").fetchone()
        require(count == 2 and "recent" in summary and "retire" not in summary, summary)
    require(asyncio.run(decoded(db)) == expected, "Python and Go statuses, events or float32 vectors differ")
    print("PASS Python retirement, decoded events and vectors agree, cleanup and summary isolation hold")


def recovery(binary, tmp):
    db = seed(tmp, "recovery")
    script = L.Control()
    script.embed_fail = True
    with serve(binary, tmp, db, script) as (port, _):
        m = settled(port, "failed")
        require(m["failures"] == 1 and not m["embeddings_backfilled"] and len(script.embed_seen) == 1, str(m))
    script.embed_fail = False
    gate = script.arm_embed(lambda _: True)
    try:
        with serve(binary, tmp, db, script) as (port, _):
            L.wait_for("embedding in flight", lambda: script.embed_parked, bool)
            require(L.status(port)["jobs"]["maintenance"]["backfill"] == "running", "blocked status")
            require(L.chat(port, PROBE, session="busy", learning="off", memory="off").status_code == 200,
                    "embedding I/O blocked chat")
            # Stop the process during the held request. The next startup must retry this ID.
    finally:
        gate.set()
    with serve(binary, tmp, db, script) as (port, _):
        m = settled(port)
        require(m["embeddings_backfilled"] == 3 and not any(m[k] for k in
                ("archived", "purged_jobs", "compressed_events", "failures")), str(m))
        require(script.embed_seen[:3] == ["Episode recent"] * 3, str(script.embed_seen))
    with contextlib.closing(sqlite3.connect(db)) as conn:
        require(conn.execute("SELECT memory_id FROM topic_updates").fetchall() == [("retire",)],
                "paused summaries lost dirty state")
    print("PASS failed and interrupted backfill retried, chat stayed responsive, dirty evidence survived")


def gates(binary, tmp):
    db = seed(tmp, "disabled")
    script = L.Control()
    with serve(binary, tmp, db, script, enabled=False) as (port, _):
        status = L.status(port)
        require(not status["maintenance_enabled"] and "maintenance" not in status["jobs"], "implicit opt-in")
        require(L.chat(port, PROBE, session="off", learning="off").status_code == 200, "control chat")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        for query in ["SELECT 1 FROM memories WHERE status<>'active' OR (id<>'recent' AND last_accessed_at IS NOT NULL)",
                      "SELECT 1 FROM events WHERE session_id='legacy' AND content_blob IS NOT NULL"]:
            require(not conn.execute(query).fetchall(), "maintenance wrote while disabled")
    with serve(binary, tmp, db, script, grace=600) as (port, _):
        m = L.status(port)["jobs"]["maintenance"]
        require(m["backfill"] == m["retirement"] == m["cleanup"] == m["compression"] == "pending", str(m))
    with serve(binary, tmp, db, script, vectors=False, days=0, pinned=False) as (port, _):
        m = settled(port, "disabled")
        require(m["retirement"] == "disabled" and not m["archived"], str(m))
        L.search(port, PROBE)
        require(not settled(port, "disabled")["accesses"], "direct search touched memory")
        for i in range(2):
            reply = L.chat(port, PROBE, session="touch", learning="off", debug=True)
            require(reply.status_code == 200 and (L.trace(reply)["x-infinitum-retrieval"] == "session") == bool(i),
                    str(L.trace(reply)))
            m = settled(port, "disabled")
            require(0 < m["accesses"] and m["accesses"] * (i+1) == L.status(port)["recorded_injections"], str(m))
        hits, trace = L.search_raw(port, PROBE)
        require(trace.get("x-infinitum-scan-cache") == "hit" and any(
            h["memory"]["last_accessed_at"] for h in hits if h["memory"]["id"].startswith("seed-")),
            f"cached search returned stale access times or discarded its index {trace}")
    print("PASS explicit gates, idle grace, zero retention, direct search and cached session access rules")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory(prefix="infinitum-lifecycle-") as directory:
        for check in (compare, recovery, gates):
            check(args.binary.resolve(), Path(directory))


if __name__ == "__main__":
    main()
