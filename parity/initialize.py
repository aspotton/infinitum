"""Compare fresh Go and Python databases, then hand one store between runtimes."""

import argparse
import asyncio
import contextlib
import json
import re
import sqlite3
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from infinitum.database import Database
from infinitum.models import Event, Memory

from . import consolidation, learning
from .compare import require
from .reference import verify

GO_FACT = "Juniper staging runs on a dedicated server in Oslo."
PY_FACT = "The reporting dashboard exports daily inventory as CSV."


class Script(consolidation.Script):
    def learn(self, body):
        return learning.answer(learning.candidate(GO_FACT, "juniper-staging"))


def schema(path):
    # Internal FTS shadow tables vary between SQLite builds. Compare the
    # virtual table declaration itself and exercise real FTS reads below.
    with contextlib.closing(sqlite3.connect(path)) as conn:
        require(conn.execute("PRAGMA journal_mode").fetchone() == ("wal",), "expected WAL")
        require(conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "integrity failed")
        require(not conn.execute("PRAGMA foreign_key_check").fetchall(), "broken foreign key")
        entries = conn.execute("SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL "
                               "AND name NOT GLOB 'memories_fts_*'")
        return {name: re.sub(r"\s*([(),])\s*", r"\1", " ".join(sql.split())) for name, sql in entries}


async def python_store(path, *, handoff=False):
    db = Database(str(path))
    await db.connect()
    try:
        require(db.fts_enabled, "Python FTS5 unavailable")
        if not handoff:
            return
        row = await db.fetchone("SELECT id FROM memories WHERE content=?", (GO_FACT,))
        require(row is not None, "Python could not find the Go memory")
        memory = await db.get_memory(row["id"])
        require(memory and memory.source_event_ids, "missing Go evidence")
        require(await db.fetchone("SELECT 1 FROM events WHERE id=? AND event_type='message.user'",
                                  (memory.source_event_ids[0],)), "wrong Go provenance")
        event = Event(id="python-event", session_id="python-session", event_type="message.user",
                      role="user", content=PY_FACT, created_at=learning.CLOCK)
        await db.add_event(event)
        await db.create_memory(Memory(id="python-memory", content=PY_FACT, topic="inventory",
                                      source_event_ids=[event.id], created_at=learning.CLOCK,
                                      updated_at=learning.CLOCK), session_id=event.session_id)
    finally:
        await db.close()


def compare(binary, tmp):
    db = tmp / "empty ?#1.db"
    ref = tmp / "reference.db"
    create = [binary, "init", "--out", db]
    subprocess.run(create, check=True, timeout=20)
    report = json.loads(subprocess.check_output([binary, "inspect", "--snapshot", db], timeout=20))
    require(report["fts5"] and not report["jobs"] and not any(report["counts"].values()), str(report))
    asyncio.run(python_store(ref))
    expected = schema(ref)
    actual = schema(db)
    differences = sorted(k for k in actual.keys() | expected.keys() if actual.get(k) != expected.get(k))
    require(not differences, f"fresh schema differs from Python for {differences}")
    print("PASS fresh Go store matches Python tables, constraints, indexes, WAL and FTS5")

    script = Script()
    with consolidation.serve(binary, tmp, db, script, full=True) as (port, _):
        reply = learning.chat(port, GO_FACT, session="first-chat")
        require(reply.status_code == 200, str(reply))
        learning.wait_done(port, "first fact", done=1, created=1)
    before = db.read_bytes()
    refused = subprocess.run(create, capture_output=True, timeout=20)
    require(refused.returncode != 0 and before == db.read_bytes(), "init overwrote a recording")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        # Check before Python initialization can repair Go's FTS index.
        require(conn.execute("SELECT content FROM memories_fts WHERE memories_fts MATCH 'Oslo'"
                             ).fetchall() == [(GO_FACT,)], "missing Go FTS row")
    asyncio.run(python_store(db, handoff=True))
    require(schema(db) == expected, "Python reopened the store with a schema change")
    with consolidation.serve(binary, tmp, db, script, full=True) as (port, _):
        hits = learning.search(port, PY_FACT)
        require(hits and hits[0]["memory"]["id"] == "python-memory", "Python memory missing on Go restart")
        require(learning.status(port)["active_memories"] == 2, "memory changed on restart")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        require(conn.execute("SELECT count(*) FROM memories_fts WHERE memories_fts MATCH 'inventory OR Oslo'"
                             ).fetchone() == (2,), "missing FTS row")
    print("PASS Go learned from chat, init refused reuse, Python read evidence and wrote a fact, Go retrieved it")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory(prefix="infinitum-init-") as tmp:
        compare(args.binary.resolve(), Path(tmp))


if __name__ == "__main__":
    main()
