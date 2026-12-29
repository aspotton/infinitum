"""Exercise copy-only upgrades, a second pass and Python recovery with private fixtures."""

import argparse
import asyncio
import hashlib
import json
import lzma
import signal
import sqlite3
import subprocess
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from infinitum.database import Database
from infinitum.runtime import backfill_observation_sessions

from . import learning
from .compare import require
from .http_contract import service
from .initialize import python_store, schema
from .reference import verify

FACT = "Juniper staging exports daily telemetry to Oslo."
STAMP = "2026-01-02T03:04:05+00:00"
TABLES = ("events", "memories", "memory_sources", "memory_observations",
          "memory_observation_sources", "memory_embeddings", "requests",
          "request_memories", "topics", "topic_updates", "jobs", "meta", "memories_fts")


def seed(path, legacy):
    asyncio.run(python_store(path))
    with closing(sqlite3.connect(path)) as c, c:
        c.execute("PRAGMA foreign_keys=ON")
        if legacy:
            for table in ("memory_observation_sources", "memory_observations", "meta", "memories_fts"):
                c.execute(f"DROP TABLE {table}")
            for table in ("requests", "events"):
                for key in ("user", "project"):
                    c.execute(f"DROP INDEX idx_{table}_{key}_created")
                for column in ("user_id", "project_id", "cwd"):
                    c.execute(f"ALTER TABLE {table} DROP COLUMN {column}")
            c.execute("ALTER TABLE events DROP COLUMN content_blob")
            for column in ("valid_from", "valid_until", "observed_at"):
                c.execute(f"ALTER TABLE memories DROP COLUMN {column}")
        c.executemany("INSERT INTO events(id,session_id,event_type,content,created_at) VALUES(?,?,?,?,?)", [
            ("z", "later", "message.user", "private-canary", STAMP),
            ("a", "first", "message.user", FACT, STAMP),
            ("audit", "maintenance", "consolidation.pass", "audit record", STAMP)])
        c.executemany("INSERT INTO memories(id,memory_type,topic,content,status,created_at,updated_at,"
                      "observation_count,superseded_by) VALUES(?,'fact','Juniper #1',?,?,?,?,7,?)", [
                          ("new", FACT, "active", STAMP, STAMP, None),
                          ("old", "outdated", "superseded", STAMP, STAMP, "new"),
                          ("orphan", "unlinked", "archived", STAMP, STAMP, None)])
        c.executemany("INSERT INTO memory_sources VALUES(?,?)", [("new", "z"), ("new", "a"), ("old", "z")])
        c.execute("INSERT INTO memory_embeddings VALUES('new','local',2,x'000000000000803f',?)", (STAMP,))
        c.execute("INSERT INTO topics VALUES('Juniper #1','prior summary',1,?)", (STAMP,))
        c.execute("INSERT INTO topic_updates VALUES('Juniper #1','new',?)", (STAMP,))
        c.execute("INSERT INTO requests(id,session_id,query,created_at) VALUES('q','first','Juniper',?)", (STAMP,))
        c.execute("INSERT INTO request_memories VALUES('q','new',1,0.75,12)")
        c.executemany("INSERT INTO jobs VALUES(?, 'learn_interaction', ?, '{}', ?, ?, 2, 'private-canary', ?)",
                      [("p", "pending", STAMP, STAMP, None), ("r", "running", STAMP, STAMP, STAMP)])
        if not legacy:
            c.execute("UPDATE events SET content='',content_blob=?,user_id='u' WHERE id='z'",
                      (b'\x01' + lzma.compress(b'private-canary' * 500),))
            c.execute("UPDATE requests SET project_id='existing',cwd='/tmp'")
            c.execute("UPDATE memories SET observed_at=?, valid_from=?, valid_until=? WHERE id='old'",
                      (STAMP, STAMP, STAMP))
            c.execute("INSERT INTO meta VALUES('go_learn_eligible|p','q')")
            c.execute("INSERT INTO memory_observations(id,memory_id,evidence_type,observed_at,fingerprint) "
                      "VALUES('original','new','explicit',?,'existing')", (STAMP,))
            c.execute("INSERT INTO memory_observation_sources VALUES('original','a')")
            c.execute("INSERT INTO memories_fts VALUES('old','stale','obsolete')")


async def upgrade_in_python(path):
    db = Database(str(path))
    await db.connect()
    try:
        require(db.fts_enabled, "Python FTS5 unavailable")
        return await backfill_observation_sessions(db)
    finally:
        await db.close()


def rows(path, *, normalize=False):
    # Compare every column by name. A legacy ALTER changes physical ordering.
    # Only Python's newly generated random observation IDs need translating.
    result = {}
    with closing(sqlite3.connect(path)) as c:
        c.row_factory = sqlite3.Row
        ids = {}
        if normalize:
            ids = dict(c.execute("SELECT id,fingerprint FROM memory_observations WHERE evidence_type='legacy'"))
        for table in TABLES:
            values = []
            for rec in c.execute(f"SELECT * FROM {table}"):
                data = dict(rec)
                if table in ("memory_observations", "memory_observation_sources"):
                    key = "id" if table == "memory_observations" else "observation_id"
                    data[key] = ids.get(data[key], data[key])
                values.append(data)
            result[table] = sorted(values, key=lambda d: repr(sorted(d.items())))
    return result


def report(*cmd):
    raw = subprocess.check_output(cmd, timeout=30)
    require(b"private-canary" not in raw and b"Juniper" not in raw, "CLI leaked a fixture value")
    return json.loads(raw)


def compare(binary, tmp, legacy):
    src, ref, out, again, restore = [tmp / name for name in
                                     ("source ?#1.db", "ref.db", "go.db", "again.db", "restore.db")]
    seed(src, legacy)
    with closing(sqlite3.connect(src)) as c, closing(sqlite3.connect(ref)) as backup:
        c.backup(backup)
    before = src.read_bytes()
    require(asyncio.run(upgrade_in_python(ref)) == 2, "Python attribution fixture")
    cmd = [binary, "migrate", "--source", src]
    plan = report(*cmd, "--check")
    require(len(plan["add_columns"]) == (10 if legacy else 0), "wrong layout")
    require(plan["source_fts5"] == (not legacy), "wrong source FTS detection")
    require(plan["jobs"]["pending_or_running_without_go_marker"] == (2 if legacy else 1), "job ownership")
    applied = report(*cmd, "--out", out)
    require(applied["plan"] == plan and applied["verified_source_rows"] == sum(plan["source_rows"].values()),
            "execution diverged from preflight on a stopped source")
    require(applied["observations_added"] == (3 if legacy else 2) and applied["sessions_attributed"] == 2
            and applied["observation_links_added"] == (3 if legacy else 1) and applied["fts5_rows"] == 1,
            "unexpected evidence or FTS changes")
    require(src.read_bytes() == before, "source changed")
    require(report(binary, "inspect", "--snapshot", out)["counts"]["compressed_events"] == int(not legacy),
            "event codec mismatch")
    require(schema(out).keys() == schema(ref).keys(), "missing schema objects")
    actual = rows(out, normalize=True)
    expected = rows(ref, normalize=True)
    for name in TABLES:
        require(actual[name] == expected[name], f"Python upgrade differs in {name}")
    print("PASS", "legacy" if legacy else "current", "upgrade matches Python across all tables and active FTS")

    original = rows(out)
    retry = report(binary, "migrate", "--source", out, "--out", again)
    require(not retry["plan"]["run_session_backfill"] and all(retry[key] == 0 for key in
            ("observations_added", "observation_links_added", "sessions_attributed")), "repeated backfill")
    require(rows(again) == original, "second pass changed data or IDs")
    with service([binary], tmp, record_db=again) as (port, _):
        require(learning.search(port, FACT)[0]["memory"]["id"] == "new", "Go could not retrieve migrated fact")
        blocked = subprocess.run([binary, "migrate", "--source", again, "--check"], capture_output=True, timeout=20)
        require(blocked.returncode and b"locked" in blocked.stderr, "exclusive writer bypassed")
    subprocess.run([binary, "snapshot", "--source", again, "--out", restore], check=True, timeout=20)
    require(rows(restore) == original, "backup changed persisted state")
    require(asyncio.run(upgrade_in_python(restore)) == 0 and rows(restore) == original,
            "Python recovery changed evidence, jobs or audit")
    schema(restore)
    print("PASS identical second pass, Go retrieval and exclusive lock, SQLite backup and Python reopen")


def interrupt(binary, tmp):
    """Optional Linux process drill. Wait for actual writes to the private WAL."""
    src, out = tmp / "source.db", tmp / "retry.db"
    subprocess.run([binary, "init", "--out", src], check=True, timeout=20)
    with closing(sqlite3.connect(src)) as c, c:
        c.executescript("""
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<109559)
        INSERT INTO events(id,session_id,event_type,content,created_at)
            SELECT i,'s','message.user',hex(zeroblob(260)), '2026-01-01T00:00:00+00:00' FROM n;
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1961)
        INSERT INTO memories(id,memory_type,content,created_at,updated_at)
            SELECT i,'fact','example '||i,'2026','2026' FROM n;
        INSERT INTO memory_sources SELECT id,id FROM memories;
        """)

    cmd = [binary, "migrate", "--source", src, "--out", out]
    retry = interrupt_and_retry(cmd, src, out, "snapshot.db-wal")
    require(retry["verified_source_rows"] == 109559 + 1961 * 2, "retry copy failed")
    require(retry["observations_added"] == retry["sessions_attributed"] == retry["fts5_rows"] == 1961,
            "retry lost evidence")
    print("PASS retry verified 113481 original rows and rebuilt 1961 observations")


def interrupt_and_retry(cmd, src, out, watch):
    """Kill disposable processes only after the private copy has received data."""
    tmp = out.parent

    def digest():
        with src.open("rb") as f:
            return hashlib.file_digest(f, "sha256").digest()

    before = digest()
    for sig in (signal.SIGTERM, signal.SIGKILL):
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
            try:
                deadline = time.monotonic() + 60
                while child.poll() is None and time.monotonic() < deadline:
                    if any(p.stat().st_size > 3_000_000 for p in tmp.glob(f".infinitum-db-*/{watch}")):
                        child.send_signal(sig)
                        break
                    time.sleep(0.003)
                else:
                    raise RuntimeError("missed the private copy write window")
                stdout, stderr = child.communicate(timeout=60)
            finally:
                if child.poll() is None:
                    child.kill()
        require(child.returncode and not stdout and not out.exists(), f"{sig.name} published a result")
        require(digest() == before, "interruption changed the source")
        if sig == signal.SIGTERM:
            require(b"canceled" in stderr and not list(tmp.glob(".infinitum-db-*")), "unclean SIGTERM")
        else:
            require(child.returncode == -signal.SIGKILL, "expected forced termination")
        print("PASS", sig.name, "during", cmd[1], "left original intact and no published file")
    retry = json.loads(subprocess.check_output(cmd, timeout=180))
    require(digest() == before, "retry changed the source")
    return retry


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--interrupt", action="store_true", help="also kill two Linux test imports mid-copy")
    args = parser.parse_args()
    verify()
    for legacy in (True, False):
        with TemporaryDirectory(prefix="infinitum-migration-") as tmp:
            compare(args.binary.resolve(), Path(tmp), legacy)
    if args.interrupt:
        with TemporaryDirectory(prefix="infinitum-interrupt-") as tmp:
            interrupt(args.binary.resolve(), Path(tmp))


if __name__ == "__main__":
    main()
