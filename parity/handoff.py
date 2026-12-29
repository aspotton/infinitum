"""Rehearse a stopped Python queue handoff with scripted local Go workers."""

import argparse
import asyncio
import hashlib
import json
import sqlite3
import subprocess
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from infinitum.database import Database
from infinitum.models import Event, Memory

from . import consolidation as C
from . import learning as L
from .compare import require
from .migration import interrupt_and_retry, rows
from .reference import verify

TOPIC = "office-location"
TEXT = "The Juniper team works in Oslo."
FLAGS = ["--adopt-summaries", "--adopt-consolidation", "--model", C.MODEL]


class FixtureTime(datetime):
    @classmethod
    def now(cls, tz=None):
        return (L.CLOCK - timedelta(minutes=2)).astimezone(tz)


async def seed(path):
    await C.seed(path)
    db = Database(str(path))
    await db.connect()
    try:
        now = L.CLOCK - timedelta(minutes=2)
        await db.add_event(Event(id="office-event", session_id="office", event_type="message.user",
                                 role="user", content=TEXT, created_at=now))
        await db.create_memory(Memory(id="office-memory", topic=TOPIC, content=TEXT, created_at=now,
                                      updated_at=now, source_event_ids=["office-event"]), session_id="office")
        with patch("infinitum.database.datetime", FixtureTime):
            await db.mark_topic_dirty(TOPIC, ["office-memory"], model=C.MODEL,
                                      debounce_seconds=0, update_threshold=1)
            count = await db.ensure_consolidation_jobs(604800, 10, C.MODEL, min_changed=2)
            require(count == 1, "Python must enqueue exactly one initial consolidation")
    finally:
        await db.close()
    with closing(sqlite3.connect(path)) as c, c:
        c.executemany("INSERT INTO jobs VALUES(?,?,?, ?,?,?,?, ?,?)", [
            ("legacy", "learn_interaction", "pending", '{"user_text":"private-canary"}',
             now.isoformat(), now.isoformat(), 0, None, None),
            ("old", "refresh_topic_summary", "running", '{"topic":"other","model":"other"}',
             now.isoformat(), now.isoformat(), 3, "private-canary", now.isoformat()),
            ("rejected", "learn_interaction", "failed", "{}", now.isoformat(), now.isoformat(), 2, "failure", None),
            ("future", "private-unknown", "pending", "{}", now.isoformat(), "2100-01-01T00:00:00+00:00",
             0, None, None)])
    return path


def invoke(*args, refuse=False):
    result = subprocess.run(args, capture_output=True, timeout=30)
    for marker in ("private-canary", "private-unknown", TOPIC, C.TOPIC, TEXT, C.MODEL):
        require(marker.encode() not in result.stdout + result.stderr, "CLI leaked a stored value")
    if refuse:
        require(result.returncode and not result.stdout, "expected handoff refusal")
        return
    require(result.returncode == 0, result.stderr.decode())
    return json.loads(result.stdout)


def transfer(binary, source, out):
    cmd = [binary, "handoff", "--source", source]
    before = rows(source)
    digest = hashlib.sha256(source.read_bytes()).digest()
    first = invoke(*cmd, "--check")
    require(first["unresolved_jobs"] == 5 and first["selected_jobs"] == 0, str(first))
    plan = invoke(*cmd, "--check", *FLAGS)
    require(plan["selected_jobs"] == 2 and plan["selected_updates"] == 1 and plan["unresolved_jobs"] == 3
            and plan["unassigned_updates"] == 0 and plan["pending_future"] >= 1, str(plan))
    invoke(*cmd, *FLAGS, "--out", out, "--confirm", first["plan_id"], refuse=True)
    require(not out.exists(), "wrong selection published a file")
    result = invoke(*cmd, *FLAGS, "--out", out, "--confirm", plan["plan_id"])
    require(result["adopted_jobs"] == 2 and result["adopted_updates"] == 1 and result["plan"] == plan, str(result))
    require(hashlib.sha256(source.read_bytes()).digest() == digest and rows(source) == before, "original changed")
    subprocess.run([binary, "inspect", "--snapshot", out], check=True, stdout=subprocess.DEVNULL, timeout=20)
    after = rows(out)
    for table in before.keys() - {"jobs", "meta"}:
        require(before[table] == after[table], f"handoff modified {table}")
    jobs = {j["id"]: j for j in after["jobs"]}
    meta = {m["key"]: m["value"] for m in after["meta"]}
    require(len(jobs) == len(before["jobs"]), "handoff created or removed a job")
    foreign, adopted = {}, set()
    for job in before["jobs"]:
        key = job["id"]
        new = dict(jobs[key])
        if key in ("legacy", "old", "rejected", "future"):
            foreign[key] = job
            require("go_handoff_job|" + key not in meta, "foreign job adopted")
        else:
            adopted.add(key)
            audit = json.loads(meta["go_handoff_job|" + key])
            require(audit["plan_id"] == plan["plan_id"] and audit["job_type"] == job["job_type"]
                    and audit["source_payload_sha256"] == hashlib.sha256(job["payload_json"].encode()).hexdigest(),
                    "incorrect ownership audit")
            if job["job_type"] == "refresh_topic_summary":
                require(meta["go_summary_job|" + key] == new["payload_json"], "summary binding")
                payload = json.loads(new["payload_json"])
                require(payload.pop("go_revision") and payload == json.loads(job["payload_json"]), "summary changed")
                new["payload_json"] = job["payload_json"]
            else:
                require(meta["go_consolidation_job|" + key] == new["payload_json"], "consolidation binding")
        require(job == new, "job ID, schedule, status or other fields changed")
    require(len(adopted) == 2, "transfers missing")
    repeat = invoke(binary, "handoff", "--source", out, "--check", *FLAGS)
    require(repeat["selected_jobs"] == 0 and repeat["unresolved_jobs"] == 3, str(repeat))
    for token in (plan["plan_id"], repeat["plan_id"]):
        second = out.with_suffix(".again")
        invoke(binary, "handoff", "--source", out, *FLAGS, "--out", second, "--confirm", token, refuse=True)
        require(not second.exists(), "repeated transfer produced output")
    print("PASS Python queues, explicit selection, reviewed plan, unchanged original and foreign jobs, no replay")
    return foreign, adopted


def workers(binary, tmp, db, foreign, adopted):
    # A scripted pass with no merges isolates the transferred summary from
    # any newly scheduled summary of a rewritten consolidation survivor.
    script = C.Script(C.response([]))
    with C.serve(binary, tmp, db, script, full=True) as (port, _):
        stats = C.passed(port)
        require(stats["enqueued"] == stats["failures"] == stats["merged"] == 0, str(stats))
        L.wait_for("transferred summary", lambda: L.status(port)["jobs"]["summaries"],
                   lambda s: s["done"] == s["written"] == 1)
        require(len(script.prompts) == 1, "expected one consolidation proposal")
    done = rows(db)
    require(done["topic_updates"] == [], "transferred dirty rows left behind")
    require(any(t["topic"] == TOPIC and t["summary"] for t in done["topics"]), "missing summary")
    require(len(done["jobs"]) == len(adopted) + len(foreign), "unexpected work spawned")
    for j in done["jobs"]:
        if j["id"] in adopted:
            require(j["status"] == "done" and j["attempts"] == 1, "expected one completed attempt")
        else:
            require(j == foreign[j["id"]], "foreign work changed")
    require(len([m for m in done["meta"] if m["key"].startswith("go_handoff_job|")]) == 2, "audit lost")
    require(len([e for e in done["events"] if e["event_type"] == "consolidation.pass"]) == 1, "pass duplicated")
    with C.serve(binary, tmp, db, script, full=True) as (port, _):
        L.wait_for("restart sweep", lambda: C.state(port), lambda s: s["sweeps"] > 0)
        require(len(script.prompts) == 1, "duplicate model call")
    require(done == rows(db), "restart changed evidence, audits or jobs")
    print("PASS Go processed both adopted jobs once, retained unrelated rows and restarted without duplicate work")


def interrupt(binary, tmp):
    src = asyncio.run(seed(tmp / "source.db"))
    with closing(sqlite3.connect(src)) as c, c:
        c.execute("""
            WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<50000)
            INSERT INTO events(id,session_id,event_type,content,created_at)
            SELECT i,'synthetic','message.user',hex(zeroblob(320)),'2026-01-01T00:00:00+00:00' FROM n
        """)
    base = [binary, "handoff", "--source", src, *FLAGS]
    plan = invoke(*base, "--check")
    out = tmp / "retry.db"
    cmd = [*base, "--out", out, "--confirm", plan["plan_id"]]
    retry = interrupt_and_retry(cmd, src, out, "snapshot.db")
    require(retry["adopted_jobs"] == 2 and retry["adopted_updates"] == 1, "partial handoff")
    with closing(sqlite3.connect(out)) as c:
        require(c.execute("SELECT count(*) FROM meta WHERE key GLOB 'go_handoff_job|*'").fetchone() == (2,),
                "missing or duplicate handoff receipt")
        require(c.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "damaged retry copy")
    print("PASS retry applied the reviewed plan and wrote exactly two audit records")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--interrupt", action="store_true", help="also interrupt two Linux backup processes")
    args = parser.parse_args()
    binary = args.binary.resolve()
    verify()
    with TemporaryDirectory(prefix="infinitum-handoff-") as name:
        tmp = Path(name)
        source = asyncio.run(seed(tmp / "python.db"))
        out = tmp / "trial.db"
        foreign, adopted = transfer(binary, source, out)
        workers(binary, tmp, out, foreign, adopted)
        original, processed = rows(source), rows(out)
        for table in ("memories", "memory_observations", "memory_observation_sources", "memory_sources"):
            require(original[table] == processed[table], f"unexpected change to {table}")
        require(len(original["topic_updates"]) == 1, "rollback source lost its dirty update")
    if args.interrupt:
        with TemporaryDirectory(prefix="infinitum-handoff-stop-") as name:
            interrupt(binary, Path(name))


if __name__ == "__main__":
    main()
