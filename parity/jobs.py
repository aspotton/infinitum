"""Compare Go background preparation with the pinned Python learning queue."""

import argparse
import asyncio
import json
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
from fastapi.testclient import TestClient

from infinitum.app import create_app
from infinitum.config import AppConfig
from infinitum.database import Database

from .compare import require
from .db_diff import CLOCK, _Determinism, dump
from .http_contract import CHAT, HOST, encode, request, service
from .record import WRITTEN, seed, turns
from .reference import verify

FLAGS = ("--now", CLOCK.isoformat(), "--test-ids", "--job-workers", "2")
ELIGIBLE = [1, 2, 4, 6, 7, 10, 12]


def cases():
    yield from turns()
    simple = {"model": "fixture", "fixture": "default", "messages": [{"role": "user", "content": "hi"}]}
    yield simple, {"X-Infinitum-Learning": "False"}
    messages = [
        {"role": "tool", "content": "old tool result"},
        {"role": "user", "content": "before<infinitum_memory>private</infinitum_memory>after"},
        {"role": "assistant", "tool_calls": [
            {"id": "a", "type": "function", "function": {"name": "look", "arguments": "{}"}},
        ]},
        {"role": "tool", "tool_call_id": "a", "content": [
            {"type": "text", "text": "red\n  <infinitum_memory>secret</infinitum_memory> blue"},
        ]},
        *[{"role": "tool", "tool_call_id": "unknown", "content": "🌎" * 1300} for _ in range(4)],
    ]
    yield {**simple, "messages": messages, "fixture": "echo"}, {
        "X-Infinitum-Parent-Session-ID": "parent", "X-Infinitum-Learning": "ON",
    }
    yield simple, {"X-Parent-Session-ID": "parent", "X-Infinitum-Learning": "unrecognized"}
    yield simple, {"X-Infinitum-Memory": "off"}


def job_rows(path):
    with closing(sqlite3.connect(path)) as db:
        db.row_factory = sqlite3.Row
        rows = [dict(row) for row in db.execute("SELECT * FROM jobs ORDER BY id")]
    for row in rows:
        row["payload_json"] = json.loads(row["payload_json"])
    return rows


def record(binary, tmp, source, recorded):
    with service([binary], tmp, record_db=recorded, serve_args=FLAGS,
                 learning={"poll_interval_seconds": 0.01}) as (port, _):
        cfg = AppConfig()
        cfg.memory.database_path = str(source)
        cfg.embeddings.enabled = False
        cfg.learning.enabled = True
        cfg.learning.upstream_idle_grace_seconds = 600
        cfg.upstream.base_url = json.loads((tmp / "test.yaml").read_text())["upstream"]["base_url"]
        ids = _Determinism()
        with ids.installed(), TestClient(create_app(cfg)) as py, httpx.Client(
            base_url=f"http://{HOST}:{port}", trust_env=False, timeout=15
        ) as go:
            py.app.state.runtime.compiler.tokens._encoding = None
            for ids.turn, (body, headers) in enumerate(cases(), 1):
                headers = {**headers, "Content-Type": "application/json"}
                left = py.post(CHAT, content=encode(body), headers=headers)
                right = go.post(CHAT, content=encode(body), headers=headers)
                require(left.status_code == right.status_code == (429 if body["fixture"] == "error" else 200),
                        f"HTTP mismatch on turn {ids.turn}")
            state = go.get("/status").json()
            require(state["jobs_enabled"] and not state["learning_enabled"], str(state))
            stats = state["jobs"]
            require(stats["enqueued"] == stats["queue"]["staged"] == len(ELIGIBLE)
                    and not stats["published"] and not state["recording_failures"], str(stats))

    expected = job_rows(source)
    staged = job_rows(recorded)
    require([row["payload_json"]["request_id"] for row in expected] ==
            [f"req_{n:04}_{n:05}" for n in ELIGIBLE], "reference eligibility changed")
    require(len(staged) == len(expected), "wrong number of staged rows")
    for ref, row in zip(expected, staged, strict=True):
        require(row["id"] == ref["id"] and row["status"] == "staged" and row["attempts"] == 0,
                "deferred job consumed an attempt")
        require(set(row["payload_json"]) == {
            "request_id", "received_event_id", "user_event_id", "assistant_event_id",
        }, "staged private content")
    print("PASS 12 turns, 7 eligible, idle grace preserved every attempt")
    return expected


def resume(binary, tmp, recorded):
    # Simulate a process lost just after claim and a separate corrupt claim
    # already at the retry limit. An unrelated Python job must survive as-is.
    with closing(sqlite3.connect(recorded)) as db, db:
        db.execute("UPDATE jobs SET status='preparing',attempts=1,locked_at=? WHERE id=?",
                   (CLOCK.isoformat(), "job_0001_00001"))
        db.execute("INSERT INTO jobs VALUES('poison','go_prepare_interaction','preparing','{}',"
                   "'','',5,NULL,NULL)")
        db.execute("INSERT INTO jobs VALUES('legacy','learn_interaction','running','{}',"
                   "'','',2,'preserve','old')")
    with service([binary], tmp, record_db=recorded, serve_args=FLAGS,
                 learning={"poll_interval_seconds": 0.01, "upstream_idle_grace_seconds": 0}) as (port, seen):
        deadline = time.monotonic() + 15
        while True:
            stats = json.loads(request(port, "/status"))["jobs"]
            counts = stats["queue"]
            if stats["published"] == len(ELIGIBLE) and stats["failures"] == 1:
                break
            require(time.monotonic() < deadline, f"queue failed to drain: {stats}")
            time.sleep(0.02)
        require(stats["workers"] == stats["recovered"] == 2 and not stats["store_errors"], str(stats))
        require(counts == {"staged": 0, "preparing": 0, "prepare_failed": 1,
                           "pending_learn_interaction": len(ELIGIBLE)}, str(stats))
        require(seen.empty(), "background model call during preparation")
    with closing(sqlite3.connect(recorded)) as db, db:
        require(db.execute("SELECT status,attempts,locked_at,last_error FROM jobs WHERE id='legacy'")
                .fetchone() == ("running", 2, "old", "preserve"), "Python job was altered")
        require(db.execute("SELECT status,attempts,locked_at,last_error FROM jobs WHERE id='poison'")
                .fetchone() == ("prepare_failed", 6, None, "max attempts exceeded"), "poison loop")
        db.execute("DELETE FROM jobs WHERE id IN ('legacy','poison')")
        require(db.execute("PRAGMA quick_check").fetchone() == ("ok",), "damaged SQLite file")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "orphaned rows")
    print("PASS restart recovery, poison limit, Python running job preserved, no model calls")


async def consume(recorded, expected):
    db = Database(str(recorded))
    await db.connect()
    try:
        claimed = {}
        with _Determinism().installed():
            while job := await db.claim_job():
                require(job["attempts"] == 1 and job["job_type"] == "learn_interaction", "invalid claim")
                require(job["id"] not in claimed, "duplicate claim")
                claimed[job["id"]] = job["payload"]
                await db.finish_job(job["id"])
        require(claimed == {row["id"]: row["payload_json"] for row in expected}, "Python claim mismatch")
    finally:
        await db.close()


def concurrent(binary, tmp):
    """Exercise normal clocks and IDs while workers and the recorder share SQLite."""
    path = tmp / "live.db"
    asyncio.run(seed(path))
    count = 16
    settings = {
        "poll_interval_seconds": 0.02, "skip_when_upstream_busy": False,
        "skip_subsessions": False, "max_attempts": 2,
    }
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO jobs VALUES('bad','go_prepare_interaction','staged','{}',"
                   "'','',0,NULL,NULL)")
    with service([binary], tmp, record_db=path, serve_args=("--job-workers", "3"),
                 learning=settings) as (port, _):
        with httpx.Client(base_url=f"http://{HOST}:{port}", trust_env=False, timeout=15) as client:
            def send(i):
                headers = {"X-Infinitum-Memory": "off", "X-Parent-Session-ID": "parent"}
                body = {"model": "fixture", "fixture": "default",
                        "messages": [{"role": "user", "content": f"turn {i}"}]}
                reply = client.post(CHAT, json=body, headers=headers)
                reply.raise_for_status()
                return reply.headers["X-Infinitum-Request-Id"], f"turn {i}"

            with ThreadPoolExecutor(max_workers=4) as pool:
                expected = dict(pool.map(send, range(count)))
            deadline = time.monotonic() + 15
            while True:
                state = client.get("/status").json()
                stats = state["jobs"]
                if stats["published"] == count and stats["failures"] == 1:
                    break
                require(time.monotonic() < deadline, f"concurrent queue stalled: {stats}")
                time.sleep(0.05)
            require(stats["retries"] == 1 and stats["store_errors"] == state["recording_failures"] == 0,
                    "invalid retry or storage error")
    rows = job_rows(path)
    pending = [r["payload_json"] for r in rows if r["status"] == "pending"]
    require(len(rows) == count + 1 and len(pending) == len(expected) == count, "lost or duplicate job")
    require({r["request_id"]: r["user_text"] for r in pending} == expected, "crossed request content")
    bad = next(r for r in rows if r["id"] == "bad")
    require(bad["status"] == "prepare_failed" and bad["attempts"] == 2, "invalid retry ceiling")
    print("PASS 16 concurrent chats with 3 workers, isolated retry and terminal failure")


def run(binary, tmp):
    source, recorded = tmp / "python.db", tmp / "go.db"
    asyncio.run(seed(source))
    subprocess.run([binary, "snapshot", "--source", source, "--out", recorded], check=True)
    before = dump(recorded)
    expected = record(binary, tmp, source, recorded)
    resume(binary, tmp, recorded)
    actual = job_rows(recorded)
    require(len(actual) == len(expected), "job lost or duplicated")
    for left, right in zip(expected, actual, strict=True):
        for field in left:
            require(left[field] == right[field], f"{left['id']} differs in {field}")
    rendered = actual[-2]["payload_json"]["tool_results"]
    require(rendered.startswith("[look] red blue\n") and rendered.count("[truncated]") == 3,
            "tool history, stripping or character caps changed")
    after = dump(recorded)
    for name in before.tables.keys() - WRITTEN - {"jobs"}:
        require(before.tables[name] == after.tables[name], f"Go changed {name}")
    asyncio.run(consume(recorded, expected))
    print("PASS all 7 learning rows match Python, including IDs, context, tool results and first claims")
    concurrent(binary, tmp)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory() as folder:
        run(args.binary.resolve(), Path(folder))
