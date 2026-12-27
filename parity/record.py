"""Compare durable foreground records from the Python and Go HTTP servers."""

import argparse
import asyncio
import json
import sqlite3
import subprocess
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
from fastapi.testclient import TestClient

from infinitum.app import create_app
from infinitum.config import AppConfig
from infinitum.database import Database
from infinitum.models import Memory

from .compare import require
from .db_diff import CLOCK, TABLES, _Determinism, diff, dump, validate_event_storage
from .http_contract import CHAT, HOST, encode, service
from .reference import verify

WRITTEN = {"requests", "events", "request_memories"}


async def seed(path):
    db = Database(str(path))
    await db.connect()
    try:
        for key, text in [
            ("database", "Reports use the café database"),
            ("deploy", "The reports service deploys on staging"),
        ]:
            await db.create_memory(
                Memory(
                    id=key, topic="reports", content=text, created_at=CLOCK,
                    updated_at=CLOCK, importance=0.95, confidence=1,
                )
            )
    finally:
        await db.close()


def turns():
    common = {"X-Infinitum-User-ID": "u", "X-Infinitum-CWD": "/workspace/project"}
    session = {**common, "X-Infinitum-Session-ID": "shared"}
    for case, headers, question in [
        ("default", session, "Which database do reports use?"),
        ("stream", session, "Now a completely unrelated question"),
        ("partial", common, "reports"),
        ("mixed", {"X-Infinitum-Project-ID": "p"}, "reports"),
        (
            "echo",
            {"X-Parent-Session-ID": "parent", "X-Infinitum-Memory": "off"},
            "before<infinitum_memory>secret</infinitum_memory>after" + "é" * 2050,
        ),
        ("stream", {"X-Infinitum-Memory": "off"}, "reports"),
        ("default", {}, [{"type": "text", "text": "reports"}, "database"]),
        ("error", common, "reports"),
    ]:
        data = {
            "model": "fixture", "fixture": case, "stream": case in ("stream", "partial"),
            "messages": [{"role": "user", "content": question}],
        }
        yield data, headers


def compare_records(source, recorded, baseline):
    expected, actual = dump(source), dump(recorded)
    for table in TABLES:
        if table not in WRITTEN:
            require(actual.tables[table] == baseline.tables[table], f"Go changed {table}")
            # Python owns maintenance and last_accessed_at. Compare only the
            # three foreground tables, after independently checking all others.
            expected.tables[table] = baseline.tables[table]
    changes = diff([expected], [actual])
    require(not changes, "\n".join(map(str, changes[:4])))
    require(validate_event_storage(recorded) >= 3, "missing compressed request or response")
    with closing(sqlite3.connect(recorded)) as db:
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "orphaned history")
        require(db.execute("PRAGMA quick_check").fetchone() == ("ok",), "invalid SQLite copy")
        links = db.execute("SELECT count(*) FROM request_memories").fetchone()[0]
        require(links >= 2, "no recorded injections")
        tools = db.execute("SELECT count(*) FROM events WHERE event_type='memory.tool_call'")
        require(tools.fetchone()[0] == 1, "missing stripped tool call")
    print("PASS Python vs Go foreground writes", {t: len(actual.tables[t]) for t in sorted(WRITTEN)})


async def reopen(recorded, request_id):
    db = Database(str(recorded))
    await db.connect()
    try:
        events = await db.list_events()
        require(len(events) == 27, "unexpected total after Go restart")
        recent = [e for e in events if e.request_id == request_id]
        require(len(recent) == 3 and len({e.session_id for e in recent}) == 1,
                "provenance mismatch after restart")
        require(any(e.event_type == "message.assistant" and e.content == "beforeafter" + "é" * 2050
                    for e in events), "Python failed to recover compressed Go answer")
    finally:
        await db.close()


def run(binary, tmp, tokenizer):
    source, recorded = tmp / "python.db", tmp / "go.db"
    asyncio.run(seed(source))
    subprocess.run([binary, "snapshot", "--source", source, "--out", recorded], check=True)
    baseline = dump(recorded)
    flags = ("--now", CLOCK.isoformat(), "--test-ids", "--tokenizer", tokenizer)
    with service([binary], tmp, record_db=recorded, serve_args=flags) as (port, _):
        cfg = AppConfig()
        cfg.memory.database_path = str(source)
        cfg.embeddings.enabled = cfg.learning.enabled = False
        cfg.upstream.base_url = json.loads((tmp / "test.yaml").read_text())["upstream"]["base_url"]
        ids = _Determinism()
        with ids.installed(), TestClient(create_app(cfg)) as py, httpx.Client(
            base_url=f"http://{HOST}:{port}", trust_env=False, timeout=15
        ) as go:
            counter = py.app.state.runtime.compiler.tokens
            if tokenizer == "fallback":
                counter._encoding = None
            else:
                require(counter._encoding is not None, "install the tokenizer extra")
            for ids.turn, (body, headers) in enumerate(turns(), 1):
                headers = {**headers, "Content-Type": "application/json"}
                left = py.post(CHAT, content=encode(body), headers=headers)
                right = go.post(CHAT, content=encode(body), headers=headers)
                case = body["fixture"]
                require(left.status_code == right.status_code == (429 if case == "error" else 200),
                        f"{case}: HTTP {left.status_code}/{right.status_code}")
                require(right.headers["x-infinitum-mode"] == "record", "wrong service mode")
                if case == "mixed":
                    require("infinitum_memory_" not in right.text, "leaked a private call")
                elif case != "error":
                    require(left.content == right.content, f"{case}: response bytes changed")
            state = go.get("/status").json()
            require(not state["read_only"] and state["recording_enabled"], "recorder disabled")
            require(not state["learning_enabled"] and not state["recording_failures"], str(state))
            require(state["recorded_requests"] == 8 and state["recorded_assistant_events"] == 7,
                    "failed request should have no assistant record")
            require(state["recorded_events"] == 24 and state["recorded_injections"] == 12,
                    "incorrect event or injection counters")
    compare_records(source, recorded, baseline)

    # Reopen the same file with live random IDs, then hand it back to Python.
    with service([binary], tmp, record_db=recorded) as (port, _), httpx.Client(
        base_url=f"http://{HOST}:{port}", trust_env=False, timeout=15
    ) as go:
        require(go.get("/status").json()["recorded_events"] == 0, "stale process counters")
        body, _ = next(turns())
        reply = go.post(CHAT, json=body).raise_for_status()
        request_id = reply.headers["x-infinitum-request-id"]
        require(len(request_id) == 36, "expected an unpinned ID")
    subprocess.run([binary, "inspect", "--snapshot", recorded], check=True, capture_output=True)
    asyncio.run(reopen(recorded, request_id))
    print(f"PASS Go restart, offline inspection and Python reopen ({tokenizer})")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--both-tokenizers", action="store_true")
    args = parser.parse_args()
    verify()
    for tokenizer in (["fallback", "cl100k_base"] if args.both_tokenizers else ["fallback"]):
        with TemporaryDirectory() as tmp:
            run(args.binary.resolve(), Path(tmp), tokenizer)
