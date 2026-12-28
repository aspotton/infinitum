"""Exercise opt-in Go summaries on disposable stores with scripted loopback providers."""

import argparse
import contextlib
import json
import re
import sqlite3
import threading
from pathlib import Path
from tempfile import TemporaryDirectory

from fastapi.testclient import TestClient

from infinitum.app import create_app

from . import db_diff
from . import learning as L
from .compare import require
from .evolution import settled
from .reference import verify

TOPIC = "juniper-operations"
FIRST = "Juniper staging runs Podman Quadlet."
SECOND = "The Juniper office is in Oslo."
CURRENT = "Juniper staging runs Kubernetes."
SUMMARY = "Juniper operations use Podman Quadlet in staging and have an Oslo office."


class Script(L.Control):
    def __init__(self):
        super().__init__()
        self.assistant = "Recorded."
        self.prompts = []
        self.started = threading.Event()
        self.release = threading.Event()
        self.hold = False

    def learn(self, body):
        prompt = db_diff._text(body["messages"])
        if "Change deployment" in prompt:
            match = re.search(r"^(\S+) \| fact \| " + TOPIC + " \\| " + re.escape(FIRST) + "$", prompt, re.M)
            require(match, "the old fact was not shown")
            return L.answer(L.candidate(CURRENT, TOPIC, operation_hint="supersede",
                                        supersedes_memory_ids=[match[1]], explicit_correction=True))
        text = SECOND if "office" in prompt.lower().split("interaction:")[-1] else FIRST
        return L.answer(L.candidate(text, TOPIC))

    def summary(self, body):
        require(body["max_tokens"] == 512 and body["model"] == L.LEARN_CHAT and not body["stream"],
                "summary model or budget differs")
        prompt = body["messages"][-1]["content"]
        self.prompts.append(prompt)
        if self.hold and len(self.prompts) == 1:
            self.started.set()
            require(self.release.wait(15), "summary was never released")
            return L.text_answer("STALE Podman answer")
        if CURRENT in prompt:
            return L.text_answer(CURRENT)
        if len(self.prompts) == 1:
            return {"choices": [{"message": {"reasoning_content": "private", "content": ""}}]}
        return L.text_answer(SUMMARY)


def serve(binary, tmp, db, script, enabled=True, **settings):
    flags = [*L.FLAGS, "--learn-evolve", "--job-workers", "2"]
    if enabled:
        flags.append("--topic-summaries")
    return L.service([binary], tmp, record_db=db, handler=L.scripted_handler(script), embeddings=L.MODEL,
                     serve_args=flags, learning={"topic_summary_min_memories": 1,
                     "topic_summary_debounce_seconds": 0, "poll_interval_seconds": 0.02,
                     "upstream_idle_grace_seconds": 0, "timeout_seconds": 20, **settings})


def send(port, text, i):
    reply = L.chat(port, text, session=f"summary-{i}", memory="off")
    require(reply.status_code == 200, "foreground chat failed")
    return settled(port, i)


def wait_batches(port, n):
    return L.wait_for("summary commits", lambda: L.status(port)["jobs"]["summaries"],
                      lambda v: v["done"] == n and not v["queue"]["dirty"])


def inspect(path):
    with contextlib.closing(sqlite3.connect(path)) as db:
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "SQLite integrity")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "foreign key violation")
        require(not db.execute("SELECT * FROM topic_updates").fetchall(), "dirty rows missing a refresh")
        return db.execute("SELECT topic,summary,memory_count FROM topics WHERE topic=?", (TOPIC,)).fetchall()


def compare(binary, tmp):
    source = L.fresh(tmp, "source")
    db, ref = tmp / "go.db", tmp / "python.db"
    L.copy(source, db)
    L.copy(source, ref)
    py, go = Script(), Script()
    clock = L.ReferenceIds()
    with L.scripted(py) as (port, _), clock.installed():
        cfg = db_diff._config(ref, port)
        cfg.learning.topic_summary_min_memories = 1
        with TestClient(create_app(cfg)) as client:
            for i, text in enumerate([FIRST, SECOND], 1):
                clock.turn = i
                reply = client.post(L.CHAT, json={"model": L.LEARN_CHAT,
                                    "messages": [{"role": "user", "content": text}]},
                                    headers={**L.CONTEXT, "X-Infinitum-Session-ID": f"summary-{i}",
                                             "X-Infinitum-Memory": "off"})
                require(reply.status_code == 200, "Python chat failed")
                db_diff.drain(ref, timeout=15)
    with serve(binary, tmp, db, go) as (port, _):
        require(L.status(port)["topic_summaries_enabled"], "missing enablement diagnostic")
        for i, text in enumerate([FIRST, SECOND], 1):
            send(port, text, i)
            stats = wait_batches(port, i)
        require(stats["written"] == 2 and stats["fallbacks"] == 1, f"summary counters {stats}")
    for script in (py, go):
        require(len(script.prompts) == 2 and "Active memory sample (1 of 1" in script.prompts[0],
                f"missing bootstrap {script.prompts}")
        require("Current active memory state" in script.prompts[1] and "private" not in script.prompts[1]
                and SECOND in script.prompts[1], "fallback or incremental prompt changed")
    def aligned(script):
        return [re.sub(r"mem_[0-9a-f]+", "aligned", text) for text in script.prompts]
    require(aligned(py) == aligned(go), f"summary inputs differ {aligned(py)} vs {aligned(go)}")
    require(inspect(ref) == inspect(db) == [(TOPIC, SUMMARY, 2)], "topic row mismatch")
    print("PASS Python and Go bootstrap, reasoning fallback, incremental prompts and stored topic agree")


def overlap(binary, tmp):
    db, script = L.fresh(tmp, "overlap"), Script()
    script.hold = True
    with serve(binary, tmp, db, script) as (port, seen):
        try:
            send(port, FIRST, 1)
            require(script.started.wait(5), "summary was not claimed")
            require(send(port, "Change deployment to Kubernetes for Juniper staging.", 2)["superseded"] == 1,
                    "refresh blocked the correction")
            for _ in range(2):
                reply = L.chat(port, CURRENT, session="warm", learning="off", debug=True)
            require(L.trace(reply)["x-infinitum-retrieval"] == "session", "no cached chat")
            require(len(script.prompts) == 1, "competing same-topic summary")
        finally:
            script.release.set()
        stats = wait_batches(port, 1)
        require(stats["stale"] == 1 and stats["written"] == 1 and len(script.prompts) == 2, str(stats))
        require(FIRST not in script.prompts[1] and CURRENT in script.prompts[1], "obsolete bootstrap input")
        L.drain(seen)
        reply = L.chat(port, CURRENT, session="warm", learning="off", debug=True)
        require(L.trace(reply)["x-infinitum-retrieval"] != "session", "summary did not invalidate pin")
        body = json.dumps(L.only_chat(seen))
        require("topic-summary | topic=" + TOPIC in body and "Podman" not in body, body)
    require(inspect(db) == [(TOPIC, CURRENT, 1)], "stale summary won")
    print("PASS held summary allowed a correction, stale result discarded and warm chat refreshed")


def recover(binary, tmp):
    db = L.fresh(tmp, "restart")
    with serve(binary, tmp, db, Script(), topic_summary_debounce_seconds=3600) as (port, _):
        send(port, FIRST, 1)
        require(L.status(port)["jobs"]["summaries"]["queue"]["pending"] == 1, "no pending job")
    with contextlib.closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("UPDATE jobs SET status='running',locked_at='old',run_after='1999',attempts=1 "
                     "WHERE job_type='refresh_topic_summary'")
        conn.execute("INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,attempts,locked_at) "
                     "SELECT 'foreign',job_type,status,payload_json,created_at,run_after,attempts,locked_at "
                     "FROM jobs WHERE job_type='refresh_topic_summary'")
    script = Script()
    with serve(binary, tmp, db, script, enabled=False) as (port, _):
        require(not L.status(port)["topic_summaries_enabled"], "summary enabled implicitly")
    with serve(binary, tmp, db, script) as (port, _):
        require(wait_batches(port, 1)["queue"]["recovered"] == 1, "wrong restart count")
    require(len(script.prompts) == 1 and len(inspect(db)) == 1, "incorrect restart result")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        require(conn.execute("SELECT status,locked_at,attempts FROM jobs WHERE id='foreign'").fetchone()
                == ("running", "old", 1), "foreign job changed")
    print("PASS restart recovered only enrolled work, identical unowned Python job left alone")


def faults(binary, tmp):
    class Outage(Script):
        def summary(self, body):
            if self.calls["summary"] == 1:
                raise L.Status(503)
            return L.text_answer("Service restored")

    script = Outage()
    db = L.fresh(tmp, "outage")
    with serve(binary, tmp, db, script) as (port, _):
        send(port, FIRST, 1)
        result = wait_batches(port, 1)
        require(script.calls["summary"] == 2 and result["retries"] == 1
                and result["written"] == 1, f"failed recovery {result}")
    require(inspect(db) == [(TOPIC, "Service restored", 1)], "retry did not commit")

    db, script = L.fresh(tmp, "invalid"), Script()
    with serve(binary, tmp, db, script, topic_summary_debounce_seconds=3600) as (port, _):
        send(port, FIRST, 1)
    with contextlib.closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("UPDATE jobs SET payload_json = replace(payload_json,?,?),run_after='1999' "
                     "WHERE job_type='refresh_topic_summary'", (L.LEARN_CHAT, "different-model"))
    with serve(binary, tmp, db, script) as (port, _):
        result = L.wait_for("tampered job rejected", lambda: L.status(port)["jobs"]["summaries"],
                            lambda x: x["failures"] > 0)
        require(result["queue"]["dirty"] == 1 and result["queue"]["failed"] == 1
                and not script.calls["summary"] and not result["retries"], str(result))
    print("PASS transient retry committed once and a modified job failed before any summary call")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory(prefix="infinitum-summaries-") as directory:
        for check in (compare, overlap, recover, faults):
            check(args.binary.resolve(), Path(directory))


if __name__ == "__main__":
    main()
