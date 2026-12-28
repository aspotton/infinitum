"""Exercise opt-in memory evolution against the Python reference and real Go HTTP.

All data is synthetic. Only disposable SQLite files and loopback endpoints are used.
"""
import argparse
import contextlib
import json
import re
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from fastapi.testclient import TestClient

from infinitum.app import create_app

from . import db_diff
from . import learning as L
from .compare import require
from .reference import verify

TOPIC = "juniper-deployment"
ORIGINAL = "Juniper staging runs Podman Quadlet."
DETAIL = "Juniper staging runs Podman Quadlet under the deploy account."
CURRENT = "Juniper staging now runs Kubernetes."
TURNS = [
    "We run Juniper staging using Podman Quadlet.",
    "Confirmed again that Juniper staging runs Podman Quadlet.",
    "Juniper staging uses Podman Quadlet under the deploy account.",
    "Correction, Juniper staging switched from Podman Quadlet to Kubernetes.",
]
TABLES = ("memories", "memory_sources", "memory_observations",
          "memory_observation_sources", "memory_embeddings", "memories_fts")


class Evolution(L.Control):
    """Resolve model targets from what each runtime actually showed."""

    def __init__(self):
        super().__init__()
        self.assistant = "Noted."
        self.target = ""

    def learn(self, body):
        step = self.calls["learn"]
        prompt = db_diff._text(body["messages"])
        require(TURNS[step - 1] in prompt, "learner saw the wrong interaction")
        if step == 1:
            return L.answer(L.candidate(ORIGINAL, TOPIC, valid_from="2026-01-01"))
        expected = DETAIL if step == 4 else ORIGINAL
        match = re.search(r"^(\S+) \| fact \| " + TOPIC + r" \| " + re.escape(expected) + "$",
                          prompt, re.M)
        require(match is not None, f"missing current target on turn {step}")
        if self.target:
            require(self.target == match[1], "refinement changed identity")
        self.target = match[1]
        if step == 2:
            return L.answer(L.candidate(ORIGINAL, "drifted-topic", operation_hint="reinforce",
                                        confidence=0.7, reinforces_memory_id=self.target))
        if step == 3:
            return L.answer(L.candidate(DETAIL, TOPIC, operation_hint="supersede",
                                        supersedes_memory_ids=[self.target], valid_from="2026-09-01"))
        return L.answer(L.candidate(CURRENT, "juniper-kubernetes", operation_hint="supersede",
                                    explicit_correction=True, supersedes_memory_ids=[self.target],
                                    valid_from="2026-12-24"))


def server(binary, tmp, db, control, workers=1):
    return L.service([binary], tmp, record_db=db, embeddings=L.MODEL,
                     serve_args=(*L.FLAGS, "--learn-evolve", "--job-workers", str(workers)),
                     learning={"upstream_idle_grace_seconds": 0, "poll_interval_seconds": 0.02,
                               "timeout_seconds": 10}, handler=L.scripted_handler(control))


def settled(port, total):
    stats = L.wait_for("evolution jobs", lambda: L.status(port)["jobs"]["learning"],
                       lambda x: x["done"] + x["failures"] >= total)
    require(stats["done"] == total and not stats["failures"], f"unexpected outcome {stats}")
    return stats


def checkpoint(source, path):
    with contextlib.closing(sqlite3.connect(path)) as db:
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "SQLite integrity")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "foreign keys")
    return db_diff.dump(path, wanted=TABLES, align=L.align_map(source, path))


def reference(path, source):
    control = Evolution()
    clock = L.ReferenceIds()
    results = []
    with L.scripted(control) as (port, _), clock.installed():
        cfg = db_diff._config(path, port)
        cfg.learning.topic_summaries = False
        with TestClient(create_app(cfg)) as client:
            for i, text in enumerate(TURNS, 1):
                clock.turn = i
                reply = client.post(L.CHAT, json={"model": L.LEARN_CHAT,
                                    "messages": [{"role": "user", "content": text}]},
                                    headers={**L.CONTEXT, "X-Infinitum-Session-ID": f"evo-{i}",
                                             "X-Infinitum-Memory": "off"})
                require(reply.status_code == 200, f"Python turn {i}")
                db_diff.drain(path)
                results.append(checkpoint(source, path))
    require(control.calls["learn"] == len(TURNS), "reference did not learn every turn")
    return results


def live_recall(port, seen, target):
    """Verify the current state on the wire and the predecessor through its ID."""
    L.drain(seen)
    reply = L.chat(port, "What runs Juniper staging now?", session="already-warm",
                   learning="off", debug=True)
    require(reply.status_code == 200 and L.trace(reply)["x-infinitum-retrieval"] != "session",
            "old pinned context survived a correction")
    body = json.dumps(L.only_chat(seen))
    require(CURRENT in body and "Podman" not in body, f"wrong injection after correction {body}")
    old = L.httpx.get(f"http://{L.HOST}:{port}/memory/{target}", timeout=5).json()
    require(old["status"] == "superseded" and old["content"] == DETAIL
            and old["valid_until"] and old["valid_from"] == "2026-01-01"
            and len(old["observations"]) == 3, f"broken history {old}")
    ids = {h["memory"]["id"] for h in L.search(port, CURRENT)}
    require(target not in ids and old["superseded_by"] in ids, "incorrect active search hits")


def overlap(binary, tmp):
    """Simultaneous identical facts must retain two independent assertions."""
    db = L.fresh(tmp, "overlap")
    control = L.Control()
    hold = control.hold_learner()
    for _ in range(2):
        control.fault(payload=L.answer(L.candidate(ORIGINAL, TOPIC)))
    with server(binary, tmp, db, control, workers=2) as (port, _):
        try:
            for i in range(2):
                require(L.chat(port, TURNS[i], session=f"pair-{i}", memory="off").status_code == 200,
                        "overlap foreground failure")
            L.wait_for("concurrent extraction", lambda: control.learn_peak, lambda n: n == 2)
        finally:
            control.release(hold)
        stats = settled(port, 2)
        require((stats["created"], stats["reinforced"], control.calls["learn"]) == (1, 1, 2),
                f"lost a confirmation or repeated extraction {stats}")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        rows = conn.execute("SELECT id, observation_count FROM memories WHERE topic=?",
                            (TOPIC,)).fetchall()
        require(len(rows) == 1 and rows[0][1] == 2, f"overlapping creates {rows}")
        sessions = conn.execute("SELECT session_id FROM memory_observations WHERE memory_id=?"
                                " ORDER BY session_id", (rows[0][0],)).fetchall()
        require(sessions == [("pair-0",), ("pair-1",)], "overlap lost session provenance")
    print("PASS simultaneous confirmations retained two observations on one memory")


def recovery(binary, tmp):
    """A mode switch cannot upgrade old jobs or downgrade pending corrections."""
    db = L.fresh(tmp, "recovery")
    control = L.Control()
    control.fault(payload=L.answer(L.candidate(ORIGINAL, TOPIC)))
    with server(binary, tmp, db, control) as (port, _):
        L.chat(port, TURNS[0], session="replay", memory="off")
        require(settled(port, 1)["created"] == 1, "seed job failed")
    with contextlib.closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("UPDATE jobs SET status='running',locked_at='1999-01-01',attempts=1")
    control = L.Control()
    with L.recorder(binary, tmp, db, control) as (port, _):
        jobs = L.status(port)["jobs"]
        require(not jobs["learn_recovered"] and not jobs["queue"]["pending_eligible_learn_interaction"],
                "creation-only mode claimed an evolution job")
    with contextlib.closing(sqlite3.connect(db)) as conn, conn:
        require(conn.execute("SELECT status FROM jobs").fetchall() == [("running",)],
                "creation-only mode changed an evolution job")
        conn.execute("INSERT INTO jobs SELECT 'earlier','learn_interaction','pending',payload_json,"
                     "created_at,run_after,0,NULL,NULL FROM jobs LIMIT 1")
        conn.execute("INSERT INTO meta VALUES ('go_learn_eligible|earlier','1')")
    control = L.Control()
    control.fault(payload=L.answer(L.candidate("Unexpected replay content.", "other")))
    with server(binary, tmp, db, control) as (port, _):
        stats = settled(port, 1)
        require(stats["duplicate"] == 1 and not stats["created"], f"replayed mutation {stats}")
        require(L.status(port)["jobs"]["learn_recovered"] == 1, "interrupted job not recovered")
    with contextlib.closing(sqlite3.connect(db)) as conn:
        require(conn.execute("SELECT status,attempts FROM jobs WHERE id='earlier'").fetchone()
                == ("pending", 0), "evolution consumed a create-only job")
        require(conn.execute("SELECT content,observation_count FROM memories WHERE id NOT LIKE"
                             " 'seed-%'").fetchall() == [(ORIGINAL, 1)], "duplicate altered evidence")
    print("PASS restart replay is idempotent and mode-specific jobs stay isolated")


def run(binary, tmp):
    source = L.fresh(tmp, "source")
    ref = tmp / "python.db"
    L.copy(source, ref)
    expected = reference(ref, source)
    # Re-run each prefix on a fresh copy to inspect every committed state
    # offline while keeping the exclusive recorder and test ID sequence intact.
    for index, want in enumerate([*expected, expected[-1]], 1):
        live = index > len(expected)
        count = min(index, len(expected))
        path = tmp / f"go-{index}.db"
        L.copy(source, path)
        if live:
            with contextlib.closing(sqlite3.connect(path)) as conn, conn:
                conn.execute("INSERT INTO topics VALUES (?, ?, 1, ?)",
                             (TOPIC, ORIGINAL, L.CLOCK.isoformat()))
        control = Evolution()
        with server(binary, tmp, path, control) as (port, seen):
            require(L.status(port)["evolution_enabled"], "evolution not enabled")
            for i, text in enumerate(TURNS[:count], 1):
                if i == 4 and live:
                    for _ in range(2):
                        warm = L.chat(port, "What runs Juniper staging now?", session="already-warm",
                                      learning="off", debug=True)
                    require(L.trace(warm)["x-infinitum-retrieval"] == "session", "pin not warm")
                reply = L.chat(port, text, session=f"evo-{i}", memory="off")
                require(reply.status_code == 200, f"Go turn {i}")
                stats = settled(port, i)
            require(control.calls["learn"] == count, "unexpected extraction count")
            counters = tuple(stats[k] for k in ("created", "reinforced", "refined", "superseded"))
            require(counters == (1 + int(count == 4), int(count >= 2), int(count >= 3),
                                 int(count == 4)), f"wrong counts {stats}")
            if live:
                live_recall(port, seen, control.target)
                print("PASS warm session replaced the old fact while ID lookup preserved history")
                continue
        got = checkpoint(source, path)
        found = db_diff.diff([want], [got])
        require(not found, f"turn {count} differences " + "\n".join(map(str, found[:5])))
        print(f"PASS evolution turn {count} matches Python across {len(TABLES)} tables")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory(prefix="infinitum-evolution-") as tmp:
        binary = args.binary.resolve()
        run(binary, Path(tmp))
        overlap(binary, Path(tmp))
        recovery(binary, Path(tmp))


if __name__ == "__main__":
    main()
