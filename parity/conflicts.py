"""Go-only OPT-3 regression. Exercise real learning jobs using synthetic loopback calls."""

import argparse
import asyncio
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from . import consolidation, evolution
from . import learning as L
from .compare import require
from .reference import verify

PORT = "The only permitted TCP port for the Cedar monitoring service in production is {}."
PAIRS = {
    "routing": ("Forward Twilio calls to Mitel", "Forward Mitel calls to Twilio"),
    "cedar": (PORT.format(7412), PORT.format(9635)),
    "release": ("The release should use the stable configuration.",
                "The release should not use the stable configuration."),
    "review": ("The scheduled review is on 2026-12-01.", "The scheduled review is on 2026-12-02."),
    "backend": ("The backend must run server v1.5.", "The backend must run server v1.6."),
}


def trial(binary, tmp, mode, vectors, reverse):
    path = asyncio.run(consolidation.seed(tmp / "trial.db", []))
    control = L.Control()
    control.assistant = "Noted."

    class Handler(L.scripted_handler(control)):
        def _answer(self, kind, body):
            if kind == "embed":
                # Force maximum cosine similarity even for contradictory assertions.
                return self._json({"data": [{"index": 0, "embedding": [1.0, 0.0, 0.0]}]})
            return super()._answer(kind, body)

    turn = 0

    def submit(topic, text, **hints):
        nonlocal turn
        turn += 1
        control.fault(payload=L.answer(L.candidate(text, topic, **hints)))
        result = L.chat(port, text, session=f"case-{turn}", memory="off")
        require(result.status_code == 200, f"foreground turn {turn}")
        return evolution.settled(port, turn)

    with L.service([binary], tmp, record_db=path, handler=Handler,
                   embeddings=L.MODEL if vectors else None,
                   serve_args=(*L.FLAGS, mode, "--job-workers", "1"),
                   learning={"upstream_idle_grace_seconds": 0, "poll_interval_seconds": .02}) as (port, _):
        for topic, pair in PAIRS.items():
            first, second = reversed(pair) if reverse else pair
            submit(topic, first)
            hit = L.search(port, second)[0]
            require(hit["memory"]["content"] == first and hit["semantic_score"] == int(vectors),
                    f"{topic} must reach the learner as a top hit")
            stats = submit(topic, second)
        require(stats["created"] == 2 * len(PAIRS) and not stats["duplicate"]
                and not stats.get("reinforced"), f"conflict collapsed in {mode}: {stats}")
        # A real repeat must match its own row once both alternatives exist.
        stats = submit("routing", PAIRS["routing"][0])
        if mode == "--learn-evolve":
            require(stats["reinforced"] == 1, "lost confirmation")
            # Both can be retrieved. Resolve the target by its content, never its rank.
            ports = {h["memory"]["content"]: h["memory"]["id"]
                     for h in L.search(port, PORT.format(7412)) if h["memory"]["topic"] == "cedar"}
            require(set(ports) == set(PAIRS["cedar"]), "missing alternate port")
            target = ports[PORT.format(7412)]
            stats = submit("cedar", PORT.format(8070), operation_hint="supersede",
                           explicit_correction=True, supersedes_memory_ids=[target])
            require(stats["superseded"] == 1, "explicit correction blocked")
        else:
            require(stats["duplicate"] == 1, "repeat escaped duplicate guard")

    with closing(sqlite3.connect(path)) as db:
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "integrity")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "foreign keys")
        records = db.execute("SELECT content, status, observation_count FROM memories").fetchall()
        expected = [(text, "active", 1) for pair in PAIRS.values() for text in pair]
        if mode == "--learn-evolve":
            expected.remove((PAIRS["routing"][0], "active", 1))
            expected.extend([(PAIRS["routing"][0], "active", 2), (PORT.format(8070), "active", 1)])
            expected.remove((PORT.format(7412), "active", 1))
            expected.append((PORT.format(7412), "superseded", 1))
            require(db.execute("SELECT new.content FROM memories old JOIN memories new "
                               "ON old.superseded_by=new.id WHERE old.id=? AND old.valid_until IS NOT NULL",
                               (target,)).fetchall() == [(PORT.format(8070),)], "lost history")
        require(sorted(records) == sorted(expected), "wrong committed content or counts")
        # Each observation must cite the assertion it supports, including the predecessor.
        evidence = db.execute(
            "SELECT m.content,e.content FROM memories m JOIN memory_observations o ON o.memory_id=m.id "
            "JOIN memory_observation_sources s ON s.observation_id=o.id JOIN events e ON s.event_id=e.id "
            "WHERE e.event_type='message.user'").fetchall()
        require(sorted(evidence) == sorted((text, text) for text, _, n in expected for _ in range(n)),
                "crossed evidence")
    print(f"PASS {mode} vectors={vectors} reverse={reverse} rank=1 pairs={len(PAIRS)} evidence intact")


def consolidation_veto(binary, tmp):
    path = asyncio.run(consolidation.seed(tmp / "merge.db", PAIRS["cedar"]))
    before = consolidation.inspect(path)
    proposal = dict(cluster_id=0, survivor_id="mem-a", conflict=False, canonical_content=PORT.format(7412))
    script = consolidation.Script(consolidation.response([proposal]))
    with consolidation.serve(binary, tmp, path, script) as (port, _):
        stats = consolidation.passed(port)
        require(stats["conflicts"] == 1 and not stats["merged"], "unsafe merge accepted")
    after = consolidation.inspect(path)
    for key in ("memories", "sources", "observations", "fts"):
        require(before[key] == after[key], f"merge altered {key}")
    require([row[0] for row in after["audits"]] == ["consolidation.conflict", "consolidation.pass"],
            "missing conflict audit")
    print("PASS contradictory consolidation proposal audited without mutation")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    binary = parser.parse_args().binary.resolve()
    verify()
    for mode in ("--learn-new", "--learn-evolve"):
        for vectors in (False, True):
            for reverse in (False, True):
                with TemporaryDirectory() as tmp:
                    trial(binary, Path(tmp), mode, vectors, reverse)
    with TemporaryDirectory() as tmp:
        consolidation_veto(binary, Path(tmp))


if __name__ == "__main__":
    main()
