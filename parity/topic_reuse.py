"""OPT-2. Compare actual extraction prompts and applied topics on scripted turns."""

import argparse
import asyncio
import json
import re
import sqlite3
import subprocess
from contextlib import closing
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from fastapi.testclient import TestClient

from infinitum.app import create_app
from infinitum.database import Database
from infinitum.models import Event, Memory

from . import db_diff, evolution
from . import learning as L
from .compare import require
from .reference import verify

RARE = "argocd-deploy-pipeline"
FACT = "Deploy pipeline standardized on ArgoCD instead of Jenkins"
PARAPHRASE = "GitOps automation choice reconfirmed."
FREQUENT = "catalog-00"
DATED = "rehearsal-2026-01-01"
NEXT = "rehearsal-2026-01-02"


@dataclass(frozen=True)
class Case:
    label: str
    kind: str
    prior: str
    stored: str
    query: str
    proposed: str
    content: str
    expected: str
    channel: str = ""


# Each trial starts afresh. "expected" is the observed policy baseline.
# For reuse, "prior" is the independently labeled desired topic.
CASES = [
    Case("hidden-alias", "reuse", RARE, FACT, PARAPHRASE,
         "argocd-deployment-pipeline", FACT, RARE, "omitted"),
    Case("hidden-drift", "reuse", RARE, FACT, PARAPHRASE,
         "gitops-choice", FACT, "gitops-choice", "omitted"),
    Case("hidden-paraphrase", "reuse", RARE, FACT, PARAPHRASE,
         "gitops-choice", "ArgoCD is the chosen deployment tool, replacing Jenkins.",
         "gitops-choice", "omitted"),
    Case("nearby", "reuse", RARE, FACT, "Deploy pipeline standardized on ArgoCD over Jenkins",
         RARE, FACT, RARE, "nearby"),
    Case("nearby-drift", "reuse", RARE, FACT, "Deploy pipeline standardized on ArgoCD over Jenkins",
         "gitops-choice", FACT, "gitops-choice", "nearby"),
    Case("listed", "reuse", FREQUENT, "Canary gate requires signed approval.",
         "Reconfirm rollout policy.", FREQUENT, "Canary gate requires signed approval.",
         FREQUENT, "listed"),
    Case("one-off", "distinct", RARE, FACT, "Lime trees prefer sunlight.",
         "lime-care", "Lime trees prefer sunlight.", "lime-care"),
    Case("projects", "distinct", "juniper-deploy", "Juniper deploys via Podman.",
         "JuniperX ships on Kubernetes.", "juniperx-rollout", "JuniperX ships on Kubernetes.",
         "juniperx-rollout"),
    Case("project-prefix", "distinct", "juniper-deploy", "Juniper deploys via Podman.",
         "JuniperX ships on Kubernetes.", "juniperx-deploy", "JuniperX ships on Kubernetes.",
         "juniper-deploy"),
    Case("project-reverse", "distinct", "juniperx-deploy", "JuniperX ships on Kubernetes.",
         "Juniper deploys via Podman.", "juniper-deploy", "Juniper deploys via Podman.",
         "juniperx-deploy"),
    Case("versions", "distinct", "cedar-v1", "Cedar v1 uses HTTP.",
         "Cedar v2 uses gRPC.", "cedar-v2", "Cedar v2 uses gRPC.", "cedar-v2"),
    Case("dates", "distinct", DATED, "January 1 rehearsal is local.",
         "January 2 rehearsal is remote.", NEXT, "January 2 rehearsal is remote.", NEXT),
    Case("bridge", "uncertain", DATED, "January 1 rehearsal is local.",
         "Rehearsal needs a host.", "rehearsal", "Rehearsal needs a host.", DATED),
    Case("ports", "conflict", "cedar-monitoring", "Cedar listens on port 7412.",
         "Cedar only accepts 9635.", "cedar-monitoring", "Cedar only accepts 9635.",
         "cedar-monitoring"),
]


async def seed(path, case):
    db = Database(str(path))
    await db.connect()
    try:
        # Forty names outrank every singleton. Freeze legacy startup repair so
        # the two learners see the same state, including both dated siblings.
        await db.set_meta_value("topic_canonicalization_done", "1")
        items = [(f"catalog-{i:02}", f"Index{i} entry{j}") for i in range(40) for j in range(2)]
        items.append((case.prior, case.stored))
        if case.label == "bridge":
            items.append((NEXT, "January 2 rehearsal is remote."))
        for i, (topic, text) in enumerate(items):
            at = L.CLOCK - timedelta(hours=2, minutes=-i)
            event = Event(id=f"evt-seed-{i}", session_id="earlier", event_type="message.user",
                          role="user", content=text, created_at=at)
            await db.add_event(event)
            memory = Memory(id=f"seed-{i}", topic=topic, content=text, created_at=at,
                            updated_at=at, source_event_ids=[event.id])
            await db.create_memory(memory, session_id=event.session_id)
    finally:
        await db.close()


class Capture(L.Control):
    def __init__(self, case, extra=()):
        super().__init__()
        self.case = case
        self.extra = extra
        self.assistant = "Noted."
        self.prompt = ""

    def learn(self, body):
        self.prompt = db_diff._text(body["messages"])
        return L.answer(L.candidate(self.case.content, self.case.proposed), *self.extra)


def reference(path, control):
    clock = L.ReferenceIds()
    with L.scripted(control) as (port, _), clock.installed():
        cfg = db_diff._config(path, port)
        cfg.embeddings.enabled = False
        cfg.learning.topic_summaries = False
        with TestClient(create_app(cfg)) as client:
            clock.turn = 1
            reply = client.post(L.CHAT, json={"model": L.LEARN_CHAT, "messages": [
                {"role": "user", "content": control.case.query}]}, headers={
                    **L.CONTEXT, "X-Infinitum-Session-ID": "later", "X-Infinitum-Memory": "off"})
            require(reply.status_code == 200, "reference chat failed")
            db_diff.drain(path)
    require(control.calls["learn"] == 1 and not control.calls["embed"], "unexpected Python calls")


PREFIX_CASES = ("project-prefix", "project-reverse")


def run_go(server, tmp, path, control, lane, *, guarded):
    case = control.case
    settings = {"upstream_idle_grace_seconds": 0, "poll_interval_seconds": 0.02}
    flags = (*L.FLAGS, "--learn-evolve", "--job-workers", "1")
    # Pin the Python comparison to frequency. The ranked lane must exercise
    # the binary default. Pre-guard builds do not recognize the flag.
    if guarded and lane != "ranked":
        flags += ("--topic-selection", "frequency")
    with L.service([server], tmp, record_db=path, handler=L.scripted_handler(control),
                   serve_args=flags,
                   learning=settings) as (port, _):
        if guarded:
            mode = "relevance" if lane == "ranked" else "frequency"
            require(L.status(port)["topic_selection"] == mode, "wrong selection policy")
        reply = L.chat(port, case.query, session="later", memory="off")
        require(reply.status_code == 200, "Go chat failed")
        evolution.settled(port, 1)
    require(control.calls["learn"] == 1 and not control.calls["embed"], "unexpected Go calls")


def trial(binary, server, tmp, src, case, lane, *, guarded=False):
    path = tmp / f"{lane}.db"
    L.copy(src, path)
    control = Capture(case)
    if lane == "python":
        reference(path, control)
    else:
        run_go(server, tmp, path, control, lane, guarded=guarded)
    prompt = control.prompt
    nearby = set(re.findall(r"^\S+ \| fact \| (\S+) \| ", prompt, re.M))
    listed = re.findall(r"^- (\S+)$", prompt, re.M)
    require(0 < len(listed) <= 40 and len(set(listed)) == len(listed)
            and not nearby.intersection(listed), "additional prompt names")
    require(lane == "ranked" or len(listed) == 40, "frequency list shrank")
    channel = "nearby" if case.prior in nearby else "listed" if case.prior in listed else "omitted"
    # Measure actual observation attribution, including reinforcement where
    # no new memory exists. A shared name does not imply a merged fact.
    with closing(sqlite3.connect(path)) as db:
        result = db.execute("SELECT m.topic, m.content, m.observation_count FROM memories m "
                            "JOIN memory_observations o ON o.memory_id=m.id "
                            "WHERE o.session_id='later' AND m.status='active'").fetchall()
        retained = db.execute("SELECT count(*) FROM memories WHERE status='active' "
                              "AND id LIKE 'seed-%'").fetchone()[0]
    require(len(result) == 1 and retained == 81 + (case.label == "bridge"),
            f"{lane} lost facts {result}")
    resolved, text, observations = result[0]
    expected = case.proposed if guarded and case.label in PREFIX_CASES else case.expected
    require(resolved == expected and text == case.content, f"{case.label} {lane} {result}")
    require(lane == "ranked" or not case.channel or case.channel == channel,
            f"{case.label} {lane} {channel}")
    same = case.kind == "reuse" and resolved == case.prior
    require(observations == (2 if same else 1), f"{case.label} {lane} event attribution")
    # Both runtimes use the same synthetic message contents. Count prompt
    # text with the Go fallback approximation, excluding envelope overhead.
    audit = json.loads(subprocess.check_output(
        [binary, "topic-audit", "--snapshot", path, "--since", L.CLOCK.isoformat()], timeout=30))
    require(audit["created"]["at_or_after"] == int(not same), "creation versus reinforcement")
    return channel, resolved, nearby, listed, (len(prompt) + 2) // 3, audit


def compare_selection(binary, server, tmp, src, case, baseline):
    ranked = trial(binary, server, tmp, src, case, "ranked", guarded=True)
    require(ranked[1:3] == baseline[1:3] and ranked[5] == baseline[5],
            f"{case.label} changed attribution or nearby hits with fixed proposals")
    require(ranked[4] <= baseline[4], "larger extraction prompt")
    return ranked


def mentions(binary, server):
    # Isolate suggestion visibility from the behavior of a particular model.
    # Both learners receive the same fixed answer, regardless of the list.
    for label, user, expected in (
        ("explicit", "Confirm Atlas sync.", "listed"),
        ("partial", "Confirm AtlasX sync.", "omitted"),
    ):
        fact = "The downstream mirror refreshes overnight."
        case = Case(label, "reuse", "atlas-sync", fact, user, "atlas-sync", fact,
                    "atlas-sync", "omitted")
        with TemporaryDirectory(prefix="infinitum-mentions-") as name:
            tmp = Path(name)
            src = tmp / "seed.db"
            asyncio.run(seed(src, case))
            base = trial(binary, server, tmp, src, case, "go", guarded=True)
            ranked = compare_selection(binary, server, tmp, src, case, base)
            require(ranked[0] == expected, f"{label} unexpected visibility {ranked[0]}")
            print(f"PASS {label} frequency={base[0]} relevance={ranked[0]} "
                  f"tokens~{base[4]}/{ranked[4]}")


def cedar_versions(server):
    """The same turn can produce one fact, a second fact, or an in-place detail."""
    prior = "Cedar v1 is a dedicated service on port 8412."
    v2 = "Cedar v2 is a dedicated service on port 9643."
    together = "Both Cedar v1 and Cedar v2 are currently in use."
    detail = prior + " Both versions remain in use."
    query = "We operate Cedar v2 as a separate service on port 9643. Both versions remain in use."
    case = Case("cedar", "distinct", "cedar-v1", prior, query, "cedar-v2", v2, "cedar-v2")

    with TemporaryDirectory(prefix="infinitum-cedar-") as name:
        tmp = Path(name)
        src = tmp / "seed.db"
        asyncio.run(seed(src, case))
        with closing(sqlite3.connect(src)) as db:
            original_id, = db.execute("SELECT id FROM memories WHERE topic='cedar-v1'").fetchone()
        for shape, extra in (
            ("separate", []),
            ("additional", [L.candidate(together, "cedar-versions")]),
            ("enriched", [L.candidate(detail, "cedar-v1", operation_hint="supersede",
                                      explicit_correction=False, supersedes_memory_ids=[original_id])]),
        ):
            prompt = None
            for lane in ("go", "ranked"):
                path = tmp / f"{shape}-{lane}.db"
                L.copy(src, path)
                control = Capture(case, extra)
                run_go(server, tmp, path, control, lane, guarded=True)
                require(f"{original_id} | fact | cedar-v1 | {prior}" in control.prompt,
                        "the target must be shown before an implicit edit")
                require(prompt is None or prompt == control.prompt, "Cedar prompt drift")
                prompt = control.prompt
                check_cedar(path, original_id, case,
                            detail=detail if shape == "enriched" else None,
                            together=together if shape == "additional" else None)
            print(f"PASS Cedar {shape}: both selectors kept each port, identity and evidence")


def check_cedar(path, original_id, case, *, detail, together):
    # Label each permitted outcome explicitly so unrelated extra writes fail.
    expected = [("cedar-v1", detail or case.stored, 2 if detail else 1),
                ("cedar-v2", case.content, 1)]
    later = ["cedar-v2"]
    if together:
        expected.append(("cedar-versions", together, 1))
        later.append("cedar-versions")
    if detail:
        later.append("cedar-v1")
    with closing(sqlite3.connect(path)) as db:
        rows = db.execute("SELECT topic,content,observation_count FROM memories "
                          "WHERE status='active' AND (id=? OR id NOT LIKE 'seed-%')",
                          (original_id,)).fetchall()
        require(sorted(rows) == sorted(expected), f"unexpected Cedar facts: {rows}")
        require(db.execute("SELECT topic,status FROM memories WHERE id=?", (original_id,)).fetchone()
                == ("cedar-v1", "active"), "v1 identity changed")
        # Every new observation must retain both messages. The original v1
        # observation and its source must remain attached to the same ID.
        evidence = db.execute(
            "SELECT m.topic,o.session_id,e.session_id,e.event_type,e.content "
            "FROM memory_observations o "
            "JOIN memories m ON m.id=o.memory_id "
            "JOIN memory_observation_sources s ON s.observation_id=o.id "
            "JOIN events e ON e.id=s.event_id WHERE m.id=? OR o.session_id='later'",
            (original_id,)).fetchall()
        wanted = [("cedar-v1", "earlier", "earlier", "message.user", case.stored)]
        for topic in later:
            wanted.append((topic, "later", "later", "message.user", case.query))
            wanted.append((topic, "later", "later", "message.assistant", "Noted."))
        require(sorted(evidence) == sorted(wanted), f"misattributed Cedar evidence: {evidence}")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "broken links")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--serve-binary", type=Path,
                        help="run the learner from another build and audit with --binary")
    parser.add_argument("--expect-legacy-prefix", action="store_true",
                        help="expect the two known collisions when testing a pre-fix binary")
    args = parser.parse_args()
    binary = args.binary.resolve()
    server = (args.serve_binary or binary).resolve()
    verify()
    shown = found = retrieved = reused = targets = flagged = distinct = 0
    joins = []
    costs = []
    ranked_costs = []
    ranked_shown = 0
    for case in CASES:
        with TemporaryDirectory(prefix="infinitum-topics-") as name:
            tmp = Path(name)
            src = tmp / "seed.db"
            asyncio.run(seed(src, case))
            ref = trial(binary, server, tmp, src, case, "python")
            go = trial(binary, server, tmp, src, case, "go",
                       guarded=not args.expect_legacy_prefix)
            if case.label in PREFIX_CASES and not args.expect_legacy_prefix:
                # Application intentionally diverges. Require the same prompt,
                # retained facts and attribution, with exactly one extra name.
                require(ref[0] == go[0] and ref[2:5] == go[2:5], "changed extraction prompt")
                require(go[-1]["topics"] == ref[-1]["topics"] + 1
                        and go[-1]["active_memories"] == ref[-1]["active_memories"],
                        "expected two distinct topics and unchanged fact count")
            else:
                require(ref == go, f"{case.label} prompt or application differs {ref} {go}")
            if not args.expect_legacy_prefix:
                ranked = compare_selection(binary, server, tmp, src, case, go)
                ranked_costs.append(ranked[4])
                ranked_shown += case.kind == "reuse" and ranked[0] != "omitted"
            channel, resolved, nearby, _, tokens, audit = go
            costs.append(tokens)
            if case.kind == "reuse":
                targets += 1
                shown += channel != "omitted"
                found += case.prior in nearby
                retrieved += len(nearby)
                reused += resolved == case.prior
                if resolved != case.prior:
                    flagged += audit["cross_topic"]["candidates"] > 0
            elif case.kind == "distinct":
                distinct += 1
                if resolved == case.prior:
                    joins.append(case.label)
            split = case.label in ("hidden-drift", "nearby-drift")
            require(audit["cross_topic"]["exact_text"] == int(split), "wrong exact split count")
            require(audit["cross_topic"]["candidates"] == int(split), "changed screen baseline")
            print(f"PASS {case.label} prior={channel} proposal={case.proposed} "
                  f"applied={resolved} prompt_tokens~{tokens}")
    expected = list(PREFIX_CASES) if args.expect_legacy_prefix else []
    require(joins == expected, f"unexpected project collisions {joins}")
    print(f"reuse={reused}/{targets} shown={shown}/{targets} nearby_precision={found}/{retrieved} "
          f"nearby_recall={found}/{targets} false_joins={len(joins)}/{distinct} "
          f"splits_flagged={flagged}/{targets-reused} prompt_tokens~{sum(costs)}")
    if not args.expect_legacy_prefix:
        print(f"ranked_shown={ranked_shown}/{targets} prompt_tokens~{sum(ranked_costs)}")
        mentions(binary, server)
        cedar_versions(server)


if __name__ == "__main__":
    main()
