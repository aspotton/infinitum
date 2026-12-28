"""Cross-runtime acceptance for Go memory extraction and new-memory creation.

One scripted scenario runs twice: once through the pinned Python runtime (the
reference lane, in-process, with downstream topic work switched off so the
reference is create-only like Go) and once through the Go binary with
``serve --learn-new``. A user states a durable fact in session A, the proxy
answers without waiting for extraction, the Go worker learns the fact, links
it to the recorded evidence, and a fresh session B on the same still-running
process sees it injected. The two stores are then compared row by row with the
db_diff normalization, and the Go process alone is driven through the
eligibility, fault, cache and control matrices plus the PR #69 repair
matrices: a true-overlap twin with both jobs in flight together, crafted
payload rejection shapes, committed-count truth through a forced rollback,
provider-marker privacy in the process log, and SIGTERM over a held
embedding at both interrupt points; the second-review matrices add malformed
embedding responses (float32 overflow, trailing garbage, read-only snapshot),
one answer naming the same episode twice, and an authentic durable job
replayed after restart with exactly one payload field drifted offline.

Everything is scripted loopback: no real model endpoint, no live database and
no credentials are contacted. Machinery reused from the existing lanes:

- ``db_diff``: the scripted endpoint pair (chat, embeddings and marker-routed
  extraction answers), the Scenario/Turn/MemorySpec tables, the decoded row
  dump and diff, the id normalization and the seeded-mutation selftest shape.
- ``jobs``/``record``: the lane shape (seed with Python, back up, serve Go from
  the copy, reopen with Python) and the seeded foreign-row preservation check.
- ``http_contract``: the Go service lifecycle plus the fixture streaming,
  tool-call and upstream-error responses the isolation matrix reuses.

Intentional differences from Python are reported rather than silently
tolerated: ``EXCLUDED`` and ``SCOPE`` name every table and column the two
runtimes cannot agree on, and the check prints them on every run.

    python -m parity.learning --binary build/infinitum   # the whole matrix
    python -m parity.learning --keep                     # keep the lane files
"""

import argparse
import asyncio
import contextlib
import hashlib
import json
import os
import re
import socket
import sqlite3
import subprocess
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from tempfile import TemporaryDirectory, mkdtemp

import httpx
import numpy as np
from fastapi.testclient import TestClient

from infinitum.app import create_app
from infinitum.compiler import ContextCompiler
from infinitum.config import AppConfig
from infinitum.database import Database
from infinitum.embeddings import EmbeddingClient
from infinitum.models import Memory, ScoredMemory, new_id as mint
from infinitum.retrieval import MemoryRetriever
from infinitum.tokenizer import TokenCounter

from . import db_diff
from .compare import require
from .db_diff import CLOCK, MODEL, Checkpoint, MemorySpec, Scenario, Turn, _Determinism, diff, dump
from .http_contract import CHAT, HOST, encode, request, service, upstream_response
from .reference import verify

FLAGS = ("--now", CLOCK.isoformat(), "--test-ids", "--tokenizer", "cl100k_base")
LEARN = "--learn-new"
DEADLINE = 25.0
CONTEXT = {"X-Infinitum-User-ID": "learn-user", "X-Infinitum-Project-ID": "learn-project"}
LEARN_CHAT = "learn-chat"

# No turn's user text is a substring of another turn's text or of any memory
# content, so the scripted prompt matcher always picks the intended turn.
SCENARIO = Scenario(
    turns=[
        Turn(
            user="Which database do the reports use?",
            assistant="The warehouse database, as usual.",
            session="juniper-a",
        ),
        Turn(
            user="Heads up: the Juniper staging service deploys with Podman Quadlet.",
            assistant="Noted: Podman Quadlet for Juniper staging.",
            session="juniper-a",
            memories=[
                MemorySpec(
                    content="The Juniper staging service deploys with Podman Quadlet.",
                    topic="juniper-staging",
                )
            ],
        ),
        # Same session as the create above, after the commit: a pinned
        # selection must have been invalidated on both sides.
        Turn(
            user="What do we already know about Juniper staging?",
            assistant="One deployment fact so far.",
            session="juniper-warm2",
        ),
        Turn(
            user="Please note: the Juniper staging machine answers to atlas-07.",
            assistant="Recorded the Juniper staging hostname.",
            session="juniper-c2",
            memories=[
                MemorySpec(
                    content="The Juniper staging machine answers to atlas-07.",
                    topic="juniper_staging",
                    importance=0.6,
                    confidence=0.85,
                    valid_from="2026-11-01",
                )
            ],
        ),
        # The fresh session B of the end-to-end contract: retrieval on,
        # learning off, no restart, and no answer fed back into the input.
        Turn(
            user="How is Juniper staging deployed?",
            assistant="With Podman Quadlet, on the atlas-07 machine.",
            session="juniper-b",
        ),
        Turn(
            user="One more thing: the Juniper staging alerts route to the on-call Slack channel.",
            assistant="Stored the Juniper staging alert routing.",
            session="juniper-d",
            memories=[
                MemorySpec(
                    content="Juniper staging alerts route to the on-call Slack channel.",
                    topic="juniper-alerts",
                    memory_type="decision",
                    importance=0.7,
                    confidence=0.95,
                )
            ],
        ),
    ]
)
EXTRA_HEADERS = {5: {"X-Infinitum-Learning": "off"}}
CREATES = sum(1 for turn in SCENARIO.turns if turn.memories)
LEARN_CALLS = len(SCENARIO.turns) - len(EXTRA_HEADERS)
# The facts the scenario must create, in creation order: content, the topic the
# deterministic canonicalization must file it under, and the memory type.
FACTS = [
    (spec.content, spec.topic.replace("_", "-"), spec.memory_type)
    for turn in SCENARIO.turns
    for spec in turn.memories
]
SEEDS = (
    ("seed-warehouse", "fact", "reports-storage", "The reports warehouse uses the cafe Postgres database"),
    ("seed-backfill", "procedure", "reports-runtime", "The reports team runs a backfill every first Friday"),
)

# Cross-runtime comparisons skip only what is named here, and every entry is
# printed on every run. ``jobs`` and ``meta`` are asserted per lane instead:
# Go also stages go_prepare_interaction rows and writes its namespaced
# eligibility keys there, which Python never does.
EXCLUDED = {
    "jobs": "Go stages preparation rows and eligibility keys Python does not have",
    "meta": "Go records namespaced go_learn_eligible keys; Python records its own maintenance keys",
}
CROSS_TABLES = tuple(table for table in db_diff.TABLES if table not in EXCLUDED) + ("memories_fts",)
SCOPE = {
    ("memories", "last_accessed_at"): "Python stamps access times on injected memories; "
    "the Go recorder never writes the memories table outside a learning commit",
}
# Each runtime mints its own random memory ids and --test-ids deliberately does
# not cover them, and the rendered injection line quotes the id text, so a
# created entry's token count depends on which random hex digits that process
# drew. Seeded rows (same id in both lanes) still compare exactly, which is what
# proves the renderer and budget agree. Recount each entry with its real id.
ID_TEXT_DEPENDENT = ("request_memories", "tokens")
ALIGNED = ("mem@", "obs@")
# Computed scores carry the same absolute tolerance the corpus and compare gates
# use (parity.compare.SCORE_TOLERANCE): 1e-6. Stored values stay exact, and a
# rank reversal still fails because rank is never rounded.
TOLERANT = {("request_memories", "score"): 6}
# The scripted embeddings endpoint's fixed output width.
DIM = len(db_diff._vector("dim"))


class Status(Exception):
    """An HTTP status the scripted endpoint should answer with."""


class Control:
    """Harness-side switches for one scripted endpoint pair.

    Every switch is explicit and bounded: a held learner response is always
    released by the phase that armed it, and a queued fault is consumed by the
    next extraction call, so no phase can leave state for the next one.
    """

    def __init__(self, scenario: Scenario = SCENARIO) -> None:
        self.scenario = scenario
        self.calls: Counter[str] = Counter()
        self.hold: threading.Event | None = None
        self.faults: list[dict] = []
        self.assistant: str | None = None
        self.embed_fail = False
        # Embedding gate: every embed input is logged in order (the defect-5
        # matrices route on it), and one may be armed to park a matching call
        # until the phase releases it. A true-overlap stint reads the learn
        # peak to prove two extractions were in flight at the same instant.
        self.embed_seen: list[str] = []
        self.embed_gate: tuple[object, threading.Event] | None = None
        self.embed_parked: str | None = None
        self.embed_park_learn = -1
        self.learn_inflight = 0
        self.learn_peak = 0

    def hold_learner(self) -> threading.Event:
        self.hold = threading.Event()
        return self.hold

    def release(self, event: threading.Event) -> None:
        require(self.hold is event, "a different hold is armed")
        self.hold = None
        event.set()

    def arm_embed(self, matches) -> threading.Event:
        """Park the next embedding whose input text matches, until released."""
        require(self.embed_gate is None, "an embedding gate is already armed")
        self.embed_gate = (matches, threading.Event())
        return self.embed_gate[1]

    def fault(self, **action):
        """Queue one behavior for the next extraction call."""
        self.faults.append(action)

    def summary(self, body: dict):
        raise AssertionError("topic work reached the loopback outside the summary trial")

    def learn(self, body: dict):
        """Answer one extraction call: the scenario's answer, or the queued fault.

        A fault names one transport: an HTTP status (optionally with a
        provider body), raw (possibly malformed) content, a whole payload,
        content delivered only as schema-shaped tool call arguments, or a
        reasoning-only reply with no final content.
        """
        self.learn_inflight += 1
        self.learn_peak = max(self.learn_peak, self.learn_inflight)
        try:
            if self.hold is not None:
                require(self.hold.wait(30), "held learner response never released")
            fault = self.faults.pop(0) if self.faults else None
            if fault:
                if fault.get("status"):
                    raise Status(fault["status"], fault.get("body"))
                if "raw" in fault:
                    return "application/json", str(fault["raw"]).encode()
                if "delay" in fault:
                    time.sleep(fault["delay"])
                    return db_diff._chat_body(self.scenario, body)
                if "payload" in fault:
                    return fault["payload"]
                if "text" in fault:
                    return db_diff._envelope(fault["text"])
                if "tool_calls" in fault:
                    return {"choices": [{"index": 0, "finish_reason": "tool_calls", "message": {
                        "role": "assistant", "content": fault.get("content"),
                        "tool_calls": fault["tool_calls"]}}]}
                if "reasoning" in fault:
                    return {"choices": [{"index": 0, "finish_reason": "stop", "message": {
                        "role": "assistant", "content": None,
                        "reasoning_content": fault["reasoning"]}}]}
            return db_diff._chat_body(self.scenario, body)
        finally:
            self.learn_inflight -= 1


def scripted_handler(control: Control):
    """Bind the db_diff scripted endpoint pair to one Control and a seen queue.

    The pair answers embeddings, marker-routed extraction calls and scenario
    chats; a foreground request carrying a ``fixture`` field instead gets the
    same scripted streaming, tool-call and error responses http_contract uses.
    """

    class Bound(db_diff.Scripted):
        def do_POST(self):
            try:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            except (KeyError, ValueError):
                return self._send(400, "application/json", b"{}")
            text = db_diff._text(body.get("messages"))
            kind = "chat"
            if self.path.endswith("/embeddings"):
                kind = "embed"
            elif db_diff.EXTRACTION_MARKER in text:
                kind = "learn"
            elif db_diff._is_summary(text):
                kind = "summary"
            control.calls[kind] += 1
            self.server.seen.put((kind, body, {k.lower(): v for k, v in self.headers.items()}))
            try:
                return self._answer(kind, body)
            except Status as status:
                provided = status.args[1] if len(status.args) > 1 else None
                error = (str(provided) if provided else
                         '{"error":{"message":"scripted"}}').encode()
                self._send(status.args[0], "application/json", error)
            except AssertionError as failure:
                self._send(500, "application/json", b"{}")
                raise failure
            except (BrokenPipeError, ConnectionResetError):
                pass

        def _answer(self, kind: str, body: dict):
            if kind == "embed":
                text = str(body.get("input", ""))
                control.embed_seen.append(text)
                gate = control.embed_gate
                if gate is not None and gate[0](text):
                    # One armed match parks this thread with the response
                    # unwritten, so the caller's client side sees an
                    # in-flight call the phase can interrupt with SIGTERM.
                    control.embed_gate = None
                    control.embed_parked = text
                    control.embed_park_learn = control.calls["learn"]
                    gate[1].wait(30)
                if control.embed_fail:
                    raise Status(503)
                payload = {"data": [{"index": 0, "object": "embedding",
                                     "embedding": db_diff._vector(text)}]}
                return self._send(200, "application/json", json.dumps(payload).encode())
            if kind == "summary":
                return self._json(control.summary(body))
            if kind == "chat" and "fixture" in body:
                mime, data = upstream_response(body["fixture"])
                return self._send(200, mime, data)
            if kind == "chat" and control.assistant is not None:
                return self._json(db_diff._envelope(control.assistant))
            if kind == "learn":
                reply = control.learn(body)
                if isinstance(reply, dict):
                    return self._json(reply)
                return self._send(200, *reply)
            return self._json(db_diff._chat_body(control.scenario, body))

        def _json(self, payload) -> None:
            self._send(200, "application/json", json.dumps(payload, ensure_ascii=False).encode())

        def _send(self, status: int, mime: str, data: bytes) -> None:
            try:
                self.send_response(status)
                self.send_header("Content-Type", mime)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def do_GET(self):
            self._send(404, "application/json", b"{}")

    return Bound


@contextlib.contextmanager
def scripted(control: Control):
    """A scripted endpoint pair for an in-process lane, in db_diff's shape."""
    server = ThreadingHTTPServer((HOST, 0), scripted_handler(control))
    server.seen = Queue()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1], server.seen
    finally:
        server.shutdown()
        thread.join()


@contextlib.contextmanager
def recorder(binary: Path, tmp: Path, database: Path, control: Control, *, learn=True,
             learning=None, shortlist=False, workers=2, extra=(), logs=None, embed_seconds=None,
             handler=None):
    """Serve the Go recorder on ``database`` against the scripted endpoint pair.

    ``logs`` captures the process log for the marker-privacy matrix, and
    ``embed_seconds`` raises the embedding client timeout above the shutdown
    grace so the embedding-interrupt matrix is ended by cancellation rather
    than by the client's own deadline. ``handler`` may replace the scripted
    pair (the second-review embedding matrices answer a fixed body), and
    defaults to exactly the previous behavior.
    """
    flags = [*FLAGS, "--job-workers", str(workers), *extra]
    if learn:
        flags.append(LEARN)
    settings = {"poll_interval_seconds": 0.02, "upstream_idle_grace_seconds": 0, "timeout_seconds": 4}
    settings.update(learning or {})
    with service(
        [binary], tmp, record_db=database, serve_args=flags, learning=settings, embeddings=MODEL,
        handler=handler or scripted_handler(control),
        extra_config={"memory": {"full_scan_threshold": 1}} if shortlist else None,
        logs=logs, embed_settings={"timeout_seconds": embed_seconds} if embed_seconds else None,
    ) as (port, seen):
        yield port, seen


def headers(turn: Turn, index: int) -> dict:
    out = dict(CONTEXT)
    if turn.session:
        out["X-Infinitum-Session-ID"] = turn.session
    out.update(EXTRA_HEADERS.get(index, {}))
    return out


def status(port: int) -> dict:
    return json.loads(request(port, "/status"))


def wait_for(label: str, probe, want, deadline: float = DEADLINE):
    """Poll a named probe to a bounded deadline instead of sleeping on a hope."""
    stop = time.monotonic() + deadline
    while True:
        got = probe()
        if want(got):
            return got
        require(time.monotonic() < stop, f"{label} never reached its expected state: {got}")
        time.sleep(0.02)


def wait_status(port: int, label: str, want, deadline: float = DEADLINE):
    return wait_for(f"{label} /status", lambda: status(port), want, deadline)


def wait_done(port: int, label: str, *, done: int, created: int, pending: int = 0,
              deadline: float = DEADLINE):
    """Wait for ``done`` terminal learn jobs, ``created`` memories, empty eligible queue."""

    def settled(state):
        stats, queue, learning = state["jobs"], state["jobs"]["queue"], state["jobs"]["learning"]
        return (learning["done"] == done and learning["created"] == created and queue["staged"] == 0
                and queue["preparing"] == 0 and queue["pending_eligible_learn_interaction"] == pending)

    return wait_status(port, label, settled, deadline)


def expected(index: int) -> tuple[int, int]:
    """The (terminal learn jobs, created memories) the scenario owes by turn N."""
    eligible = [turn for turn in range(1, index + 1) if turn not in EXTRA_HEADERS]
    return len(eligible), sum(len(SCENARIO.turns[turn - 1].memories) for turn in eligible)


def post(port: int, content: str, *, headers=None, stream=False, body=None, debug=False):
    """One chat through the Go proxy. ``debug`` only adds response diagnostics.

    The bytes go out with Python's own JSON separators because a recorded
    ``request.received`` keeps them verbatim, and the Python reference rewrites
    them with those separators: record.py sends the same way for the same
    reason. See parity.record for the byte-exact archive contract.
    """
    payload = body or {"model": LEARN_CHAT, "stream": stream,
                       "messages": [{"role": "user", "content": content}]}
    sent = {"Content-Type": "application/json", **({"X-Infinitum-Debug": "true"} if debug else {}),
            **(headers or {})}
    return httpx.post(f"http://{HOST}:{port}{CHAT}", content=encode(payload), headers=sent, timeout=25)


# --- lane dumps and alignment --------------------------------------------


def align_map(source: Path, lane: Path) -> dict:
    """Canonical tokens for the rows one lane created, by insertion order.

    Both lanes start from the same backup, so ids that were already there are
    shared and need no mapping. Ids minted during a run are aligned by SQLite
    rowid, which no runtime reorders and a seeded value mutation cannot move.
    """
    out: dict[str, str] = {}
    for table, prefix in (("memories", "mem"), ("memory_observations", "obs")):
        with contextlib.closing(sqlite3.connect(source)) as db:
            shared = {row[0] for row in db.execute(f"SELECT id FROM {table}")}
        with contextlib.closing(sqlite3.connect(lane)) as db:
            created = [row[0] for row in db.execute(f"SELECT id FROM {table} ORDER BY rowid")
                       if row[0] not in shared]
        out.update({value: f"{prefix}@{index:04d}" for index, value in enumerate(created)})
    return out


def raw_dump(source: Path, lane: Path) -> Checkpoint:
    """Decoded, id-aligned lane rows with every value left exactly as stored."""
    return dump(lane, wanted=CROSS_TABLES, align=align_map(source, lane))


def lane_dump(source: Path, lane: Path) -> Checkpoint:
    """One decoded, id-normalized and scope-normalized view of a lane store."""
    checkpoint = raw_dump(source, lane)
    for (table, column), _reason in SCOPE.items():
        for row in checkpoint.rows(table).values():
            if column in row:
                row[column] = f"<excluded: {column}>"
    table, column = ID_TEXT_DEPENDENT
    for key, row in checkpoint.rows(table).items():
        if any(isinstance(part, str) and part.startswith(ALIGNED) for part in key):
            row[column] = "<id text dependent>"
    for (table, column), digits in TOLERANT.items():
        for row in checkpoint.rows(table).values():
            if isinstance(row.get(column), float):
                row[column] = round(row[column], digits)
    return checkpoint


def labeled(label: str, checkpoint: Checkpoint) -> Checkpoint:
    checkpoint.label = label
    return checkpoint


def copy(source: Path, target: Path) -> None:
    """A complete standalone copy of a freshly seeded Python store."""
    with contextlib.closing(sqlite3.connect(source)) as src, contextlib.closing(
        sqlite3.connect(target)
    ) as dst:
        src.backup(dst)


def seed(path: Path, embed: bool = True) -> None:
    """Create the warm store with the Python runtime, exactly as record.py does.

    ``embed=False`` leaves the store without a single vector: the cache phase
    uses that shape to watch the zero-to-first-vector dimension transition.
    """

    async def write():
        db = Database(str(path))
        await db.connect()
        try:
            for key, kind, topic, text in SEEDS:
                await db.create_memory(
                    Memory(id=key, topic=topic, content=text, memory_type=kind, created_at=CLOCK,
                           updated_at=CLOCK, importance=0.95, confidence=1)
                )
                # The store starts vector-covered for the configured model: the
                # reference's startup vector heal then has nothing to write, so
                # both lanes start from identical rows and Go never needs the
                # heal itself (out of this milestone; only created memories are
                # embedded).
                if embed:
                    await db.set_embedding(key, MODEL,
                                           np.array(db_diff._vector(text), dtype=np.float32))
        finally:
            await db.close()

    asyncio.run(write())


class ReferenceIds(_Determinism):
    """Turn-indexed ids, except the two prefixes no lane can share.

    Go mints random memory and observation ids, and ``--test-ids`` deliberately
    does not cover them, while the reference's injection block quotes the id
    text into the counted tokens. So the reference keeps the production id shape
    for those two prefixes and the row alignment comes from the creation-order
    map in align_map instead. Every other prefix stays pinned, so requests,
    events, sessions and jobs still line up by construction.
    """

    def new_id(self, prefix: str) -> str:
        if prefix in ("mem", "obs"):
            return mint(prefix)
        return super().new_id(prefix)


def reference_lane(scenario: Scenario, database: Path, *, source: Path,
                   control: Control) -> tuple[Checkpoint, Checkpoint]:
    """Replay the scenario on one disposable in-process Python runtime.

    The Go recorder holds an exclusive SQLite lock for its whole lifetime, so
    the row-level comparison can only happen at the two instants both lanes
    can be read at: before the chats and after every job is terminal. Mid-run
    state is checked through each runtime's own live surfaces instead.
    """
    determinism = ReferenceIds()
    with scripted(control) as (port, _seen), determinism.installed():
        cfg = db_diff._config(database, port)
        # Create-only: the reference must not schedule topic summary or
        # consolidation work this Go milestone deliberately does not do.
        cfg.learning.topic_summaries = False
        with TestClient(create_app(cfg)) as client:
            boot = labeled("boot", lane_dump(source, database))
            for index, turn in enumerate(scenario.turns, 1):
                determinism.turn = index
                reply = client.post(CHAT, json={"model": LEARN_CHAT, "stream": False,
                                               "messages": [{"role": "user", "content": turn.user}]},
                                    headers=headers(turn, index))
                require(reply.status_code == 200, f"reference turn {index}: HTTP {reply.status_code}")
                db_diff.drain(database)
            return boot, labeled("final", lane_dump(source, database))


# --- phases ---------------------------------------------------------------


def lanes(binary: Path, tmp: Path) -> tuple[Path, Path]:
    """End-to-end learning through both lanes, then the persistence comparison."""
    source, reference, recorded = tmp / "source.db", tmp / "reference.db", tmp / "go.db"
    seed(source)
    copy(source, reference)
    subprocess.run([binary, "snapshot", "--source", str(source), "--out", str(recorded)], check=True)

    control = Control()
    ref_boot, ref_final = reference_lane(SCENARIO, reference, source=source, control=control)
    require(control.calls["learn"] == LEARN_CALLS, f"reference learner call count changed: {control.calls}")
    require(control.calls["summary"] == 0, "the reference fixture did topic summary work")
    require(_created_contents(reference) == [fact[0] for fact in FACTS],
            f"the reference created {_created_contents(reference)}")
    print(f"PASS reference lane: {len(SCENARIO.turns)} turns, {len(FACTS)} creates, "
          f"{LEARN_CALLS} extraction calls, topic work off")

    control = Control()
    go_boot = labeled("boot", lane_dump(source, recorded))
    bodies: dict[int, dict] = {}
    with recorder(binary, tmp, recorded, control) as (port, seen):
        state = status(port)
        require(state["learning_enabled"] and state["jobs_enabled"] and not state["read_only"], str(state))
        require(state["embeddings_enabled"], "the parity lane needs embeddings on")
        for index, turn in enumerate(SCENARIO.turns, 1):
            reply = post(port, turn.user, headers=headers(turn, index), debug=index == 5)
            require(reply.status_code == 200, f"go turn {index}: HTTP {reply.status_code}")
            wait_done(port, f"go turn-{index}", done=expected(index)[0], created=expected(index)[1])
            bodies[index] = only_chat(seen)
            if index == 5:
                # Session B is the fresh one: no restart, and its own question
                # must not already carry the answer.
                require(all(spec[0] not in outside_blocks(bodies[index]) for spec in FACTS),
                        "go session B's own input already contained a learned fact")
                require(int(reply.headers["x-infinitum-memories-injected"]) >= 2,
                        "go session B injected fewer than the two learned facts")
    require(control.calls["learn"] == LEARN_CALLS, f"go learner call count changed: {control.calls}")
    require(control.calls["summary"] == 0, "go asked for a topic summary")
    go_final = labeled("final", lane_dump(source, recorded))
    require(_created_contents(recorded) == [fact[0] for fact in FACTS], "go created the wrong facts")
    _assert_provenance(recorded, "go")
    _assert_recalled(recorded, bodies, "juniper-b", 5, "go session B")
    print(f"PASS go lane: {len(FACTS)} facts created, session B injected them, "
          f"{LEARN_CALLS} extraction calls, learning_enabled true")

    found = diff([ref_boot, ref_final], [go_boot, go_final])
    require(not found, "\n".join(map(str, found[:6])))
    rows = sum(len(table) for checkpoint in (go_boot, go_final) for table in checkpoint.tables.values())
    print(f"PASS go and python stores agree: 2 checkpoints, {rows} rows across "
          f"{len(CROSS_TABLES)} tables")
    for table, reason in EXCLUDED.items():
        print(f"NOTE scope difference reported, not tolerated: {table} - {reason}")
    for (_table, column), reason in SCOPE.items():
        print(f"NOTE scope difference reported, not tolerated: {column} - {reason}")
    print("NOTE computed scores compare with the established 1e-6 tolerance; ranks stay exact")
    _assert_entry_tokens(reference, "Python")
    _assert_entry_tokens(recorded, "Go", check_mutation=True)

    _mutation_selftest(source, reference, recorded, go_final)
    _python_reopens(recorded, tmp)
    _restarts(binary, tmp, source, recorded, go_final)
    return reference, recorded


def _assert_entry_tokens(database: Path, label: str, *, check_mutation=False) -> None:
    """In this create-only lane the final wording and scores match the injection.

    Re-render the full entry with its actual random id before tokenizing. A
    difference between independently minted ids is unbounded by any small
    fixed tolerance, and even one incorrectly recorded token should fail.
    """
    counter = TokenCounter()
    with contextlib.closing(sqlite3.connect(database)) as db:
        db.row_factory = sqlite3.Row

        def check():
            created = 0
            for row in db.execute(
                "SELECT r.request_id,r.tokens,m.id,m.memory_type,m.topic,m.content,"
                "m.confidence,m.importance FROM request_memories r JOIN memories m ON m.id=r.memory_id"
            ):
                values = dict(row)
                request, actual = values.pop("request_id"), values.pop("tokens")
                item = ScoredMemory(memory=Memory(**values), score=0)
                expected = counter.count_text(ContextCompiler._render_memory(item))
                require(actual == expected,
                        f"{label} entry token mismatch for {request}/{item.memory.id}: {actual} != {expected}")
                if not item.memory.id.startswith("seed-"):
                    created += 1
            require(created > 0, f"{label} never injected a created memory")
            return created

        count = check()
        if check_mutation:
            try:
                db.execute("UPDATE request_memories SET tokens=tokens+1 WHERE rowid=("
                           "SELECT rowid FROM request_memories WHERE memory_id NOT LIKE 'seed-%' LIMIT 1)")
                check()
            except AssertionError as exc:
                require("entry token mismatch" in str(exc), f"unexpected token failure: {exc}")
            else:
                raise AssertionError("a one-token injection error went undetected")
            finally:
                db.rollback()
            check()
            print("PASS one-token error detected and rolled back")
    print(f"PASS {label} exact entry token counts, including {count} learned injections")


def _created(database: Path) -> list[tuple[str, str]]:
    """The memories one lane created, oldest first: never a seeded row."""
    with contextlib.closing(sqlite3.connect(database)) as db:
        return list(db.execute(
            "SELECT id, content FROM memories WHERE id NOT LIKE 'seed-%' AND status='active'"
            " ORDER BY rowid"))


def _created_contents(database: Path) -> list[str]:
    return [content for _id, content in _created(database)]


def _created_live(port: int) -> int:
    """The /status created counter, read while the serving process holds the store."""
    return status(port)["jobs"]["learning"]["created"]


def _counts_match(created: int, database: Path, label: str) -> None:
    """/status created counts committed rows only: it must equal the store."""
    with contextlib.closing(sqlite3.connect(database)) as db:
        rows = db.execute(
            "SELECT count(*) FROM memories WHERE id NOT LIKE 'seed-%'").fetchone()[0]
    require(created == rows, f"{label}: /status created {created} but {rows} committed rows")


def _write_set(database: Path, label: str, *, memories: int, observations: int,
               sources: int, links: int, fts: int, vectors: int) -> None:
    """Per-table residue of created rows: a skipped candidate writes zero anywhere."""
    with contextlib.closing(sqlite3.connect(database)) as db:
        got = (
            db.execute("SELECT count(*) FROM memories WHERE id NOT LIKE 'seed-%'").fetchone()[0],
            db.execute("SELECT count(*) FROM memory_observations"
                       " WHERE memory_id NOT LIKE 'seed-%'").fetchone()[0],
            db.execute("SELECT count(*) FROM memory_sources"
                       " WHERE memory_id NOT LIKE 'seed-%'").fetchone()[0],
            db.execute("SELECT count(*) FROM memory_observation_sources s"
                       " JOIN memory_observations o ON o.id=s.observation_id"
                       " WHERE o.memory_id NOT LIKE 'seed-%'").fetchone()[0],
            db.execute("SELECT count(*) FROM memories_fts"
                       " WHERE memory_id NOT LIKE 'seed-%'").fetchone()[0],
            db.execute("SELECT count(*) FROM memory_embeddings"
                       " WHERE memory_id NOT LIKE 'seed-%'").fetchone()[0],
        )
    want = (memories, observations, sources, links, fts, vectors)
    require(got == want, f"{label}: created write-set {got} != {want}"
                         f" (memory, observation, source, observation-source, fts, vector)")


def only_chat(seen) -> dict:
    """Drain the loopback queue and return the single forwarded chat body."""
    chats = []
    while True:
        try:
            kind, body, _headers = seen.get_nowait()
        except Exception:
            break
        if kind == "chat":
            chats.append(body)
    require(len(chats) == 1, f"expected one forwarded chat request, saw {len(chats)}")
    return chats[0]


def outside_blocks(body: dict) -> str:
    """The outbound chat body with every injected memory block removed."""
    return re.sub(r"<infinitum_memory>.*?</infinitum_memory>", "", json.dumps(body), flags=re.S)


def _memory_turns(database: Path) -> dict[str, int]:
    """Every created memory mapped to the chat turn whose evidence produced it."""
    with contextlib.closing(sqlite3.connect(database)) as db:
        rows = db.execute(
            "SELECT m.id, e.id FROM memories m JOIN memory_sources ms ON ms.memory_id=m.id"
            " JOIN events e ON e.id=ms.event_id WHERE m.id NOT LIKE 'seed-%'").fetchall()
        messages = db.execute(
            "SELECT memory_id, count(DISTINCT event_id) FROM memory_sources"
            " WHERE memory_id NOT LIKE 'seed-%' GROUP BY memory_id").fetchall()
    turns = {memory: int(event.split("_")[1]) for memory, event in rows}
    require(all(count >= 2 for _memory, count in messages), "a memory lost its source links")
    return turns


def _assert_provenance(database: Path, label: str) -> None:
    """Each created memory links exactly the user and assistant events of its turn."""
    turns = _memory_turns(database)
    require(sorted(turns.values()) == sorted(
        index for index, turn in enumerate(SCENARIO.turns, 1) if turn.memories
        and index not in EXTRA_HEADERS), f"{label}: learned memories came from the wrong turns: {turns}")
    with contextlib.closing(sqlite3.connect(database)) as db:
        for memory, index in sorted(turns.items()):
            kinds = [row[0] for row in db.execute(
                "SELECT e.event_type FROM memory_sources ms JOIN events e ON e.id=ms.event_id"
                " WHERE ms.memory_id=? ORDER BY e.id", (memory,))]
            require(sorted(kinds) == ["message.assistant", "message.user"],
                    f"{label}: {memory} provenance is {kinds}")
            sessions = {row[0] for row in db.execute(
                "SELECT o.session_id FROM memory_observations o WHERE o.memory_id=?", (memory,))}
            require(sessions == {SCENARIO.turns[index - 1].session},
                    f"{label}: {memory} observation lost its session attribution: {sessions}")
    print(f"PASS provenance: {len(turns)} created memories each link their own turn's user "
          f"and assistant events and session")


def _assert_recalled(database: Path, bodies: dict[int, dict], session: str, by: int, label: str) -> None:
    """The memories that existed when this chat ran must reach it, twice over.

    Once in the outbound upstream body, inside the injected memory block, and
    once in the stored request_memories links for that request.
    """
    turns = _memory_turns(database)
    want = {memory for memory, index in turns.items() if index <= by}
    require(want, f"{label}: nothing was learned before this chat")
    with contextlib.closing(sqlite3.connect(database)) as db:
        linked = {row[0] for row in db.execute(
            "SELECT rm.memory_id FROM request_memories rm JOIN requests r ON r.id=rm.request_id"
            " WHERE r.session_id=?", (session,))}
    require(want <= linked, f"{label}: request_memories missing {want - linked}")
    text = json.dumps(bodies[by], ensure_ascii=False)
    contents = {row[0]: row[1] for row in _created(database)}
    for memory in sorted(want):
        require(memory in text and contents[memory] in text,
                f"{label}: the outbound chat body lacks {memory}")
    print(f"PASS {label} received {len(want)} learned memories in its outbound body "
          f"and request_memories")


def _mutation_selftest(source: Path, reference: Path, recorded: Path, checkpoint: Checkpoint) -> None:
    """A seeded single-row mismatch must be the first divergence, then clean again."""
    want = labeled(checkpoint.label, lane_dump(source, reference))
    db_diff.seed_mutation(recorded)
    found = diff([want], [labeled(checkpoint.label, lane_dump(source, recorded))])
    require(found, "a seeded memory mutation did not fail the parity comparison")
    require(found[0].table == "memories" and found[0].column == "content",
            f"seeded mutation was not the first divergence: {found[0]}")
    with contextlib.closing(sqlite3.connect(recorded)) as db:
        db.execute("UPDATE memories SET content = replace(content, ' [seeded]', '')")
        db.commit()
    require(not diff([want], [labeled(checkpoint.label, lane_dump(source, recorded))]),
            "reverting the seeded mutation left a divergence")
    print(f"PASS seeded memory mutation reported as first divergence ({found[0]}), clean after revert")


def _python_reopens(recorded: Path, tmp: Path) -> None:
    """Python must read a Go-learned store, after its own integrity checks."""
    with contextlib.closing(sqlite3.connect(recorded)) as db:
        require(db.execute("PRAGMA integrity_check").fetchone() == ("ok",), "damaged Go store")
        require(not db.execute("PRAGMA foreign_key_check").fetchall(), "orphaned Go rows")
    # Python's own startup maintenance may write, so it reads a duplicate: the
    # Go file stays exactly as the worker left it for the restart checks below.
    copy(recorded, tmp / "reopen.db")
    asyncio.run(_reopen(tmp / "reopen.db"))
    print("PASS integrity_check and foreign_key_check on the Go store, then Python read it "
          "and retrieved every learned fact")


async def _reopen(recorded: Path):
    """Read the Go-written store through the reference retrieval path."""
    cfg = AppConfig()
    cfg.memory.database_path = str(recorded)
    cfg.embeddings.enabled = cfg.learning.enabled = False
    db = Database(str(recorded))
    await db.connect()
    try:
        retriever = MemoryRetriever(db, EmbeddingClient(cfg.embeddings), cfg)
        for content, topic, kind in FACTS:
            hits = await retriever.search(content, limit=5)
            require(any(hit.memory.content == content and hit.memory.topic == topic
                        and hit.memory.memory_type == kind for hit in hits),
                    f"python cannot retrieve {topic} after Go learned it")
    finally:
        await db.close()


def _restarts(binary: Path, tmp: Path, source: Path, recorded: Path, final: Checkpoint) -> None:
    """Two restarts on the learned store: the fact stays, exactly once."""
    for attempt in (1, 2):
        control = Control()
        with recorder(binary, tmp, recorded, control) as (port, _seen):
            state = status(port)
            require(state["learning_enabled"], "a restart lost the learning mode")
            require(state["jobs"]["learning"]["done"] == 0, "a restart re-learned finished jobs")
            require(state["jobs"]["learning"]["retries"] == 0, "a restart requeued finished work")
        require(control.calls["learn"] == 0, "a restart made a background model call")
        unchanged = diff([labeled("final", final)],
                         [labeled("final", lane_dump(source, recorded))])
        require(not unchanged, f"restart {attempt} changed the learned store: "
                               f"\n".join(map(str, unchanged[:4])))
        print(f"PASS restart {attempt}: every row byte-identical, no re-learn, no model call")
    with contextlib.closing(sqlite3.connect(recorded)) as db:
        created = db.execute("SELECT count(*) FROM memories WHERE id NOT LIKE 'seed-%'").fetchone()[0]
        counts = dict(db.execute("SELECT observation_count, count(*) FROM memories GROUP BY 1"))
        observations = db.execute(
            "SELECT count(*) FROM memory_observations WHERE session_id IS NOT NULL").fetchone()[0]
        links = db.execute("SELECT count(*) FROM memory_sources").fetchone()[0]
    require(created == len(FACTS), f"a restart changed the created memory count: {created}")
    require(counts == {1: created + len(SEEDS)}, f"observation_count inflated: {counts}")
    require(links >= len(FACTS) * 2, "created memories lost their source links")
    print(f"PASS after two restarts: {created} created memories, {observations} session-attributed "
          f"observations, {links} source links, observation_count 1 everywhere")


def proposal(content: str, topic: str, hint: str = "new", **fields) -> dict:
    """One memory-candidate answer, wrapped as the reference schema declares it."""
    entry = {"memory_type": "fact", "topic": topic, "content": content, "importance": 0.8,
             "confidence": 0.9, "operation_hint": hint, "reinforces_memory_id": None,
             "supersedes_memory_ids": [], "explicit_correction": False, "reason": "scripted"}
    entry.update(fields)
    return db_diff._envelope(json.dumps({"memories": [entry]}, ensure_ascii=False))


def chat(port: int, prompt: str, *, fixture=None, stream=False, parent=None, learning=None,
         memory=None, model=LEARN_CHAT, session=None, debug=False):
    """One scripted chat, with every request dial the matrix needs exposed."""
    body = {"model": model, "stream": stream, "messages": [{"role": "user", "content": prompt}]}
    if fixture:
        body["fixture"] = fixture
    sent = dict(CONTEXT) if session or debug else {}
    if session:
        sent["X-Infinitum-Session-ID"] = session
    if parent:
        sent[parent] = "parent-session"
    if learning:
        sent["X-Infinitum-Learning"] = learning
    if memory:
        sent["X-Infinitum-Memory"] = memory
    return post(port, prompt, body=body, headers=sent, debug=debug)


def search_raw(port: int, query: str, *, limit=10) -> tuple[list, dict]:
    """One direct store search through Go, returning its hits and debug trace."""
    reply = httpx.post(f"http://{HOST}:{port}/memory/search",
                       json={"query": query, "limit": limit},
                       headers={**CONTEXT, "X-Infinitum-Debug": "true"}, timeout=25)
    require(reply.status_code == 200, f"memory search {query[:30]!r}: HTTP {reply.status_code}")
    return reply.json(), trace(reply)


def search(port: int, query: str, *, limit=10) -> list:
    """The hits of one direct store search through the running Go runtime."""
    return search_raw(port, query, limit=limit)[0]


def trace(reply) -> dict:
    """The debug header surface of one chat or search response."""
    return {key: value for key, value in reply.headers.items() if key.startswith("x-infinitum-")}


def view(port: int, control: Control) -> dict:
    """Every learning-relevant counter in one snapshot, content-free by design."""
    state = status(port)
    stats = state["jobs"]
    # The learner's own retry and failure counts live under jobs.learning, the
    # preparation counters at jobs top level: keep both, under distinct names.
    out = {key: value for key, value in stats["learning"].items()
           if key not in ("retries", "failures")}
    out["learn_retries"] = stats["learning"]["retries"]
    out["learn_failures"] = stats["learning"]["failures"]
    out.update({key: stats[key] for key in ("enqueued", "published", "retries", "failures",
                                            "store_errors", "recovered", "learn_recovered")})
    out["learn_calls"] = control.calls["learn"]
    out.update({f"skip_{key}": value for key, value in state.get("learning_skips", {}).items()})
    return out


def delta(before: dict, after: dict) -> dict:
    return {key: value for key, value in
            ((key, after[key] - before[key]) for key in before if key in after) if value}


# name, chat request dial, forced extraction answer, expected counter movement.
CASES = (
    ("plain json chat", {}, proposal(
        "The Juniper staging service deploys with Podman Quadlet.", "juniper-deploy"),
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1}),
    ("complete stream", {"fixture": "stream", "stream": True}, proposal(
        "Juniper staging log retention lasts fourteen days.", "juniper-logs"),
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1}),
    ("interrupted stream", {"fixture": "partial", "stream": True}, None,
     {"skip_stream_incomplete": 1}),
    # One private memory tool call alongside a client tool call: exactly one
    # job, no extra rounds enqueued, and no usable terminal text to learn.
    ("private tool round", {"fixture": "mixed"}, None,
     {"enqueued": 1, "published": 1, "done": 1, "no_assistant": 1}),
    ("parent alias", {"parent": "X-Infinitum-Parent-Session-ID"}, None,
     {"skip_subsession_suppressed": 1}),
    ("bare parent alias", {"parent": "X-Parent-Session-ID"}, None,
     {"skip_subsession_suppressed": 1}),
    ("explicit on outranks parent", {"parent": "X-Parent-Session-ID", "learning": "on"}, proposal(
        "Juniper staging runs on the atlas-07 machine.", "juniper-host"),
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1}),
    ("explicit off", {"learning": "off"}, None, {"skip_learning_off": 1}),
    ("unrecognized learning header", {"learning": "unrecognized"}, proposal(
        "Juniper staging alerts page the platform rotation.", "juniper-alerts"),
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1}),
    ("memory off keeps learning", {"memory": "off"}, proposal(
        "Juniper staging databases are backed up nightly.", "juniper-backup"),
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1}),
    # A missing model never reaches the endpoint at all: the job still ends
    # terminal, with its own counter and no retry loop.
    ("missing model", {"model": ""}, proposal(
        "The Juniper staging model name is unset.", "juniper-model"),
     {"enqueued": 1, "published": 1, "done": 1, "no_model": 1}),
    ("reinforce hint is a proposal", {}, proposal(
        "Juniper staging metrics are scraped hourly.", "juniper-metrics", hint="reinforce",
        reinforces_memory_id="mem_absent0000000000000000000000"),
     {"enqueued": 1, "published": 1, "done": 1, "unsupported": 1, "learn_calls": 1}),
    ("supersede hint is a proposal", {}, proposal(
        "Juniper staging now deploys with Docker Compose.", "juniper-compose", hint="supersede",
        supersedes_memory_ids=["mem_absent0000000000000000000000"]),
     {"enqueued": 1, "published": 1, "done": 1, "unsupported": 1, "learn_calls": 1}),
)


def isolation(binary: Path, tmp: Path) -> None:
    """Eligibility, ownership and header controls, with seeded foreign rows."""
    database = fresh(tmp, "isolation")
    # Two Python-shaped learning rows Go must never touch: one waiting and one
    # interrupted mid-flight, exactly what a copied backup can contain.
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        db.execute("INSERT INTO jobs VALUES('legacy-pending','learn_interaction','pending','{}',"
                   "'','',0,NULL,NULL)")
        db.execute("INSERT INTO jobs VALUES('legacy-running','learn_interaction','running','{}',"
                   "'','',2,'old-lock','old-error')")
    foreign = _foreign(database)
    control = Control()
    created = 0
    with recorder(binary, tmp, database, control) as (port, _seen):
        state = status(port)
        queue = state["jobs"]["queue"]
        require(state["learning_enabled"] and queue["pending_learn_interaction"] == 1,
                f"seeded backlog not reported as historical: {queue}")
        require(queue["pending_eligible_learn_interaction"] == 0,
                "a foreign row was counted as this runtime's own")
        for name, dials, answer, want in CASES:
            control.faults.clear()
            if answer:
                control.fault(payload=answer)
            before = view(port, control)
            reply = chat(port, name, **dials)
            require(reply.status_code == 200, f"{name}: HTTP {reply.status_code}")
            got = _settled(port, control, before, want, name)
            if want.get("learn_calls"):
                require(answer and not control.faults, f"{name}: the learner was never called")
            if want.get("created"):
                created += want["created"]
    require(_foreign(database) == foreign, "go consumed a foreign learning row")
    rows = _created(database)
    require(len(rows) == created, f"go created {len(rows)} memories, expected {created}")
    hints = sum(want.get("unsupported", 0) for _n, _d, _a, want in CASES)
    print(f"PASS isolation matrix: {len(CASES)} chats, {created} memories created, "
          f"{hints} hint proposals counted unsupported without creating a row, "
          f"foreign pending and interrupted rows byte-unchanged")
    _preparation_only(binary, tmp)
    _rejections(binary, tmp)


def _refused(binary: Path, tmp: Path, database: Path, args: list[str], reason: str,
             *, enabled=True) -> None:
    """One --learn-new startup rejection: no serving, no mutation, named cause."""
    before = _digest(database)
    env = dict(os.environ, INFINITUM_CONFIG="", NO_PROXY=HOST, no_proxy=HOST)
    settings = tmp / "reject.yaml"
    settings.write_bytes(encode({
        "server": {"host": HOST, "port": 1, "log_level": "warning"},
        "upstream": {"base_url": f"http://{HOST}:1/v1"},
        "learning": {"enabled": enabled},
    }))
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        address = f"{HOST}:{probe.getsockname()[1]}"
    child = subprocess.Popen([str(binary), "serve", "--config", str(settings),
                              "--listen", address, *args], env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        text = child.communicate(timeout=10)[0].decode(errors="replace")
    except subprocess.TimeoutExpired:
        child.kill()
        text = child.communicate()[0].decode(errors="replace")
        raise AssertionError(f"{args}: the combination was accepted and the service started")
    require(child.returncode != 0, f"{args}: incompatible combination exited successfully")
    require(reason in text, f"{args}: rejection did not name the cause: {text[:200]}")
    require(_digest(database) == before, f"{args}: rejection happened after mutating the store")
    require(not list(database.parent.glob(f"{database.name}-*")), f"{args}: rejection left sidecars")


def _digest(database: Path) -> str:
    """A content hash over the tables a refused start must leave alone."""
    sha = hashlib.sha256()
    with contextlib.closing(sqlite3.connect(database)) as db:
        db.execute("PRAGMA query_only=ON")
        for table in ("memories", "requests", "events", "jobs", "meta"):
            for row in db.execute(f"SELECT * FROM {table} ORDER BY rowid"):
                sha.update(repr(row).encode())
    return sha.hexdigest()


def _rejections(binary: Path, tmp: Path) -> None:
    """Every incompatible --learn-new combination is refused before any write."""
    database, source = tmp / "reject.db", tmp / "reject-source.db"
    seed(database)
    copy(database, source)
    snapshot = tmp / "reject-snapshot.db"
    subprocess.run([binary, "snapshot", "--source", str(database), "--out", str(snapshot)],
                   check=True, capture_output=True)
    _refused(binary, tmp, snapshot, (LEARN, "--snapshot", str(snapshot)), "requires --record-db")
    _refused(binary, tmp, source, (LEARN, "--source", str(source)), "requires --record-db")
    _refused(binary, tmp, database, (LEARN, "--record-db", str(database)), "positive --job-workers")
    _refused(binary, tmp, database, (LEARN, "--record-db", str(database), "--job-workers", "1"),
             "learning.enabled", enabled=False)
    print("PASS every incompatible --learn-new combination is refused before any database mutation")


def _settled(port: int, control: Control, before: dict, want: dict, label: str) -> dict:
    """Poll until this chat's counter movement is exactly the expected one."""
    got = wait_for(label, lambda: delta(before, view(port, control)), lambda seen: seen == want)
    stats = status(port)["jobs"]
    require(not stats["store_errors"] and stats["queue"]["staged"] == 0
            and stats["queue"]["preparing"] == 0, f"{label}: queue or storage error {stats}")
    return got


def _foreign(database: Path) -> dict:
    with contextlib.closing(sqlite3.connect(database)) as db:
        return {row[0]: row[1:] for row in db.execute(
            "SELECT id, job_type, status, payload_json, created_at, run_after, attempts,"
            " locked_at, last_error FROM jobs WHERE id LIKE 'legacy-%'")}


def _preparation_only(binary: Path, tmp: Path) -> None:
    """Without the flag the same store keeps its old preparation-only contract."""
    database = tmp / "preparation.db"
    seed(database)
    control = Control()
    with recorder(binary, tmp, database, control, learn=False) as (port, _seen):
        state = status(port)
        require(state["jobs_enabled"] and not state["learning_enabled"],
                f"flag-off mode changed: {state['jobs_enabled']}/{state['learning_enabled']}")
        require("learning" not in state["jobs"] and "learn_recovered" not in state["jobs"],
                "flag-off mode reports learner counters")
        require(set(state["learning_skips"]) == {"learning_off", "subsession_suppressed",
                                                 "stream_incomplete", "no_terminal_message"},
                "pre-enqueue skip reasons changed")
        reply = chat(port, "plain json chat")
        require(reply.status_code == 200, f"preparation-only chat: HTTP {reply.status_code}")
        wait_status(port, "preparation-only", lambda state: state["jobs"]["published"] == 1
                    and state["jobs"]["queue"]["pending_learn_interaction"] == 1)
    require(not control.calls.get("learn", 0), "preparation-only mode called the model")
    require(not _created(database), "preparation-only mode created memories")
    print("PASS preparation-only mode: one published learn_interaction, zero model calls, "
          "learning_enabled false")


def faults(binary: Path, tmp: Path) -> None:
    """Model, transport, embedding and storage faults, plus competing workers."""
    _model_faults(binary, tmp)
    _retry_recovery(binary, tmp)
    _storage_faults(binary, tmp)
    _concurrency(binary, tmp)


def answer(*candidates: dict) -> dict:
    """A scripted extraction answer: the schema payload inside a chat envelope."""
    return db_diff._envelope(json.dumps({"memories": list(candidates)}, ensure_ascii=False))


def text_answer(text: str) -> dict:
    """A model answer whose assistant content is arbitrary, possibly invalid, text."""
    return db_diff._envelope(text)


def fenced(*candidates: dict) -> str:
    """The same payload fenced as json, the way chat models often wrap it."""
    return "```json\n" + json.dumps({"memories": list(candidates)}, ensure_ascii=False) + "\n```"


def candidate(content: str, topic: str, **fields) -> dict:
    """One candidate in the schema the extraction prompt declares."""
    entry = {"memory_type": "fact", "topic": topic, "content": content, "importance": 0.8,
             "confidence": 0.9, "operation_hint": "new", "reason": "scripted"}
    entry.update(fields)
    return entry


# Model-output faults, all in one stint. Each entry names the scripted answer,
# the exact counter movement it must cause, and the behavior it proves.
OUTPUT_FAULTS = (
    ("malformed output", {"payload": text_answer('I cannot produce JSON: {"memories" []')},
     {"enqueued": 1, "published": 1, "done": 1, "invalid": 1, "learn_calls": 1},
     "unparseable content is counted invalid, never retried"),
    ("fenced json payload", {"payload": text_answer(fenced(candidate(
        "Juniper staging keeps two off-site database copies.", "juniper-fenced")))},
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1},
     "a fenced payload is unwrapped instead of dropped"),
    ("payload with no memories", {"payload": db_diff._envelope('{"notes":"nothing durable"}')},
     {"enqueued": 1, "published": 1, "done": 1, "learn_calls": 1},
     "a well-formed object with no candidates creates nothing"),
    # A candidate with only content is still valid: the reference's model gives
    # it the default type and the general topic. Only a non-object sibling drops.
    ("mixed valid and invalid siblings", {"payload": answer(
        candidate("Juniper staging deploys only from a release tag.", "juniper-siblings"),
        "not an object", {"content": "a fact with no type or topic named"})},
     {"enqueued": 1, "published": 1, "done": 1, "created": 2, "empty": 1, "learn_calls": 1},
     "valid siblings survive while a malformed one is dropped"),
    ("duplicate inside one result", {"payload": answer(
        candidate("Juniper staging backups run nightly at 02:00 UTC.", "juniper-twins"),
        candidate("Juniper staging backups run nightly at 02:00 UTC.", "juniper-twins"))},
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "duplicate": 1, "learn_calls": 1},
     "a repeated candidate in one answer mints exactly one memory"),
    ("schema-shaped tool call", {"tool_calls": [{"id": "call_1", "type": "function", "function": {
        "name": "extract_memories", "arguments": json.dumps({"memories": [candidate(
            "Juniper staging certificates renew every ninety days.", "juniper-schema")]})}}]},
     {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1},
     "arguments are another output transport, and no call is ever executed"),
    ("reasoning-only reply", {"reasoning": "Considering what is durable here..."},
     {"enqueued": 1, "published": 1, "done": 1, "empty_final": 1, "learn_calls": 1},
     "an empty final answer ends the job instead of entering a retry loop"),
)


def _model_faults(binary: Path, tmp: Path) -> None:
    """Untrusted model output: every shape ends terminal, never in a retry loop."""
    database = fresh(tmp, "output")
    control = Control()
    created = 0
    with recorder(binary, tmp, database, control) as (port, _seen):
        for name, answer, want, note in OUTPUT_FAULTS:
            control.faults.clear()
            control.fault(**answer)
            before = view(port, control)
            reply = chat(port, name)
            require(reply.status_code == 200, f"{name}: HTTP {reply.status_code}")
            _settled(port, control, before, want, name)
            require(not control.faults, f"{name}: the scripted answer was never consumed")
            created += want.get("created", 0)
        stats = status(port)["jobs"]
        require(not stats["learning"]["retries"] and not stats["learn_recovered"]
                and not stats["failures"], f"output faults caused retries: {stats}")
    rows = _created(database)
    require(len(rows) == created, f"{len(rows)} memories after {created} expected")
    for name, _answer, _want, note in OUTPUT_FAULTS:
        print(f"PASS {name}: {note}")


# Fixed terminal reasons Go may store; none of them can carry user content.
REASONS = {"max attempts exceeded", "learning failed", "learning timed out",
           "learning commit failed", "learning model rejected request configuration",
           "learn payload provenance failed",
           "interaction preparation failed", "job publication failed", ""}


def fresh(tmp: Path, name: str) -> Path:
    """A store of its own per stint: --test-ids repeat across process starts."""
    path = tmp / f"{name}.db"
    seed(path)
    return path


def _retry_recovery(binary: Path, tmp: Path) -> None:
    """Transport failures keep the reference backoff and never block traffic."""
    database = fresh(tmp, "transport")
    control = Control()
    with recorder(binary, tmp, database, control, learning={"timeout_seconds": 10}) as (port, _seen):
        # Invariant 5, measured: while the model holds the learner open, a
        # foreground chat on the same process still finishes promptly.
        control.fault(payload=answer(candidate(
            "Juniper staging prefers Podman over Docker Compose.", "juniper-runtime")))
        event = control.hold_learner()
        before = view(port, control)
        reply = chat(port, "Please note: Juniper staging prefers Podman over Docker.")
        require(reply.status_code == 200, f"held learner chat: HTTP {reply.status_code}")
        wait_for("held learner call", lambda: control.calls["learn"], lambda calls: calls >= 1)
        started = time.monotonic()
        reply = chat(port, "Which database do the reports use?", learning="off")
        elapsed = time.monotonic() - started
        require(reply.status_code == 200, f"foreground during hold: HTTP {reply.status_code}")
        require(elapsed < 3, f"a held learner delayed the foreground path: {elapsed:.2f}s")
        control.release(event)
        # skip_learning_off belongs to the control chat sent during the hold.
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                         "created": 1, "learn_calls": 1,
                                         "skip_learning_off": 1}, "held learner")

        for name, fault, want in (
            ("http 5xx then success", {"status": 503}, 2),
            ("unreadable body then success", {"raw": "<html>502 from the proxy</html>"}, 2),
        ):
            control.faults.clear()
            control.fault(**fault)
            control.fault(payload=answer(candidate(
                f"Juniper staging lesson learned from {name.replace(' ', '_')}.",
                "juniper-" + name.split()[0])))
            before = view(port, control)
            reply = chat(port, name)
            require(reply.status_code == 200, f"{name}: HTTP {reply.status_code}")
            _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                             "created": 1, "learn_retries": 1,
                                             "learn_calls": want}, name)
            require(not control.faults, f"{name}: the retry never reached the endpoint")
        print("PASS a held learner never delays the foreground chat, and one transport failure"
              " retries into a create")

    database = fresh(tmp, "slow-model")
    control = Control()
    with recorder(binary, tmp, database, control, learning={"timeout_seconds": 1}) as (port, _seen):
        control.faults.clear()
        control.fault(delay=2.0)
        control.fault(payload=answer(candidate(
            "Juniper staging keeps its secrets in Vault.", "juniper-vault")))
        before = view(port, control)
        reply = chat(port, "A slow model answer should time out and retry.")
        require(reply.status_code == 200, f"slow model: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1, "created": 1,
                                         "learn_retries": 1, "learn_calls": 2}, "slow model")
    print("PASS a model call past learning.timeout_seconds is retried with the capped backoff")

    database = fresh(tmp, "exhausted")
    control = Control()
    with recorder(binary, tmp, database, control,
                  learning={"timeout_seconds": 10, "max_attempts": 2}) as (port, _seen):
        control.faults.clear()
        control.fault(status=503)
        control.fault(status=503)
        before = view(port, control)
        reply = chat(port, "An endpoint that stays broken must stop being retried.")
        require(reply.status_code == 200, f"exhausted retries: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "learn_failures": 1,
                                         "learn_retries": 1, "learn_calls": 2}, "exhausted retries")
        control.faults.clear()
        control.fault(payload=answer(candidate(
            "Juniper staging keeps flowing after a streak of failures.", "juniper-flow")))
        before = view(port, control)
        reply = chat(port, "Valid work must still flow after an exhausted retry.")
        require(reply.status_code == 200, "work after exhausted retries")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1, "created": 1,
                                         "learn_calls": 1}, "work after exhausted retries")
    with contextlib.closing(sqlite3.connect(database)) as db:
        failed = db.execute("SELECT count(*), min(attempts), max(attempts),"
                            " group_concat(DISTINCT last_error) FROM jobs"
                            " WHERE job_type='learn_interaction' AND status='failed'").fetchone()
        settled = db.execute("SELECT count(*) FROM jobs WHERE job_type='learn_interaction'"
                             " AND status='done'").fetchone()[0]
    require(failed[0] == 1 and failed[1] == failed[2] == 2 and failed[3] in REASONS,
            f"exhausted retries did not end in a bounded, content-free failure: {failed}")
    require(settled == 1, f"valid work did not flow after the exhausted retries: {settled}")
    print("PASS exhausted retries end the job failed at the attempt ceiling with a fixed"
          f" reason ({failed[3]!r}), and valid work still flows afterwards")


def drain(seen) -> None:
    """Empty the loopback's seen queue without claiming anything from it."""
    while True:
        try:
            seen.get_nowait()
        except Exception:
            return


def _storage_faults(binary: Path, tmp: Path) -> None:
    """Embedding outages, forced write failures, refused stores, interrupted work."""
    _embedding_outage(binary, tmp)
    _ghost_provenance(binary, tmp)
    _incompatible_store(binary, tmp)
    _interrupted_work(binary, tmp)


def _embedding_outage(binary: Path, tmp: Path) -> None:
    """An embedding endpoint that stays down degrades creates, never blocks them."""
    database = fresh(tmp, "embed-outage")
    control = Control()
    control.embed_fail = True
    lost = "Juniper staging survives a full availability-zone outage."
    fixed = "Juniper staging failover runs on the atlas-09 machine."
    with recorder(binary, tmp, database, control) as (port, _seen):
        control.fault(payload=answer(candidate(lost, "juniper-ha")))
        before = view(port, control)
        reply = chat(port, "Please note: Juniper staging survives an availability zone outage.")
        require(reply.status_code == 200, f"embedding outage chat: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1, "created": 1,
                                         "embedding_degraded": 1, "learn_calls": 1},
                 "create during an embedding outage")
        require(any(hit["memory"]["content"] == lost for hit in search(port, lost)),
                "the degraded memory is not retrievable lexically")
        control.embed_fail = False
        control.fault(payload=answer(candidate(fixed, "juniper-fail")))
        before = view(port, control)
        reply = chat(port, "Please note: Juniper staging failover runs on atlas-09.")
        require(reply.status_code == 200, f"post-outage chat: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1, "created": 1,
                                         "learn_calls": 1}, "create after the outage cleared")
    with contextlib.closing(sqlite3.connect(database)) as db:
        vectors = dict(db.execute(
            "SELECT m.content, e.dim FROM memories m LEFT JOIN memory_embeddings e"
            " ON e.memory_id=m.id WHERE m.id NOT LIKE 'seed-%'"))
        rows = db.execute("SELECT count(*) FROM memories WHERE content IN (?,?)",
                          (lost, fixed)).fetchone()[0]
    require(vectors.get(lost) is None and vectors.get(fixed) == DIM,
            f"outage did not leave exactly one vectorless and one vectorized memory: {vectors}")
    require(rows == 2, f"an embedding retry recreated the memory: {rows} rows")
    print("PASS an embedding outage leaves a usable lexical memory plus a degradation counter,"
          " and recovery embeds the next create normally")


# A crafted learn job whose source events do not exist: meta-row ownership is
# the whole point, so Go must consume this row through the same eligibility
# join and then reject it fail-closed with zero outbound calls, because a
# durable payload from a copied store is untrusted data and its evidence
# must hold up against the recorded events before anything is asked or written.
# The request row and its request.received archive exist so the missing source
# pair is the single violated rule of the second-review recovery gate.
GHOST = ("ghost-job", "req-ghost", "ghost-session",
         "The Juniper staging evidence for this job is gone.",
         "Noted anyway.", ["evt-missing0000000000000000000000a",
                           "evt-missing0000000000000000000000b"])


def _ghost_provenance(binary: Path, tmp: Path) -> None:
    """A crafted malformed payload is rejected before any call and writes nothing."""
    database = fresh(tmp, "ghost-evidence")
    job, request, session, user_text, assistant_text, sources = GHOST
    payload = {"model": LEARN_CHAT, "request_id": request, "session_id": session,
               "user_text": user_text, "assistant_text": assistant_text, "tool_results": "",
               "source_event_ids": sources, "request_context": {}}
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        db.execute("INSERT INTO requests(id,session_id,query,model,created_at)"
                   " VALUES(?,?,'crafted',?,?)", (request, session, LEARN_CHAT,
                                                  CLOCK.isoformat()))
        db.execute("INSERT INTO events(id,session_id,request_id,event_type,role,content,"
                   "metadata_json,created_at) VALUES(?,?,?,'request.received',NULL,'[]',?,?)",
                   (request + "-received", session, request, json.dumps({"model": LEARN_CHAT}),
                    CLOCK.isoformat()))
        db.execute("INSERT INTO jobs VALUES(?,'learn_interaction','pending',?,?,'',0,NULL,NULL)",
                   (job, json.dumps(payload), CLOCK.isoformat()))
        db.execute("INSERT INTO meta(key,value) VALUES('go_learn_eligible|' || ?, '1')", (job,))
    control = Control()
    with recorder(binary, tmp, database, control, learning={"max_attempts": 1}) as (port, _seen):
        # The row is claimable at startup, so this stint asserts absolute
        # counters from a fresh process rather than a delta: the worker may
        # settle it before any first status read. Provenance is validated
        # before any outbound call, so the extraction endpoint must never be
        # reached, and a rejected payload writes nothing anywhere.
        wait_for("the ghost learn ending terminal without a write",
                 lambda: view(port, control),
                 lambda seen: seen["learn_calls"] == 0 and seen["learn_failures"] == 1)
        stats = status(port)["jobs"]
        require(not stats["store_errors"] and stats["queue"]["pending_eligible_learn_interaction"]
                == 0, f"ghost terminal shape: {stats}")
        control.fault(payload=answer(candidate(
            "Juniper staging flows after a rolled-back commit.", "juniper-later")))
        before = view(port, control)
        reply = chat(port, "A later valid chat must still learn.")
        require(reply.status_code == 200, f"work after a failed commit: HTTP {reply.status_code}")
        # Pin the movement and the queue exactly as elsewhere: a rejected
        # payload cost no storage error and no claim.
        wait_for("valid work after a rolled-back commit",
                 lambda: delta(before, view(port, control)),
                 lambda seen: seen == {"enqueued": 1, "published": 1, "done": 1, "created": 1,
                                       "learn_calls": 1})
        queue = status(port)["jobs"]["queue"]
        require(queue["staged"] == 0 and queue["preparing"] == 0
                and queue["pending_eligible_learn_interaction"] == 0, f"ghost stint queue: {queue}")
    with contextlib.closing(sqlite3.connect(database)) as db:
        ghost = db.execute("SELECT status, last_error, attempts FROM jobs WHERE id=?", (job,)) \
            .fetchone()
        residue = db.execute("SELECT count(*) FROM memories WHERE topic='juniper-ghost'").fetchone()[0]
        orphans = db.execute("SELECT count(*) FROM memory_sources WHERE memory_id NOT IN"
                             " (SELECT id FROM memories)").fetchone()[0]
    require(ghost == ("failed", "learn payload provenance failed", 1),
            f"ghost job terminal state: {ghost}")
    require(residue == orphans == 0, "the rejected payload left memories or orphan links behind")
    print("PASS a crafted learn payload over missing evidence rows is rejected before any"
          " outbound call, ends the job failed with a fixed reason, and later valid work still flows")


def _incompatible_store(binary: Path, tmp: Path) -> None:
    """A record-db the creation write set cannot use is refused before serving."""
    database = tmp / "incompatible.db"
    seed(database)
    with contextlib.closing(sqlite3.connect(database)) as db:
        db.execute("DROP TABLE memory_embeddings")
        db.commit()
    _refused(binary, tmp, database, (LEARN, "--record-db", str(database), "--job-workers", "1"),
             "incompatible learning schema")
    print("PASS a store missing a validated learning table is refused, not silently degraded")


def _interrupted_work(binary: Path, tmp: Path) -> None:
    """Shutdown while the learner is on the model: requeued, learned exactly once."""
    database = fresh(tmp, "interrupted")
    control = Control()
    event = control.hold_learner()
    with recorder(binary, tmp, database, control, learning={"timeout_seconds": 30}) as (port, _seen):
        before = view(port, control)
        reply = post(port, SCENARIO.turns[1].user, headers=headers(SCENARIO.turns[1], 2))
        require(reply.status_code == 200, f"interrupted chat: HTTP {reply.status_code}")
        # The claim is proven live: the call reached the endpoint and blocked,
        # so the row is running while SIGTERM lands. Nothing may be terminal.
        _settled(port, control, before, {"enqueued": 1, "published": 1, "learn_calls": 1},
                 "interrupted claim")
    event.set()  # free the parked loopback thread; the process is already gone
    control = Control()
    errors: list[str] = []
    stop = threading.Event()

    def hammer():
        while not stop.is_set():
            try:
                search(port, "Juniper staging")
            except Exception as fault:
                errors.append(repr(fault))
            time.sleep(0.01)

    with recorder(binary, tmp, database, control) as (port, _seen):
        require(status(port)["jobs"]["learn_recovered"] == 1, "startup did not requeue the claim")
        with ThreadPoolExecutor(max_workers=2) as pump:
            for _ in range(2):
                pump.submit(hammer)
            wait_done(port, "requeued learn", done=1, created=1)
            stop.set()
        require(not errors, f"reads tripped while the requeued learn committed: {errors[:3]}")
        require(control.calls["learn"] == 1, "the requeued learn made the model more than one call")
    with contextlib.closing(sqlite3.connect(database)) as db:
        created = db.execute("SELECT count(*) FROM memories WHERE id NOT LIKE 'seed-%'").fetchone()[0]
        counts = dict(db.execute("SELECT observation_count, count(*) FROM memories GROUP BY 1"))
        status_row = db.execute("SELECT status FROM jobs WHERE id LIKE '%interaction'"
                                " AND status NOT IN ('done')").fetchall()
    require(created == 1 and counts == {1: created + len(SEEDS)},
            f"an interrupted learn did not converge exactly once: {created} memories, {counts}")
    require(not status_row, f"the requeued job left a non-terminal row behind: {status_row}")
    print("PASS shutdown mid-model-call requeues the learn at startup and it converges exactly once")


def _concurrency(binary: Path, tmp: Path) -> None:
    """Duplicate convergence, and four workers committing while readers hammer."""
    database = fresh(tmp, "workers")
    control = Control()
    twin = candidate("Juniper staging backups run nightly at 02:10 UTC.", "juniper-twin")
    with recorder(binary, tmp, database, control, workers=4) as (port, _seen):
        for round_, want in (
            (1, {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1}),
            (2, {"enqueued": 1, "published": 1, "done": 1, "duplicate": 1, "learn_calls": 1}),
        ):
            control.faults.clear()
            control.fault(payload=answer(twin))
            before = view(port, control)
            reply = chat(port, f"Please note for round {round_}: Juniper staging backups run"
                              " nightly at 02:10 UTC.")
            require(reply.status_code == 200, f"twin round {round_}: HTTP {reply.status_code}")
            _settled(port, control, before, want, f"twin round {round_}")
        failures: list[str] = []
        stop = threading.Event()

        def hammer():
            while not stop.is_set():
                try:
                    search(port, "Juniper staging")
                    status(port)
                except Exception as fault:
                    failures.append(repr(fault))
                time.sleep(0.01)

        race = {"enqueued": 3, "published": 3, "done": 3, "created": 3, "learn_calls": 3}
        before = view(port, control)
        with ThreadPoolExecutor(max_workers=4) as pump:
            for _ in range(4):
                pump.submit(hammer)
            for index in (2, 4, 6):
                turn = SCENARIO.turns[index - 1]
                reply = post(port, turn.user, headers=headers(turn, index))
                require(reply.status_code == 200, f"race turn {index}: HTTP {reply.status_code}")
            wait_for("four competing workers settling the race",
                     lambda: delta(before, view(port, control)),
                     lambda seen: seen == race)
            stop.set()
        require(not failures, f"concurrent reads broke while workers committed: {failures[:3]}")
        stats = status(port)["jobs"]
        require(not stats["store_errors"] and not stats["learning"]["lost_claims"],
                f"the race cost claims or storage: {stats}")
    with contextlib.closing(sqlite3.connect(database)) as db:
        created, ones = db.execute(
            "SELECT count(*), sum(observation_count=1) FROM memories WHERE id NOT LIKE 'seed-%'"
        ).fetchone()
        twins = db.execute("SELECT count(*) FROM memories WHERE content LIKE '%02:10 UTC%'") \
            .fetchone()[0]
        observations = db.execute(
            "SELECT count(*) FROM memory_observations WHERE memory_id NOT LIKE 'seed-%'").fetchone()[0]
    require(created == ones == observations == 4 and twins == 1,
            f"workers diverged: {created} memories, {ones} at count 1, {observations} observations,"
            f" {twins} twins")
    print("PASS competing workers converge: the twin is created once across two jobs, four racing"
          " creates all land, and readers never tripped over a commit")
    _overlap(binary, tmp)


def _overlap(binary: Path, tmp: Path) -> None:
    """The twin with the _settled serialization removed: both jobs decide at once.

    The rounds above wait for each other, which the PR #69 review called out
    as unable to prove cross-job safety: two serial jobs cannot both pass the
    duplicate check against the same corpus. Here both extraction calls are
    parked inside the endpoint until the pair is provably in flight together,
    so after release both workers run the content duplicate checks against
    the same fresh-empty state and race into the commit fence. Exactly one
    create may survive, and the loser must leave zero rows in every table.
    """
    database = fresh(tmp, "overlap")
    control = Control()
    twin = candidate("Juniper staging restores rehearse on the last weekday.", "juniper-rehearse")
    event = control.hold_learner()
    with recorder(binary, tmp, database, control, workers=2) as (port, _seen):
        before = view(port, control)
        with ThreadPoolExecutor(max_workers=2) as pump:
            futures = []
            for round_ in (1, 2):
                control.fault(payload=answer(twin))
                futures.append(pump.submit(
                    chat, port, f"Please note for overlap round {round_}: Juniper staging"
                                " restores rehearse on the last weekday."))
        for round_, future in enumerate(futures, 1):
            require(future.result().status_code == 200,
                    f"overlap round {round_}: chat request failed")
        # Both learners sit parked inside the endpoint at the same instant:
        # the peak is the non-vacuity proof that this is not the serial twin
        # in disguise. Releasing sends both on from the very same mark.
        wait_for("twin learns in flight together", lambda: control.learn_peak,
                 lambda peak: peak >= 2, deadline=15)
        control.release(event)
        _settled(port, control, before, {"enqueued": 2, "published": 2, "done": 2,
                                         "created": 1, "duplicate": 1, "learn_calls": 2},
                 "true-overlap twin")
        require(not control.faults, "an overlap extraction call was never served")
        created = _created_live(port)
    _counts_match(created, database, "true-overlap twin")
    _write_set(database, "true-overlap twin", memories=1, observations=1, sources=2, links=2,
               fts=1, vectors=1)

    # Positive control, same concurrency: genuinely distinct facts filed on
    # one topic must BOTH survive the overlap; suppression is for duplicates,
    # not for neighbours.
    database = fresh(tmp, "overlap-dual")
    control = Control()
    left = candidate("Juniper staging rollouts pause during the change freeze.", "juniper-window")
    right = candidate("Juniper staging rollback drills run on the last weekday.", "juniper-window")
    event = control.hold_learner()
    with recorder(binary, tmp, database, control, workers=2) as (port, _seen):
        before = view(port, control)
        control.fault(payload=answer(left))
        control.fault(payload=answer(right))
        with ThreadPoolExecutor(max_workers=2) as pump:
            futures = [pump.submit(chat, port, "Please note the first staging window rule."),
                       pump.submit(chat, port, "Please note the second staging window rule.")]
        for index, future in enumerate(futures, 1):
            require(future.result().status_code == 200, f"dual round {index}: chat request failed")
        wait_for("dual learns in flight together", lambda: control.learn_peak,
                 lambda peak: peak >= 2, deadline=15)
        control.release(event)
        _settled(port, control, before, {"enqueued": 2, "published": 2, "done": 2,
                                         "created": 2, "learn_calls": 2},
                 "distinct-facts control")
        created = _created_live(port)
    _counts_match(created, database, "distinct-facts control")
    with contextlib.closing(sqlite3.connect(database)) as db:
        facts = [row[0] for row in db.execute(
            "SELECT content FROM memories WHERE id NOT LIKE 'seed-%' ORDER BY rowid")]
        topics = {row[0] for row in db.execute(
            "SELECT topic FROM memories WHERE id NOT LIKE 'seed-%'")}
    require(sorted(facts) == sorted([left["content"], right["content"]]),
            f"the distinct-facts control diverged: {facts}")
    require(topics == {"juniper-window"}, f"the distinct facts left the shared topic: {topics}")
    _write_set(database, "distinct-facts control", memories=2, observations=2, sources=4,
               links=4, fts=2, vectors=2)
    print("PASS true-overlap twin: two jobs in flight together created one memory with the"
          " loser writing zero rows anywhere, and the distinct-facts control created both")


# --- PR #69 repair matrices ------------------------------------------------
# The nine operator-reproduced defects each get a process-level phase at the
# layer they were hit: the true-overlap twin extends _concurrency, and the
# matrices below cover payload integrity, committed-count truth, marker
# privacy and embedding-interrupt shutdown. Every phase fails loudly if the
# mechanism under test never ran, and each keeps the seeded foreign rows
# byte-identical while it works.


def repairs(binary: Path, tmp: Path) -> None:
    """Process-level regressions for the PR #69 repair set and its second review."""
    _provenance_matrix(binary, tmp)
    _counts(binary, tmp)
    _privacy(binary, tmp)
    _shutdown_interrupts(binary, tmp)
    _second_review(binary, tmp)


PROV = "prov"  # crafted-row id prefix; legacy-prefix rows stay foreign


def _provenance_row(db, job: str, session: str, request_id: str, user_text: str,
                    assistant_text: str, sources: list[str]) -> None:
    """One owned, pending learn row crafted to violate exactly one rule.

    The row carries the authentic Go-owned shape around that violation: a
    request.received archive with the payload's model, so rejection comes
    from the named defect and not from the recovery gate's completeness
    requirements (second review finding 3 rework)."""
    payload = {"model": LEARN_CHAT, "request_id": request_id, "session_id": session,
               "user_text": user_text, "assistant_text": assistant_text,
               "tool_results": "", "source_event_ids": sources, "request_context": {}}
    db.execute("INSERT INTO events(id,session_id,request_id,event_type,role,content,"
               "metadata_json,created_at) VALUES(?,?,?,'request.received',NULL,'[]',?,?)",
               (job + "-received", session, request_id, json.dumps({"model": LEARN_CHAT}),
                CLOCK.isoformat()))
    db.execute("INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,attempts)"
               " VALUES(?,'learn_interaction','pending',?,?,?,0)",
               (job, json.dumps(payload), CLOCK.isoformat(), ""))
    db.execute("INSERT INTO meta(key,value) VALUES('go_learn_eligible|' || ?, '1')", (job,))


def _provenance_matrix(binary: Path, tmp: Path) -> None:
    """Every crafted owned payload shape fails closed with zero outbound calls.

    The ghost phase above covers nonexistent source ids; the operator's
    companion matrix names four more: a missing request row, an empty source
    list, duplicated source ids, and swapped or cross-request ids. Each must
    end the job terminal failed with the fixed reason on the first attempt
    (a static row never self-heals via retry), touch no model or embedding
    endpoint, create no rows, and leave later valid work flowing.
    """
    database = fresh(tmp, "provenance")
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        db.execute("INSERT INTO jobs VALUES('legacy-pending','learn_interaction','pending','{}',"
                   "'','',0,NULL,NULL)")
        db.execute("INSERT INTO jobs VALUES('legacy-running','learn_interaction','running','{}',"
                   "'','',2,'old-lock','old-error')")
        for rid, session in (("req-prov-ok", "prov-ok"), ("req-prov-c", "prov-cross"),
                             ("req-prov-d", "prov-cross"), ("req-prov-s", "prov-swap")):
            db.execute("INSERT INTO requests(id,session_id,query,model,created_at)"
                       " VALUES(?,?,'crafted',?,?)", (rid, session, LEARN_CHAT,
                                                       CLOCK.isoformat()))
        # (id, session, request, type, text): req-prov-gone deliberately has
        # events but no requests row; req-prov-d is a second complete answer
        # that belongs to another request.
        evidence = [
            ("evt-prov-gone-user", "prov-gone", "req-prov-gone", "message.user",
             "A Juniper staging fact from a vanished request."),
            ("evt-prov-gone-answer", "prov-gone", "req-prov-gone", "message.assistant",
             "Answered although the request row is gone."),
            ("evt-prov-ok-user", "prov-ok", "req-prov-ok", "message.user",
             "A Juniper staging fact with complete evidence."),
            ("evt-prov-ok-answer", "prov-ok", "req-prov-ok", "message.assistant",
             "Recorded the complete one."),
            ("evt-prov-c-user", "prov-cross", "req-prov-c", "message.user",
             "A Juniper staging question split across requests."),
            ("evt-prov-d-answer", "prov-cross", "req-prov-d", "message.assistant",
             "An answer owned by a different request."),
            ("evt-prov-s-user", "prov-swap", "req-prov-s", "message.user",
             "Stated by the user here."),
            ("evt-prov-s-answer", "prov-swap", "req-prov-s", "message.assistant",
             "Answered by the model here."),
        ]
        for eid, session, rid, kind, text in evidence:
            db.execute("INSERT INTO events(id,session_id,request_id,event_type,role,content,"
                       "metadata_json,created_at) VALUES(?,?,?,?,?,?, '{}', ?)",
                       (eid, session, rid, kind, kind.split(".")[1], text,
                        CLOCK.isoformat()))
        _provenance_row(db, "prov-gone", "prov-gone", "req-prov-gone",
                        "A Juniper staging fact from a vanished request.",
                        "Answered although the request row is gone.",
                        ["evt-prov-gone-user", "evt-prov-gone-answer"])
        _provenance_row(db, "prov-empty", "prov-ok", "req-prov-ok",
                        "A Juniper staging fact with complete evidence.",
                        "Recorded the complete one.", [])
        _provenance_row(db, "prov-dup", "prov-ok", "req-prov-ok",
                        "A Juniper staging fact with complete evidence.",
                        "Recorded the complete one.",
                        ["evt-prov-ok-user", "evt-prov-ok-user", "evt-prov-ok-answer"])
        _provenance_row(db, "prov-cross", "prov-cross", "req-prov-c",
                        "A Juniper staging question split across requests.",
                        "An answer owned by a different request.",
                        ["evt-prov-c-user", "evt-prov-d-answer"])
        _provenance_row(db, "prov-swap", "prov-swap", "req-prov-s",
                        "Answered by the model here.", "Stated by the user here.",
                        ["evt-prov-s-user", "evt-prov-s-answer"])
    foreign = _foreign(database)
    control = Control()
    with recorder(binary, tmp, database, control, learning={"max_attempts": 2}) as (port, _seen):
        # Absolute counters from a fresh process: five rejections must cost
        # zero outbound calls, and each row must already be terminal.
        wait_for("the crafted payloads ending failed", lambda: view(port, control),
                 lambda seen: seen["learn_failures"] == 5)
        require(not control.calls["learn"] and not control.calls["embed"],
                "a rejected payload reached an outbound endpoint")
        stats = status(port)["jobs"]
        require(not stats["store_errors"] and stats["queue"]["pending_eligible_learn_interaction"]
                == 0, f"provenance terminal shape: {stats}")
        require(not stats["learning"]["created"] and not stats["learning"]["done"],
                f"a rejected payload moved a result counter: {stats['learning']}")
        control.fault(payload=answer(candidate(
            "Juniper staging learns normally after rejecting crafted rows.", "juniper-after")))
        before = view(port, control)
        reply = chat(port, "A valid chat must still learn after the rejections.")
        require(reply.status_code == 200, f"work after rejections: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                         "created": 1, "learn_calls": 1},
                 "valid work after rejections")
        created = _created_live(port)
    with contextlib.closing(sqlite3.connect(database)) as db:
        rows = {row[0]: row[1:] for row in db.execute(
            "SELECT id, status, attempts, last_error FROM jobs WHERE id LIKE 'prov-%'")}
    require(set(rows) == {f"{PROV}-gone", f"{PROV}-empty", f"{PROV}-dup", f"{PROV}-cross",
                          f"{PROV}-swap"}, f"crafted rows missing: {sorted(rows)}")
    require(all(state == ("failed", 1, "learn payload provenance failed")
                for state in rows.values()), f"crafted terminals: {rows}")
    _counts_match(created, database, "valid work after rejections")
    _write_set(database, "valid work after rejections", memories=1, observations=1, sources=2,
               links=2, fts=1, vectors=1)
    require(_foreign(database) == foreign, "go consumed a foreign learning row")
    print("PASS provenance matrix: five crafted payload shapes (missing request row, empty"
          " source list, duplicated ids, cross-request ids, swapped texts) each ended failed"
          " with a fixed reason on the first attempt and zero outbound calls; foreign rows"
          " stayed byte-identical and later valid work flowed")


def _counts(binary: Path, tmp: Path) -> None:
    """/status created only ever counts rows the fenced commit kept.

    The forced rollback aborts a real commit the way the unit regressions do:
    a unique-topic index on a disposable copy makes the create insert inside
    the fenced transaction fail, so a counter moved at proposal time (the
    defect) would report a memory that does not exist. Stale-claim commits
    after a takeover are only reachable mid-run with the derived lease
    (timeout+60s) and are proven in internal/jobs; what the lane adds is the
    after-restart retry of that same job reaching committed-count truth.
    """
    database = fresh(tmp, "counts")
    with contextlib.closing(sqlite3.connect(database)) as db:
        db.execute("CREATE UNIQUE INDEX ux_topic ON memories(topic)")
        db.commit()
    control = Control()
    with recorder(binary, tmp, database, control, learning={"max_attempts": 2}) as (port, _seen):
        # One fault per attempt: both must propose the row whose insert aborts.
        for _attempt in (1, 2):
            control.fault(payload=answer(candidate(
                "Juniper staging rollbacks are rehearsed twice quarterly.", "reports-storage")))
        before = view(port, control)
        reply = chat(port, "Please note the Juniper staging rollback rehearsal cadence.")
        require(reply.status_code == 200, f"rollback chat: HTTP {reply.status_code}")
        # Two attempts, both aborting inside the fenced commit, then the
        # attempt ceiling: store_errors here is the injected constraint, not
        # a worker storage fault, so the movement is pinned exactly.
        wait_for("the forced rollback ending bounded",
                 lambda: delta(before, view(port, control)),
                 lambda seen: seen == {"enqueued": 1, "published": 1, "learn_calls": 2,
                                       "learn_retries": 1, "learn_failures": 1,
                                       "store_errors": 2})
        queue = status(port)["jobs"]["queue"]
        require(queue["staged"] == 0 and queue["preparing"] == 0
                and queue["pending_eligible_learn_interaction"] == 0, f"rollback queue: {queue}")
        created = _created_live(port)
        require(not created, f"a rolled-back create counted: {created}")
    with contextlib.closing(sqlite3.connect(database)) as db:
        residue = db.execute("SELECT count(*) FROM memories WHERE id NOT LIKE 'seed-%'"
                             ).fetchone()[0]
    require(residue == 0, f"the aborted commit left {residue} rows behind")
    _counts_match(created, database, "forced rollback")
    # The fix the retry needs is external: drop the injected constraint and
    # return the failed row to pending between process lifetimes.
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        db.execute("DROP INDEX ux_topic")
        db.execute("UPDATE jobs SET status='pending', attempts=0, run_after='', last_error=NULL,"
                   " locked_at=NULL WHERE job_type='learn_interaction' AND status='failed'")
    control = Control()
    # Queued before the process starts: the requeued row is claimable at
    # startup, so the answer must be in place before the first poll.
    control.fault(payload=answer(candidate(
        "Juniper staging rollbacks are rehearsed twice quarterly.", "reports-storage")))
    with recorder(binary, tmp, database, control) as (port, _seen):
        wait_done(port, "requeued retry", done=1, created=1)
        require(not control.faults, "the requeued learn was never called")
        retried = _created_live(port)
    with contextlib.closing(sqlite3.connect(database)) as db:
        failed = db.execute("SELECT count(*) FROM jobs WHERE job_type='learn_interaction'"
                            " AND status='failed'").fetchone()[0]
    require(failed == 0, "the retried job did not converge")
    _counts_match(retried, database, "requeued retry")
    _write_set(database, "requeued retry", memories=1, observations=1, sources=2, links=2,
               fts=1, vectors=1)
    print("PASS committed-count matrix: created stayed zero through a forced commit rollback"
          " and equaled the memories row count at every checkpoint, including the requeued"
          " attempt that finally committed (stale claims are proven in-process by the unit"
          " regressions)")


MARKER = "PRIVMARKER-7f3d9a"


def _privacy(binary: Path, tmp: Path) -> None:
    """Provider-supplied strings never reach the process log, /status or reasons."""
    database = fresh(tmp, "privacy")
    control = Control()
    log = tmp / "privacy.log"
    with recorder(binary, tmp, database, control, logs=log) as (port, _seen):
        control.fault(content=None, tool_calls=[{"id": "call_1", "type": "function", "function": {
            "name": f"{MARKER}-fn", "arguments": '{"noise": 1}'}}])
        before = view(port, control)
        reply = chat(port, "An empty answer hiding behind a private tool name.")
        require(reply.status_code == 200, f"tool-name chat: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                         "empty_final": 1, "learn_calls": 1}, "tool-name answer")
        require(not control.faults, "the marker tool call was never served")
        control.fault(payload={"choices": [{"index": 0, "finish_reason": f"{MARKER}-finish",
                                            "message": {"role": "assistant", "content": ""}}],
                               "usage": {"completion_tokens": f"{MARKER}-tokens",
                                         "prompt_tokens": 3}})
        before = view(port, control)
        reply = chat(port, "A wild finish reason and a usage field full of strings.")
        require(reply.status_code == 200, f"finish chat: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                         "empty_final": 1, "learn_calls": 1}, "wild finish")
        require(not control.faults, "the marker finish payload was never served")
        control.fault(status=503, body=f'{{"error":{{"message":"{MARKER}-body"}}}}')
        control.fault(payload=answer(candidate(
            "Juniper staging keeps flowing with content-free reasons.", "juniper-reasons")))
        before = view(port, control)
        reply = chat(port, "A provider error body that must stay provider-only.")
        require(reply.status_code == 200, f"error-body chat: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                         "created": 1, "learn_retries": 1, "learn_calls": 2},
                 "provider error")
        require(not control.faults, "the marker error body was never served")
        text = log.read_text(errors="replace") if log.exists() else ""
        require("no usable final content" in text,
                "the empty-answer diagnostics never logged: the marker check would be vacuous")
        require(MARKER not in text, "a provider-supplied marker reached the process log")
        require("finish_reason=other" in text and "tool_calls=1" in text,
                "the diagnostics line did not map provider values to constants")
        require(MARKER not in json.dumps(status(port)), "a marker reached /status output")
    with contextlib.closing(sqlite3.connect(database)) as db:
        errors = {(row[0] or "") for row in db.execute(
            "SELECT DISTINCT last_error FROM jobs")}
    require(errors <= REASONS, f"persisted error reasons left the fixed set: {errors}")
    print("PASS marker privacy: tool names, finish reasons, usage values and a provider error"
          " body all carrying the synthetic marker stayed out of the process log, /status and"
          " persisted reasons; diagnostics printed counts and constant categories only")


def _interrupt_one(binary: Path, tmp: Path, name: str, turn: Turn, matches,
                   calls_before: int) -> None:
    """Park one embedding call type, SIGTERM the process, then restart it."""
    database = fresh(tmp, f"interrupt-{name}")
    control = Control()
    event = control.arm_embed(matches)
    with recorder(binary, tmp, database, control, learning={"timeout_seconds": 30},
                  embed_seconds=30) as (port, _seen):
        before = view(port, control)
        reply = post(port, turn.user, headers=headers(turn, 2))
        require(reply.status_code == 200, f"{name} chat: HTTP {reply.status_code}")
        wait_for(f"{name} embedding held", lambda: control.embed_parked,
                 lambda parked: parked is not None)
        # Non-vacuity: the call that parked is the one this point claims to
        # interrupt, on the right side of the model call.
        require(control.embed_park_learn == calls_before,
                f"{name}: parked at learn_calls={control.embed_park_learn}, wanted"
                f" {calls_before} (embed sequence {control.embed_seen})")
        require(delta(before, view(port, control)) == {"enqueued": 1, "published": 1,
                                                       **({"learn_calls": 1} if calls_before
                                                          else {})},
                f"{name}: the held job already moved a result counter")
        started = time.monotonic()
    elapsed = time.monotonic() - started
    event.set()  # free the parked loopback thread; the process is already gone
    require(elapsed < 8.5, f"{name}: the process outlived the shutdown grace ({elapsed:.1f}s:"
                           " the held embedding ignored cancellation)")
    with contextlib.closing(sqlite3.connect(database)) as db:
        claim = [row[0] for row in db.execute(
            "SELECT status FROM jobs WHERE job_type='learn_interaction'")]
        residue = db.execute("SELECT count(*) FROM memories WHERE id NOT LIKE 'seed-%'"). \
            fetchone()[0]
    require(claim == ["running"], f"{name}: the held claim was not left for recovery: {claim}")
    require(residue == 0, f"{name}: the interrupted learn wrote rows before dying")
    control = Control()
    with recorder(binary, tmp, database, control) as (port, _seen):
        require(status(port)["jobs"]["learn_recovered"] == 1,
                f"{name}: startup did not requeue the claim cancelled over a held embedding")
        wait_done(port, f"{name} restart", done=1, created=1)
        stats = status(port)["jobs"]["learning"]
        require(not stats["embedding_degraded"] and not stats["lost_claims"],
                f"{name}: the recovery cost a degradation or a claim: {stats}")
        require(control.calls["learn"] == 1, f"{name}: the restart made extra model calls")
    _write_set(database, f"{name} restart", memories=1, observations=1, sources=2, links=2,
               fts=1, vectors=1)
    print(f"PASS {name}: SIGTERM interrupted the held embedding and the process exited in"
          f" {elapsed:.1f}s; the claim recovered exactly once")


def _shutdown_interrupts(binary: Path, tmp: Path) -> None:
    """SIGTERM with an embedding held open: bounded exit, then one exact write.

    Both interrupt points PR #69 flagged get their own stint, distinguished
    deterministically on the scripted endpoint: the learner's search-time
    query embed carries the combined turn text and arrives before the model
    call, the final memory embed carries the fact text and is the second
    time that exact text arrives. The embedding client timeout is raised
    above the shutdown grace so a cancellation, not the client's own
    deadline, is what ends the call. A plain embedding outage already has
    its lexical-fallback stint in _embedding_outage.
    """
    turn = SCENARIO.turns[1]
    _interrupt_one(binary, tmp, "search-embed", turn,
                   lambda text: text == turn.user + "\n" + turn.assistant, 0)
    content_seen = {"n": 0}

    def held_final(text: str) -> bool:
        if text == turn.memories[0].content:
            content_seen["n"] += 1
            return content_seen["n"] >= 2
        return False

    _interrupt_one(binary, tmp, "final-embed", turn, held_final, 1)


# --- second-review matrices -------------------------------------------------
# The five second-review findings get their process-level twins here, at the
# layer the operator reproduced them (companion-script equivalent, per the
# locked decision that the file itself stays outside the checkout): scripted
# embedding responses carrying a float32-overflowing component or trailing
# garbage, one extraction answer naming the same episode twice under two
# topics, and an authentic durable learn job replayed after restart with
# exactly one payload field drifted offline. Every phase pins its exact
# counter tuple, so a mechanism that never ran fails loudly instead of
# skipping, and every phase ends with a seeded row or link that must break
# its own final store check before the revert makes it clean again (the
# _teeth shape, run-once / revert / rerun-clean inside the lane).


def _embed_response(vector: list, suffix: bytes = b"") -> bytes:
    """One scripted embedding body: the vector plus a privacy-marker field.

    The extra ``note`` member is legal for the decoder's shape scan (only
    data[0].embedding is read), so a rejection can never be a parse accident,
    and the same marker can be grepped out of logs, /status and stored rows.
    """
    raw = json.dumps({"data": [{"index": 0, "object": "embedding", "embedding": list(vector)}],
                      "note": MARKER})
    return raw.encode() + suffix


def _embed_reply(control: Control, raw: bytes):
    """A scripted pair whose embedding arm always answers one fixed body."""
    base = scripted_handler(control)

    class Reply(base):
        def _answer(self, kind: str, body: dict):
            if kind == "embed":
                control.embed_seen.append(str(body.get("input", "")))
                return self._send(200, "application/json", raw)
            return super()._answer(kind, body)

    return Reply


def _probe_search(port: int, query: str):
    """One direct search that reports its HTTP shape instead of throwing on it.

    An empty 200 is exactly what the overflow defect used to produce, so the
    probe must observe status, bytes and headers, not require parsable JSON.
    """
    reply = httpx.post(f"http://{HOST}:{port}/memory/search", json={"query": query},
                       headers={"X-Infinitum-Debug": "true"}, timeout=25)
    try:
        hits = reply.json()
    except ValueError:
        hits = []
    return reply, hits


def _embed_shape(binary: Path, tmp: Path, name: str, raw: bytes, *, state: str,
                 failures: int, degraded: int, vectors: int) -> None:
    """One malformed-embedding shape through search, recording and the write set.

    The tuple mirrors the companion's embedding() check: the foreground
    search must stay a usable lexical answer with a failure signal, the
    later write path must file exactly one lexical memory with no vector and
    one degradation, and the marker planted in the response body must stay
    out of the process log, /status and persisted reasons.
    """
    database = fresh(tmp, f"embed-{name}")
    control = Control()
    log = tmp / f"embed-{name}.log"
    fact = "The Osprey test service files its incident notes in Cerulean."
    with recorder(binary, tmp, database, control, handler=_embed_reply(control, raw),
                  logs=log) as (port, _seen):
        probe, hits = _probe_search(port, SEEDS[0][3])
        head = (probe.status_code, bool(hits), probe.headers.get("x-infinitum-embedding"),
                status(port)["embedding_failures"])
        want = {"enqueued": 1, "published": 1, "done": 1, "created": 1, "learn_calls": 1}
        if degraded:
            want["embedding_degraded"] = 1
        control.fault(payload=answer(candidate(fact, "osprey-shards")))
        before = view(port, control)
        reply = chat(port, "Please note the Osprey incident filing rule.", session=f"embed-{name}")
        require(reply.status_code == 200, f"{name} embed chat: HTTP {reply.status_code}")
        _settled(port, control, before, want, f"{name} embed create")
        require(control.embed_seen, f"{name}: the embedding endpoint was never called")
        got = head + (_created_live(port), status(port)["jobs"]["learning"]["embedding_degraded"])
        require(MARKER not in json.dumps(status(port)), f"{name}: the marker reached /status")
    text = log.read_text(errors="replace") if log.exists() else ""
    require(MARKER not in text, f"{name}: the marker reached the process log")
    with contextlib.closing(sqlite3.connect(database)) as db:
        stored = db.execute("SELECT count(*) FROM memory_embeddings e JOIN memories m"
                            " ON m.id=e.memory_id WHERE m.content=?", (fact,)).fetchone()[0]
        rows = db.execute("SELECT count(*), sum(observation_count) FROM memories"
                          " WHERE content=?", (fact,)).fetchone()
        errors = {(row[0] or "") for row in db.execute("SELECT DISTINCT last_error FROM jobs")}
    require(got == (200, True, state, failures, 1, degraded), f"{name} embedding tuple: {got}")
    require(stored == vectors and rows == (1, 1),
            f"{name}: malformed vector residue {stored} of {vectors}, rows {rows}")
    require(errors <= REASONS, f"{name}: persisted reasons left the fixed set: {errors}")

    def counted() -> None:
        with contextlib.closing(sqlite3.connect(database)) as db:
            stored_now = db.execute("SELECT count(*) FROM memory_embeddings e JOIN memories m"
                                    " ON m.id=e.memory_id WHERE m.content=?", (fact,)).fetchone()[0]
            require(stored_now == 0, f"{name}: a vector appeared for the rejected shape")

    if not vectors:
        # Negative control (Q7): this shape must leave zero vectors, so a
        # planted vector row for the fact has to break the phase's own store
        # check, and only its removal may make the check clean again.
        def plant() -> None:
            with contextlib.closing(sqlite3.connect(database)) as db, db:
                db.execute("INSERT INTO memory_embeddings(memory_id,model,dim,vector,updated_at)"
                           " SELECT id,?,?,?,? FROM memories WHERE content=?",
                           (MODEL, DIM, b"\x00" * (4 * DIM), str(CLOCK), fact))

        def pull() -> None:
            with contextlib.closing(sqlite3.connect(database)) as db, db:
                db.execute("DELETE FROM memory_embeddings WHERE memory_id IN"
                           " (SELECT id FROM memories WHERE content=?)", (fact,))

        _seeded_teeth(f"{name} vector check", counted, plant, pull)
    print(f"PASS embedding {name}: HTTP 200 with lexical hits, header {state},"
          f" {failures} embedding failure(s), one created memory, {degraded} degradation(s),"
          f" {vectors} vector row(s)")


def _seeded_teeth(label: str, check, seed, revert) -> None:
    """Run-once / seed-fails / revert-clean for one phase's final store check."""
    check()
    seed()
    try:
        check()
        broke = False
    except AssertionError:
        broke = True
    require(broke, f"{label}: the seeded mismatch did not break the check")
    revert()
    check()
    print(f"PASS negative control {label}: seeded state broke it, revert made it clean")


def _embed_readonly(binary: Path, tmp: Path) -> None:
    """The overflow shape on a read-only snapshot: non-empty lexical 200."""
    database = tmp / "embed-readonly.db"
    seed(database)
    control = Control()
    raw = _embed_response([1e100] + [1.0] * (DIM - 1))
    with service([binary], tmp, snapshot=database, serve_args=list(FLAGS), embeddings=MODEL,
                 handler=_embed_reply(control, raw)) as (port, _seen):
        state = status(port)
        require(state["read_only"] and not state["learning_enabled"],
                f"read-only overflow state changed: {state}")
        probe, hits = _probe_search(port, SEEDS[0][3])
        got = (probe.status_code, bool(probe.content), probe.headers.get("x-infinitum-embedding"),
               status(port)["embedding_failures"])
        require(got == (200, True, "unavailable", 1),
                f"read-only overflow tuple: {got} (bytes {len(probe.content)})")
        require(SEEDS[0][0] in [hit["memory"]["id"] for hit in hits],
                "the read-only overflow answer lost its seeded lexical hit")
        require(MARKER not in json.dumps(status(port)), "the marker reached read-only /status")
    print("PASS read-only snapshot overflow: 200 with the seeded hit in hand, header"
          " unavailable, one embedding failure, learning_enabled false")


OSPREY = "The Osprey test service moved its quartz samples to Cerulean on Tuesday."
OSPREY_ALT = "The Osprey test service rotates its incident commander weekly."


def _episode(topic: str, content: str = OSPREY) -> dict:
    return candidate(content, topic, memory_type="episodic")


def _sibling_store(database: Path, label: str) -> None:
    """Exactly one active Osprey episode, observed once, no twin residue."""
    with contextlib.closing(sqlite3.connect(database)) as db:
        rows = db.execute("SELECT topic, observation_count FROM memories WHERE content=?"
                          " AND status='active'", (OSPREY,)).fetchall()
        obs = db.execute("SELECT count(*) FROM memory_observations o JOIN memories m"
                         " ON m.id=o.memory_id WHERE m.content=?", (OSPREY,)).fetchone()[0]
    require(len(rows) == 1 and obs == 1 and rows[0][1] == 1,
            f"{label}: {len(rows)} active rows for one episode (observations {obs})")


def _sibling_episodes(binary: Path, tmp: Path) -> None:
    """One answer naming the same episode twice may create it once, either order.

    The counter movement is pinned to equal the split-across-two-turns
    control exactly (created 1, duplicate 1, episodic_skips 1): the sibling
    arm is the same rule applied in memory, not a new outcome class. The
    duplicate must contribute zero dependent rows anywhere.
    """
    a, b = _episode("osprey-quartz"), _episode("tuesday-relocation")
    twin = {"enqueued": 1, "published": 1, "done": 1, "created": 1, "duplicate": 1,
            "episodic_skips": 1, "learn_calls": 1}
    outcomes = []
    for name, first, second in (("osprey-first", a, b), ("relocation-first", b, a)):
        database = fresh(tmp, f"sibling-{name}")
        control = Control()
        with recorder(binary, tmp, database, control) as (port, _seen):
            control.fault(payload=answer(first, second))
            before = view(port, control)
            reply = chat(port, "Please note the Osprey test service quartz move.",
                         session=f"sib-{name}")
            require(reply.status_code == 200, f"{name}: HTTP {reply.status_code}")
            _settled(port, control, before, twin, f"sibling {name}")
            require(not control.faults, f"{name}: the sibling answer was never served")
            outcomes.append(tuple(status(port)["jobs"]["learning"][key]
                                  for key in ("created", "duplicate", "episodic_skips")))
            created = _created_live(port)
        _counts_match(created, database, f"sibling {name}")
        _sibling_store(database, f"sibling {name}")
        _write_set(database, f"sibling {name}", memories=1, observations=1, sources=2,
                   links=2, fts=1, vectors=1)
        if name == "osprey-first":

            def planted() -> None:
                with contextlib.closing(sqlite3.connect(database)) as db, db:
                    db.execute("INSERT INTO memories(id,memory_type,topic,content,status,"
                               "importance,confidence,observation_count,created_at,updated_at,"
                               "metadata_json) VALUES('sibling-decoy','episodic','osprey-twin',?,"
                               "'active',0.8,0.9,1,?,?,'{}')", (OSPREY, str(CLOCK), str(CLOCK)))

            def pulled() -> None:
                with contextlib.closing(sqlite3.connect(database)) as db, db:
                    db.execute("DELETE FROM memories WHERE id='sibling-decoy'")
                    db.execute("DELETE FROM memories_fts WHERE memory_id='sibling-decoy'")

            _seeded_teeth(f"sibling {name} row check", lambda: _sibling_store(database, name),
                          planted, pulled)
    database = fresh(tmp, "sibling-split")
    control = Control()
    with recorder(binary, tmp, database, control) as (port, _seen):
        for index, cand in enumerate((a, b), 1):
            control.fault(payload=answer(cand))
            before = view(port, control)
            want = {"enqueued": 1, "published": 1, "done": 1, "learn_calls": 1}
            want.update({"created": 1} if index == 1 else {"duplicate": 1, "episodic_skips": 1})
            reply = chat(port, f"Please note the Osprey episode across turns {index}.",
                         session="sib-split")
            require(reply.status_code == 200, f"sibling split turn {index}: HTTP {reply.status_code}")
            _settled(port, control, before, want, f"sibling split turn {index}")
        outcomes.append(tuple(status(port)["jobs"]["learning"][key]
                              for key in ("created", "duplicate", "episodic_skips")))
        created = _created_live(port)
    _counts_match(created, database, "sibling split")
    _sibling_store(database, "sibling split")
    _write_set(database, "sibling split", memories=1, observations=1, sources=2, links=2,
               fts=1, vectors=1)
    require(len(set(outcomes)) == 1 and outcomes[0] == (1, 1, 1),
            f"the single-answer sibling is not counter-identical to the split control: {outcomes}")
    # Positive controls: one episode each under two topics, and two distinct
    # facts under one topic, must both create two rows (suppression is for
    # duplicates, not for neighbours).
    for name, pair in (
        ("two-episodes", (a, _episode("tuesday-relocation", OSPREY_ALT))),
        ("facts-same-topic", (candidate("The Osprey test service ships releases from the old box.",
                                         "osprey-quartz"),
                              candidate("The Osprey test service audits its quartz vendor annually.",
                                        "osprey-quartz"))),
    ):
        database = fresh(tmp, f"sibling-{name}")
        control = Control()
        with recorder(binary, tmp, database, control) as (port, _seen):
            control.fault(payload=answer(*pair))
            before = view(port, control)
            reply = chat(port, f"Please note the Osprey control {name.replace('-', ' ')}.",
                         session=f"sib-{name}")
            require(reply.status_code == 200, f"{name}: HTTP {reply.status_code}")
            _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                             "created": 2, "learn_calls": 1}, f"sibling {name}")
            created = _created_live(port)
        _counts_match(created, database, f"sibling {name}")
    print(f"PASS sibling matrix: one answer naming the episode twice created one row in"
          f" both orders with the split-control counters {outcomes[0]} (created, duplicate,"
          f" episodic skips), the duplicate wrote zero dependent rows, and both positive"
          f" controls created two")


RECOVERY = {
    "clean": "Please note the Osprey recovery baseline for the lane.",
    "project": "Please note the Osprey project marker must stay unrecorded.",
    "tools": "Please note the Osprey turn that used no tools at all.",
    "model": "Please note the Osprey model swap must be caught before any call.",
    "extra": "Please note the Osprey archive row is not citable evidence.",
    "text": "Please note the Osprey user text stays the recorded one.",
}
RECOVERY_TOOL = "Please note the Osprey deploy log arrived through the tool evidence."
RECOVERY_TOOL_SAYS = "Osprey deploy log: releases ship as tarballs from the old box."
CLEAN_FACT = "The Osprey test service files recovered episodes under two sources."
TOOL_FACT = "The Osprey test service ships its releases as tarballs."


def _recovery_replay(binary: Path, tmp: Path) -> None:
    """An authentic durable job replayed after restart with one drifted field.

    The companion's recovery() shape, in-repo: record real turns until each
    named mutation has its own done job, stop the process, drift exactly one
    payload field offline, restart, and every drifted row must end terminal
    failed with the fixed reason before any outbound call while the clean
    and tool-evidence rows learn normally. The clone of the clean payload as
    a second pending job is the "later valid work still flows" arm: two
    authentic replays of one turn create one row and count one duplicate,
    whichever order the claims settle in.
    """
    database = fresh(tmp, "recovery")
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        db.execute("INSERT INTO jobs VALUES('legacy-pending','learn_interaction','pending','{}',"
                   "'','',0,NULL,NULL)")
        db.execute("INSERT INTO jobs VALUES('legacy-running','learn_interaction','running','{}',"
                   "'','',2,'old-lock','old-error')")
    foreign = _foreign(database)
    control = Control()
    with recorder(binary, tmp, database, control) as (port, _seen):
        for name, prompt in RECOVERY.items():
            control.fault(payload=answer())
            before = view(port, control)
            reply = chat(port, prompt, session=f"recover-{name}")
            require(reply.status_code == 200, f"recovery seed {name}: HTTP {reply.status_code}")
            _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                             "learn_calls": 1}, f"recovery seed {name}")
        # The lane-local tool turn: a real client tool round whose current-turn
        # tool result is recorded evidence the projection may cite.
        control.fault(payload=answer())
        before = view(port, control)
        reply = post(port, RECOVERY_TOOL, headers={**CONTEXT, "X-Infinitum-Session-ID":
                                                   "recover-toolevidence"},
                     body={"model": LEARN_CHAT, "stream": False, "messages": [
                         {"role": "user", "content": RECOVERY_TOOL},
                         {"role": "assistant", "content": None, "tool_calls": [
                             {"id": "call_osprey_1", "type": "function", "function":
                              {"name": "client_status", "arguments": "{}"}}]},
                         {"role": "tool", "tool_call_id": "call_osprey_1",
                          "content": RECOVERY_TOOL_SAYS},
                     ]})
        require(reply.status_code == 200, f"recovery tool turn: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                         "learn_calls": 1}, "recovery seed toolevidence")
    # Drift exactly one field of each named job offline, between processes:
    # the row that violates one rule must be rejected for that rule, not for
    # the gate's completeness requirements (the payload is otherwise authentic).
    drifted = {}
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        owned = {json.loads(raw)["session_id"]: (job, raw) for job, raw in db.execute(
            "SELECT id, payload_json FROM jobs WHERE job_type='learn_interaction'"
            " AND status='done'")}
        for session in owned:
            require(session.startswith("recover-"), f"unexpected owned job session {session}")

        def drift(name: str, change) -> None:
            job, raw = owned[f"recover-{name}"]
            payload = json.loads(raw)
            require(MARKER not in raw, f"recovery {name}: the clean row already carries the marker")
            change(payload, db)
            drifted[name] = job
            db.execute("UPDATE jobs SET payload_json=?, status='pending', attempts=0,"
                       " run_after='', locked_at=NULL, last_error=NULL WHERE id=?",
                       (json.dumps(payload), job))

        def swap(name: str, path: tuple, recorded=None):
            def change(payload, db):
                parent, key = payload, path[-1]
                for part in path[:-1]:
                    parent = parent[part]
                if recorded is not None:
                    require(parent.get(key) == recorded,
                            f"recovery {name}: recorded value drifted before mutation:"
                            f" {parent.get(key)!r}")
                parent[key] = MARKER

            return change

        drift("project", swap("project", ("request_context", "project_id"),
                              recorded=CONTEXT["X-Infinitum-Project-ID"]))
        drift("model", swap("model", ("model",), recorded=LEARN_CHAT))
        drift("text", swap("text", ("user_text",), recorded=RECOVERY["text"]))

        def injected(p, db):
            require(not p.get("tool_results"), "recovery tools: the no-tools row already"
                                               " carries tool results")
            p["tool_results"] = MARKER

        drift("tools", injected)

        def extra(p, db):
            rid = db.execute("SELECT id FROM events WHERE request_id=? AND"
                             " event_type='request.received'", (p["request_id"],)).fetchone()[0]
            require(len(p["source_event_ids"]) == 2, "recovery extra: not the authentic pair")
            p["source_event_ids"].append(rid)

        drift("extra", extra)
        # The tool-evidence row replays clean: its tool_results came from the
        # recorded archive, so the projection must accept it verbatim.
        job, raw = owned["recover-toolevidence"]
        require(RECOVERY_TOOL_SAYS in json.loads(raw).get("tool_results", ""),
                "the tool turn never recorded its tool evidence in the payload")
        db.execute("UPDATE jobs SET status='pending', attempts=0, run_after='', locked_at=NULL,"
                   " last_error=NULL WHERE id=?", (job,))
        drifted["clean"], clean_payload = owned["recover-clean"]
        db.execute("UPDATE jobs SET status='pending', attempts=0, run_after='', locked_at=NULL,"
                   " last_error=NULL WHERE id=?", (drifted["clean"],))
        # A byte-clone of the clean payload as fresh pending work: it must
        # flow after every rejection and settle as the duplicate it is.
        db.execute("INSERT INTO jobs(id,job_type,status,payload_json,created_at,run_after,"
                   "attempts) VALUES('recovery-flow','learn_interaction','pending',?,?,?,0)",
                   (clean_payload, CLOCK.isoformat(), ""))
        db.execute("INSERT INTO meta(key,value) VALUES('go_learn_eligible|recovery-flow','1')")
    control = Control()
    for payload in (answer(candidate(CLEAN_FACT, "osprey-recovery")),
                    answer(candidate(TOOL_FACT, "osprey-tarballs")),
                    answer(candidate(CLEAN_FACT, "osprey-recovery"))):
        control.fault(payload=payload)
    log = tmp / "recovery.log"
    with recorder(binary, tmp, database, control, learning={"max_attempts": 2},
                  logs=log) as (port, seen):
        wait_status(port, "recovery replay",
                    lambda state: state["jobs"]["learning"]["done"] == 3
                    and state["jobs"]["learning"]["failures"] == 5)
        learning = status(port)["jobs"]["learning"]
        require((learning["created"], learning["duplicate"]) == (2, 1),
                f"recovery replay outcomes: {learning}")
        require(not status(port)["jobs"]["store_errors"]
                and not status(port)["jobs"]["queue"]["pending_eligible_learn_interaction"],
                f"recovery replay terminal shape: {status(port)['jobs']}")
        require(control.calls["learn"] == 3,
                f"the five drifted rows reached the model: {control.calls}")
        # Every embedding input must be recorded text: the two turns' combined
        # query texts ("Noted." is the scripted fallback answer) and the two
        # created contents. The count stays bounded by the three accepted
        # jobs (one query embed each, one candidate-comparison embed once a
        # conflicting row exists, one final embed per committed row), so a
        # rejected row reaching retrieval would show up here.
        embedded = set(control.embed_seen)
        require(embedded == {RECOVERY["clean"] + "\nNoted.", RECOVERY_TOOL + "\nNoted.",
                             CLEAN_FACT, TOOL_FACT},
                f"replayed jobs embedded unrecorded inputs: {sorted(embedded)}")
        require(6 <= control.calls["embed"] <= 8,
                f"embedding work drifted from the three accepted jobs: {control.calls}"
                f" {control.embed_seen}")
        require(not control.faults, "a replayed job never reached the endpoint")
        bodies = []
        while not seen.empty():
            bodies.append(seen.get_nowait())
        require(not any(MARKER in json.dumps(body) for _kind, body, _headers in bodies),
                "a drifted payload field reached an outbound request body")
        require(not any(body.get("model") == MARKER for kind, body, _h in bodies
                        if kind == "learn"),
                "a drifted model reached the extraction call")
        require(MARKER not in json.dumps(status(port)), "the marker reached /status after replay")
    text = log.read_text(errors="replace") if log.exists() else ""
    require(MARKER not in text, "the marker reached the process log during replay")
    with contextlib.closing(sqlite3.connect(database)) as db:
        terminals = {row[0]: row[1:] for row in db.execute(
            "SELECT id, status, attempts, last_error FROM jobs WHERE id IN (?,?,?,?,?)",
            tuple(drifted[name] for name in ("project", "tools", "model", "text", "extra")))}
        flows = {row[0]: row[1] for row in db.execute(
            "SELECT id, status FROM jobs WHERE id IN (?,?)",
            (drifted["clean"], "recovery-flow"))}
        contents = [row[0] for row in db.execute(
            "SELECT content FROM memories WHERE id NOT LIKE 'seed-%'")]
        links = {row[0]: sorted(r[0] for r in db.execute(
            "SELECT e.event_type FROM memory_sources s JOIN events e ON e.id=s.event_id"
            " WHERE s.memory_id=?", (row[0],))) for row in db.execute(
            "SELECT id FROM memories WHERE id NOT LIKE 'seed-%'")}
        marked = db.execute("SELECT count(*) FROM memories WHERE metadata_json LIKE ?",
                            (f"%{MARKER}%",)).fetchone()[0]
    require(all(state == ("failed", 1, "learn payload provenance failed")
                for state in terminals.values()), f"drifted terminals: {terminals}")
    require(flows == {drifted["clean"]: "done", "recovery-flow": "done"},
            f"clean replays did not flow: {flows}")
    require(sorted(contents) == sorted([CLEAN_FACT, TOOL_FACT]),
            f"replay created the wrong rows: {contents}")
    require(len(links) == 2 and all(kinds == ["message.assistant", "message.user"]
                                     for kinds in links.values()),
            f"a replayed memory lost its exact source pair: {links}")
    require(not marked, "a drifted marker persisted in memory metadata")
    require(_foreign(database) == foreign, "go consumed a foreign learning row")
    _write_set(database, "recovery replay", memories=2, observations=2, sources=4, links=4,
               fts=2, vectors=2)

    def linked() -> None:
        with contextlib.closing(sqlite3.connect(database)) as db:
            counts = [r[0] for r in db.execute(
                "SELECT count(*) FROM memory_sources s JOIN memories m ON m.id=s.memory_id"
                " WHERE m.id NOT LIKE 'seed-%' GROUP BY m.id")]
            kinds = [e for e, in db.execute(
                "SELECT e.event_type FROM memory_sources s JOIN events e ON e.id=s.event_id"
                " JOIN memories m ON m.id=s.memory_id WHERE m.id NOT LIKE 'seed-%'")]
            require(sorted(counts) == [2, 2] and set(kinds) == {"message.user", "message.assistant"},
                    f"source links moved: {counts} {kinds}")

    def plant() -> None:
        with contextlib.closing(sqlite3.connect(database)) as db, db:
            db.execute("INSERT INTO memory_sources(memory_id,event_id) SELECT m.id,"
                       " (SELECT r.id FROM events r WHERE r.event_type='request.received'"
                       "  AND r.request_id=(SELECT e.request_id FROM memory_sources s"
                       "   JOIN events e ON e.id=s.event_id WHERE s.memory_id=m.id"
                       "   AND e.event_type='message.user' LIMIT 1) LIMIT 1)"
                       " FROM memories m WHERE m.id NOT LIKE 'seed-%' LIMIT 1")

    def pull() -> None:
        with contextlib.closing(sqlite3.connect(database)) as db, db:
            db.execute("DELETE FROM memory_sources WHERE event_id IN (SELECT id FROM events"
                       " WHERE event_type='request.received') AND memory_id NOT LIKE 'seed-%'")

    _seeded_teeth("recovery source-link check", linked, plant, pull)
    print("PASS recovery replay: five offline-drifted authentic jobs each ended failed with"
          " the fixed reason and zero outbound calls, the clean and tool-evidence rows learned"
          " normally with exactly the two message.* sources, the byte-cloned flow job settled"
          " as one duplicate, and foreign rows stayed byte-identical")


def _second_review(binary: Path, tmp: Path) -> None:
    """Process-level regressions for the five second-review findings."""
    _embed_shape(binary, tmp, "valid", _embed_response([1.0] * DIM),
                 state="ok", failures=0, degraded=0, vectors=1)
    _embed_shape(binary, tmp, "overflow", _embed_response([1e100] + [1.0] * (DIM - 1)),
                 state="unavailable", failures=1, degraded=1, vectors=0)
    _embed_shape(binary, tmp, "trailing", _embed_response([1.0] * DIM,
                                                          b" " + MARKER.encode() + b" trailing"),
                 state="unavailable", failures=1, degraded=1, vectors=0)
    _embed_readonly(binary, tmp)
    _sibling_episodes(binary, tmp)
    _recovery_replay(binary, tmp)


def caches(binary: Path, tmp: Path) -> None:
    """Immediate recall through every retrieval surface, and the negative controls."""
    _surfaces(binary, tmp)
    _pinning(binary, tmp)
    _zero_to_first_vector(binary, tmp)
    _teeth(binary, tmp)


def _surfaces(binary: Path, tmp: Path) -> None:
    """The full-scan and FTS-shortlist engines find and rank the same memories."""
    # Two identical stores rather than one under both configs: --test-ids
    # restart their request ids with every process, so no phase chats against
    # a file a previous process already wrote request rows into.
    control = Control()
    query = "The reports warehouse uses the cafe Postgres database"
    probe = "Which database do the reports use?"
    scanned = fresh(tmp, "surfaces-full")
    with recorder(binary, tmp, scanned, control) as (port, _seen):
        # The scan listing arm builds its index once per generation and reuses it.
        warm, first = search_raw(port, query)
        require(first["x-infinitum-scan-cache"] == "built",
                f"the first listing did not build the scan index: {first}")
        require(warm[0]["memory"]["id"] == "seed-warehouse",
                f"the seeded store missed its own row: {[h['memory']['id'] for h in warm[:3]]}")
        require(warm[0]["lexical_score"] > 0 and warm[0]["semantic_score"] > 0,
                f"a seeded vector scored without both arms: {warm[0]}")
        require(search_raw(port, query)[1]["x-infinitum-scan-cache"] == "hit",
                "the scan index was rebuilt instead of reused")
        reply = chat(port, probe, session="surfaces-full", learning="off", debug=True)
        require(trace(reply)["x-infinitum-retrieval"] == "full",
                f"this store left full-scan mode: {trace(reply)}")
    shortlist = fresh(tmp, "surfaces-short")
    with recorder(binary, tmp, shortlist, control, shortlist=True) as (port, _seen):
        # Threshold 1 pushes a multi-memory store onto the shortlist arm.
        reply = chat(port, probe, session="surfaces-short", learning="off", debug=True)
        require(trace(reply)["x-infinitum-retrieval"] == "candidates",
                f"the shortlist threshold never engaged: {trace(reply)}")
        second = search(port, query)
        require(second[0]["memory"]["id"] == "seed-warehouse",
                "the shortlist arm ranked the seed differently")
        require(status(port)["full_scans"] == 0, "the shortlist lane still fell back to a scan")
    print("PASS full-scan and FTS-shortlist retrieval agree on identical stores, and the scan"
          " index is built once and reused")


def _pinning(binary: Path, tmp: Path) -> None:
    """Pins serve a warm session, survive a no-write learn and die on a real commit."""
    database = fresh(tmp, "pinning")
    control = Control()
    fact = SCENARIO.turns[1].memories[0].content
    probe = "Which database do the reports use?"
    with recorder(binary, tmp, database, control) as (port, seen):
        first = chat(port, probe, session="pin-a", learning="off", debug=True)
        require(trace(first)["x-infinitum-retrieval"] != "session",
                f"a brand-new session hit a pin: {trace(first)}")
        second = chat(port, probe, session="pin-a", learning="off", debug=True)
        require(trace(second)["x-infinitum-retrieval"] == "session",
                f"a repeated session never pinned: {trace(second)}")
        control.fault(payload=db_diff._envelope('{"notes":"nothing durable"}'))
        before = view(port, control)
        chat(port, "Nothing durable is said here.", session="pin-a")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1,
                                         "learn_calls": 1}, "no-write learn")
        held = chat(port, probe, session="pin-a", learning="off", debug=True)
        require(trace(held)["x-infinitum-retrieval"] == "session",
                f"a learn that wrote nothing evicted a warm pin: {trace(held)}")

        before = view(port, control)
        chat(port, SCENARIO.turns[1].user, session="pin-b")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1, "created": 1,
                                         "learn_calls": 1}, "pinned-session commit")
        evicted = chat(port, probe, session="pin-a", learning="off", debug=True)
        require(trace(evicted)["x-infinitum-retrieval"] != "session",
                f"a committed memory left a stale pin in service: {trace(evicted)}")
        # A commit moves the corpus generation, so the next listing must build
        # afresh; anything else would be pre-write data served after the fact.
        require(trace(evicted).get("x-infinitum-scan-cache", "built") == "built",
                f"a stale scan index survived the commit: {trace(evicted)}")
        repinned = chat(port, probe, session="pin-a", learning="off", debug=True)
        require(trace(repinned)["x-infinitum-retrieval"] == "session",
                f"the invalidated session never re-pinned: {trace(repinned)}")

        require(fact in {hit["memory"]["content"] for hit in search(port, fact)},
                "a fresh search missed the just-committed fact")
        drain(seen)
        reply = chat(port, "How is the staging service deployed?", session="pin-c",
                     learning="off", debug=True)
        require(int(reply.headers["x-infinitum-memories-injected"]) >= 1,
                f"a fresh session injected nothing new: {trace(reply)}")
        require(fact in json.dumps(only_chat(seen), ensure_ascii=False),
                "the fresh session's outbound body lacked the committed fact")
    print("PASS session pins hold across no-write learns, a commit invalidates them at once, and"
          " a brand-new session sees the fact immediately in search and injection")


def _zero_to_first_vector(binary: Path, tmp: Path) -> None:
    """A store with no vectors at all gains its first one without a restart."""
    database = tmp / "zero-vector.db"
    seed(database, embed=False)
    control = Control()
    content = "Juniper staging's first vector lands on the atlas-11 machine."
    with recorder(binary, tmp, database, control) as (port, _seen):
        warm = search(port, SEEDS[1][3])
        hit = next(hit for hit in warm if hit["memory"]["id"] == SEEDS[1][0])
        require(hit["lexical_score"] > 0 and hit["semantic_score"] == 0,
                f"a vectorless store scored semantically: {hit}")
        control.fault(payload=answer(candidate(content, "juniper-first")))
        before = view(port, control)
        reply = chat(port, "Please note: the first Juniper staging vector lands on atlas-11.")
        require(reply.status_code == 200, f"zero-vector chat: HTTP {reply.status_code}")
        _settled(port, control, before, {"enqueued": 1, "published": 1, "done": 1, "created": 1,
                                         "learn_calls": 1}, "zero-to-first create")
        after = search(port, content)
        require(any(hit["memory"]["content"] == content and hit["semantic_score"] > 0
                    for hit in after),
                "the first committed vector never reached the semantic arm")
    with contextlib.closing(sqlite3.connect(database)) as db:
        vectors = db.execute("SELECT count(*), max(dim) FROM memory_embeddings").fetchone()
    require(vectors == (1, DIM), f"the store's first vector has the wrong shape: {vectors}")
    print(f"PASS zero-to-first vector: a semantic-less store stays lexically usable and the"
          f" committed {DIM}-dim vector loads into ranking without a restart")


# One memory planted directly into a fresh seeded store: the negative control
# runs the same one-process stint twice against byte-identical rows except one
# deliberately mutated content value, so no --test-ids history carries over.
TEETH = ("teeth-mem", "The Juniper staging teeth probe lives in this planted memory.",
         "juniper-teeth")


def _planted(tmp: Path, name: str, *, mutated=False) -> Path:
    database = tmp / name
    seed(database)
    content = TEETH[1] + (" [seeded]" if mutated else "")
    stamp = str(CLOCK)  # exactly the text form Python's own column adapter writes
    with contextlib.closing(sqlite3.connect(database)) as db, db:
        db.execute("INSERT INTO memories(id,memory_type,topic,content,status,importance,"
                   "confidence,observation_count,created_at,updated_at,metadata_json)"
                   " VALUES(?,'fact',?,?,'active',0.8,0.9,1,?,?,'{}')",
                   (TEETH[0], TEETH[2], content, stamp, stamp))
        db.execute("INSERT INTO memories_fts(memory_id,content,topic) VALUES(?,?,?)",
                   (TEETH[0], content, TEETH[2]))
    return database


def _recalled(binary: Path, tmp: Path, database: Path) -> bool:
    """Whether a fresh session on this store sees the planted fact text, twice over."""
    control = Control()
    try:
        with recorder(binary, tmp, database, control, learn=False) as (port, seen):
            found = any(hit["memory"]["content"] == TEETH[1] for hit in search(port, TEETH[1]))
            chat(port, "How is the Juniper staging service deployed?", session="teeth-probe",
                 learning="off", debug=True)
            return found and TEETH[1] in json.dumps(only_chat(seen), ensure_ascii=False)
    except AssertionError:
        return False


def _teeth(binary: Path, tmp: Path) -> None:
    """The negative controls: a mutated row must break the probes the phase just ran."""
    require(_recalled(binary, tmp, _planted(tmp, "teeth-clean.db")),
            "the immediate-recall probe passes vacuously on the clean store")
    require(not _recalled(binary, tmp, _planted(tmp, "teeth-mutated.db", mutated=True)),
            "a seeded row mismatch passed the cache and injection probe")
    print("PASS negative controls: a deliberately mutated row breaks search and injection"
          " visibility, exactly as a stale cache state would")


def run(binary: Path, tmp: Path) -> None:
    lanes(binary, tmp)
    isolation(binary, tmp)
    faults(binary, tmp)
    repairs(binary, tmp)
    caches(binary, tmp)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--keep", action="store_true", help="keep the lane databases for inspection")
    args = parser.parse_args()
    verify()
    if args.keep:
        root = Path(mkdtemp(prefix="infinitum-learning-"))
        run(args.binary.resolve(), root)
        print(f"lane files kept under {root}")
    else:
        with TemporaryDirectory(prefix="infinitum-learning-") as folder:
            run(args.binary.resolve(), Path(folder))
