"""Deterministic decoded-content row diff between two runtime lanes.

One scripted scenario is replayed against two disposable Python runtimes and
the resulting databases are compared table by table, row by row, column by
column, with the first divergence reported. Everything that can move between
runs is pinned in the harness process, so the runtimes stay untouched:

    python -m parity.db_diff              # both self-test gates
    python -m parity.db_diff --keep       # same, keeping the temp lanes
    python -m parity.db_diff --binary build/infinitum  # also check Go chat IDs

Gate one: two identical reruns produce an EMPTY decoded row diff.
Gate two: one seeded single-row mutation on one side is reported as the FIRST
divergence.

The learning scenario still compares two Python runs. For a write comparison
against Go, run ``python -m parity.record``. That harness uses this module's
clock, ID scheme and decoded diff on the three foreground tables. It checks
the other tables for unintended changes before Python reopens the copy.

Clock and id pinning, and why each site is covered:

- ``datetime`` is patched on every module holding a direct ``datetime.now``
  call (``database.py``, ``learning.py``, ``retrieval.py``) plus ``models.py``,
  whose ``utc_now`` feeds every remaining ``_iso(utc_now())`` writer, the
  event/memory/observation default factories and ``consolidation.py`` (which
  imports ``utc_now`` and owns no ``datetime`` name of its own, so it must
  never be patched directly). Enumerate with
  ``rg -n 'datetime\\.(now|utcnow)|utc_now\\(' src/infinitum``.
  ``datetime.fromtimestamp`` stays real but is only ever called with an
  already-frozen instant plus a config delay.
- Minted ids come from ``models.new_id``, which ``database.py`` and
  ``routes/openai.py`` import by name, so all three module attributes are
  replaced by one turn-indexed counter: ids are stable across reruns and the
  diff remaps them anyway (see ``_id_map``).
- Monotonic-driven state is disposed by quiescence instead of freezing
  ``time.monotonic``: the upstream-busy defer, the consolidation sweep tick and
  the episodic-retirement tick in ``learning.py`` plus the busy counter in
  ``runtime.py`` all change *when* work starts, never *what* it writes once
  every job has reached a terminal state before the snapshot, and the
  retirement/sweep decisions themselves key off the frozen wall clock. The
  consolidation sweep stays disabled by config, and the one unfrozen clock
  read on a recording path, ``int(time.time())`` for a synthesized
  ``chatcmpl.created`` in ``routes/openai.py``, never lands in a recorded row:
   that field is response-body only, while events record message text. The job
   queue is not the only background writer, so every snapshot also waits for
   the startup event-compression pass in ``app.py`` to stamp its done flag.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import lzma
import re
import shutil
import sqlite3
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import zip_longest
from pathlib import Path
from tempfile import mkdtemp
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from infinitum import database, learning, models, retrieval
from infinitum.app import create_app
from infinitum.config import AppConfig
from infinitum.routes import openai as openai_route

from .http_contract import CHAT, service
from .reference import verify

HOST = "127.0.0.1"
CLOCK = datetime(2026, 12, 24, 18, 0, 0, tzinfo=UTC)
MODEL = "diff-embedding"
EXTRACTION_MARKER = "Extract durable memories"
SUMMARY_MARKERS = ("persistent-memory summary", "persistent-memory topic summary")

# Compared in this order: the first divergence must be a deterministic
# function of position, not of sqlite_schema order. memories_fts and its
# shadow tables are derived from the memories rows themselves and stay out.
TABLES = (
    "events",
    "memories",
    "memory_sources",
    "memory_observations",
    "memory_observation_sources",
    "memory_embeddings",
    "requests",
    "request_memories",
    "topics",
    "topic_updates",
    "jobs",
    "meta",
)
TIMESTAMP_COLUMNS = frozenset(
    {
        "created_at",
        "updated_at",
        "observed_at",
        "last_accessed_at",
        "locked_at",
        "run_after",
        "valid_from",
        "valid_until",
    }
)
JSON_COLUMNS = frozenset({"metadata_json", "payload_json"})
# Columns holding a minted id, so one map covers both direct references and
# the embedded references inside JSON payloads.
ID_COLUMNS: dict[str, tuple[str, ...]] = {
    "events": ("id", "session_id", "request_id"),
    "memories": ("id", "superseded_by"),
    "memory_sources": ("memory_id", "event_id"),
    "memory_observations": ("id", "memory_id"),
    "memory_observation_sources": ("observation_id", "event_id"),
    "memory_embeddings": ("memory_id",),
    "requests": ("id", "session_id"),
    "request_memories": ("request_id", "memory_id"),
    "topic_updates": ("memory_id",),
    "jobs": ("id",),
}
MINTED_ID = re.compile(r"(?:evt|mem|obs|job|req|ses|chatcmpl)_(\d{4})_(\d{5})")

# Original Go --test-ids recordings used a zero-based, 32-digit hex counter.
# Only recognize small counters on actual request rows, never arbitrary UUIDs.
OLD_GO_REQUEST = re.compile(r"req_0{24}([0-9a-f]{8})")


# The scenario: three ordinary turns (create, reinforce, explicit supersede)
# plus one oversized turn that forces lzma-compressed event content, so the
# decoded-content comparison is exercised and not merely declared.
LONG_FACT = "Staging observability runs on a self-hosted stack. " + "Grafana holds the dashboards. " * 90


@dataclass
class MemorySpec:
    content: str
    topic: str = "deployments"
    memory_type: str = "fact"
    importance: float = 0.8
    confidence: float = 0.9
    operation: str = "new"
    target: str | None = None
    correction: bool = False
    # Optional temporal bounds, carried in the schema fields the reference
    # prompt names. Unset in every existing scenario, so the answer stays
    # byte-identical there.
    valid_from: str | None = None
    valid_until: str | None = None


@dataclass
class Turn:
    user: str
    assistant: str
    memories: list[MemorySpec] = field(default_factory=list)
    session: str | None = None


@dataclass
class Scenario:
    turns: list[Turn]
    summary: str = "Staging reports run on Docker Compose."
    fallback: str = "Noted."

    def turn_for(self, prompt: str) -> Turn | None:
        matches = [turn for turn in self.turns if turn.user and turn.user in prompt]
        return max(matches, key=lambda turn: len(turn.user)) if matches else None


SCENARIO = Scenario(
    turns=[
        Turn(
            user="We deploy the reports service with podman quadlet on staging.",
            assistant="Recorded: podman quadlet on staging.",
            memories=[MemorySpec(content="The reports service deploys with podman quadlet on staging.")],
        ),
        Turn(
            user="How do we deploy the reports service on staging again?",
            assistant="With podman quadlet, as usual.",
            memories=[
                MemorySpec(
                    content="The reports service deploys with podman quadlet on staging.",
                    operation="reinforce",
                    target="podman quadlet",
                )
            ],
        ),
        Turn(
            user="Actually we moved the reports service to Docker Compose on staging.",
            assistant="Switched: Docker Compose now.",
            memories=[
                MemorySpec(
                    content="The reports service deploys with Docker Compose on staging.",
                    memory_type="decision",
                    operation="supersede",
                    target="podman quadlet",
                    correction=True,
                )
            ],
        ),
        Turn(
            user=f"{LONG_FACT} Remember that as our observability choice.",
            assistant="Stored the observability choice.",
            session="pinned-session",
            memories=[MemorySpec(content="Staging observability runs on a self-hosted Grafana stack.")],
        ),
        # The third active memory in one topic crosses
        # learning.topic_summary_min_memories, so the incremental topic-summary
        # path runs and writes the topics row on the next drained checkpoint.
        Turn(
            user="We also run the reports backfill every Monday at 06:00 UTC.",
            assistant="Recorded the Monday backfill schedule.",
            memories=[
                MemorySpec(
                    content="The reports backfill runs every Monday at 06:00 UTC on staging.",
                    memory_type="procedure",
                    importance=0.7,
                )
            ],
        ),
    ]
)


class FrozenDateTime(datetime):
    """datetime.now() anywhere in a patched module returns the one instant."""

    @classmethod
    def now(cls, tz: timezone | None = None) -> datetime:
        return CLOCK.astimezone(tz) if tz else CLOCK.replace(tzinfo=None)


class _Determinism:
    """Turn-indexed minted ids shared by every module importing new_id.

    The counter is seeded by the turn index the harness is running, so a row
    created during turn N keeps the same id across reruns even when the
    foreground and background allocations interleave inside that turn.
    """

    def __init__(self) -> None:
        self.turn = 0
        self._counts: dict[str, int] = {}

    def new_id(self, prefix: str) -> str:
        self._counts[prefix] = self._counts.get(prefix, 0) + 1
        return f"{prefix}_{self.turn:04d}_{self._counts[prefix]:05d}"

    @contextlib.contextmanager
    def installed(self):
        with contextlib.ExitStack() as stack:
            for module in (models, database, learning, retrieval, openai_route):
                if hasattr(module, "datetime"):
                    stack.enter_context(patch.object(module, "datetime", FrozenDateTime))
            for module in (models, database, openai_route):
                stack.enter_context(patch.object(module, "new_id", self.new_id))
            yield self


class Scripted(BaseHTTPRequestHandler):
    """One loopback endpoint pair serving the scenario's chat and embeddings."""

    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path.endswith("/embeddings"):
            vector = _vector(str(body.get("input", "")))
            payload = {"data": [{"index": 0, "object": "embedding", "embedding": vector}]}
        else:
            payload = _chat_body(self.server.scenario, body)
        data = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@contextlib.contextmanager
def scripted_upstream(scenario: Scenario):
    server = ThreadingHTTPServer((HOST, 0), Scripted)
    server.scenario = scenario  # type: ignore[attr-defined]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        thread.join()


def _text(messages) -> str:
    parts: list[str] = []
    for message in messages or []:
        content = message.get("content")
        if isinstance(content, str):
            parts.append(content)
        elif isinstance(content, list):
            parts.extend(str(part.get("text", "")) for part in content if isinstance(part, dict))
        for call in message.get("tool_calls") or []:
            parts.append(json.dumps(call, ensure_ascii=False, sort_keys=True))
    return "\n".join(parts)


def _envelope(content: str) -> dict:
    return {
        "choices": [
            {"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}
        ]
    }


def _listed(prompt: str) -> list[tuple[str, str]]:
    """(id, content) pairs of the nearby memories the extraction prompt shows."""
    return re.findall(r"^(mem_\d{4}_\d{5}) \| \S+ \| \S+ \| (.*)$", prompt, re.M)


def _extraction_content(scenario: Scenario, prompt: str, turn: Turn | None) -> str:
    entries = []
    for spec in (turn.memories if turn else []):
        listed = _listed(prompt)
        target = next(
            (mid for mid, content in listed if spec.target in content), None
        ) if spec.target else None
        entries.append(
            {
                "memory_type": spec.memory_type,
                "topic": spec.topic,
                "content": spec.content,
                "importance": spec.importance,
                "confidence": spec.confidence,
                "operation_hint": spec.operation,
                "reinforces_memory_id": target if spec.operation == "reinforce" else None,
                "supersedes_memory_ids": [target] if target and spec.operation == "supersede" else [],
                "explicit_correction": bool(spec.correction),
                "reason": "scripted",
            }
        )
    for entry, spec in zip(entries, (turn.memories if turn else []), strict=True):
        if spec.valid_from or spec.valid_until:
            entry["valid_from"], entry["valid_until"] = spec.valid_from, spec.valid_until
    return json.dumps({"memories": entries}, ensure_ascii=False)


def _is_summary(prompt: str) -> bool:
    # Bootstrap and incremental-update summary prompts differ in wording; both
    # must be answered or the topic-summary path is never exercised.
    return any(marker in prompt for marker in SUMMARY_MARKERS)


def _chat_body(scenario: Scenario, body: dict) -> dict:
    prompt = _text(body.get("messages"))
    turn = scenario.turn_for(prompt)
    if EXTRACTION_MARKER in prompt:
        return _envelope(_extraction_content(scenario, prompt, turn))
    if _is_summary(prompt):
        return _envelope(scenario.summary)
    return _envelope(turn.assistant if turn else scenario.fallback)


def _vector(text: str) -> list[float]:
    """A stable per-text vector: the endpoints are scripted, not learned."""
    digest = hashlib.sha256(text.encode()).hexdigest()
    return [round(int(digest[i : i + 4], 16) / 0xFFFF * 2 - 1, 6) for i in range(0, 32, 4)]


def _config(db_path: Path, port: int) -> AppConfig:
    cfg = AppConfig()
    cfg.memory.database_path = str(db_path)
    cfg.server.log_level = "warning"
    cfg.upstream.base_url = f"http://{HOST}:{port}/v1"
    cfg.upstream.timeout_seconds = 15
    cfg.upstream.passthrough_authorization = False
    cfg.embeddings.enabled = True
    cfg.embeddings.base_url = f"http://{HOST}:{port}/v1"
    cfg.embeddings.model = MODEL
    cfg.embeddings.timeout_seconds = 15
    cfg.learning.enabled = True
    cfg.learning.consolidation = False
    cfg.learning.poll_interval_seconds = 0.05
    cfg.learning.timeout_seconds = 30
    # The frozen clock never advances, so debounced or backoff-delayed rows
    # would sit past their run_after forever: pin both delays to zero so the
    # drain sees a queue that actually empties.
    cfg.learning.upstream_idle_grace_seconds = 0.0
    cfg.learning.topic_summary_debounce_seconds = 0.0
    return cfg


class Checkpoint:
    """One decoded row dump taken at a named point of the scenario."""

    def __init__(self, label: str, tables: dict[str, dict[tuple, dict[str, object]]]):
        self.label = label
        self.tables = tables

    def rows(self, table: str) -> dict[tuple, dict[str, object]]:
        return self.tables.get(table, {})


def drain(db_path: Path, timeout: float = 60.0, quiet_rounds: int = 4, interval: float = 0.1) -> None:
    """Wait for full job quiescence; the snapshot must not race the learner.

    Quiescence is asserted, not assumed: the table must stay terminal for
    several consecutive polls, so a worker tick that enqueues a follow-up job
    a moment after the queue empties still lands inside this turn's snapshot
    instead of leaking between the two lanes at an arbitrary offset.
    """
    deadline = time.monotonic() + timeout
    quiet = 0
    while quiet < quiet_rounds:
        with contextlib.closing(sqlite3.connect(db_path, timeout=10)) as conn:
            conn.execute("PRAGMA query_only=ON")
            failed = conn.execute(
                "SELECT id, job_type, last_error FROM jobs WHERE status='failed' ORDER BY id"
            ).fetchall()
            open_jobs = conn.execute(
                "SELECT id, job_type, status FROM jobs WHERE status IN ('pending','running') ORDER BY id"
            ).fetchall()
        if failed:
            row = failed[0]
            raise RuntimeError(f"learning job failed during drain: {row[1]} ({row[2]})")
        quiet = quiet + 1 if not open_jobs else 0
        if time.monotonic() >= deadline:
            raise RuntimeError(f"jobs never quiesced before snapshot: {open_jobs[:4]}")
        time.sleep(interval)


def wait_for_maintenance(db_path: Path, timeout: float = 30.0) -> None:
    """Wait for the startup event-compression pass to stamp its done flag.

    The maintenance task in app.py is not a job-queue worker, so the drain
    above cannot see it: it stamps ``meta.event_compression_done`` once its
    first batch finds nothing left to compress. Without this gate a snapshot
    can be taken on either side of that stamp, which is a timing difference
    between lanes rather than a runtime difference.
    """
    deadline = time.monotonic() + timeout
    while True:
        with contextlib.closing(sqlite3.connect(db_path, timeout=10)) as conn:
            conn.execute("PRAGMA query_only=ON")
            stamped = conn.execute(
                "SELECT 1 FROM meta WHERE key='event_compression_done'"
            ).fetchone()
        if stamped:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("startup event maintenance never stamped its done flag")
        time.sleep(0.02)


def snapshot(db_path: Path) -> Checkpoint:
    """A row dump taken only after every background writer has gone idle."""
    wait_for_maintenance(db_path)
    return dump(db_path)


def dump(db_path: Path, *, wanted: tuple[str, ...] = TABLES, align: dict[str, str] | None = None) -> Checkpoint:
    """Every compared row, decoded and id-remapped, keyed by primary key.

    ``wanted`` lets a caller extend the compared set (parity.learning also reads
    the FTS rows); ``align`` injects id tokens for ids this module's minting
    scheme cannot name, and wins over the ones derived here.
    """
    with contextlib.closing(sqlite3.connect(db_path, timeout=10)) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")  # One read snapshot for IDs, evidence links and rows.
        conn.row_factory = sqlite3.Row
        remap = _id_map(conn)
        if align:
            remap.update(align)
        sources = _observation_sources(conn)
        by_table: dict[str, dict[tuple, dict[str, object]]] = {}
        for table in wanted:
            columns = conn.execute(f"PRAGMA table_info({table})").fetchall()
            if not columns:
                continue
            names = [
                row[1] for row in columns
                if (table, row[1]) != ("events", "content_blob")
            ]
            keys = [row[1] for row in columns if row[5]] or names[:1]
            rows = {}
            try:
                fetched = conn.execute(f"SELECT * FROM {table}").fetchall()
            except sqlite3.OperationalError as exc:
                # A corrupt non-UTF-8 TEXT cell is a store defect, not a diff:
                # name the table so a lane failure is never a bare decode error.
                raise RuntimeError(f"{table}: unreadable row data ({exc})") from exc
            for row in fetched:
                values = {name: _value(table, name, row, remap, sources) for name in names}
                key = tuple(values[name] for name in keys)
                if key in rows:
                    raise ValueError(f"{table}: duplicate normalized key {key!r}")
                rows[key] = values
            by_table[table] = rows
    return Checkpoint("", by_table)


def _observation_sources(conn) -> dict[str, list[str]]:
    """Keep raw IDs until the stored fingerprint has been verified."""
    grouped: dict[str, list[str]] = {}
    if conn.execute("PRAGMA table_info(memory_observation_sources)").fetchone():
        for observation_id, event_id in conn.execute(
            "SELECT observation_id, event_id FROM memory_observation_sources"
        ):
            grouped.setdefault(observation_id, []).append(event_id)
    return grouped


@dataclass(frozen=True)
class InvalidFingerprint:
    stored: str
    expected: str


def _fingerprint(row, remap, sources):
    memory, kind = row["memory_id"], row["evidence_type"]
    events = sources.get(row["id"], [])
    if kind == "legacy":
        # Backfilled observations can have links, but their identity is memory-only.
        expected = database._legacy_fingerprint(memory)
        canonical = database._legacy_fingerprint(_remap(memory, remap))
    else:
        expected = database._observation_fingerprint(memory, kind, events)
        canonical = database._observation_fingerprint(
            _remap(memory, remap), kind, [_remap(event, remap) for event in events]
        )
    if row["fingerprint"] != expected:
        return InvalidFingerprint(row["fingerprint"], expected)
    return canonical


def _id_map(conn) -> dict[str, str]:
    """Minted id -> canonical token.

    The harness scheme carries its own turn and sequence, so those parse to a
    token directly. Any id the harness did not mint (a foreign runtime's uuid)
    falls back to identity, which keeps the lane honest rather than silently
    inventing an alignment that the row content never asked for.
    """
    mapping: dict[str, str] = {}
    for table, columns in ID_COLUMNS.items():
        if not conn.execute(f"PRAGMA table_info({table})").fetchall():
            continue
        for column in columns:
            for (value,) in conn.execute(f"SELECT DISTINCT {column} FROM {table}"):
                if not isinstance(value, str) or value in mapping:
                    continue
                match = MINTED_ID.fullmatch(value)
                if match:
                    mapping[value] = f"{value.rsplit('_', 2)[0]}#{match[1]}#{match[2]}"
                elif (table, column) == ("requests", "id") and (
                    counter := OLD_GO_REQUEST.fullmatch(value)
                ):
                    turn = int(counter[1], 16) + 1
                    mapping[value] = f"req#{turn:04d}#{turn:05d}"
    return mapping


def _remap(value, remap: dict[str, str]):
    if not isinstance(value, str):
        return value
    if value in remap:
        return remap[value]
    for raw, canonical in remap.items():
        if raw in value:
            value = value.replace(raw, canonical)
    return value


def _value(table: str, column: str, row, remap, sources):
    value = row[column]
    if table == "events" and column == "content":
        return _remap(_decoded_text(row), remap)
    if table == "memory_observations" and column == "fingerprint":
        return _fingerprint(row, remap, sources)
    if column in JSON_COLUMNS:
        return _canonical_json(value, remap)
    if column in TIMESTAMP_COLUMNS:
        return _instant(value)
    if isinstance(value, bytes):
        return value.hex()
    return _remap(value, remap)


def _decoded_text(row) -> str:
    blob = row["content_blob"] if "content_blob" in row.keys() else None
    if blob is None:
        return row["content"]
    try:
        return database._decode_event_content(blob)
    except (ValueError, TypeError, lzma.LZMAError) as exc:
        raise ValueError(f"events[{row['id']}]: invalid content_blob") from exc


def validate_event_storage(db_path: Path) -> int:
    """Check the writer's storage contract separately from logical equality."""
    compressed = 0
    with contextlib.closing(sqlite3.connect(db_path, timeout=10)) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.row_factory = sqlite3.Row
        for row in conn.execute("SELECT id, content, content_blob FROM events"):
            text = _decoded_text(row)
            blob = row["content_blob"] is not None
            expected = len(text) > database._EVENT_CONTENT_COMPRESS_THRESHOLD
            if blob != expected or (blob and row["content"] != ""):
                raise ValueError(f"events[{row['id']}]: incorrect event storage")
            compressed += blob
    return compressed


def _canonical_json(value, remap):
    if not isinstance(value, str):
        return value
    try:
        parsed = json.loads(value)
    except ValueError:
        return _remap(value, remap)
    return json.dumps(_canonical_node(parsed, remap), sort_keys=True, ensure_ascii=False)


def _canonical_node(node, remap):
    if isinstance(node, dict):
        return {key: _canonical_node(node[key], remap) for key in sorted(node)}
    if isinstance(node, list):
        return [_canonical_node(item, remap) for item in node]
    if isinstance(node, str):
        return _remap(node, remap)
    return node


def _instant(value):
    if not isinstance(value, str):
        return value
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        return value
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=UTC)
    return int(stamp.astimezone(UTC).timestamp() * 1_000_000)


@dataclass
class Divergence:
    checkpoint: str
    table: str
    key: tuple
    column: str
    left: object
    right: object

    def __str__(self) -> str:
        location = f"{self.checkpoint}: {self.table}{self.key} column {self.column}"
        if self.left == self.right:
            return f"{location}: invalid in both lanes ({self.left!r})"
        return f"{location}: {self.left!r} != {self.right!r}"


def diff(left: list[Checkpoint], right: list[Checkpoint], limit: int = 25) -> list[Divergence]:
    found: list[Divergence] = []
    for a, b in zip_longest(left, right):
        if a is None or b is None or a.label != b.label:
            found.append(
                Divergence(
                    "scenario", "<checkpoint>", (), "label",
                    a.label if a else None, b.label if b else None,
                )
            )
            break
        label = a.label
        # TABLES' declared order first, so every existing lane's first-
        # divergence contract stands exactly as before; any extra table a
        # caller compared (parity.learning adds the FTS rows) diffs after.
        # A declared table missing from both dumps stays simply unlisted.
        tables = set(a.tables) | set(b.tables)
        for table in (*[t for t in TABLES if t in tables],
                      *sorted(tables.difference(TABLES))):
            if table not in a.tables or table not in b.tables:
                found.append(
                    Divergence(
                        label, table, (), "<table>",
                        "present" if table in a.tables else "missing",
                        "present" if table in b.tables else "missing",
                    )
                )
                continue
            a_rows, b_rows = a.tables[table], b.tables[table]
            for key in sorted(set(a_rows) | set(b_rows), key=repr):
                if len(found) >= limit:
                    return found[:limit]
                if key not in a_rows or key not in b_rows:
                    found.append(
                        Divergence(
                            label, table, key, "<row>", "missing" if key not in a_rows else "present",
                            "present" if key not in a_rows else "missing",
                        )
                    )
                    continue
                columns = sorted(set(a_rows[key]) | set(b_rows[key]))
                for column in columns:
                    a_value = a_rows[key].get(column, "<absent>")
                    b_value = b_rows[key].get(column, "<absent>")
                    # Even two identical corrupt fingerprints must fail the gate.
                    if a_value != b_value or isinstance(a_value, InvalidFingerprint):
                        found.append(Divergence(label, table, key, column, a_value, b_value))
        if len(found) >= limit:
            break
    return found[:limit]


def run_python_lane(scenario: Scenario, lane_dir: Path, *, mutate=None) -> list[Checkpoint]:
    """Replay ``scenario`` against one disposable in-process Python runtime.

    The runtime is driven in-process rather than spawned so the same
    monkeypatches that freeze its clocks and ids actually reach it; the LLM and
    embedding endpoints are real scripted HTTP on an ephemeral loopback port,
    and the database lives under a temp directory outside the repository.
    """
    lane_dir.mkdir(parents=True, exist_ok=True)
    db_path = lane_dir / "lane.db"
    checkpoints: list[Checkpoint] = []
    determinism = _Determinism()
    with scripted_upstream(scenario) as port, determinism.installed():
        app = create_app(_config(db_path, port))
        with TestClient(app) as client:
            determinism.turn = 0
            checkpoints.append(_labeled("boot", snapshot(db_path)))
            headers = {"X-Infinitum-User-ID": "diff-user", "X-Infinitum-Project-ID": "diff-project"}
            for index, turn in enumerate(scenario.turns):
                determinism.turn = index + 1
                body = {
                    "model": "diff-chat",
                    "messages": [{"role": "user", "content": turn.user}],
                    "stream": False,
                }
                if turn.session:
                    headers["X-Infinitum-Session-ID"] = turn.session
                else:
                    headers.pop("X-Infinitum-Session-ID", None)
                reply = client.post("/v1/chat/completions", json=body, headers=headers)
                if reply.status_code != 200:
                    raise RuntimeError(f"turn {index}: HTTP {reply.status_code} {reply.text[:200]}")
                drain(db_path)
                checkpoints.append(_labeled(f"turn-{index}", snapshot(db_path)))
    if mutate is not None:
        mutate(db_path)
    checkpoints.append(_labeled("final", snapshot(db_path)))
    return checkpoints


def _labeled(label: str, checkpoint: Checkpoint) -> Checkpoint:
    checkpoint.label = label
    return checkpoint


def seed_mutation(db_path: Path) -> None:
    """Gate two's single-row mutation: one memory's content, nothing else."""
    with contextlib.closing(sqlite3.connect(db_path, timeout=10)) as conn:
        target = conn.execute("SELECT id FROM memories ORDER BY id LIMIT 1").fetchone()
        if target is None:
            raise RuntimeError("scenario created no memories row to mutate")
        conn.execute("UPDATE memories SET content = content || ' [seeded]' WHERE id = ?", (target[0],))
        conn.commit()


LANES = {"python": run_python_lane}


def check_go_request_ids(binary: Path, root: Path, db_path: Path) -> None:
    """Compare actual Go response headers with the Python lane's written IDs."""
    backup = root / "go.db"
    subprocess.run(
        [binary, "snapshot", "--source", db_path, "--out", backup], check=True, timeout=15
    )
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        requests = conn.execute("SELECT id, query FROM requests ORDER BY rowid").fetchall()
    if len(requests) != len(SCENARIO.turns):
        raise RuntimeError("expected one recorded Python request per turn")
    flags = ("--now", CLOCK.isoformat(), "--test-ids")
    with service([binary], root, backup, serve_args=flags) as (port, _), httpx.Client(
        base_url=f"http://{HOST}:{port}", timeout=15, trust_env=False
    ) as client:
        for expected, query in requests:
            # A retrieval probe between turns must never shift the chat IDs.
            client.post("/memory/search", json={"query": "reports"}).raise_for_status()
            body = {
                "model": "diff-chat",
                "fixture": "default",
                "messages": [{"role": "user", "content": query}],
            }
            reply = client.post(CHAT, json=body).raise_for_status()
            actual = reply.headers.get("x-infinitum-request-id")
            if actual != expected:
                raise RuntimeError(f"chat request ID mismatch: Python {expected}, Go {actual}")
    print(f"PASS {len(requests)} pinned Go chat IDs match Python request rows")


def selftest(keep: bool = False, binary: Path | None = None) -> int:
    # The same checkout guard the other parity lanes use: the runtime whose
    # modules get frozen here must be this pinned reference, not some other
    # editable install that happens to sort first on sys.path.
    commit = verify()
    root = Path(mkdtemp(prefix="infinitum-dbdiff-"))
    try:
        left = run_python_lane(SCENARIO, root / "left")
        right = run_python_lane(SCENARIO, root / "right")
        for lane in ("left", "right"):
            if not validate_event_storage(root / lane / "lane.db"):
                raise RuntimeError(f"{lane}: scenario never exercised event compression")
        print("PASS event storage and compressed content checked in both lanes")
        diffs = diff(left, right)
        compared = sum(len(checkpoint.tables[table]) for checkpoint in left for table in checkpoint.tables)
        if diffs:
            print(f"FAIL identical reruns diverged ({len(diffs)} rows):\n  " + "\n  ".join(map(str, diffs[:5])))
            return 1
        print(f"PASS identical reruns: {len(left)} checkpoints, {compared} rows compared, empty decoded row diff")

        if binary is not None:
            check_go_request_ids(binary.resolve(), root, root / "left" / "lane.db")

        seeded = run_python_lane(SCENARIO, root / "seeded", mutate=seed_mutation)
        diffs = diff(left, seeded)
        first = diffs[0] if diffs else None
        if first is None or first.table != "memories" or first.column != "content":
            print(f"FAIL seeded single-row mutation was not the first divergence: {first or diffs[:3]}")
            return 1
        print(f"PASS seeded single-row mutation reported as first divergence: {first}")
        print(json.dumps({"reference": commit, "checkpoints": len(left), "tables": len(TABLES)}, sort_keys=True))
    finally:
        if keep:
            print(f"lanes kept under {root}")
        else:
            shutil.rmtree(root, ignore_errors=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--keep", action="store_true", help="keep the disposable lane databases for inspection")
    parser.add_argument("--binary", type=Path, help="also compare pinned Go chat request IDs")
    args = parser.parse_args()
    return selftest(keep=args.keep, binary=args.binary)


if __name__ == "__main__":
    raise SystemExit(main())
