"""Run a built Go executable against a read-only Python reference on one snapshot."""

import argparse
import asyncio
import hashlib
import json
import math
import os
import sqlite3
import subprocess
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import numpy as np

from infinitum import retrieval
from infinitum.compiler import ContextCompiler
from infinitum.config import load_config
from infinitum.database import Database
from infinitum.models import RequestContext
from infinitum.retrieval import MemoryRetriever
from infinitum.tokenizer import TokenCounter

from .reference import verify

CLOCK = "2026-12-24T18:00:00+00:00"
SCORE_TOLERANCE = 1e-6


def require(condition, reason):
    # These checks must run even under python -O.
    if not condition:
        raise AssertionError(reason)


def file_hash(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").digest()


class Reference(Database):
    """Open only a complete backup. Bypass all startup and access-time writes."""

    async def connect(self):
        self._conn = sqlite3.connect(
            self.path.resolve().as_uri() + "?mode=ro&immutable=1",
            uri=True,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA query_only=ON")
        self.fts_enabled = bool(
            self._conn.execute("SELECT 1 FROM sqlite_schema WHERE name='memories_fts'").fetchone()
        )

    async def touch_memories(self, memory_ids):
        pass


class RecordedEmbeddings:
    vector = None

    async def embed(self, text):
        return self.vector


def dump(model):
    if isinstance(model, datetime):
        return model.isoformat()
    if isinstance(model, list):
        return [dump(item) for item in model]
    if isinstance(model, dict):
        return {key: dump(value) for key, value in model.items()}
    return model


def compare_hits(want, got, label):
    expected_ids = [hit.memory.id for hit in want]
    actual_ids = [hit["memory"]["id"] for hit in got]
    require(expected_ids == actual_ids, f"{label}: ordered memory IDs differ")
    for ref, actual in zip(want, got, strict=True):
        expected = dump(ref.model_dump())
        require(expected.keys() == actual.keys(), f"{label}: scored memory fields differ")
        for key, value in expected.items():
            if key == "memory":
                require(value == actual[key], f"{label}: memory or source fields differ")
            else:
                require(
                    math.isclose(actual[key], value, abs_tol=SCORE_TOLERANCE, rel_tol=0),
                    f"{label}: {key} differs by {abs(actual[key] - value)}",
                )


async def reference(db, cfg, requests, replies, tokenizer, clock, label):
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.astimezone(tz) if tz else clock.replace(tzinfo=None)

    tokens = TokenCounter.__new__(TokenCounter)
    tokens._encoding = None
    if tokenizer == "cl100k_base":
        import tiktoken

        tokens._encoding = tiktoken.get_encoding("cl100k_base")
    embeddings = RecordedEmbeddings()
    retriever = MemoryRetriever(db, embeddings, cfg)
    compiler = ContextCompiler(db, retriever, tokens, cfg)
    counts = Counter()
    with patch.object(retrieval, "datetime", FrozenDateTime):
        for index, (request, reply) in enumerate(zip(requests, replies, strict=True)):
            op = request["op"]
            where = f"{label} request {index + 1} ({op})"
            ctx = RequestContext(**request.get("context", {}))
            if not cfg.request_context.enabled:
                ctx = RequestContext()
            vector = request.get("vector")
            embeddings.vector = np.asarray(vector, dtype=np.float32) if vector else None
            if op == "search":
                scan = retrieval.ScanTrace()
                result = await retriever.search(
                    request["query"],
                    limit=request.get("limit", 20),
                    request_context=ctx,
                    temporal_view=request.get("temporal_view", "current"),
                    as_of=request.get("as_of"),
                    trace=scan,
                )
                require(
                    scan.scan_capped == reply["trace"].get("scan_cap_reached", False),
                    f"{where}: scan truncation differs",
                )
                compare_hits(result, reply["hits"], where)
                counts["ranked_hits"] += len(result)
            elif op == "compile":
                messages = request["messages"]
                block = await compiler.compile(messages, ctx, request.get("session_id"))
                require(
                    reply["ids"] == [m.memory.id for m in block.memories],
                    f"{where}: injected IDs differ",
                )
                require(
                    reply["text"].encode() == block.text.encode(), f"{where}: prompt bytes differ"
                )
                require(
                    reply["memory_tokens"] == block.memory_tokens
                    and reply["available_memory_tokens"] == block.available_memory_tokens,
                    f"{where}: token accounting differs",
                )
                require(
                    reply["messages"] == compiler.inject(messages, block),
                    f"{where}: message placement or provider fields differ",
                )
                counts["nonempty_blocks"] += bool(block.text)
            elif op == "event":
                row = await db.fetchone("SELECT * FROM events WHERE id=?", (request["id"],))
                expected = db._row_to_event(row)
                require(dump(expected.model_dump()) == reply, f"{where}: event mismatch")
            elif op == "memory":
                memory = await db.get_memory(request["id"])
                observations = await db.list_observations(request["id"])
                expected = memory.model_dump()
                expected["observations"] = [obs.model_dump() for obs in observations]
                require(dump(expected) == reply, f"{where}: memory history differs")
            else:
                raise ValueError(f"{where}: unsupported operation")
            counts[op] += 1
            if "trace" in reply:
                trace = reply["trace"]
                counts[trace["mode"]] += 1
                if trace.get("fallback"):
                    counts["fallback"] += 1
                if trace.get("scan_cap_reached"):
                    counts["cap"] += 1
    return counts


def invoke(binary, *args, stdin=""):
    env = os.environ.copy()
    env.pop("INFINITUM_CONFIG", None)
    proc = subprocess.run(
        [str(Path(binary).resolve()), *map(str, args)],
        input=stdin,
        text=True,
        env=env,
        capture_output=True,
        timeout=180,
        check=False,
    )
    if proc.returncode:
        raise RuntimeError(f"Go {args[0]} exited {proc.returncode}: {proc.stderr.strip()}")
    return proc.stdout


async def compare(
    binary, path, requests, config=None, tokenizer="fallback", now=CLOCK, label="case"
):
    require(requests, f"{label}: empty replay")
    clock = datetime.fromisoformat(now)
    require(clock.tzinfo is not None, "clock must include UTC offset")
    clock = clock.astimezone(UTC)
    before = file_hash(path)
    args = ["replay", "--snapshot", path, "--now", clock.isoformat(), "--tokenizer", tokenizer]
    if config:
        args.extend(["--config", config])
    stdin = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in requests)
    result = invoke(binary, *args, stdin=stdin)
    replies = [json.loads(line) for line in result.splitlines()]
    require(len(requests) == len(replies), f"{label}: missing or unexpected responses")
    db = Reference(str(path))
    await db.connect()
    try:
        stats = await reference(
            db, load_config(config or ""), requests, replies, tokenizer, clock, label
        )
    finally:
        await db.close()
    require(before == file_hash(path), f"{label}: snapshot changed")
    for suffix in ("-wal", "-shm", "-journal"):
        require(not Path(str(path) + suffix).exists(), f"{label}: unexpected sidecar {suffix}")
    return stats, replies


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--input", type=Path, required=True, help="JSON Lines replay requests")
    parser.add_argument("--config", type=Path)
    parser.add_argument("--now", default=CLOCK)
    parser.add_argument("--tokenizer", choices=("fallback", "cl100k_base"), default="fallback")
    args = parser.parse_args()
    commit = verify()
    requests = [json.loads(line) for line in args.input.read_text().splitlines()]
    stats, _ = asyncio.run(
        compare(args.binary, args.snapshot, requests, args.config, args.tokenizer, args.now)
    )
    print(json.dumps({"reference": commit, "passed": stats}, sort_keys=True))


if __name__ == "__main__":
    main()
