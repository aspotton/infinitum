"""Cross-language storage, context and scan-boundary checks using disposable data."""

import argparse
import asyncio
import hashlib
import json
import sqlite3
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import yaml

from infinitum.database import Database
from infinitum.models import Event, Memory, TopicSummary

from .compare import compare, file_hash, invoke, require
from .reference import verify

TIME = datetime.fromisoformat("2026-01-01T00:00:00+00:00")
CTX = dict(user_id="u", project_id="p", cwd="/projects/alpha")
VECTOR = [0.75, -0.25, 0.125, 0.5]
MODEL = "fixture-embedding"


def digest(rows):
    h = hashlib.sha256()
    for row in rows:
        for item in row:
            b = item if isinstance(item, bytes) else item.encode()
            h.update(f"{len(b)}:".encode())
            h.update(b)
    return h.hexdigest()


def must_fail(binary, *args, stdin=""):
    try:
        invoke(binary, *args, stdin=stdin)
    except RuntimeError as exc:
        require("exited 1:" in str(exc), "expected a clean failure, not a crash")
        return
    raise AssertionError(f"{args[0]} unexpectedly succeeded")


async def history(binary, tmp):
    live = tmp / "live.db"
    path = tmp / "reference ?x#α.db"
    db = Database(str(live))
    await db.connect()
    texts = {"a": "é" * 2048, "b": "🌐" * 2049, "c": "line 1\nline 2\u0000é"}
    try:
        for key, text in texts.items():
            await db.add_event(
                Event(
                    id=key,
                    session_id="s1" if key != "c" else "s2",
                    **CTX,
                    event_type="message.user",
                    content=text,
                    created_at=TIME,
                    metadata={"nested": [False, "✓"]},
                )
            )
        for key, content in [
            ("old", "Use the old server"),
            ("latest", "Use the new server for café reports"),
            ("tie-b", "Alpha stable release"),
            ("tie-a", "Alpha stable release"),
            ("expired", "Use the old reporting proxy"),
            ("mismatch", "A different model"),
            ("zero", "A zero vector"),
        ]:
            m = Memory(
                id=key,
                topic="office",
                content=content,
                updated_at=TIME,
                created_at=TIME,
                source_event_ids=["a"] if key == "latest" else [],
                valid_until="2025-04-01" if key == "expired" else None,
                valid_from="2024-01-01" if key == "expired" else None,
            )
            await db.create_memory(m, session_id="s1")
            vec = [0.0] * 4 if key == "zero" else VECTOR
            await db.set_embedding(key, "another" if key == "mismatch" else MODEL, np.asarray(vec))
        for src in ("b", "b", "c"):
            await db.reinforce_memory(
                "latest",
                confidence=0.75,
                importance=0.8,
                source_event_ids=[src],
                session_id="s2" if src == "c" else "s1",
            )
        await db.supersede_memory("old", "latest")
        await db.upsert_topic(
            TopicSummary(topic="office", summary="New server for café reports", memory_count=6)
        )
        await db.enqueue_job("learn_interaction", {"check": True})
        require(await db.claim_job(), "failed to prepare running job")
        await db.enqueue_job("refresh_topic_summary", {"topic": "office"})
        await db.set_meta_value("fixture", "keep")
        before = await db.fetchall("SELECT id, status, attempts, locked_at FROM jobs ORDER BY id")
        require(Path(str(live) + "-wal").exists(), "fixture must have a live WAL")
        invoke(binary, "snapshot", "--source", live, "--out", path)
        must_fail(binary, "inspect", "--snapshot", live)
        must_fail(binary, "snapshot", "--source", live, "--out", path)
        after = await db.fetchall("SELECT id, status, attempts, locked_at FROM jobs ORDER BY id")
        require(before == after, "snapshot modified job state")
        vectors = await db.fetchall(
            "SELECT memory_id,model,vector FROM memory_embeddings ORDER BY memory_id"
        )
    finally:
        await db.close()
    before_hash = file_hash(path)
    report = json.loads(invoke(binary, "inspect", "--snapshot", path))
    require(report["events_sha256"] == digest(sorted(texts.items())), "decoded event bytes differ")
    require(report["vectors_sha256"] == digest(vectors), "float32 bytes differ")
    require(report["counts"]["compressed_events"] == 1 and report["fts5"], "codec or FTS mismatch")
    require(report["jobs"] == {"running": 1, "pending": 1}, "backup recovered or lost jobs")
    require(before_hash == file_hash(path), "inspect mutated the snapshot")
    return path


def examples():
    def search(q, **kwargs):
        return dict(op="search", context=CTX, vector=VECTOR, query=q, **kwargs)

    def compile_request(messages, project="p"):
        return dict(
            op="compile",
            context={**CTX, "project_id": project},
            vector=VECTOR,
            session_id="same",
            messages=messages,
        )

    messages = [
        {"role": "system", "content": "stable", "provider_data": {"flag": False}},
        {"role": "developer", "content": "instructions"},
        {"role": "user", "content": "earlier"},
        {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "get", "arguments": '{"text":"it’s fine"}'},
                },
            ],
        },
        {"role": "tool", "content": "café " * 200, "name": "get", "tool_call_id": "call-1"},
        {
            "role": "user",
            "content": [
                "office",
                {"type": "text", "text": "new server for café reports"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,"}},
            ],
        },
    ]
    followup = [{"role": "user", "content": "unrelated"}]
    return [
        *[dict(op="event", id=key) for key in ("a", "b", "c")],
        dict(op="memory", id="old"),
        dict(op="memory", id="latest"),
        search('office "café" server'),
        search("old reporting proxy", temporal_view="all"),
        search("proxy", temporal_view="as_of", as_of="2025-04-01"),
        search("proxy", temporal_view="as_of", as_of="2025-04-01T23:59:59Z"),
        search("unrelated"),
        compile_request(messages),
        compile_request(followup),
        compile_request(followup, "different"),
        dict(op="search", query="office", vector=[]),
        dict(op="compile", messages=[], vector=[]),
        dict(op="search", query="alpha", vector=[1.0, 2.0]),
    ]


async def check_history(binary, tmp, counters):
    path = await history(binary, tmp)
    cfg = tmp / "fixture.yaml"
    totals = Counter()
    for mode in ("suffix", "prefix"):
        cfg.write_text(
            yaml.safe_dump(
                dict(
                    memory=dict(full_scan_threshold=1),
                    embeddings=dict(enabled=True, model=MODEL),
                    retrieval_weights=dict(evidence=0.12),
                    context=dict(
                        memory_message_role="developer",
                        inject_position=mode,
                        model_context_window=4000,
                        reserve_output_tokens=128,
                        reserve_free_tokens=128,
                    ),
                )
            )
        )
        for tokenizer in counters:
            stats, replies = await compare(
                binary, path, examples(), cfg, tokenizer, label=f"history/{mode}"
            )
            totals.update(stats)
            require(replies[3]["superseded_by"] == "latest", "missing replacement pointer")
            require(len(replies[4]["observations"]) == 3, "replayed evidence counted twice")
            require(stats["session"] == 1, "session cache shared across projects or not reused")
            ids = [hit["memory"]["id"] for hit in replies[9]["hits"]]
            require(ids.index("tie-a") < ids.index("tie-b"), "unstable vector tie")
            require("topic-summary" in replies[10]["text"], "missing topic summary")
    cfg.write_text("context:\n  max_memory_tokens: 2\n")
    _, replies = await compare(
        binary, path, [dict(op="compile", messages=[dict(role="user", content="office")])], cfg
    )
    require(not replies[0]["text"], "ignored tiny budget")
    for invalid in ("", "{", '{"op":"delete"}', '{"op":"search","temporal_view":"as_of"}'):
        must_fail(binary, "replay", "--snapshot", path, stdin=invalid)
    # These are deliberate mutations of a disposable copy after read-only checks.
    bad = tmp / "bad.db"
    for query in (
        "UPDATE events SET content_blob=x'02' WHERE id='b'",
        "UPDATE memory_embeddings SET dim=9 WHERE memory_id='latest'",
    ):
        bad.write_bytes(path.read_bytes())
        with closing(sqlite3.connect(bad)) as conn:
            conn.execute(query)
            conn.commit()
        must_fail(binary, "inspect", "--snapshot", bad)
    return totals


def seed_scale(path, size):
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("DELETE FROM memories")
        conn.execute("DELETE FROM memories_fts")
        conn.executemany(
            "INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at) "
            "VALUES(?,'fact',?,?,?,?)",
            [
                (
                    f"m{i:05d}",
                    "z" * 60,
                    "needle" if not i else "x" * 70,
                    TIME.isoformat(),
                    TIME.isoformat(),
                )
                for i in range(size)
            ],
        )
        conn.execute("INSERT INTO memories_fts SELECT id,content,topic FROM memories")
        conn.commit()


async def scale(binary, tmp):
    path = tmp / "scale.db"
    db = Database(str(path))
    await db.connect()
    await db.close()
    totals = Counter()
    for size in (500, 501, 5001, 50_000, 50_001):
        seed_scale(path, size)
        # All rows tie on time. The rare m00000 sorts last and falls just
        # outside the full scan window at 50,001. A selective query must
        # still reach it after the scan has populated the cache.
        rare = dict(op="search", query="needle", context=CTX)
        broad = dict(op="search", query="needle " + "y" * 20, context=CTX)
        batch = [rare, broad, rare]
        if size >= 50_000:
            batch.append(broad)
        stats, replies = await compare(binary, path, batch, label=f"scale/{size}")
        require(replies[0] == replies[2], "a warm full scan changed the selective result")
        totals.update(stats)
        require(
            replies[0]["trace"]["mode"] == ("full" if size == 500 else "candidates"),
            "unexpected threshold dispatch",
        )
        require(replies[0]["hits"][0]["memory"]["id"] == "m00000", "missing rare term")
        if size > 500:
            require(stats["fallback"] == len(batch) - 2, "saturated arm did not fall back")
        if size >= 50_000:
            require(replies[1] == replies[3], "warm scan changed results or truncation")
            require(replies[1]["trace"]["candidates"] == 50_000, "unexpected scan window")
        if size == 50_001:
            require(stats["cap"] == 2 and not replies[1]["hits"], "expected two truncated scans")
        elif size >= 5001:
            require(not stats["cap"] and replies[1]["hits"], "scan dropped the last row")
    return totals


async def vectors(binary, tmp):
    # Deliberately include close neighbors in a realistic embedding dimension.
    # A serial float32 reduction used to reverse ranks 58 and 59 on this fixture.
    path = tmp / "vectors.db"
    db = Database(str(path))
    await db.connect()
    await db.close()
    cfg = tmp / "vectors.yaml"
    cfg.write_text("embeddings: {model: test, enabled: true}\n")
    rng = np.random.default_rng(571)
    x = rng.normal(size=3072).astype(np.float32)
    ts = TIME.isoformat()
    with closing(sqlite3.connect(path)) as conn:
        for i in range(501):
            key = f"m{i:04d}"
            vec = (x + rng.normal(size=x.size) * 0.6).astype(np.float32)
            conn.execute(
                "INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at) "
                "VALUES(?,'fact',?,?,?,?)",
                (key, "topic" * 12, "content" * 10, ts, ts),
            )
            conn.execute(
                "INSERT INTO memory_embeddings VALUES(?,?,?,?,?)",
                (key, "test", x.size, vec.tobytes(), ts),
            )
        conn.execute("INSERT INTO memories_fts SELECT id,content,topic FROM memories")
        conn.commit()
    batch = [dict(op="search", vector=x.tolist(), query="xyz", limit=n) for n in (200, 100)]
    stats, results = await compare(binary, path, batch, cfg, label="vectors")
    require(results[0]["trace"]["mode"] == "candidates", "semantic shortlist missing")
    require(
        results[1]["trace"].get("fallback") == "union-exceeds-ceiling", "semantic fallback missing"
    )
    require(results[0]["hits"][:100] == results[1]["hits"], "fallback changed semantic order")

    # Keep 501 actives but only 500 active vectors above the floor. Python
    # includes the archived vector in its union and falls back. Go can stay
    # selective here, with identical ranked results on the same snapshot.
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("UPDATE memories SET status='archived' WHERE id='m0500'")
        conn.execute("DELETE FROM memories_fts WHERE memory_id='m0500'")
        conn.execute(
            "INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at) "
            "VALUES('unrelated','fact',?,?,?,?)",
            ("topic" * 12, "content" * 10, ts, ts),
        )
        conn.execute("INSERT INTO memories_fts SELECT id,content,topic FROM memories WHERE id='unrelated'")
        conn.commit()
    extra, results = await compare(binary, path, batch[1:], cfg, label="active-vectors")
    trace = results[0]["trace"]
    require(trace["mode"] == "candidates" and trace["candidates"] == 500, "inactive vector counted")
    stats.update(extra)
    return stats


async def run(binary, counters):
    commit = verify()
    with TemporaryDirectory() as tmp:
        totals = await check_history(binary, Path(tmp), counters)
        totals.update(await scale(binary, Path(tmp)))
        totals.update(await vectors(binary, Path(tmp)))
    print(json.dumps({"reference": commit, "passed": totals}, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--both-tokenizers", action="store_true")
    args = parser.parse_args()
    asyncio.run(
        run(args.binary, ["fallback", "cl100k_base"] if args.both_tokenizers else ["fallback"])
    )
