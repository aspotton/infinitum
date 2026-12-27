"""Measure independent searches against the local Go proxy.

The proxy can send each query to its configured embedding provider.
Only aggregate diagnostics are printed. The first request for each query
is excluded from the medians. Each round visits the queries in order.
"""

import argparse
import json
import statistics
from collections import Counter
from http.client import HTTPConnection, HTTPException


def request(port, payload=None):
    conn = HTTPConnection("127.0.0.1", port, timeout=120)
    try:
        if payload is None:
            conn.request("GET", "/status")
        else:
            conn.request(
                "POST",
                "/memory/search",
                json.dumps(payload).encode(),
                {"Content-Type": "application/json", "X-Infinitum-Debug": "true"},
            )
        r = conn.getresponse()
        if r.status != 200:
            raise SystemExit(f"Local server returned HTTP {r.status}.")
        return r.headers, json.loads(r.read())
    finally:
        conn.close()


def probe(port, query):
    headers, hits = request(port, {"query": query, "limit": 8})
    times = {}
    for field in headers.get("Server-Timing", "").split(","):
        key, sep, value = field.strip().partition(";dur=")
        if sep:
            times[key] = float(value)
    if "retrieval" not in times or "embedding" not in times:
        raise SystemExit("Missing retrieval timings. Check the Go proxy build.")
    state = headers.get("X-Infinitum-Scan-Cache", "unreported")
    mode = headers.get("X-Infinitum-Retrieval", "unknown")
    reason = headers.get("X-Infinitum-Fallback", "none")
    rows = headers.get("X-Infinitum-Candidates", "unknown")
    embedding = headers.get("X-Infinitum-Embedding", "unknown")
    capped = headers.get("X-Infinitum-Scan-Cap-Reached", "false")
    ids = tuple(hit["memory"]["id"] for hit in hits)
    detail = f"{mode} fallback={reason} candidates={rows} embedding={embedding}"
    return times, ids, state, f"{detail} scan_cap_reached={capped}"


def run(args):
    _, status = request(args.port)
    if status.get("runtime") != "go" or not (
        status.get("read_only") or status.get("recording_enabled")
    ):
        raise SystemExit("Expected the Go proxy on loopback.")
    print(f"Active={status['active_memories']}  measured rounds={args.rounds}")
    first = []
    samples = [[] for _ in args.queries]
    for i, query in enumerate(args.queries):
        ts, ids, state, detail = probe(args.port, query)
        first.append(ids)
        print(
            f"Q{i+1} initial retrieval={ts['retrieval']:.2f} ms cache={state} "
            f"hits={len(ids)} {detail}", flush=True,
        )
    for _ in range(args.rounds):
        for i, query in enumerate(args.queries):
            samples[i].append(probe(args.port, query))
    for i, group in enumerate(samples):
        retrieval = statistics.median(x[0]["retrieval"] for x in group)
        embedding = statistics.median(x[0]["embedding"] for x in group)
        stable = sum(x[1] == first[i] for x in group)
        caches = dict(Counter(x[2] for x in group))
        print(
            f"Q{i+1} median retrieval={retrieval:.2f} ms embedding={embedding:.2f} ms "
            f"same ordered IDs={stable}/{args.rounds} cache={caches}"
        )
        for detail, n in Counter(x[3] for x in group).items():
            print(f"   {n} x {detail}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("queries", nargs="+", help="searches to run in order")
    parser.add_argument("--port", type=int, default=8789)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 100 or not 1 <= args.port <= 65535:
        parser.error("Use 1 to 100 rounds and a port from 1 to 65535.")
    if any(not query.strip() for query in args.queries):
        parser.error("Queries must contain text.")
    try:
        run(args)
    except (HTTPException, OSError, ValueError, TypeError, KeyError):
        parser.exit(1, "Check that the Go proxy is running and serving /status and /memory/search.\n")
