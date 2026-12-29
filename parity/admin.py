"""Check the management contract and a full writer round trip on isolated stores."""

import argparse
import hashlib
import json
import sqlite3
import subprocess
import sys
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from infinitum.pagination import decode_cursor

from .compare import require
from .http_contract import CHAT, Scripted, service
from .initialize import schema
from .migration import STAMP, rows, seed
from .reference import verify

FACT = "The Bluejay staging cluster runs Podman Quadlet."
CREATE = {"content": FACT, "source_event_ids": ["z", "a"], "metadata": {"notes": ["café", 1]}}
HEADERS = {"X-Infinitum-Session-Id": "cutover", "X-Infinitum-Learning": "off"}


class Model(Scripted):
    def do_POST(self):
        if self.path != "/v1/embeddings":
            return super().do_POST()
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        payload = {"embedding": [1, 0]} if data["input"] == FACT else {"embedding": [None]}
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps({"data": [payload]}).encode())


@contextmanager
def lane(binary, tmp, db, mode, **kwargs):
    command = [binary]
    if mode == "python":
        command = [sys.executable, "-m", "infinitum"]
        kwargs["extra_config"] = {"memory": {"database_path": str(db), "episodic_retention_days": 0}}
    elif mode == "snapshot":
        kwargs["snapshot"] = db
    else:
        kwargs["record_db"] = db
        if mode == "admin":
            kwargs["serve_args"] = ["--admin-writes"]
    with service(command, tmp, learning={"enabled": False}, **kwargs) as (port, seen):
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=15) as client:
            yield client, seen


def get(client, url, **kwargs):
    return client.get(url, **kwargs).raise_for_status().json()


def create(client, body):
    return client.post("/memory", json=body).raise_for_status().json()


def reads(client, previous=None):
    result = {}
    for route in ("/events", "/topics", "/memory"):
        params = {"limit": 1}
        pages = []
        for i in range(10):
            response = client.get(route, params=params).raise_for_status()
            token = response.headers.get("X-Next-Cursor")
            pages.append((response.json(), token))
            if not token:
                break
            if previous:
                other = previous[route][i][1]
                require(decode_cursor(token) == decode_cursor(other), "cursor position")
                token = other
            params["cursor"] = token
        require(1 < len(pages) < 10 and not token, "pages did not terminate")
        require([p[0][0] for p in pages] == get(client, route), "skipped or repeated row")
        result[route] = pages
        for param, code in (("offset=0", 400), ("cursor=oops", 400), ("limit=1001", 422)):
            require(client.get(f"{route}?{param}").status_code == code, param)
    for url in ("/memory/new", "/memory?status=active", "/events?session_id=later",
                "/events?project_id=absent", "/events?user_id=u", "/request-context"):
        result[url] = get(client, url)
    require(result["/events?user_id=u"][0]["content"] == "private-canary" * 500, "XZ decode")
    result["context"] = get(client, "/request-context", headers={
        "X-Parent-Session-Id": "alias", "X-Infinitum-Parent-Session-Id": "parent",
        "X-Infinitum-User-ID": "operator", "X-Infinitum-Cwd": "/work/../dev/my repo"})
    require(result["context"]["parent_session_id"] == "parent" and
            result["context"]["project_derived_from_cwd"], "context")
    missing = client.get("/memory/missing")
    require(missing.status_code == 404 and missing.json() == {"detail": "memory not found"}, "missing ID")
    status = get(client, "/status")
    for key in ("store", "skips", "consolidation_7d", "active_requests", "memory_enabled"):
        result[key] = status[key]
    result["jobs"] = {k: status["jobs"][k] for k in ("pending", "running", "failed")}
    require(result["jobs"] == dict(pending=0, running=0, failed=6), "historical jobs")
    if previous:
        for key, value in result.items():
            if key in ("/events", "/topics", "/memory"):
                value = [v for v, _ in value]
                want = [v for v, _ in previous[key]]
            else:
                want = previous[key]
            require(value == want, f"{key} mismatch: {str(value)[:500]} != {str(want)[:500]}")
    return result


def chat(client, seen, stream=False):
    body = {"model": "test", "fixture": "stream" if stream else "plain", "stream": stream,
            "messages": [{"role": "user", "content": FACT}]}
    response = client.post(CHAT, headers=HEADERS, json=body).raise_for_status()
    if stream:
        require("data: [DONE]" in response.text, "incomplete stream")
    else:
        require(response.json()["choices"][0]["message"]["content"] == "recorded answer", "chat")
    return json.dumps(seen.get(timeout=5)[0])


def backup(binary, source, dest):
    subprocess.run([binary, "snapshot", "--source", source, "--out", dest], check=True, timeout=60)
    return inspect(binary, dest)


def inspect(binary, path):
    return json.loads(subprocess.check_output([binary, "inspect", "--snapshot", path], timeout=60))


def manual(client):
    obj = create(client, CREATE)
    detail = get(client, "/memory/" + obj["id"])
    obs, = detail.pop("observations")
    require(obs["session_id"] is None and obs["evidence_type"] == "manual_admin" and
            obs["source_event_ids"] == ["a", "z"] and obs["evidence_weight"] == 1, "manual evidence")
    require(obs["fingerprint"] == hashlib.sha256(
        (obj["id"] + "|manual_admin|a|z").encode()).hexdigest(), "fingerprint")
    require(detail["observed_at"] == STAMP, "derived observed_at")
    return obj["id"], [{k: v for k, v in row.items() if k not in ("id", "created_at", "updated_at")}
                       for row in (obj, detail)]


def run(binary, tmp):
    source, trial, reference, restore = (tmp / f"{n}.db" for n in ("py", "go", "ref", "restore"))
    seed(source, False)
    with closing(sqlite3.connect(source)) as db, db:
        db.execute("DELETE FROM topic_updates")
        db.execute("DELETE FROM jobs")
        db.execute("DELETE FROM meta")
        db.execute("INSERT INTO meta VALUES('episodic_skips_total','5')")
        db.execute("INSERT INTO topics VALUES('Ω','unicode',1,?)", (STAMP,))
        for n in range(6):
            kind = "learn_interaction" if n < 4 else "refresh_topic_summary"
            db.execute("INSERT INTO jobs VALUES(?,?,'failed','{}',?,?,2,'historic',NULL)",
                       (str(n), kind, STAMP, STAMP))
    with lane(binary, tmp, source, "python") as (py, seen):
        baseline = reads(py)
        require(seen.empty(), "read called upstream")
    original = backup(binary, source, trial)
    backup(binary, source, reference)
    with lane(binary, tmp, reference, "python") as (py, _):
        _, expected = manual(py)
    before = rows(trial)
    for mode in ("snapshot", "record"):
        with lane(binary, tmp, trial, mode) as (client, seen):
            reads(client, baseline)
            require(client.post("/memory", json=CREATE).status_code == 405 and
                    client.delete("/memory/new").status_code == 405, "writes on by default")
            require(seen.empty(), "local diagnostic reached the model")
        require(before == rows(trial), f"{mode} modified data")
    print("PASS both Go modes match Python reads, cross-runtime cursors, compressed events and status")
    with lane(binary, tmp, trial, "admin", embeddings="local", handler=Model) as (client, seen):
        for invalid in ({}, {"content": None}, {"content": FACT, "importance": 2},
                        {"content": FACT, "metadata": []}, {"content": FACT, "memory_type": "x"},
                        {"content": FACT, "source_event_ids": ["missing"]},
                        {"content": FACT, "source_event_ids": ["a", "a"]}):
            require(client.post("/memory", json=invalid).status_code == 422, "accepted invalid input")
        require(len(get(client, "/memory")) == 3, "partial write")
        chat(client, seen)
        mid, actual = manual(client)
        require(actual == expected, f"manual contract {actual} != {expected}")
        require(mid in chat(client, seen, stream=True), "session pin survived create")
        require(client.delete("/memory/missing").status_code == 404, "missing archive")
        require(client.delete("/memory/" + mid).json() == {"id": mid, "status": "archived"}, "archive")
        require(mid not in chat(client, seen), "session pin survived archive")
        kept = create(client, {"content": "Pineapple exports"})["id"]
        require(get(client, "/status")["embedding_failures"] == 1, "degraded embedding")
        hits = client.post("/memory/search", json={"query": "Pineapple exports"}).json()
        require(any(hit["memory"]["id"] == kept for hit in hits), "lexical fallback")
    print("PASS manual evidence, embedding success and degradation, archive and session invalidation")
    after = backup(binary, trial, restore)
    require(after == backup(binary, trial, tmp / "post.db") and after["counts"]["requests"] ==
            original["counts"]["requests"] + 3, "post-write backup")
    with closing(sqlite3.connect(restore)) as db:
        require(db.execute("SELECT memory_id FROM memory_embeddings WHERE memory_id=?", (mid,)).fetchone(),
                "vector lost")
        require(not db.execute("SELECT 1 FROM memories_fts WHERE memory_id=?", (mid,)).fetchone(),
                "stale FTS row")
    with lane(binary, tmp, restore, "python") as (py, seen):
        require(get(py, "/memory/" + mid)["observations"][0]["session_id"] is None, "reattribution")
        require(get(py, "/memory/" + kept)["status"] == "active", "lost Go write")
        require(len(get(py, "/events?session_id=cutover")) >= 9, "lost history")
        back = create(py, {"content": "Python after rollback"})["id"]
        chat(py, seen)
    with lane(binary, tmp, restore, "record") as (go, _):
        require(get(go, "/memory/" + back)["content"] == "Python after rollback", "lost rollback write")
        require(get(go, "/status")["jobs"]["failed"] == 6, "changed failed jobs")
    schema(restore)
    require(backup(binary, source, tmp / "original.db") == original, "original changed")
    print("PASS Python → Go → backup → full Python rollback → Go, retained history, jobs and evidence")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory() as directory:
        run(args.binary.resolve(), Path(directory))
