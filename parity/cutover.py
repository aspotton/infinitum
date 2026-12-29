"""Rehearse one writer and a full rollback on disposable copies of a stopped store.

The source is only ever an input to the Go backup command. The servers bind
loopback and use a scripted upstream. No operator-supplied YAML is loaded.
"""

import argparse
import json
import secrets
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from .admin import CHAT, create, get, lane
from .compare import require
from .initialize import schema
from .reference import verify


def run(binary, source, tmp, timeout):
    def command(*args):
        return subprocess.check_output([binary, *args], timeout=timeout, stderr=subprocess.DEVNULL)

    def copy(src, name):
        dest = tmp / name
        print(f"Creating {name} using the SQLite backup API", flush=True)
        command("snapshot", "--source", src, "--out", dest)
        return dest

    def inspect(path):
        print(f"Verifying decoded events and vectors in {path.name}", flush=True)
        return json.loads(command("inspect", "--snapshot", path))

    trial = copy(source, "trial.db")
    plan = json.loads(command("handoff", "--source", trial, "--check"))
    owned = sum(v["go_owned"] for v in plan["by_type"].values())
    if owned or any(plan[k] for k in ("unresolved_jobs", "running", "dirty_updates", "pending_future")):
        raise ValueError("drain active jobs and dirty updates with their owner, then repeat handoff --check")
    session = "drill-" + secrets.token_hex(12)
    marker = "Private writer drill " + session
    print("Checking the Go writer with one synthetic chat and one sourced fact", flush=True)
    with lane(binary, tmp, trial, "admin", logs=tmp / "go.log") as (go, seen):
        start = get(go, "/status")
        require(start["admin_writes_enabled"] and not start["jobs_enabled"], "unexpected writer mode")
        require(not start["jobs"]["pending"] and not start["jobs"]["running"], "undrained queue")
        go.post(CHAT, headers={"X-Infinitum-Session-Id": session, "X-Infinitum-Memory": "off",
                               "X-Infinitum-Learning": "off"},
                json={"model": "test", "fixture": "plain",
                      "messages": [{"role": "user", "content": marker}]}).raise_for_status()
        body, _ = seen.get(timeout=10)
        require(body["messages"] == [{"role": "user", "content": marker}], "unexpected prompt")
        events = get(go, "/events", params={"session_id": session})
        source_id, = [e["id"] for e in events if e["event_type"] == "message.user"]
        fact = create(go, {"content": marker, "source_event_ids": [source_id]})["id"]
        require(get(go, "/status")["recording_failures"] == 0, "recording failed")
    restore = copy(trial, "restore.db")
    before = inspect(restore)
    print("Starting Python recovery on the post-write backup", flush=True)
    with lane(binary, tmp, restore, "python", logs=tmp / "python.log") as (py, _):
        detail = get(py, "/memory/" + fact)
        require(detail["content"] == marker and detail["source_event_ids"] == [source_id],
                "lost Go evidence")
        require(detail["observations"][0]["session_id"] is None, "manual observation reattributed")
        require(get(py, "/events", params={"session_id": session}) == events, "history mismatch")
        reverse = create(py, {"content": marker + " after rollback"})["id"]
    after = inspect(copy(restore, "verified.db"))
    for key in ("events_sha256", "vectors_sha256"):
        require(before[key] == after[key], f"changed {key} during rollback")
    for key in ("events", "requests", "request_memories", "memory_embeddings"):
        require(before["counts"][key] == after["counts"][key], f"changed {key} during rollback")
    for key in ("memories", "memory_observations"):
        require(before["counts"][key] + 1 == after["counts"][key], f"unexpected {key} count")
    schema(restore)
    with lane(binary, tmp, restore, "record", logs=tmp / "restart.log") as (go, _):
        require(get(go, "/memory/" + reverse)["content"] == marker + " after rollback", "lost Python write")
        require(get(go, "/status")["jobs"] == start["jobs"], "queue changed during rollback")
    print("PASS Go → Python → Go on private copies. Event and vector digests, evidence, jobs, "
          "restart, SQLite integrity and foreign keys checked.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    parser.add_argument("--source", type=Path, required=True, help="stopped, drained current-schema store")
    parser.add_argument("--work-dir", type=Path, help="parent with room for three disposable copies")
    parser.add_argument("--timeout", type=int, default=3600, help="seconds per offline command")
    args = parser.parse_args()
    verify()
    if args.timeout < 1:
        parser.error("--timeout must be positive")
    try:
        with TemporaryDirectory(dir=args.work_dir) as directory:
            run(args.binary.resolve(), args.source.resolve(strict=True), Path(directory).resolve(), args.timeout)
    except (ValueError, AssertionError) as exc:
        sys.exit(f"FAIL {exc}")
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        sys.exit(f"FAIL {exc.cmd[1]} ({type(exc).__name__}). Check the stopped store, disk and --timeout.")
    except Exception as exc:
        sys.exit(f"FAIL {type(exc).__name__} during rehearsal. Check the last stage and local SQLite access.")
