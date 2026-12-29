"""Independent process-level HTTP checks. Only the Python standard library is needed here.

The service owns a disposable database. The optional Go comparison process
gets its own disposable copy. Both endpoints bind only to loopback.
"""

import argparse
import json
import os
import socket
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import Queue
from tempfile import TemporaryDirectory

HOST = "127.0.0.1"
CHAT = "/v1/chat/completions"
SENTINEL = b"data: [DONE]\n\n"


def fixture_environment():
    # Operator startup settings must never expose the trial or its model calls.
    env = {k: v for k, v in os.environ.items() if not k.startswith("INFINITUM_")}
    return dict(env, NO_PROXY=HOST, no_proxy=HOST)


def check(condition, msg):
    if not condition:
        raise AssertionError(msg)


def encode(obj):
    return json.dumps(obj, ensure_ascii=False).encode()


def tool(name):
    return {"type": "function", "function": {"name": name, "description": "owned by caller"}}


def upstream_response(case):
    if case in ("stream", "partial"):
        chunks = [
            {"delta": {"reasoning_content": "checking"}, "finish_reason": None},
            {"delta": {"content": "café"}, "finish_reason": None},
            {"delta": {}, "finish_reason": "stop"},
        ]
        raw = b"".join(b"data: " + encode({"choices": [c]}) + b"\n\n" for c in chunks)
        return "text/event-stream", raw + (SENTINEL if case == "stream" else b"")
    message = {"role": "assistant", "content": "recorded answer"}
    if case == "echo":
        message["content"] = "before<infinitum_memory>private</infinitum_memory>after" + "é" * 2050
    reason = "stop"
    if case == "mixed":
        message["content"] = None
        message["tool_calls"] = [
            {
                "id": "a",
                "type": "function",
                "function": {"name": "infinitum_memory_search", "arguments": '{"query":"reports"}'},
            },
            {"id": "b", "type": "function", "function": {"name": "client_tool", "arguments": "{}"}},
        ]
        reason = "tool_calls"
    return "application/json", encode(
        {"id": "c1", "choices": [{"index": 0, "message": message, "finish_reason": reason}]}
    )


class Scripted(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path != CHAT:
            self.send_error(404)
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        headers = {k.lower(): v for k, v in self.headers.items()}
        self.server.seen.put((body, headers))
        if body["fixture"] == "error":
            self.send_error(429)
            return
        mime, data = upstream_response(body["fixture"])
        self.send_response(200)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        for i in range(0, len(data), 13):
            self.wfile.write(data[i : i + 13])


def request(port, route, body=None, headers=None):
    conn = HTTPConnection(HOST, port, timeout=15)
    try:
        conn.request(
            "GET" if body is None else "POST",
            route,
            None if body is None else encode(body),
            {"Content-Type": "application/json", **(headers or {})},
        )
        reply = conn.getresponse()
        content = reply.read()
        check(reply.status == 200, f"{route} returned {reply.status}")
        return content
    finally:
        conn.close()


@contextmanager
def service(command, tmp, snapshot=None, *, serve_args=(), record_db=None, learning=None,
            embeddings=None, handler=Scripted, extra_config=None, logs=None,
            embed_settings=None):
    """Run one service against a scripted loopback upstream.

    ``handler`` may replace the scripted endpoint pair (parity.learning routes
    embeddings and marker-matched extraction calls through it too),
    ``embeddings`` names a model so the same loopback also serves vectors, and
    ``extra_config`` merges further top-level YAML sections. ``logs`` redirects
    the child's stdout and stderr into one file so a lane can grep the real
    process log, and ``embed_settings`` overrides embedding-client keys
    (parity.learning raises the embedding timeout so a cancellation, not a
    client timeout, is what interrupts a held call). Both default to the
    previous behaviour, so every existing lane stays exactly as it was.
    """
    with ThreadingHTTPServer((HOST, 0), handler) as mock:
        mock.seen = Queue()
        with socket.socket() as sock:
            sock.bind((HOST, 0))
            port = sock.getsockname()[1]
        cfg = tmp / "test.yaml"
        document = {
            "server": {"host": HOST, "port": port, "log_level": "warning"},
            "memory": {"database_path": str(tmp / "service.db")},
            "upstream": {
                "base_url": f"http://{HOST}:{mock.server_port}/v1",
                "timeout_seconds": 5,
            },
            "learning": {
                "enabled": True, "upstream_idle_grace_seconds": 600, **(learning or {}),
            },
        }
        if embeddings:
            document["embeddings"] = {
                "enabled": True, "base_url": f"http://{HOST}:{mock.server_port}/v1",
                "model": embeddings, "timeout_seconds": 5, **(embed_settings or {}),
            }
        document.update(extra_config or {})
        cfg.write_bytes(encode(document))
        env = fixture_environment()
        thread = threading.Thread(target=mock.serve_forever, daemon=True)
        thread.start()
        logfile = logs.open("wb") if logs is not None else None
        try:
            argv = [*command, "serve", "--config", str(cfg), *serve_args]
            if snapshot or record_db:
                argv.extend(["--listen", f"{HOST}:{port}"])
                if record_db:
                    argv.extend(["--record-db", str(record_db)])
                else:
                    argv.extend(["--snapshot", str(snapshot)])
            with subprocess.Popen(argv, env=env, stdout=logfile,
                                   stderr=subprocess.STDOUT if logfile else None) as child:
                try:
                    deadline = time.monotonic() + 30
                    while True:
                        check(child.poll() is None, "service exited before health check")
                        try:
                            health = json.loads(request(port, "/health"))
                            check(
                                health["status"] == "ok" and health["fts_enabled"],
                                "health or FTS failed",
                            )
                            break
                        except OSError:
                            check(time.monotonic() < deadline, "HTTP service startup timeout")
                            time.sleep(0.05)
                    yield port, mock.seen
                finally:
                    child.terminate()
                    try:
                        child.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
        finally:
            mock.shutdown()
            thread.join()
            if logfile is not None:
                logfile.close()


def exercise(port, seen, tmp, binary, *, seeded=None):
    memory = seeded or json.loads(
        request(
            port,
            "/memory",
            {
                "topic": "reports",
                "memory_type": "decision",
                "content": "Reports use the café database",
                "importance": 0.95,
                "confidence": 1,
            },
        )
    )
    hits = json.loads(request(port, "/memory/search", {"query": "reports"}))
    check(hits[0]["memory"]["id"] == memory["id"], "manual memory not retrievable")
    snapshot = tmp / "snapshot.db"
    if binary and not seeded:
        subprocess.run(
            [binary, "snapshot", "--source", tmp / "service.db", "--out", snapshot],
            check=True,
            timeout=15,
        )
    ctx = {"user_id": "fixture", "project_id": "contract"}
    batch = []
    expected = []
    cases = ("default", "one-owned", "both-owned", "off", "mixed", "partial", "stream")
    for case in cases:
        tools = [tool("client_tool")]
        if case in ("one-owned", "both-owned"):
            tools.append(tool("infinitum_memory_get"))
        if case == "both-owned":
            tools.append(tool("infinitum_memory_search"))
        body = {
            "model": "fixture",
            "fixture": case,
            "stream": case in ("stream", "partial"),
            "chat_template_kwargs": {"enable_thinking": True},
            "opaque": [42, {"keep": "✓"}],
            "tools": tools,
            "messages": [
                {"role": "system", "content": "fixed"},
                {"role": "user", "content": "Which database do reports use?"},
            ],
        }
        headers = {
            "X-Infinitum-User-ID": "fixture",
            "X-Infinitum-Session-ID": "same",
            "X-OpenCode-Project-ID": "contract",
            "X-Infinitum-Memory": "off" if case == "off" else "on",
            "X-Infinitum-Learning": "on" if body["stream"] else "off",
            "Authorization": "Bearer synthetic",
        }
        raw = request(port, CHAT, body, headers)
        forwarded, received = seen.get(timeout=3)
        check(
            not any(k.startswith("x-infinitum-") or k == "x-opencode-project-id" for k in received),
            "runtime header leaked upstream",
        )
        check(received.get("authorization") == "Bearer synthetic", "authorization not forwarded")
        for key in ("chat_template_kwargs", "opaque", "stream", "model"):
            check(forwarded[key] == body[key], f"lost client field {key}")
        if case == "off":
            check(forwarded == body, "disabled memory changed body")
        else:
            block = forwarded["messages"][-2]["content"]
            check(memory["id"] in block, "missing injected memory")
            check(
                block.count("Deeper detail is available") == int(case != "both-owned"),
                "wrong tool hint",
            )
            check(
                forwarded["tools"][: len(tools)] == tools and len(forwarded["tools"]) == 3,
                "client tool was replaced or duplicated",
            )
        if case == "mixed":
            calls = json.loads(raw)["choices"][0]["message"]["tool_calls"]
            check(b"infinitum_" not in raw and [c["id"] for c in calls] == ["b"], "mixed call leak")
        else:
            check(raw == upstream_response(case)[1], f"changed response bytes for {case}")
        if seeded:
            status = json.loads(request(port, "/status"))
            check(status["read_only"] and not status["learning_enabled"], "unexpected writer")
        elif body["stream"]:
            pending = json.loads(request(port, "/status"))["jobs"]["pending"]
            check(pending == int(case == "stream"), "learning requires a complete stream")
        batch.append(
            dict(op="prepare", context=ctx, session_id="same", memory_off=case == "off", body=body)
        )
        expected.append(forwarded)
    check(seen.empty(), "unexpected additional upstream calls")
    if binary:
        out = subprocess.run(
            [binary, "replay", "--snapshot", snapshot],
            input=b"".join(encode(r) + b"\n" for r in batch),
            env=dict(os.environ, INFINITUM_CONFIG=""),
            capture_output=True,
            check=True,
            timeout=30,
        )
        replies = [json.loads(line) for line in out.stdout.splitlines()]
        for case, want, got in zip(cases, expected, replies, strict=True):
            check(want == got, f"{case}: Go and HTTP upstream request differ")
    if not seeded:
        print(f"PASS {len(cases)} HTTP cases, {len(batch) if binary else 0} Go request comparisons")
    return memory, expected


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="also compare Go preparation on a snapshot")
    parser.add_argument("--server", type=Path, help="service executable supporting serve --config")
    args = parser.parse_args()
    command = [args.server.resolve()] if args.server else [sys.executable, "-m", "infinitum"]
    with TemporaryDirectory() as directory:
        tmp = Path(directory)
        binary = args.binary.resolve() if args.binary else None
        with service(command, tmp) as (port, seen):
            memory, expected = exercise(port, seen, tmp, binary)
        if binary and not args.server:
            # Run the live Go proxy on the exact backup seeded by the Python fixture.
            # The Python learning assertions above stay mandatory.
            snapshot = tmp / "snapshot.db"
            before = snapshot.read_bytes()
            with service([binary], tmp, snapshot) as (port, seen):
                _, actual = exercise(port, seen, tmp, None, seeded=memory)
                check(actual == expected, "live Go HTTP upstream requests differ from Python")
            check(before == snapshot.read_bytes(), "Go HTTP service changed the snapshot")
            check(not list(tmp.glob("snapshot.db-*")), "Go HTTP service created sidecars")
            print("PASS live Go proxy versus Python on the same read-only snapshot")
