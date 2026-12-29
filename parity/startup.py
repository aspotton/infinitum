"""Start the packaged Go server on two ephemeral ports and exercise both APIs."""

import argparse
import json
import re
import socket
import subprocess
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from .http_contract import HOST, check, fixture_environment
from .reference import verify

TOKEN = "fixture-mcp-only"
FACT = "Bluejay staging runs Podman Quadlet."


class Embeddings(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.server.calls.append((self.path, self.headers.get("Authorization")))
        self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"data":[{"embedding":[0,1]}]}')


@contextmanager
def running(binary, env, log, *args):
    with log.open("wb") as out, subprocess.Popen(
        [binary, "serve", *args], env=env, stdout=out, stderr=subprocess.STDOUT
    ) as child:
        try:
            deadline = time.monotonic() + 20
            while True:
                text = log.read_text()
                api = re.search(r"Infinitum Go listening on (127\.0\.0\.1:\d+)", text)
                mcp = re.search(r"Infinitum MCP listening on (127\.0\.0\.1:\d+)", text)
                if api and mcp:
                    break
                check(child.poll() is None and time.monotonic() < deadline, "startup failed")
                time.sleep(.05)
            with httpx.Client(base_url="http://" + api[1], trust_env=False) as http, \
                    httpx.Client(base_url="http://" + mcp[1], trust_env=False) as rpc:
                yield http, rpc
        finally:
            child.terminate()
            try:
                child.wait(timeout=12)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
        check(child.returncode == 0, "unclean shutdown")
        check(TOKEN not in log.read_text(), "token printed")


def rpc(client, method, params=None):
    payload = {"jsonrpc": "2.0", "id": "client-1", "method": method, "params": params or {}}
    response = client.post("/agents/mcp", json=payload).raise_for_status().json()
    check(response["id"] == "client-1" and response["jsonrpc"] == "2.0", "bad response envelope")
    return response


def tool(client, name, **arguments):
    return rpc(client, "tools/call", {"name": "infinitum_memory_" + name, "arguments": arguments})


def initialize(client):
    client.headers.update({"Accept": "application/json, text/event-stream", "Authorization": "Bearer " + TOKEN})
    reply = rpc(client, "initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                                       "clientInfo": {"name": "fixture", "version": "1"}})
    result = reply["result"]
    check(result["protocolVersion"] == "2025-11-25" and "tools" in result["capabilities"], "initialize")
    client.headers["MCP-Protocol-Version"] = result["protocolVersion"]
    note = client.post("/agents/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"})
    check(note.status_code == 202 and not note.content, "notification")
    return [t["name"] for t in rpc(client, "tools/list")["result"]["tools"]]


def exercise(binary, tmp, provider):
    db = tmp / "trial.db"
    config = tmp / "server.yaml"
    config.write_text(f"""
runtime:
  record_db: ${{TRIAL_FILE}}
  profile: full
  listen: 127.0.0.1:0
  admin_writes: true
  timings: true
mcp:
  enabled: true
  listen: 127.0.0.1:0
  path: /agents/mcp
  tools: [search, get]
embeddings:
  enabled: true
  model: local
  api_key: fixture-embeddings
  base_url: http://{HOST}:{provider.server_port}/v1
""")
    env = dict(fixture_environment(), INFINITUM_CONFIG=str(config), TRIAL_FILE=str(db),
               INFINITUM_MCP_TOKEN=TOKEN, INFINITUM_MCP_MAX_RESULTS="2")
    plan = subprocess.check_output([binary, "serve", "--check"], env=env, timeout=10)
    check(not db.exists() and not provider.calls, "configuration check caused side effects")
    check(TOKEN.encode() not in plan and b"fixture-embeddings" not in plan, "credentials printed")
    check(json.loads(plan)["mcp"]["max_results"] == 2, "environment override")
    subprocess.run([binary, "init", "--out", db], check=True, env=env, timeout=10)
    with socket.socket() as busy:
        busy.bind((HOST, 0))
        busy.listen()
        collision = subprocess.run([binary, "serve", "--mcp-listen", f"{HOST}:{busy.getsockname()[1]}"],
                                   capture_output=True, env=env, timeout=10)
        check(collision.returncode and b"MCP listener" in collision.stderr, "partial startup")
    with running(binary, env, tmp / "writer.log") as (api, client):
        status = api.get("/status").raise_for_status().json()
        check(all(status[k + "_enabled"] for k in ("evolution", "maintenance", "topic_summaries",
                                                   "learning", "admin_writes", "mcp")), "profile")
        check(not status["consolidation_enabled"], "unexpected consolidation")
        check(api.post("/agents/mcp", json={}).status_code == 404, "MCP exposed on API")
        check(client.get("/agents/mcp").status_code == 401, "anonymous access")
        check(initialize(client) == ["infinitum_memory_search", "infinitum_memory_get"], "missing tools")
        check(client.get("/status").status_code == 404, "API exposed on MCP listener")
        check("error" in tool(client, "archive", memory_id="missing"), "writer exposed")
        memory = api.post("/memory", json={"content": FACT, "metadata": {"private": "metadata"}})
        mid = memory.raise_for_status().json()["id"]
        result = tool(client, "search", query=FACT, limit=2)["result"]
        check(json.loads(result["content"][0]["text"]) == result["structuredContent"], "text fallback")
        check(result["structuredContent"]["results"][0]["id"] == mid, "stale search")
        detail = tool(client, "get", memory_id=mid)["result"]["structuredContent"]
        check(detail["content"] == FACT and "metadata" not in detail, "unsafe or missing detail")
        check(tool(client, "search", query=FACT, limit=3)["result"]["isError"], "bound ignored")
        check(len(provider.calls) >= 2 and all(call == ("/v1/embeddings", "Bearer fixture-embeddings")
                                                for call in provider.calls), "transport credential leaked")
        api.delete("/memory/" + mid).raise_for_status()
        check(tool(client, "get", memory_id=mid)["result"]["isError"], "archived detail exposed")
        check(not tool(client, "search", query=FACT)["result"]["structuredContent"]["results"],
              "stale archived hit")
        check(api.get("/events").json() == [], "MCP recorded chat events")
    snapshot = tmp / "snapshot.db"
    subprocess.run([binary, "snapshot", "--source", db, "--out", snapshot], env=env, check=True, timeout=15)
    before = snapshot.read_bytes()
    with running(binary, env, tmp / "reader.log", "--profile", "manual", "--admin-writes=false",
                 "--snapshot", snapshot, "--mcp-tools", "search") as (api, client):
        check(api.get("/status").json()["read_only"], "database override")
        check(initialize(client) == ["infinitum_memory_search"], "ignored allowlist")
        check("error" in tool(client, "get", memory_id=mid), "disabled tool callable")
        check(not tool(client, "search", query=FACT)["result"]["structuredContent"]["results"], "restart")
    check(snapshot.read_bytes() == before, "snapshot changed")
    print("PASS startup precedence, conflict handling, MCP handshake, credential separation, live reads and restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("build/infinitum"))
    args = parser.parse_args()
    verify()
    with TemporaryDirectory() as tmp, ThreadingHTTPServer((HOST, 0), Embeddings) as provider:
        provider.calls = []
        worker = threading.Thread(target=provider.serve_forever, daemon=True)
        worker.start()
        try:
            exercise(args.binary.resolve(), Path(tmp), provider)
        finally:
            provider.shutdown()
            worker.join()
