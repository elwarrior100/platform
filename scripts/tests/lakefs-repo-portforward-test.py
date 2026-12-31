#!/usr/bin/env python3
"""Loopback-only regression tests for the port-forward hardening in scripts/lakefs-repo.sh (finding 4).

Real curl, real python3 and real loopback HTTP servers are used; only kubectl is faked. The fake kubectl
"port-forward" binds the requested 127.0.0.1 port and serves a fake lakeFS API (mode "serve"), a wrong
endpoint (mode "wrong") or exits immediately (mode "exit"); when the port is already occupied the bind
fails and the fake exits 1, like real kubectl. No external network is contacted.
"""
from __future__ import annotations

import base64
import http.server
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import threading

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "lakefs-repo.sh"
MARKER = "__LAKEFS_REPO_LIST_END_7F3A__"

FAKE_KUBECTL = r'''#!/usr/bin/env python3
import base64
import json
import os
from pathlib import Path
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

STATE = Path(os.environ["FAKE_STATE"])
HTTP_LOG = Path(os.environ["FAKE_HTTP_LOG"])
MODE = os.environ.get("FAKE_PF_MODE", "serve")
MARKER = "__LAKEFS_REPO_LIST_END_7F3A__"


def load():
    return json.loads(STATE.read_text(encoding="utf-8"))


def save(state):
    STATE.write_text(json.dumps(state), encoding="utf-8")


def log_http(handler):
    with HTTP_LOG.open("a", encoding="utf-8") as f:
        f.write(json.dumps({
            "method": handler.command,
            "path": handler.path,
            "authorization": handler.headers.get("Authorization"),
        }) + "\n")


class LakeFSHandler(BaseHTTPRequestHandler):
    def _respond(self, status, value):
        body = json.dumps(value, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if self.command == "GET" and self.path.endswith("/branch_protection"):
            self.send_header("ETag", load().get("etag", '"v1"'))
        self.end_headers()
        self.wfile.write(body)

    def _route(self):
        log_http(self)
        state = load()
        path = self.path.split("/api/v1/", 1)[-1]
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        if path == "setup_lakefs" and self.command == "GET":
            self._respond(200, {"state": state["setup"],
                                "comm_prefs_missing": state.get("comm_prefs_missing", False)})
            return
        if path == "setup_lakefs" and self.command == "POST":
            state["setup"] = "initialized"
            save(state)
            self._respond(200, {})
            return
        if path == "setup_comm_prefs" and self.command == "POST":
            # Real 1.86.0 contract; the hardened script must never send empty preferences.
            if state["setup"] != "initialized":
                self._respond(412, {"error": "setup not initialized"})
            elif not state.get("comm_prefs_missing", False):
                self._respond(409, {"error": "communication preferences already set or disabled"})
            elif not json.loads(raw or b"{}").get("email", ""):
                self._respond(400, {"error": "email required"})
            else:
                self._respond(500, {"error": "unexpected email in offline fake"})
            return
        parts = path.split("/")
        if parts[0] == "repositories":
            if len(parts) == 2 and self.command == "GET":
                if state["repo"] is None:
                    self._respond(404, {"message": "not found"})
                else:
                    self._respond(200, state["repo"])
                return
            if len(parts) == 1 and self.command == "POST":
                state["repo"] = json.loads(raw)
                save(state)
                self._respond(201, state["repo"])
                return
            if len(parts) == 4 and parts[2] == "settings" and parts[3] == "branch_protection":
                if self.command == "GET":
                    self._respond(200, state["rules"])
                    return
                if self.command == "PUT":
                    if self.headers.get("If-Match") != state.get("etag", '"v1"'):
                        self._respond(412, {"error": "stale ETag"})
                        return
                    state["rules"] = json.loads(raw)
                    state["etag"] = '"v2"'
                    save(state)
                    self._respond(200, state["rules"])
                    return
            if len(parts) == 4 and parts[2] == "settings" and parts[3] == "gc_rules":
                if self.command == "GET":
                    self._respond(200, state["gc"])
                    return
                if self.command == "PUT":
                    state["gc"] = json.loads(raw)
                    save(state)
                    self._respond(200, state["gc"])
                    return
        self._respond(500, {"error": "unexpected fake route"})

    do_GET = _route
    do_POST = _route
    do_PUT = _route

    def log_message(self, *args):
        pass


class WrongHandler(BaseHTTPRequestHandler):
    def _route(self):
        log_http(self)
        body = b'{"hello":"world"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = _route
    do_POST = _route
    do_PUT = _route

    def log_message(self, *args):
        pass


def main():
    args = sys.argv[1:]
    if args[:2] == ["get", "nodes"]:
        print("fake-node")
        return 0
    if "get" in args and "secret" in args:
        key = None
        for arg in args:
            match = re.search(r"jsonpath=\{\.data\.([^}]+)\}", arg)
            if match:
                key = match.group(1)
        if key is not None:
            value = os.environ.get("FAKE_AK" if key == "ADMIN_ACCESS_KEY_ID" else "FAKE_SK", "")
            sys.stdout.write(base64.b64encode(value.encode("utf-8")).decode("ascii"))
        return 0
    if "rollout" in args:
        return 0
    if "exec" in args:
        command = args[args.index("-c") + 1] if "-c" in args else ""
        if "s3.bucket.list" in command:
            state = load()
            for name in state["buckets"]:
                print(f"  {name}\tsize:1\tlogical:1\tchunk:1")
            print("\n" + MARKER)
            return 0
        if "s3.bucket.create" in command:
            state = load()
            bucket = args[-1]
            if bucket not in state["buckets"]:
                state["buckets"].append(bucket)
                save(state)
            return 0
        return 0
    if "port-forward" in args:
        if MODE == "exit":
            print("error: unable to forward (fake exit)", file=sys.stderr)
            return 1
        spec = next(a for a in args if re.match(r"^\d+:\d+$", a))
        port = int(spec.split(":")[0])
        handler = WrongHandler if MODE == "wrong" else LakeFSHandler
        try:
            server = ThreadingHTTPServer(("127.0.0.1", port), handler)
        except OSError as exc:
            print(f"error: unable to listen on 127.0.0.1:{port}: {exc}", file=sys.stderr)
            return 1
        threading.Thread(target=server.serve_forever, daemon=True).start()
        print(f"Forwarding from 127.0.0.1:{port} -> 8000")
        # Bound the orphan lifetime if a test runner is SIGKILLed; normal runs finish in seconds.
        time.sleep(max(0.0, float(os.environ.get("FAKE_PF_SLEEP", "90"))))
        server.shutdown()
        server.server_close()
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def port_closed(port):
    with socket.socket() as s:
        s.settimeout(2)
        return s.connect_ex(("127.0.0.1", port)) != 0


class LoopbackHarness:
    def __init__(self, *, fresh=False, pf_mode="serve", ak="loop-ak", sk="loop-sk"):
        self.temp = tempfile.TemporaryDirectory(prefix="lakefs-repo-pf-test-")
        self.dir = Path(self.temp.name)
        self.bin = self.dir / "bin"
        self.bin.mkdir()
        self.http_log = self.dir / "http.jsonl"
        self.http_log.write_text("")
        self.state_path = self.dir / "state.json"
        self.state = {
            "setup": "not_initialized" if fresh else "initialized",
            "comm_prefs_missing": False,
            "buckets": [] if fresh else ["example-bucket"],
            "repo": None if fresh else {
                "name": "example-repo", "storage_namespace": "s3://example-bucket", "default_branch": "main"
            },
            "rules": [] if fresh else [{"pattern": "main"}],
            "gc": {"default_retention_days": 30 if fresh else 15, "branches": [] if fresh else None},
            "etag": '"v1"',
        }
        self.state_path.write_text(json.dumps(self.state), encoding="utf-8")
        fake = self.bin / "kubectl"
        fake.write_text(FAKE_KUBECTL, encoding="utf-8")
        fake.chmod(0o755)
        self.pf_mode = pf_mode
        self.ak = ak
        self.sk = sk

    def run(self, repo="example-repo", bucket="example-bucket", port=None):
        env = os.environ.copy()
        for var in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "LAKEFS_REPO_PORT", "LAKEFS_REPO_TEST_MODE"):
            env.pop(var, None)
        env.update({
            # A proxy trap: every script curl must use --noproxy '*', otherwise loopback requests fail here.
            "http_proxy": "http://127.0.0.1:1", "https_proxy": "http://127.0.0.1:1",
            "HTTP_PROXY": "http://127.0.0.1:1", "HTTPS_PROXY": "http://127.0.0.1:1",
            "NO_PROXY": "", "no_proxy": "",
            "PATH": str(self.bin) + os.pathsep + env["PATH"],
            "KUBECONFIG": str(self.dir / "config"),
            "FAKE_STATE": str(self.state_path),
            "FAKE_HTTP_LOG": str(self.http_log),
            "FAKE_PF_MODE": self.pf_mode,
            "FAKE_AK": self.ak,
            "FAKE_SK": self.sk,
        })
        if port is not None:
            env["LAKEFS_REPO_PORT"] = str(port)
            env["LAKEFS_REPO_TEST_MODE"] = "1"
        return subprocess.run(["bash", str(SCRIPT), repo, bucket], env=env,
                              text=True, capture_output=True, timeout=90)

    def http_calls(self):
        return [json.loads(line) for line in self.http_log.read_text().splitlines() if line]

    def state_now(self):
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def close(self):
        self.temp.cleanup()


def test_happy_path_loopback():
    """Full run over real curl + loopback HTTP: identity is probed without credentials before the first
    credentialed request, the run succeeds, is idempotent, and the cleanup kills the forward (port closed)."""
    port = free_port()
    h = LoopbackHarness(fresh=True)
    try:
        first = h.run(port=port)
        assert first.returncode == 0, (first.stdout, first.stderr)
        state = h.state_now()
        assert state["setup"] == "initialized"
        assert state["buckets"] == ["example-bucket"]
        assert state["repo"] == {"name": "example-repo", "storage_namespace": "s3://example-bucket",
                                 "default_branch": "main"}
        assert state["rules"] == [{"pattern": "main"}]
        assert state["gc"] == {"default_retention_days": 15, "branches": []}
        calls = h.http_calls()
        probes = [c for c in calls if c["method"] == "GET" and c["path"].endswith("/api/v1/setup_lakefs")]
        assert probes, calls
        assert all(c["authorization"] is None for c in probes), probes
        first_auth = next(i for i, c in enumerate(calls) if c["authorization"])
        assert any(c["method"] == "GET" and c["path"].endswith("/api/v1/setup_lakefs")
                   for c in calls[:first_auth]), calls[:first_auth]
        assert all(c["authorization"] is None for c in calls[:first_auth]), calls[:first_auth]
        expected = "Basic " + base64.b64encode(f"{h.ak}:{h.sk}".encode("utf-8")).decode("ascii")
        assert all(c["authorization"] == expected for c in calls if c["authorization"]), calls
        before = len(calls)
        second = h.run(port=port)
        assert second.returncode == 0, (second.stdout, second.stderr)
        new = h.http_calls()[before:]
        assert not [c for c in new if c["method"] in {"POST", "PUT", "DELETE"}], new
        assert port_closed(port), "cleanup must kill the port-forward child"
    finally:
        h.close()


def test_occupied_port_refuses_without_credentials():
    """An unrelated listener squats on the port: the forward cannot bind, the script refuses, and the
    unrelated listener never receives credentials (only uncredentialed identity probes at most)."""
    received = []

    class UnrelatedHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            received.append({"method": self.command, "path": self.path,
                             "authorization": self.headers.get("Authorization")})
            body = b"this is not lakeFS\n"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), UnrelatedHandler)
    port = server.server_port
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    h = LoopbackHarness(pf_mode="serve")
    try:
        result = h.run(port=port)
        assert result.returncode != 0, (result.stdout, result.stderr)
        assert all(r["authorization"] is None for r in received), received
        assert all(r["method"] == "GET" and r["path"].endswith("/api/v1/setup_lakefs") for r in received), received
        assert not h.http_calls(), h.http_calls()
    finally:
        h.close()
        server.shutdown()
        server.server_close()
        thread.join()


def test_wrong_endpoint_refuses_without_credentials():
    """The forward binds but the endpoint is not lakeFS (200 with an invalid setup schema): the script
    refuses immediately and the wrong endpoint only ever sees uncredentialed setup_lakefs probes."""
    port = free_port()
    h = LoopbackHarness(pf_mode="wrong")
    try:
        result = h.run(port=port)
        assert result.returncode != 0, (result.stdout, result.stderr)
        calls = h.http_calls()
        assert calls, "the wrong endpoint should have been probed"
        assert all(c["method"] == "GET" and c["path"].endswith("/api/v1/setup_lakefs") for c in calls), calls
        assert all(c["authorization"] is None for c in calls), calls
        assert port_closed(port), "cleanup must kill the port-forward child"
    finally:
        h.close()


def test_dead_child_refuses():
    """The port-forward child exits immediately: the script refuses and no HTTP request is ever made."""
    h = LoopbackHarness(pf_mode="exit")
    try:
        result = h.run()
        assert result.returncode != 0, (result.stdout, result.stderr)
        assert not h.http_calls(), h.http_calls()
    finally:
        h.close()


def main():
    tests = [
        test_happy_path_loopback,
        test_occupied_port_refuses_without_credentials,
        test_wrong_endpoint_refuses_without_credentials,
        test_dead_child_refuses,
    ]
    for test in tests:
        test()
        print(f"{test.__name__}: OK")
    print("lakefs-repo port-forward loopback tests: OK")


if __name__ == "__main__":
    main()
