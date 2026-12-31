#!/usr/bin/env python3
"""Offline behavioral tests for scripts/lakefs-repo.sh; no cluster, registry or OCI is contacted."""
from __future__ import annotations

import base64
import http.server
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "lakefs-repo.sh"
MARKER = "__LAKEFS_REPO_LIST_END_7F3A__"

FAKE = r'''#!/usr/bin/env python3
import base64
import json
import os
from pathlib import Path
import re
import sys
import time

TOOL = Path(sys.argv[0]).name
LOG = Path(os.environ["FAKE_LOG"])
STATE = Path(os.environ["FAKE_STATE"])
CAPTURE = Path(os.environ["FAKE_CAPTURE"])
SCENARIO = os.environ.get("FAKE_SCENARIO", "")
MARKER = "__LAKEFS_REPO_LIST_END_7F3A__"


def log(tool, args):
    with LOG.open("a", encoding="utf-8") as f:
        f.write(json.dumps({"tool": tool, "args": args}) + "\n")


def load():
    return json.loads(STATE.read_text(encoding="utf-8"))


def save(state):
    STATE.write_text(json.dumps(state), encoding="utf-8")


def option(args, name, default=None):
    return args[args.index(name) + 1] if name in args else default


def respond(status, body="", headers=None, body_path=None, header_path=None):
    if body_path:
        Path(body_path).write_text(body, encoding="utf-8")
    if header_path:
        lines = [f"HTTP/1.1 {status} FAKE", "Content-Type: application/json"]
        lines += [f"{k}: {v}" for k, v in (headers or {}).items()]
        Path(header_path).write_text("\r\n".join(lines) + "\r\n\r\n", encoding="utf-8")
    print(status)
    raise SystemExit(0)


if TOOL == "kubectl":
    args = sys.argv[1:]
    log(TOOL, args)
    if args[:2] == ["get", "nodes"]:
        print("fake-node")
        raise SystemExit(0)
    if "get" in args and "secret" in args:
        if SCENARIO == "secret-missing":
            raise SystemExit(1)
        key = None
        for arg in args:
            match = re.search(r"jsonpath=\{\.data\.([^}]+)\}", arg)
            if match:
                key = match.group(1)
        if key is not None:
            if SCENARIO == "secret-error":
                raise SystemExit(1)
            if SCENARIO == "secret-empty":
                value = ""
            else:
                value = os.environ.get("FAKE_AK" if key == "ADMIN_ACCESS_KEY_ID" else "FAKE_SK", "")
            sys.stdout.write(base64.b64encode(value.encode("utf-8")).decode("ascii"))
        raise SystemExit(0)
    if "rollout" in args:
        raise SystemExit(1 if SCENARIO == "rollout-error" else 0)
    if "port-forward" in args:
        if SCENARIO == "pf-exit":
            raise SystemExit(1)
        time.sleep(float(os.environ.get("FAKE_PF_SLEEP", "5")))  # bounded orphan if a test runner is SIGKILLed
        raise SystemExit(0)
    if "exec" in args:
        command = args[args.index("-c") + 1] if "-c" in args else ""
        if "s3.bucket.list" in command:
            if SCENARIO == "bucket-list-error":
                raise SystemExit(1)
            if SCENARIO == "bucket-malformed":
                print("Error: malformed listing")
                print(MARKER)
                raise SystemExit(0)
            state = load()
            for name in state["buckets"]:
                print(f"  {name}\tsize:1\tlogical:1\tchunk:1")
            print("\n" + MARKER)
            raise SystemExit(0)
        if "s3.bucket.create" in command:
            if SCENARIO == "bucket-create-error":
                raise SystemExit(1)
            state = load()
            bucket = args[-1]
            if bucket not in state["buckets"]:
                state["buckets"].append(bucket)
                save(state)
            raise SystemExit(0)
    raise SystemExit(0)


if TOOL == "sleep":
    raise SystemExit(0)

if TOOL != "curl":
    raise SystemExit(2)

args = sys.argv[1:]
log(TOOL, args)
method = option(args, "-X", "GET")
url = next((arg for arg in args if arg.startswith(("http://", "https://"))), "")
body_path = option(args, "-o")
header_path = option(args, "-D")
config = option(args, "-K")
data = option(args, "--data-binary")
headers = [args[i + 1] for i, arg in enumerate(args) if arg == "-H"]

capture_id = len(list(CAPTURE.glob("call-*.json"))) + 1
metadata = {"method": method, "url": url, "headers": headers}
if config:
    target = CAPTURE / f"call-{capture_id}.cfg"
    target.write_bytes(Path(config).read_bytes())
    metadata["config"] = target.name
    metadata["config_mode"] = oct(Path(config).stat().st_mode & 0o777)
if data is not None:
    raw = Path(data[1:]).read_bytes() if data.startswith("@") else data.encode("utf-8")
    target = CAPTURE / f"call-{capture_id}.body"
    target.write_bytes(raw)
    metadata["body"] = target.name
(CAPTURE / f"call-{capture_id}.json").write_text(json.dumps(metadata), encoding="utf-8")

path = url.split("/api/v1/", 1)[-1]
state = load()
if SCENARIO == "curl-transport":
    raise SystemExit(7)

if path == "setup_lakefs" and method == "GET":
    if SCENARIO == "setup-malformed":
        respond(200, "{not json", body_path=body_path, header_path=header_path)
    if SCENARIO == "setup-wrong-type":
        respond(200, '{"state":7}', body_path=body_path, header_path=header_path)
    if SCENARIO == "probe-transport":
        raise SystemExit(7)
    if SCENARIO == "probe-wrong-state":
        respond(200, '{"state":"bogus","comm_prefs_missing":false}', body_path=body_path, header_path=header_path)
    if SCENARIO == "probe-http-404":
        respond(404, '{"message":"not found"}', body_path=body_path, header_path=header_path)
    if SCENARIO == "setup-spaced" and state["setup"] == "not_initialized":
        respond(200, '{ "state": "not_initialized", "comm_prefs_missing": false }', body_path=body_path, header_path=header_path)
    respond(200, json.dumps({"state": state["setup"],
                             "comm_prefs_missing": state.get("comm_prefs_missing", False)}, separators=(",", ":")),
            body_path=body_path, header_path=header_path)

if path == "setup_lakefs" and method == "POST":
    if SCENARIO == "setup-post-error":
        respond(500, '{"error":"setup failed"}', body_path=body_path, header_path=header_path)
    state["setup"] = "initialized"
    if SCENARIO == "prefs-after-setup":
        state["comm_prefs_missing"] = True
    save(state)
    respond(200, "{}", body_path=body_path, header_path=header_path)

if path == "setup_comm_prefs" and method == "POST":
    # lakeFS 1.86.0 real contract: setup first (412), only when prefs are missing (409 otherwise),
    # and a non-empty deliverable email (400 for empty). The hardened script must never call this route.
    if state["setup"] != "initialized":
        respond(412, '{"error":"setup not initialized"}', body_path=body_path, header_path=header_path)
    if not state.get("comm_prefs_missing", False):
        respond(409, '{"error":"communication preferences already set or disabled"}', body_path=body_path, header_path=header_path)
    raw = Path(CAPTURE / metadata["body"]).read_bytes() if "body" in metadata else b"{}"
    value = json.loads(raw)
    if value.get("email", "") == "":
        respond(400, '{"error":"email required"}', body_path=body_path, header_path=header_path)
    respond(500, '{"error":"unexpected email in offline fake"}', body_path=body_path, header_path=header_path)

if path == "repositories" or path.startswith("repositories/"):
    parts = path.split("/")
    repo_name = parts[1] if len(parts) > 1 else None
    if len(parts) == 2 and method == "GET":
        if SCENARIO in {"http-401", "http-403", "http-500"}:
            respond(int(SCENARIO.split("-")[1]), '{"error":"denied"}', body_path=body_path, header_path=header_path)
        if SCENARIO == "repo-transport":
            raise SystemExit(7)
        fixtures = {
            "repo-get-name-wrong": {"name": "other-repo", "storage_namespace": "s3://example-bucket",
                                    "default_branch": "main"},
            "repo-get-ns-wrong": {"name": "example-repo", "storage_namespace": "s3://other-bucket",
                                  "default_branch": "main"},
            "repo-get-ns-missing": {"name": "example-repo", "default_branch": "main"},
            "repo-get-ns-null": {"name": "example-repo", "storage_namespace": None, "default_branch": "main"},
            "repo-get-ns-nonstring": {"name": "example-repo", "storage_namespace": 123, "default_branch": "main"},
            "repo-get-branch-master": {"name": "example-repo", "storage_namespace": "s3://example-bucket",
                                       "default_branch": "master"},
            "repo-get-branch-missing": {"name": "example-repo", "storage_namespace": "s3://example-bucket"},
            "repo-get-branch-null": {"name": "example-repo", "storage_namespace": "s3://example-bucket",
                                     "default_branch": None},
            "repo-get-branch-nonstring": {"name": "example-repo", "storage_namespace": "s3://example-bucket",
                                          "default_branch": ["main"]},
            "repo-get-not-object": [{"name": "example-repo", "storage_namespace": "s3://example-bucket",
                                     "default_branch": "main"}],
        }
        if SCENARIO in fixtures:
            respond(200, json.dumps(fixtures[SCENARIO]), body_path=body_path, header_path=header_path)
        if SCENARIO == "repo-get-invalid-json":
            respond(200, "{not json", body_path=body_path, header_path=header_path)
        if state["repo"] is None:
            respond(404, '{"message":"not found"}', body_path=body_path, header_path=header_path)
        respond(200, json.dumps(state["repo"], separators=(",", ":")), body_path=body_path, header_path=header_path)
    if path == "repositories" and method == "POST":
        if SCENARIO == "repo-post-error":
            respond(500, '{"error":"create failed"}', body_path=body_path, header_path=header_path)
        raw = Path(CAPTURE / metadata["body"]).read_bytes() if "body" in metadata else b"{}"
        value = json.loads(raw)
        if SCENARIO == "repo-post-bad-branch":
            value["default_branch"] = "master"
        if SCENARIO == "repo-post-bad-ns":
            value["storage_namespace"] = "s3://other-bucket"
        state["repo"] = value
        save(state)
        respond(201, json.dumps(value, separators=(",", ":")), body_path=body_path, header_path=header_path)
    if len(parts) == 4 and parts[2] == "settings" and parts[3] == "branch_protection":
        if method == "GET":
            if SCENARIO == "settings-error":
                respond(500, '{"pattern":"main"}', body_path=body_path, header_path=header_path)
            if SCENARIO == "bp-initial-empty-pattern":
                respond(200, '[{"pattern":""}]', body_path=body_path, header_path=header_path)
            if SCENARIO == "bp-initial-not-list":
                respond(200, '{"pattern":"main"}', body_path=body_path, header_path=header_path)
            if state.get("bp_malformed"):
                respond(200, "{not json", body_path=body_path, header_path=header_path)
            headers_out = {} if SCENARIO == "missing-etag" else {"ETag": state.get("etag", '"v1"')}
            respond(200, json.dumps(state["rules"], separators=(",", ":")), headers_out,
                    body_path, header_path)
        if method == "PUT":
            if SCENARIO == "stale-etag":
                respond(412, '{"error":"stale ETag"}', body_path=body_path, header_path=header_path)
            if not any(h.lower().startswith("if-match:") for h in headers):
                respond(428, '{"error":"If-Match required"}', body_path=body_path, header_path=header_path)
            raw = Path(CAPTURE / metadata["body"]).read_bytes()
            rules = json.loads(raw)
            if SCENARIO == "bp-put-drops-rule":
                rules = [r for r in rules if r.get("pattern") == "main"]
            if SCENARIO == "bp-put-alters-rule":
                rules = [dict(r, pattern="changed") if r.get("pattern") == "other" else r for r in rules]
            if SCENARIO == "bp-put-empty-pattern":
                rules = rules + [{"pattern": ""}]
            if SCENARIO == "bp-verify-malformed":
                state["bp_malformed"] = True
            state["rules"] = rules
            state["etag"] = '"v2"'
            save(state)
            respond(200, json.dumps(rules, separators=(",", ":")), {"ETag": state["etag"]},
                    body_path, header_path)
    if len(parts) == 4 and parts[2] == "settings" and parts[3] == "gc_rules":
        if method == "GET":
            if SCENARIO == "gc-malformed":
                respond(200, '{"default_retention_days":15,"branches":{}}', body_path=body_path, header_path=header_path)
            if SCENARIO == "gc-error":
                respond(500, '{"default_retention_days":15,"branches":[]}', body_path=body_path, header_path=header_path)
            respond(200, json.dumps(state["gc"], separators=(",", ":")), body_path=body_path, header_path=header_path)
        if method == "PUT":
            raw = Path(CAPTURE / metadata["body"]).read_bytes()
            value = json.loads(raw)
            mutations = {
                "gc-post-float": {"default_retention_days": 15.0, "branches": []},
                "gc-post-bool": {"default_retention_days": True, "branches": []},
                "gc-post-string": {"default_retention_days": "15", "branches": []},
                "gc-post-missing-branches": {"default_retention_days": 15},
                "gc-post-different": {"default_retention_days": 30, "branches": []},
                "gc-post-retention-days": {"default_retention_days": 15, "branches": [], "retention_days": 15},
                "gc-post-branches-nonempty": {"default_retention_days": 15, "branches": ["main"]},
            }
            if SCENARIO in mutations:
                value = mutations[SCENARIO]
            state["gc"] = value
            save(state)
            respond(200, json.dumps(value, separators=(",", ":")), body_path=body_path, header_path=header_path)

respond(500, '{"error":"unexpected fake route"}', body_path=body_path, header_path=header_path)
'''


class Harness:
    def __init__(self, *, fresh=False, scenario="", ak="test-ak", sk="test-sk"):
        self.temp = tempfile.TemporaryDirectory(prefix="lakefs-repo-test-")
        self.dir = Path(self.temp.name)
        self.bin = self.dir / "bin"
        self.bin.mkdir()
        self.capture = self.dir / "capture"
        self.capture.mkdir()
        self.log = self.dir / "calls.jsonl"
        self.log.write_text("")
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
        fake = self.bin / "fake"
        fake.write_text(FAKE, encoding="utf-8")
        fake.chmod(0o755)
        for tool in ("kubectl", "curl", "sleep"):
            (self.bin / tool).symlink_to(fake)
        self.scenario = scenario
        self.ak = ak
        self.sk = sk

    def run(self, repo="example-repo", bucket="example-bucket", scenario=None, extra_env=None):
        env = os.environ.copy()
        env.pop("LAKEFS_REPO_PORT", None)
        env.pop("LAKEFS_REPO_TEST_MODE", None)
        env.update({
            "PATH": str(self.bin) + os.pathsep + env["PATH"],
            "KUBECONFIG": str(self.dir / "config"),
            "FAKE_LOG": str(self.log),
            "FAKE_STATE": str(self.state_path),
            "FAKE_CAPTURE": str(self.capture),
            "FAKE_SCENARIO": self.scenario if scenario is None else scenario,
            "FAKE_AK": self.ak,
            "FAKE_SK": self.sk,
        })
        env.update(extra_env or {})
        return subprocess.run(["bash", str(SCRIPT), repo, bucket], env=env,
                              text=True, capture_output=True, timeout=30)

    def calls(self, tool=None):
        entries = [json.loads(line) for line in self.log.read_text().splitlines() if line]
        return [entry for entry in entries if tool is None or entry["tool"] == tool]

    def state_now(self):
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def close(self):
        self.temp.cleanup()


def ok(result, harness):
    assert result.returncode == 0, (result.returncode, result.stdout, result.stderr, harness.log.read_text())


def refused(result, harness):
    assert result.returncode != 0, (result.stdout, result.stderr, harness.log.read_text())


def method_of(entry):
    """HTTP method of a captured curl call; the identity probe calls curl without -X (GET)."""
    args = entry["args"]
    return args[args.index("-X") + 1] if "-X" in args else "GET"


def mutations(harness):
    result = []
    for entry in harness.calls():
        args = entry["args"]
        if entry["tool"] == "kubectl" and any("s3.bucket.create" in arg for arg in args):
            result.append(entry)
        if entry["tool"] == "curl" and method_of(entry) in {"POST", "PUT", "DELETE"}:
            result.append(entry)
    return result


def decode_curl_config(raw):
    prefix = b'user = "'
    assert raw.startswith(prefix) and raw.endswith(b'"\n'), raw
    value = raw[len(prefix):-2]
    result = bytearray()
    i = 0
    escapes = {ord("\\"): ord("\\"), ord('"'): ord('"'), ord("n"): 10, ord("r"): 13, ord("t"): 9}
    while i < len(value):
        if value[i] != ord("\\"):
            result.append(value[i])
            i += 1
            continue
        i += 1
        assert i < len(value)
        char = value[i]
        if char in escapes:
            result.append(escapes[char])
        else:
            result.extend((ord("\\"), char))
        i += 1
    return bytes(result)


def test_fresh_and_idempotent():
    h = Harness(fresh=True)
    try:
        first = h.run()
        ok(first, h)
        state = h.state_now()
        assert state["setup"] == "initialized"
        assert state["buckets"] == ["example-bucket"]
        assert state["repo"]["storage_namespace"] == "s3://example-bucket"
        assert state["rules"] == [{"pattern": "main"}]
        assert state["gc"] == {"default_retention_days": 15, "branches": []}
        before = len(h.calls())
        second = h.run()
        ok(second, h)
        new_calls = h.calls()[before:]
        assert not [c for c in new_calls if c["tool"] == "curl"
                    and method_of(c) in {"POST", "PUT", "DELETE"}], new_calls
        assert not [c for c in new_calls if c["tool"] == "kubectl"
                    and any("s3.bucket.create" in arg for arg in c["args"])], new_calls
        # Every private curl config/setup file and its 0700 parent must be gone after each script exit.
        for entry in h.calls("curl"):
            args = entry["args"]
            for index, arg in enumerate(args):
                if arg == "-K" and index + 1 < len(args):
                    private = Path(args[index + 1])
                    assert not private.exists(), private
                    assert not private.parent.exists(), private.parent
                if arg.startswith("@") and arg.endswith("/setup.json"):
                    assert not Path(arg[1:]).exists(), arg
    finally:
        h.close()


def test_invalid_names():
    payloads = [
        "bad;touch PWNED", "bad$(touch PWNED)", 'bad"quote', "bad\\regex",
        "bad\nname", "bad*", "ab", "a-", "bad/name",
    ]
    for payload in payloads:
        h = Harness()
        try:
            result = h.run(repo=payload)
            refused(result, h)
            assert not h.calls(), (payload, h.calls())
        finally:
            h.close()


def test_bucket_and_http_errors():
    for scenario in ("bucket-list-error", "bucket-malformed", "bucket-create-error"):
        h = Harness(fresh=True, scenario=scenario)
        try:
            refused(h.run(), h)
            assert not [c for c in mutations(h) if c["tool"] == "curl"], (scenario, mutations(h))
        finally:
            h.close()
    for scenario in ("http-401", "http-403", "http-500", "repo-transport"):
        h = Harness(scenario=scenario)
        try:
            h.state["repo"] = None
            h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
            refused(h.run(), h)
            assert not [c for c in mutations(h) if c["tool"] == "curl"
                        and method_of(c) == "POST"], (scenario, mutations(h))
        finally:
            h.close()


def test_secret_and_json_errors():
    for scenario in ("secret-empty", "secret-error", "secret-missing"):
        h = Harness(fresh=True, scenario=scenario)
        try:
            refused(h.run(), h)
            assert not mutations(h), (scenario, mutations(h))
        finally:
            h.close()
    for scenario in ("setup-malformed", "setup-wrong-type", "settings-error", "gc-malformed",
                     "gc-error", "missing-etag", "stale-etag"):
        h = Harness(fresh=scenario in {"setup-malformed", "setup-wrong-type"}, scenario=scenario)
        try:
            if scenario in {"settings-error", "missing-etag", "stale-etag"}:
                h.state["rules"] = []
                h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
            refused(h.run(), h)
        finally:
            h.close()
    h = Harness(fresh=True, scenario="setup-spaced")
    try:
        ok(h.run(), h)
    finally:
        h.close()


def test_remaining_error_paths():
    for scenario, fresh in (("rollout-error", False), ("setup-post-error", True), ("repo-post-error", True)):
        h = Harness(fresh=fresh, scenario=scenario)
        try:
            before = h.state_now()["repo"]
            buckets_before = list(h.state_now()["buckets"])
            refused(h.run(), h)
            assert h.state_now()["repo"] == before, (scenario, before, h.state_now()["repo"])
            if fresh:
                # Existing order: bucket creation precedes setup/repository POSTs; a rerun heals this partial state.
                assert h.state_now()["buckets"] == ["example-bucket"], (scenario, h.state_now()["buckets"])
            else:
                assert h.state_now()["buckets"] == buckets_before, scenario
        finally:
            h.close()


def test_credential_roundtrip():
    ak = 'ak"\\\n\r\tend\n'
    sk = 'sk"\\\n\r\tend\n'
    h = Harness(fresh=True, ak=ak, sk=sk)
    try:
        result = h.run()
        ok(result, h)
        calls = []
        for path in sorted(h.capture.glob("call-*.json")):
            calls.append(json.loads(path.read_text(encoding="utf-8")))
        setup = next(c for c in calls if c["method"] == "POST" and c["url"].endswith("/setup_lakefs"))
        setup_body = json.loads((h.capture / setup["body"]).read_text(encoding="utf-8"))
        assert setup_body["key"]["access_key_id"] == ak
        assert setup_body["key"]["secret_access_key"] == sk
        config_call = next(c for c in calls if "config" in c)
        assert config_call["config_mode"] == "0o600", config_call
        config_path = h.capture / config_call["config"]
        decoded = decode_curl_config(config_path.read_bytes())
        got_ak, got_sk = decoded.split(b":", 1)
        assert got_ak.decode("utf-8") == ak
        assert got_sk.decode("utf-8") == sk

        # Independent proof with the real curl parser and a loopback-only HTTP server.
        captured = []
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                captured.append(self.headers.get("Authorization"))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")
            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            real = subprocess.run([
                "curl", "-sS", "--max-time", "10", "-K", str(config_path),
                f"http://127.0.0.1:{server.server_port}/",
            ], text=True, capture_output=True, timeout=15)
            assert real.returncode == 0, (real.stdout, real.stderr)
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
        expected = "Basic " + base64.b64encode(f"{ak}:{sk}".encode("utf-8")).decode("ascii")
        assert captured == [expected], (captured, expected)
        assert ak not in h.log.read_text(encoding="utf-8")
        assert sk not in h.log.read_text(encoding="utf-8")
        assert ak not in result.stdout + result.stderr
        assert sk not in result.stdout + result.stderr
    finally:
        h.close()


def test_existing_rules_preserved():
    h = Harness()
    try:
        h.state["rules"] = [{"pattern": "other"}]
        h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
        result = h.run()
        ok(result, h)
        assert h.state_now()["rules"] == [{"pattern": "other"}, {"pattern": "main"}]
        put = next(c for c in h.calls("curl") if method_of(c) == "PUT"
                   and c["args"][-1].endswith("branch-rules.json"))
        assert any(arg.startswith("If-Match:") for arg in put["args"]), put
    finally:
        h.close()


def test_prefs_required_refuses():
    """lakeFS 1.86.0 rejects empty email/early or redundant prefs POSTs. The script must refuse instead."""
    for fresh in (False, True):
        h = Harness(fresh=fresh)
        try:
            h.state["comm_prefs_missing"] = True
            h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
            result = h.run()
            refused(result, h)
            assert "real email" in result.stderr, result.stderr
            assert h.state_now()["comm_prefs_missing"] is True
            assert not mutations(h), (fresh, mutations(h))
            assert not [c for c in h.calls("curl") if any("setup_comm_prefs" in arg for arg in c["args"])]
        finally:
            h.close()
    # A server that changes the answer after setup is re-read and refused; no empty prefs POST is allowed.
    h = Harness(fresh=True, scenario="prefs-after-setup")
    try:
        result = h.run()
        refused(result, h)
        assert "no empty email was sent" in result.stderr, result.stderr
        assert h.state_now()["comm_prefs_missing"] is True
        assert not [c for c in h.calls("curl") if any("setup_comm_prefs" in arg for arg in c["args"])]
        assert not [c for c in h.calls("curl") if method_of(c) == "POST"
                    and any(arg.endswith("/repositories") for arg in c["args"])]
    finally:
        h.close()


def test_port_override_guard():
    h = Harness()
    try:
        result = h.run(extra_env={"LAKEFS_REPO_PORT": "18000"})
        refused(result, h)
        assert "LAKEFS_REPO_TEST_MODE=1" in result.stderr, result.stderr
        assert not list(h.capture.glob("*.cfg"))
        assert not mutations(h)
    finally:
        h.close()
    for port in ("0", "65536", "99999", "100000", "99999999999999999999", "abc", "12x"):
        h = Harness()
        try:
            result = h.run(extra_env={"LAKEFS_REPO_PORT": port, "LAKEFS_REPO_TEST_MODE": "1"})
            refused(result, h)
            assert "port" in result.stderr.lower(), (port, result.stderr)
            assert not list(h.capture.glob("*.cfg")), port
            assert not mutations(h), (port, mutations(h))
        finally:
            h.close()


def test_port_forward_failure():
    h = Harness(scenario="pf-exit")
    try:
        refused(h.run(), h)
        assert not mutations(h)
        assert not list(h.capture.glob("*.cfg"))
    finally:
        h.close()


def test_repository_strict_validation():
    """Finding 1: an existing repository object must be valid with storage_namespace exactly s3://$BUCKET and
    default_branch exactly the string "main"; missing/null/non-string/"master" all refuse, with no mutation."""
    scenarios = [
        "repo-get-name-wrong", "repo-get-ns-wrong", "repo-get-ns-missing", "repo-get-ns-null", "repo-get-ns-nonstring",
        "repo-get-branch-master", "repo-get-branch-missing", "repo-get-branch-null",
        "repo-get-branch-nonstring", "repo-get-not-object", "repo-get-invalid-json",
    ]
    for scenario in scenarios:
        h = Harness(scenario=scenario)
        try:
            refused(h.run(), h)
            assert not mutations(h), (scenario, mutations(h))
        finally:
            h.close()


def test_repository_post_create_verification():
    """Finding 1: the post-create GET reuses the same strict validator; a non-compliant created object refuses."""
    for scenario in ("repo-post-bad-branch", "repo-post-bad-ns"):
        h = Harness(fresh=True, scenario=scenario)
        try:
            refused(h.run(), h)
            posts = [c for c in h.calls("curl") if method_of(c) == "POST"
                     and any(arg.endswith("/repositories") for arg in c["args"])]
            assert posts, scenario  # the create happened; the verification refused it
        finally:
            h.close()


def test_branch_protection_full_comparison():
    """Finding 2: after the PUT the COMPLETE strictly-validated list must equal the intended branch-rules.json;
    a dropped, altered or empty-pattern rule and a malformed verification response all refuse."""
    for scenario in ("bp-put-drops-rule", "bp-put-alters-rule", "bp-put-empty-pattern", "bp-verify-malformed"):
        h = Harness(scenario=scenario)
        try:
            h.state["rules"] = [{"pattern": "other"}]
            h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
            refused(h.run(), h)
            puts = [c for c in h.calls("curl") if method_of(c) == "PUT"
                    and any("branch_protection" in arg for arg in c["args"])]
            assert puts, scenario  # the PUT happened; the post-PUT comparison refused
        finally:
            h.close()
    for scenario in ("bp-initial-empty-pattern", "bp-initial-not-list"):
        h = Harness(scenario=scenario)
        try:
            refused(h.run(), h)
            assert not mutations(h), (scenario, mutations(h))
        finally:
            h.close()


def test_gc_strict_validation():
    """Finding 3: one strict validator guards the initial GET and the post-PUT verification. Exact int type
    (bool/float/string refuse), branches present and null-or-list, no legacy retention_days."""
    bad_initial = [
        {"default_retention_days": 15},                      # branches key missing
        {"default_retention_days": 15.0, "branches": None},  # float, not exact int
        {"default_retention_days": True, "branches": None},  # bool, not exact int
        {"default_retention_days": "15", "branches": None},  # string
        {"branches": None},                                  # default_retention_days missing
        {"default_retention_days": 15, "branches": {}},      # branches object
        {"default_retention_days": 15, "branches": "main"},  # branches string
    ]
    for fixture in bad_initial:
        h = Harness()
        try:
            h.state["gc"] = fixture
            h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
            refused(h.run(), h)
            assert not mutations(h), (fixture, mutations(h))
        finally:
            h.close()
    # Valid schema but a different state is repaired by the PUT and then verified.
    fixable = [
        {"default_retention_days": 15, "branches": ["main"]},
        {"default_retention_days": 15, "branches": None, "retention_days": 15},
        {"default_retention_days": 30, "branches": []},
    ]
    for fixture in fixable:
        h = Harness()
        try:
            h.state["gc"] = fixture
            h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
            ok(h.run(), h)
            assert h.state_now()["gc"] == {"default_retention_days": 15, "branches": []}, fixture
        finally:
            h.close()
    # Post-PUT verification reuses the same strict validator: a mutated stored state must refuse.
    for scenario in ("gc-post-float", "gc-post-bool", "gc-post-string", "gc-post-missing-branches",
                     "gc-post-different", "gc-post-retention-days", "gc-post-branches-nonempty"):
        h = Harness(scenario=scenario)
        try:
            h.state["gc"] = {"default_retention_days": 30, "branches": None}
            h.state_path.write_text(json.dumps(h.state), encoding="utf-8")
            refused(h.run(), h)
            puts = [c for c in h.calls("curl") if method_of(c) == "PUT"
                    and any("gc_rules" in arg for arg in c["args"])]
            assert puts, scenario  # the PUT happened; the post-PUT verification refused
        finally:
            h.close()


def test_identity_probe_before_credentials():
    """Finding 4: the endpoint must prove lakeFS identity with an uncredentialed setup_lakefs response before
    any credentialed request; transport failure, wrong state and wrong status all refuse with no credential
    file ever captured and no mutation."""
    for scenario in ("probe-transport", "probe-wrong-state", "probe-http-404", "curl-transport"):
        h = Harness(scenario=scenario)
        try:
            refused(h.run(), h)
            assert not list(h.capture.glob("*.cfg")), scenario
            assert not mutations(h), (scenario, mutations(h))
        finally:
            h.close()


def main():
    tests = [
        test_fresh_and_idempotent,
        test_invalid_names,
        test_bucket_and_http_errors,
        test_secret_and_json_errors,
        test_remaining_error_paths,
        test_credential_roundtrip,
        test_existing_rules_preserved,
        test_prefs_required_refuses,
        test_port_override_guard,
        test_port_forward_failure,
        test_repository_strict_validation,
        test_repository_post_create_verification,
        test_branch_protection_full_comparison,
        test_gc_strict_validation,
        test_identity_probe_before_credentials,
    ]
    for test in tests:
        test()
        print(f"{test.__name__}: OK")
    print("lakefs-repo tests: OK")


if __name__ == "__main__":
    main()
