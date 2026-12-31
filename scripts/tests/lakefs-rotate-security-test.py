#!/usr/bin/env python3
"""Offline security tests for scripts/lakefs_rotate.py (lakeFS rotation BLOCKERs).

Covers, with fakes only (no cluster, no network):
  - branch_protection: GET returns rules+ETag of the SAME response; missing/invalid ETag refuses BEFORE the
    PUT; PUT uses If-Match verbatim; a mock that demands If-Match answers 428 when it is absent; a stale ETag
    answers 412 and propagates WITHOUT retry and WITHOUT any later metadata write; read_only verifies the
    effective protection by a post-PUT GET before recording state; writable does a fresh GET immediately
    before its PUT; the real api()/api_full() against a fake urlopen proves the header on the wire and the
    backward-compatible return of api().
  - retention: read_only records read_only_at ONLY after the protection is verified and
    delete_not_before = read_only_at + 30 days, with the proof in NEW linked to the rotation_id; retries
    validate timestamps instead of reusing them blindly; check_retention refuses at DNB-1us, passes at =DNB
    and >DNB (injectable clock), refuses naive/invalid timestamps, wrong/absent proof, resume before
    read-only, and never accepts rotation_started_at + 30 days for --bucket-only.
  - OLD==NEW refuses in read_only, resume_precondition, source_head, check-retention and undo_precondition.
  - bucket_others: explicit optional exclusion (none implied).
  - default_branch == main enforced before any write.

Run: python3 scripts/tests/lakefs-rotate-security-test.py
"""
import contextlib
import importlib.util
import io
import json
import os
import sys
import urllib.error
from datetime import datetime, timedelta, timezone

sys.dont_write_bytecode = True   # never leave __pycache__ in the repo when importing lakefs_rotate.py

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
spec = importlib.util.spec_from_file_location("lakefs_rotate", os.path.join(ROOT, "scripts", "lakefs_rotate.py"))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)

UTC = timezone.utc
PASS = []
FAIL = []

# Save the ORIGINAL module functions before any test mocks them. Tests that need the real implementation
# (api_full retry policy, metadata/head validation) restore from here instead of loading a fresh module
# (a fresh module would define a DIFFERENT ApiError class, breaking except m.ApiError).
_ORIG = {name: getattr(m, name) for name in (
    "api_full", "api", "metadata", "head", "repo", "paged", "objects", "set_metadata",
    "get_branch_protection", "put_branch_protection", "now_utc", "bucket_others", "parse_protection",
)}


def restore_originals(*names):
    """Restore the original module functions saved at load time (combat test pollution)."""
    for n in names:
        setattr(m, n, _ORIG[n])


def check(label, fn):
    try:
        fn()
    except Exception as e:                                  # noqa: BLE001 - report every failure, keep going
        FAIL.append(f"{label}: {type(e).__name__}: {e}")
        print(f"not ok - {label}: {type(e).__name__}: {e}")
    else:
        PASS.append(label)
        print(f"ok - {label}")


def refuses(fn, needle=""):
    """Assert fn refuses (SystemExit non-zero or ApiError). The needle is matched against stderr, stdout
    and the exception message: refusal messages go to stderr via print(..., file=sys.stderr)."""
    err, out = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(out):
            fn()
    except SystemExit as e:
        assert e.code != 0, f"SystemExit(0): {e.code}"
        haystack = err.getvalue() + out.getvalue() + str(e.code)
        if needle:
            assert needle in haystack, f"{needle!r} not in {haystack!r}"
        return
    except m.ApiError as e:
        haystack = err.getvalue() + out.getvalue() + str(e)
        if needle:
            assert needle in haystack, f"{needle!r} not in {haystack!r}"
        return
    raise AssertionError(f"operation should have been refused (stderr: {err.getvalue()!r})")


os.environ.setdefault("LAKEFS_ENDPOINT", "http://127.0.0.1:1")
os.environ.setdefault("LAKEFS_ACCESS_KEY_ID", "test-id")
os.environ.setdefault("LAKEFS_SECRET_ACCESS_KEY", "test-secret")


# --------------------------------------------------------------------------- api() on the wire
class FakeResponse:
    def __init__(self, body: bytes, headers: dict, status: int = 200):
        self._body, self.headers, self.status = body, headers, status

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_api_wire():
    seen = {}

    class FakeUrlopen:
        def __call__(self, req, timeout=0):
            seen["url"] = req.full_url
            seen["method"] = req.method
            seen["headers"] = {k.lower(): v for k, v in req.header_items()}
            if req.method == "GET":
                return FakeResponse(b'[{"pattern": "main"}]',
                                    {"Content-Type": "application/json", "ETag": '"abc123"'})
            if req.method == "PUT":
                return FakeResponse(b"{}", {"Content-Type": "application/json", "ETag": '"def456"'})
            raise AssertionError(req.method)

    real_urlopen = m.urllib.request.urlopen
    m.urllib.request.urlopen = FakeUrlopen()
    try:
        rules, headers = m.api_full("GET", "/repositories/x/settings/branch_protection")
        assert rules == [{"pattern": "main"}], rules
        assert headers.get("ETag") == '"abc123"', headers
        body = m.api("GET", "/repositories/x/settings/branch_protection")
        assert body == [{"pattern": "main"}] and not isinstance(body, tuple), body  # old return compat
        m.api_full("PUT", "/repositories/x/settings/branch_protection", body=[{"pattern": "*"}],
                   extra_headers={"If-Match": '"abc123"'})
        assert seen["method"] == "PUT"
        assert seen["headers"].get("if-match") == '"abc123"', seen["headers"]       # verbatim on the wire
        assert "authorization" in seen["headers"], seen["headers"]
    finally:
        m.urllib.request.urlopen = real_urlopen
# label: "api/api_full real with fake urlopen: If-Match on the wire verbatim, ETag from same response, old return compat"


def test_api_412_no_retry():
    calls = []

    class FakeUrlopen:
        def __call__(self, req, timeout=0):
            calls.append(req.method)
            raise urllib.error.HTTPError(req.full_url, 412, "Precondition Failed", {}, io.BytesIO(b"stale etag"))

    real_urlopen = m.urllib.request.urlopen
    m.urllib.request.urlopen = FakeUrlopen()
    try:
        try:
            m.api_full("PUT", "/repositories/x/settings/branch_protection", body=[], extra_headers={"If-Match": '"stale"'})
        except m.ApiError as e:
            assert e.code == 412, e.code
        else:
            raise AssertionError("412 did not propagate")
        assert calls == ["PUT"], f"412 was retried: {calls}"
    finally:
        m.urllib.request.urlopen = real_urlopen
# label: "412 propagates after exactly ONE request (no retry loop)"


# --------------------------------------------------------------------------- branch protection mock
class ProtectionMock:
    """A branch-protection mock that DEMANDS If-Match: 428 when the header is absent, 412 when it is stale.
    Tracks every call so tests can prove no metadata write happened after a 412."""

    def __init__(self, rules=None, etag='"etag-1"'):
        self.rules = list(rules) if rules is not None else [{"pattern": "main"}]
        self.etag = etag
        self.calls = []
        self.metadata_writes = []

    def api_full(self, method, route, /, body=None, raw=None, ok404=False, extra_headers=None, **query):
        self.calls.append((method, route, body, dict(extra_headers or {})))
        if route.endswith("/settings/branch_protection"):
            if method == "GET":
                return list(self.rules), {"ETag": self.etag}
            if method == "PUT":
                headers = {k.lower(): v for k, v in (extra_headers or {}).items()}
                if "if-match" not in headers:
                    raise m.ApiError(428, "If-Match required", "PUT branch_protection")
                if headers["if-match"] != self.etag:
                    raise m.ApiError(412, "stale ETag", "PUT branch_protection")
                self.rules = list(body)
                self.etag = '"etag-2"'
                return {}, {"ETag": self.etag}
        if route.endswith("/metadata") and method == "POST":
            self.metadata_writes.append(body)
            return {}, {}
        raise AssertionError((method, route, query))

    def install(self):
        m.api_full = self.api_full
        m.api = lambda method, route, /, body=None, raw=None, ok404=False, **query: self.api_full(
            method, route, body=body, raw=raw, ok404=ok404, **query)[0]


def base_fixtures(mock, old_meta=None, new_meta=None, old_head="abc123", new_head="abc123"):
    """Install the common fixtures read_only/resume need, with the protection mock in charge of the API."""
    mock.install()
    metadata_values = {"old": dict(old_meta or {}),
                       "new": dict(new_meta or {"rotation_from": "old", "rotation_id": "rot-1",
                                                "rotation_old_bucket": "old-bucket"})}
    m.metadata = lambda name: dict(metadata_values[name])

    def set_meta(name, values):
        metadata_values[name].update(values)
        mock.metadata_writes.append((name, dict(values)))
    m.set_metadata = set_meta
    m.repo = lambda name: ({"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
                           if name in ("old", "new") else None)
    m.head = lambda name: {"id": old_head if name == "old" else new_head}
    m.paged = lambda path, **query: iter([{"id": "seed1", "metadata": {"rotation_from": "old",
                                                                       "rotation_from_commit": "abc123"}}])
    return metadata_values


def test_get_protection_requires_etag():
    mock = ProtectionMock()
    base_fixtures(mock)
    m.api_full = lambda method, route, /, **kw: ([{"pattern": "main"}], {}) if method == "GET" else ({}, {})
    refuses(lambda: m.get_branch_protection("old"), "no valid ETag")
# label: "GET branch_protection without ETag refuses"


def test_get_protection_nonlist_refuses():
    m.api_full = lambda method, route, /, **kw: ({"not": "a list"}, {"ETag": '"e"'})
    refuses(lambda: m.get_branch_protection("old"), "non-list")
# label: "GET branch_protection with non-list body refuses"


def test_put_requires_valid_etag():
    refuses(lambda: m.put_branch_protection("old", [], ""), "invalid If-Match")
    refuses(lambda: m.put_branch_protection("old", [], "a\nb"), "invalid If-Match")
# label: "PUT with empty/CRLF If-Match refuses before any request"


def test_mock_demands_if_match_428():
    mock = ProtectionMock()
    mock.install()
    try:
        m.api_full("PUT", "/repositories/old/settings/branch_protection", body=[{"pattern": "*"}])
    except m.ApiError as e:
        assert e.code == 428, e.code
    else:
        raise AssertionError("mock accepted a PUT without If-Match")
# label: "mock demands If-Match (428 when absent)"


def test_read_only_happy_path():
    mock = ProtectionMock()
    meta = base_fixtures(mock)
    m.now_utc = lambda: datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    with contextlib.redirect_stdout(io.StringIO()):
        m.read_only("old", "new")
    puts = [c for c in mock.calls if c[0] == "PUT" and c[1].endswith("branch_protection")]
    assert len(puts) == 1, mock.calls
    assert puts[0][3].get("If-Match") == '"etag-1"', puts[0]     # verbatim ETag of the GET
    assert puts[0][2] == [{"pattern": "*"}], puts[0]
    gets = [c for c in mock.calls if c[0] == "GET" and c[1].endswith("branch_protection")]
    assert len(gets) == 2, mock.calls                            # GET before AND read-back after the PUT
    old_saved = meta["old"]
    assert old_saved["rotation_state"] == "read-only", old_saved
    assert old_saved["read_only_at"] == "2026-01-01T12:00:00Z", old_saved
    assert old_saved["delete_not_before"] == "2026-01-31T12:00:00Z", old_saved
    assert old_saved["rotated_at"] == old_saved["read_only_at"]
    assert meta["new"]["rotation_read_only_at"] == "2026-01-01T12:00:00Z", meta["new"]
    assert meta["new"]["rotation_delete_not_before"] == "2026-01-31T12:00:00Z", meta["new"]
    assert meta["new"]["rotation_id"] == "rot-1"      # proof linked to the rotation_id
# label: "read_only: If-Match verbatim, read-back GET, read_only_at/DNB=+30d, proof in NEW linked to rotation_id"


def test_read_only_missing_etag_refuses_before_put():
    mock = ProtectionMock()
    base_fixtures(mock)
    original = mock.api_full

    def no_etag(method, route, /, **kw):
        body, headers = original(method, route, **kw)
        if method == "GET" and route.endswith("branch_protection"):
            return body, {}
        return body, headers
    m.api_full = no_etag
    m.api = lambda method, route, /, **kw: no_etag(method, route, **kw)[0]
    refuses(lambda: m.read_only("old", "new"), "no valid ETag")
    assert not [c for c in mock.calls if c[0] == "PUT"], mock.calls
    assert not mock.metadata_writes, mock.metadata_writes
# label: "read_only refuses BEFORE the PUT when the ETag is absent (no PUT, no metadata)"


def test_read_only_412_propagates_no_metadata():
    mock = ProtectionMock()
    meta = base_fixtures(mock)
    original = mock.api_full

    def stale(method, route, /, body=None, extra_headers=None, **kw):
        if method == "PUT" and route.endswith("branch_protection"):
            mock.calls.append((method, route, body, dict(extra_headers or {})))
            raise m.ApiError(412, "stale", "PUT")
        return original(method, route, body=body, extra_headers=extra_headers, **kw)
    m.api_full = stale
    m.api = lambda method, route, /, **kw: stale(method, route, **kw)[0]
    refuses(lambda: m.read_only("old", "new"))
    puts = [c for c in mock.calls if c[0] == "PUT"]
    assert len(puts) == 1, f"412 was retried: {mock.calls}"
    assert "rotation_state" not in meta["old"], meta["old"]
    assert "read_only_at" not in meta["old"], meta["old"]
    assert not [w for w in mock.metadata_writes
                if isinstance(w, tuple) and "rotation_state" in (w[1] or {})], mock.metadata_writes
# label: "read_only: 412 propagates without retry and without rotation_state/read_only_at metadata"


def test_read_only_post_put_readback_mismatch_refuses():
    mock = ProtectionMock()
    meta = base_fixtures(mock)
    original = mock.api_full
    gets = {"n": 0}

    def flipping(method, route, /, **kw):
        if method == "GET" and route.endswith("branch_protection"):
            gets["n"] += 1
            if gets["n"] == 2:                    # the read-back sees something else
                return [{"pattern": "main"}], {"ETag": '"etag-2"'}
        return original(method, route, **kw)
    m.api_full = flipping
    m.api = lambda method, route, /, **kw: flipping(method, route, **kw)[0]
    refuses(lambda: m.read_only("old", "new"), "effective branch protection")
    assert "rotation_state" not in meta["old"], meta["old"]
    assert "read_only_at" not in meta["old"], meta["old"]
# label: "read_only refuses when the post-PUT read-back shows a different protection (no state recorded)"


def test_read_only_retry_validates_timestamps():
    mock = ProtectionMock()
    base_fixtures(mock, old_meta={
        "rotation_previous_protection": json.dumps([{"pattern": "main"}]),
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket", "rotation_id": "rot-1",
        "rotation_protection_etag": '"etag-1"',     # F3: baseline now includes the ETag
        "rotation_state": "read-only", "rotated_to": "new",
        "read_only_at": "2026-01-01T00:00:00Z",
        "delete_not_before": "2026-02-15T00:00:00Z",       # NOT read_only_at + 30d
    })
    refuses(lambda: m.read_only("old", "new"), "not read_only_at")
# label: "read_only retry refuses inconsistent read_only_at/delete_not_before (no blind reuse)"


def test_read_only_old_equals_new():
    refuses(lambda: m.read_only("same", "same"), "same repository")
# label: "read_only refuses OLD==NEW"


def test_writable_fresh_get_and_if_match():
    mock = ProtectionMock(rules=[{"pattern": "*"}], etag='"etag-9"')
    metadata_values = {"old": {
        "rotation_state": "read-only", "rotated_to": "new", "rotation_id": "rot-1",
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket",
        "rotation_previous_protection": json.dumps([{"pattern": "main"}]),
    }, "new": {"rotation_id": "rot-1"}}
    m.metadata = lambda name: dict(metadata_values[name])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.head = lambda name: {"id": "abc123"}
    mock.install()
    deleted = []

    def api(method, route, /, body=None, raw=None, ok404=False, **query):
        if method == "DELETE":
            deleted.append((method, route, body))
            return {}
        return mock.api_full(method, route, body=body, raw=raw, ok404=ok404, **query)[0]
    m.api = api
    with contextlib.redirect_stdout(io.StringIO()):
        m.writable("old")
    gets = [c for c in mock.calls if c[0] == "GET" and c[1].endswith("branch_protection")]
    puts = [c for c in mock.calls if c[0] == "PUT" and c[1].endswith("branch_protection")]
    assert len(gets) == 1 and len(puts) == 1, mock.calls      # fresh GET immediately before the PUT
    assert puts[0][3].get("If-Match") == '"etag-9"', puts[0]  # verbatim
    assert puts[0][2] == [{"pattern": "main"}], puts[0]       # EXACTLY the saved rules
    assert deleted and deleted[0][0] == "DELETE", deleted
# label: "writable: fresh GET immediately before PUT, If-Match verbatim, exact saved rules restored"


def test_writable_412_no_metadata_delete():
    mock = ProtectionMock(rules=[{"pattern": "*"}], etag='"etag-9"')
    metadata_values = {"old": {
        "rotation_state": "read-only", "rotated_to": "new", "rotation_id": "rot-1",
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket",
        "rotation_previous_protection": json.dumps([{"pattern": "main"}]),
    }, "new": {"rotation_id": "rot-1"}}
    m.metadata = lambda name: dict(metadata_values[name])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.head = lambda name: {"id": "abc123"}
    mock.install()
    original = mock.api_full

    def stale(method, route, /, body=None, extra_headers=None, **kw):
        if method == "PUT":
            raise m.ApiError(412, "stale", "PUT")
        return original(method, route, body=body, extra_headers=extra_headers, **kw)
    m.api_full = stale
    deleted = []
    m.api = lambda method, route, /, body=None, **kw: (deleted.append(route) or {}) if method == "DELETE" else stale(method, route, body=body, **kw)[0]
    refuses(lambda: m.writable("old"))
    assert not deleted, f"metadata deleted after a 412: {deleted}"
# label: "writable: 412 propagates and the metadata delete does NOT happen"


# --------------------------------------------------------------------------- retention / DNB
def retention_meta(read_only_at, dnb, resumed_at, rotation_id="rot-1"):
    return {"rotation_state": "read-only", "rotated_to": "new", "rotation_id": rotation_id,
            "read_only_at": read_only_at, "delete_not_before": dnb,
            "rotation_resume_id": rotation_id, "rotation_resumed_at": resumed_at}


def new_proof_meta(read_only_at, dnb, resumed_at, rotation_id="rot-1"):
    return {"rotation_from": "old", "rotation_id": rotation_id, "rotation_old_bucket": "old-bucket",
            "rotation_read_only_id": rotation_id,     # item 16: explicit proof-to-rotation link
            "rotation_read_only_at": read_only_at, "rotation_delete_not_before": dnb,
            "rotation_resume_id": rotation_id, "rotation_resumed_at": resumed_at}


def test_dnb_boundary():
    ro = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    dnb = ro + timedelta(days=30)
    ro_s, dnb_s = ro.strftime("%Y-%m-%dT%H:%M:%SZ"), dnb.strftime("%Y-%m-%dT%H:%M:%SZ")
    resumed_s = (ro + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def at(moment, expect_ok):
        m.now_utc = lambda: moment
        old_meta = retention_meta(ro_s, dnb_s, resumed_s)
        new_meta = new_proof_meta(ro_s, dnb_s, resumed_s)
        fn = lambda: m.check_retention("old", "new", old_meta, new_meta, True)
        if expect_ok:
            with contextlib.redirect_stderr(io.StringIO()):
                fn()
        else:
            refuses(fn, "not over")

    at(dnb - timedelta(microseconds=1), False)   # DNB-1us refuses
    at(dnb, True)                                # =DNB passes
    at(dnb + timedelta(microseconds=1), True)    # >DNB passes
    at(dnb + timedelta(days=5), True)
# label: "check_retention DNB boundary with injectable clock: DNB-1us refuses, =DNB and >DNB pass"


def test_dnb_naive_and_invalid():
    ro_s = "2026-01-01T00:00:00Z"
    dnb_s = "2026-01-31T00:00:00Z"
    resumed_s = "2026-01-02T00:00:00Z"
    m.now_utc = lambda: datetime(2026, 3, 1, tzinfo=UTC)
    refuses(lambda: m.check_retention("old", "new",
                                      retention_meta("2026-01-01T00:00:00", dnb_s, resumed_s),
                                      new_proof_meta(ro_s, dnb_s, resumed_s), True), "naive")
    refuses(lambda: m.check_retention("old", "new",
                                      retention_meta("not-a-date", dnb_s, resumed_s),
                                      new_proof_meta(ro_s, dnb_s, resumed_s), True), "not a valid")
    refuses(lambda: m.check_retention("old", "new",
                                      retention_meta(ro_s, "2026-02-15T00:00:00Z", resumed_s),
                                      new_proof_meta(ro_s, dnb_s, resumed_s), True), "not read_only_at")
    refuses(lambda: m.check_retention("old", "new",
                                      retention_meta(ro_s, dnb_s, "2025-12-31T00:00:00Z"),
                                      new_proof_meta(ro_s, dnb_s, resumed_s), True), "before read_only_at")
    refuses(lambda: m.check_retention("old", "new",
                                      retention_meta("", "", ""),
                                      new_proof_meta(ro_s, dnb_s, resumed_s), True))
    refuses(lambda: m.check_retention("old", "new",
                                      retention_meta(ro_s, dnb_s, resumed_s, rotation_id="rot-OTHER"),
                                      new_proof_meta(ro_s, dnb_s, resumed_s), True), "rotation_id")
# label: "check_retention refuses naive/invalid/inconsistent/absent/wrong-id proof and resume-before-read-only"


def test_bucket_only_uses_new_proof_not_started():
    m.now_utc = lambda: datetime(2026, 3, 1, tzinfo=UTC)
    old_style_new = {"rotation_from": "old", "rotation_id": "rot-1", "rotation_old_bucket": "old-bucket",
                     "rotation_started_at": "2000-01-01T00:00:00Z",
                     "rotation_resume_id": "rot-1", "rotation_resumed_at": "2000-01-02T00:00:00Z"}
    refuses(lambda: m.check_retention("old", "new", {}, old_style_new, False), "no rotation_read_only_at")
    recent_ro = "2026-02-25T00:00:00Z"
    recent_dnb = "2026-03-27T00:00:00Z"
    new_meta = new_proof_meta(recent_ro, recent_dnb, "2026-02-26T00:00:00Z")
    new_meta["rotation_started_at"] = "2000-01-01T00:00:00Z"
    refuses(lambda: m.check_retention("old", "new", {}, new_meta, False), "not over")
    ok_ro, ok_dnb = "2026-01-01T00:00:00Z", "2026-01-31T00:00:00Z"
    with contextlib.redirect_stderr(io.StringIO()):
        m.check_retention("old", "new", {}, new_proof_meta(ok_ro, ok_dnb, "2026-01-02T00:00:00Z"), False)
    wrong = new_proof_meta(ok_ro, ok_dnb, "2026-01-02T00:00:00Z")
    wrong["rotation_from"] = "another"
    refuses(lambda: m.check_retention("old", "new", {}, wrong, False), "rotation_from")
# label: "--bucket-only uses NEW proof (read_only_at+30d), never rotation_started_at+30d; old rotations refuse"


def test_resume_precondition_validates_retention():
    mock = ProtectionMock()
    mock.install()
    ro_s, dnb_s, resumed_s = "2026-01-01T00:00:00Z", "2026-01-31T00:00:00Z", "2026-01-02T00:00:00Z"
    base = retention_meta(ro_s, dnb_s, resumed_s)
    base.update({"rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket"})
    new_meta = new_proof_meta(ro_s, dnb_s, resumed_s)
    values = {"old": dict(base), "new": dict(new_meta)}
    m.metadata = lambda name: dict(values[name])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.head = lambda name: {"id": "abc123"}
    with contextlib.redirect_stderr(io.StringIO()):
        m.resume_precondition("old", "new")           # happy path
    broken = dict(base); del broken["read_only_at"]
    values["old"] = broken
    refuses(lambda: m.resume_precondition("old", "new"))
    values["old"] = dict(base, rotation_resumed_at="2025-12-31T00:00:00Z")
    refuses(lambda: m.resume_precondition("old", "new"), "before read_only_at")
    refuses(lambda: m.resume_precondition("same", "same"), "same repository")
# label: "resume_precondition validates retention timestamps, resume>=read_only and OLD!=NEW"


def test_source_head_old_equals_new():
    refuses(lambda: m.source_head("same", "same"), "same repository")
# label: "source_head refuses OLD==NEW"


def test_undo_precondition_old_equals_new():
    m.metadata = lambda name: {"rotation_state": "read-only", "rotated_to": "same", "rotation_id": "r"}
    refuses(lambda: m.undo_precondition("same"), "same repository")
# label: "undo_precondition refuses rotated_to==old"


def test_check_retention_cli_old_equals_new():
    refuses(lambda: m._cli_check_retention("same", "same", "true"), "same repository")
# label: "check-retention CLI refuses OLD==NEW"


def test_bucket_others_explicit_exclusion():
    results = [{"id": "old", "storage_namespace": "s3://old-bucket"},
               {"id": "sharing", "storage_namespace": "s3://old-bucket"},
               {"id": "unrelated", "storage_namespace": "s3://other"}]
    m.paged = lambda path, **query: iter(results)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        m.bucket_others("old", "old-bucket", "old")     # explicit exclusion of ONLY old
    assert out.getvalue().split() == ["sharing"], out.getvalue()
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        m.bucket_others("old", "old-bucket", "")        # NOBODY excluded: old itself appears
    assert sorted(out.getvalue().split()) == ["old", "sharing"], out.getvalue()
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        m.bucket_others("old", "old-bucket")            # default: nobody excluded either
    assert sorted(out.getvalue().split()) == ["old", "sharing"], out.getvalue()
# label: "bucket_others: exclusion is explicit and optional, never implied"


def test_default_branch_enforced():
    mock = ProtectionMock()
    base_fixtures(mock)
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "master"}
    refuses(lambda: m.read_only("old", "new"), "default_branch")
    assert not [c for c in mock.calls if c[0] == "PUT"], mock.calls
# label: "read_only refuses default_branch != main BEFORE any PUT"


# ============================================================ items 3, 8, 9, 10, 11, 16, 17 (2026-12 follow-up)

def test_etag_refuses_all_control_chars():
    """Item 3: not just CR/LF — ANY control character (< 0x20 or 0x7F) in the ETag refuses."""
    for bad in ('"eta\tg"', '"eta\x01g"', '"eta\x7fg"', '"eta\vg"', '"eta\fg"', '"eta\bg"'):
        refuses(lambda: m.put_branch_protection("old", [], bad), "invalid If-Match")
    # A normal quoted ETag passes validation
    assert m._valid_etag('"abc123"')
    assert not m._valid_etag("")
    assert not m._valid_etag("   ")
    assert not m._valid_etag(None)
    assert not m._valid_etag(123)
# label: "item 3: ETag refuses ALL control characters (tab, 0x01, 0x7F, VT, FF, BS), not just CR/LF"


def test_read_only_at_captured_after_verification():
    """Item 8: read_only_at is the POST-verification time, not function-entry time. A fake clock that
    advances during the PUT/GET window must yield the LATER timestamp."""
    mock = ProtectionMock()
    meta = base_fixtures(mock)
    clock = {"t": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)}
    m.now_utc = lambda: clock["t"]
    original = mock.api_full

    def advancing(method, route, /, **kw):
        result = original(method, route, **kw)
        if method == "PUT" and route.endswith("branch_protection"):
            clock["t"] = datetime(2026, 1, 1, 12, 5, 0, tzinfo=UTC)   # 5 min pass during the PUT
        return result
    m.api_full = advancing
    m.api = lambda method, route, /, **kw: advancing(method, route, **kw)[0]
    with contextlib.redirect_stdout(io.StringIO()):
        m.read_only("old", "new")
    # read_only_at must be the POST-verification time (12:05), not function-entry (12:00)
    assert meta["old"]["read_only_at"] == "2026-01-01T12:05:00Z", meta["old"]
    assert meta["old"]["delete_not_before"] == "2026-01-31T12:05:00Z", meta["old"]
    assert meta["new"]["rotation_read_only_at"] == "2026-01-01T12:05:00Z", meta["new"]
# label: "item 8: read_only_at is captured AFTER verification (clock advances during PUT -> post-PUT value)"


def test_read_only_proof_mismatch_refuses_before_old_state():
    """Item 10: a mismatched pre-existing NEW proof refuses BEFORE OLD's rotation_state is written."""
    mock = ProtectionMock()
    meta = base_fixtures(mock, new_meta={
        "rotation_from": "old", "rotation_id": "rot-1", "rotation_old_bucket": "old-bucket",
        "rotation_read_only_id": "rot-1",
        "rotation_read_only_at": "1999-01-01T00:00:00Z",       # mismatched proof
        "rotation_delete_not_before": "1999-01-31T00:00:00Z",
    })
    m.now_utc = lambda: datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    refuses(lambda: m.read_only("old", "new"), "different read-only proof")
    assert "rotation_state" not in meta["old"], meta["old"]     # OLD state NOT written
    assert "read_only_at" not in meta["old"], meta["old"]
# label: "item 10: proof mismatch refuses BEFORE OLD rotation_state is written"


def test_read_only_proof_includes_rotation_id():
    """Item 16: the destination proof carries rotation_read_only_id == rotation_id."""
    mock = ProtectionMock()
    meta = base_fixtures(mock)
    m.now_utc = lambda: datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    with contextlib.redirect_stdout(io.StringIO()):
        m.read_only("old", "new")
    assert meta["new"]["rotation_read_only_id"] == "rot-1", meta["new"]
# label: "item 16: read_only writes rotation_read_only_id == rotation_id in the NEW proof"


def test_resume_precondition_requires_destination_proof():
    """Item 9: missing/mismatched destination proof refuses; source default_branch is checked too."""
    mock = ProtectionMock()
    mock.install()
    ro_s, dnb_s, resumed_s = "2026-01-01T00:00:00Z", "2026-01-31T00:00:00Z", "2026-01-02T00:00:00Z"
    base = retention_meta(ro_s, dnb_s, resumed_s)
    base.update({"rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket"})
    good_new = new_proof_meta(ro_s, dnb_s, resumed_s)
    values = {"old": dict(base), "new": dict(good_new)}
    m.metadata = lambda name: dict(values[name])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.head = lambda name: {"id": "abc123"}
    with contextlib.redirect_stderr(io.StringIO()):
        m.resume_precondition("old", "new")               # happy path
    # Missing rotation_read_only_id refuses
    broken = dict(good_new); del broken["rotation_read_only_id"]
    values["new"] = broken
    refuses(lambda: m.resume_precondition("old", "new"), "rotation_read_only_id")
    # Missing rotation_read_only_at refuses
    values["new"] = dict(good_new); del values["new"]["rotation_read_only_at"]
    refuses(lambda: m.resume_precondition("old", "new"), "rotation_read_only_at")
    # Mismatched rotation_delete_not_before refuses
    values["new"] = dict(good_new, rotation_delete_not_before="2027-01-01T00:00:00Z")
    refuses(lambda: m.resume_precondition("old", "new"), "rotation_delete_not_before")
    # Wrong rotation_read_only_id refuses
    values["new"] = dict(good_new, rotation_read_only_id="rot-OTHER")
    refuses(lambda: m.resume_precondition("old", "new"), "rotation_read_only_id")
    # Source default_branch != main refuses (item 9: BOTH sides)
    values["new"] = dict(good_new)
    m.repo = lambda name: ({"storage_namespace": f"s3://{name}-bucket",
                            "default_branch": "master" if name == "old" else "main"})
    refuses(lambda: m.resume_precondition("old", "new"), "default_branch")
# label: "item 9: resume_precondition REQUIRES destination proof (id/at/dnb exact) + default_branch both sides"


def test_mark_resumed_sends_only_deltas():
    """Item 11: mark_resumed sends ONLY rotation_resume_id/rotation_resumed_at, never a full snapshot."""
    mock = ProtectionMock()
    mock.install()
    ro_s, dnb_s, resumed_s = "2026-01-01T00:00:00Z", "2026-01-31T00:00:00Z", "2026-01-02T00:00:00Z"
    base = retention_meta(ro_s, dnb_s, resumed_s)
    base.update({"rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket",
                 "unrelated_key": "must-survive"})
    # No resume marker yet
    del base["rotation_resume_id"]; del base["rotation_resumed_at"]
    good_new = new_proof_meta(ro_s, dnb_s, resumed_s)
    del good_new["rotation_resume_id"]; del good_new["rotation_resumed_at"]
    good_new["unrelated_new_key"] = "also-survives"
    values = {"old": dict(base), "new": dict(good_new)}
    m.metadata = lambda name: dict(values[name])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.head = lambda name: {"id": "abc123"}
    writes = []
    m.set_metadata = lambda name, vals: writes.append((name, dict(vals)))
    m.now_utc = lambda: datetime(2026, 1, 5, tzinfo=UTC)
    with contextlib.redirect_stdout(io.StringIO()):
        m.mark_resumed("old", "new")
    assert len(writes) == 2, writes
    for name, vals in writes:
        assert set(vals.keys()) == {"rotation_resume_id", "rotation_resumed_at"}, (name, vals)
        assert "unrelated_key" not in vals and "unrelated_new_key" not in vals, (name, vals)
        assert "rotation_state" not in vals and "read_only_at" not in vals, (name, vals)
# label: "item 11: mark_resumed sends ONLY marker deltas, never a full metadata snapshot"


def test_check_retention_cross_checks_new_proof():
    """Item 16: normal delete (old_present=true) cross-checks NEW's proof EXACTLY."""
    m.now_utc = lambda: datetime(2026, 3, 1, tzinfo=UTC)
    ro_s, dnb_s, resumed_s = "2026-01-01T00:00:00Z", "2026-01-31T00:00:00Z", "2026-01-02T00:00:00Z"
    old_meta = retention_meta(ro_s, dnb_s, resumed_s)
    # NEW proof missing rotation_read_only_id refuses
    new_missing_id = new_proof_meta(ro_s, dnb_s, resumed_s)
    del new_missing_id["rotation_read_only_id"]
    refuses(lambda: m.check_retention("old", "new", old_meta, new_missing_id, True), "rotation_read_only_id")
    # NEW proof with mismatched read_only_at refuses
    new_mismatch = new_proof_meta("2026-01-02T00:00:00Z", dnb_s, resumed_s)
    refuses(lambda: m.check_retention("old", "new", old_meta, new_mismatch, True), "OLD/NEW proof mismatch")
    # NEW proof with mismatched DNB refuses
    new_dnb = new_proof_meta(ro_s, "2026-02-01T00:00:00Z", resumed_s)
    refuses(lambda: m.check_retention("old", "new", old_meta, new_dnb, True), "OLD/NEW proof mismatch")
    # Consistent proof passes
    with contextlib.redirect_stderr(io.StringIO()):
        m.check_retention("old", "new", old_meta, new_proof_meta(ro_s, dnb_s, resumed_s), True)
# label: "item 16: check_retention(old_present=true) cross-checks NEW proof EXACTLY (id/at/dnb)"


def test_cli_check_retention_strict_and_verifies_presence():
    """Item 17: old-present accepts exactly 'true'/'false' and verifies actual repo presence via repo()."""
    refuses(lambda: m._cli_check_retention("old", "new", "yes"), "exactly 'true' or 'false'")
    refuses(lambda: m._cli_check_retention("old", "new", "TRUE"), "exactly 'true' or 'false'")
    refuses(lambda: m._cli_check_retention("old", "new", "1"), "exactly 'true' or 'false'")
    refuses(lambda: m._cli_check_retention("old", "new", ""), "exactly 'true' or 'false'")
    # Claims present but repo is absent -> refuses
    m.repo = lambda name: None
    refuses(lambda: m._cli_check_retention("old", "new", "true"), "does not exist")
    # Claims absent but repo EXISTS -> refuses
    m.repo = lambda name: {"storage_namespace": "s3://old-bucket", "default_branch": "main"}
    refuses(lambda: m._cli_check_retention("old", "new", "false"), "EXISTS")
# label: "item 17: _cli_check_retention strict true/false + verifies actual repo presence via repo()"


def test_status_only_404_means_absent_pointer():
    """Item 17: status() turns ONLY a proven 404 into latest_stable=None; 401/403/500 propagate."""
    # status() now calls head() (F13); mock it explicitly — a previous test may have left m.head mocked
    # without message/creation_date, and restoring the real head() would hit the network.
    m.head = lambda name: {"id": "abc123", "message": "msg", "creation_date": 1700000000}
    m.repo = lambda name: {"storage_namespace": "s3://x-bucket", "default_branch": "main"}
    m.paged = lambda path, **kw: iter([])
    m.metadata = lambda name: {}

    def api_500(method, route, /, **kw):
        if "objects" in route:                      # the LATEST_STABLE read
            raise m.ApiError(500, "boom", "GET")
        if "commits" in route:
            return {"results": [{"id": "abc123", "message": "msg", "creation_date": 1700000000}]}
        if "branch_protection" in route:
            return []
        return {}
    m.api = api_500
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            m.status("x")
    except m.ApiError as e:
        assert e.code == 500, e.code
    else:
        raise AssertionError("status() swallowed a 500 reading LATEST_STABLE")
    # A proven 404 DOES mean absent
    def api_404(method, route, /, **kw):
        if "objects" in route:
            raise m.ApiError(404, "not found", "GET")
        if "commits" in route:
            return {"results": [{"id": "abc123", "message": "msg", "creation_date": 1700000000}]}
        if "branch_protection" in route:
            return []
        return {}
    m.api = api_404
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        m.status("x")
    assert '"latest_stable": null' in out.getvalue(), out.getvalue()
# label: "item 17: status() propagates 401/403/500 reading LATEST_STABLE; only proven 404 means absent"


# ============================================================ recovered legacy coverage (was in the pre-rewrite
# shell test file; updated for the api_full/ETag/rotation_read_only_id architecture without dropping assertions)

def test_bootstrap_retry_preserves_identity():
    """Recovered: bootstrap retries preserve rotation_id/rotation_started_at; a NEW rotation (different
    rotation_from) never inherits A->B timestamps."""
    tag = "gold-v1.0.0_202601010000"

    def bootstrap_api(method, route, /, body=None, raw=None, ok404=False, **query):
        if method == "GET" and route.endswith("/refs/main/objects"):
            if query.get("path") == m.POINTER:
                return json.dumps({"release": tag}).encode()
            if query.get("path") == f"_releases/{tag}/manifest.json":
                return json.dumps({"covers": {"day": "2026-01-01"}, "gates": {"g3": "pass"}}).encode()
        if method == "GET" and route.endswith(f"/tags/{tag}"):
            return {"id": tag}
        if method == "POST":
            return {}
        raise AssertionError((method, route, query))
    m.api = bootstrap_api
    m.paged = lambda path, **kw: iter([{"id": tag}])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    metadata_values = {"new": {"rotation_from": "old", "rotation_id": "rotation-A-B",
                               "rotation_started_at": "2000-01-01T00:00:00Z",
                               "rotation_old_bucket": "old-bucket"}}
    m.metadata = lambda name: dict(metadata_values[name])
    captured = {}
    m.set_metadata = lambda name, values: captured.update(values)
    m.now_utc = lambda: datetime(2026, 1, 1, tzinfo=UTC)
    with contextlib.redirect_stdout(io.StringIO()):
        m.bootstrap("old", "new")
    assert captured["rotation_id"] == "rotation-A-B", captured          # retry preserves ID
    assert captured["rotation_started_at"] == "2000-01-01T00:00:00Z", captured  # retry preserves start
    # A different rotation_from means a NEW rotation: fresh ID and timestamps
    metadata_values["new"] = {"rotation_from": "previous", "rotation_id": "rotation-A-B",
                              "rotation_started_at": "2000-01-01T00:00:00Z",
                              "rotation_old_bucket": "previous-bucket"}
    captured.clear()
    with contextlib.redirect_stdout(io.StringIO()):
        m.bootstrap("old", "new")
    assert captured["rotation_id"] != "rotation-A-B", captured
    assert captured["rotation_started_at"] != "2000-01-01T00:00:00Z", captured
    assert captured["rotation_old_bucket"] == "old-bucket", captured
# label: "recovered: bootstrap retry preserves rotation_id/started_at; new rotation gets fresh identity"


def test_parse_protection_validation():
    """Recovered: parse_protection refuses absent/malformed/empty/wrong-shape previous protection."""
    for raw, why in ((None, "absent"), ("", "absent"), ("not json{", "not valid JSON"),
                     (json.dumps({"pattern": "main"}), "not a non-empty list"),
                     ("[]", "not a non-empty list"),
                     (json.dumps([{"branches": ["main"]}]), "not a non-empty list"),
                     (json.dumps([{"pattern": ""}]), "not a non-empty list")):
        try:
            m.parse_protection(raw)
        except ValueError:
            pass
        else:
            raise AssertionError(f"parse_protection accepted {raw!r}")
    assert m.parse_protection(json.dumps([{"pattern": "main"}])) == [{"pattern": "main"}]
# label: "recovered: parse_protection refuses absent/malformed/empty/wrong-shape protection rules"


def test_undo_precondition_scenarios():
    """Recovered: undo_precondition accepts a safe rotation and refuses moved head / missing baseline /
    current resume / historical destination ID / absent destination."""
    source_base = {"rotation_state": "read-only", "rotated_to": "C", "rotation_new_head": "abc123",
                   "rotation_new_bucket": "c-bucket", "rotation_id": "rotation-B-C", "rotation_from": "A",
                   "rotation_old_bucket": "a-bucket",
                   "rotation_previous_protection": json.dumps([{"pattern": "main"}])}
    destination_base = {"rotation_from": "B", "rotation_id": "rotation-B-C", "rotation_old_bucket": "b-bucket"}
    values = {"B": dict(source_base), "C": dict(destination_base)}
    m.metadata = lambda name: dict(values[name])
    m.head = lambda name: {"id": "abc123"}
    m.repo = lambda name: ({"storage_namespace": f"s3://{name.lower()}-bucket", "default_branch": "main"}
                           if name in ("B", "C") else None)
    assert m.undo_precondition("B") == "C"                    # safe: returns the destination
    # Moved head refuses
    m.head = lambda name: {"id": "def456"}
    refuses(lambda: m.undo_precondition("B"))
    m.head = lambda name: {"id": "abc123"}
    # Missing baseline refuses
    broken = dict(source_base); del broken["rotation_new_head"]
    values["B"] = broken
    refuses(lambda: m.undo_precondition("B"))
    values["B"] = dict(source_base)
    # Current resume refuses (undo forbidden after resume)
    values["B"] = dict(source_base, rotation_resume_id="rotation-B-C",
                       rotation_resumed_at="2026-01-01T00:00:00Z")
    refuses(lambda: m.undo_precondition("B"), "already started")
    values["B"] = dict(source_base)
    # Destination with historical A->B ID refuses
    values["C"] = dict(destination_base, rotation_id="rotation-A-B")
    refuses(lambda: m.undo_precondition("B"))
    values["C"] = dict(destination_base)
    # Absent destination refuses
    m.repo = lambda name: ({"storage_namespace": "s3://b-bucket", "default_branch": "main"}
                           if name == "B" else None)
    refuses(lambda: m.undo_precondition("B"))
# label: "recovered: undo_precondition safe/moved-head/missing-baseline/current-resume/historical-ID/absent-dest"


def test_verify_archive_content():
    """Recovered: verify() checks payload checksums AND this rotation's _archive/<old>/ by CONTENT;
    earlier archives are ordinary payload that must arrive."""
    import hashlib

    def obj(path, data):
        return {"path": path, "path_type": "object",
                "checksum": hashlib.md5(data).hexdigest(), "size_bytes": len(data)}

    commits_log = {"A": [{"id": "cA1", "parents": [], "committer": "ci", "message": "a1",
                          "creation_date": 1, "metadata": {}}]}
    tags_log = {"A": [{"id": "gold-v1.0.0_202601010000", "commit_id": "cA1"}]}

    def fake_paged(path, **kw):
        repo = path.split("/repositories/")[1].split("/")[0]
        if path.endswith("/commits"):
            return iter(commits_log[repo])
        if path.endswith("/tags"):
            return iter(tags_log[repo])
        raise AssertionError(path)

    OBJECTS, CONTENT = {}, {}
    m.paged = fake_paged
    m.objects = lambda name, ref="main": [dict(o) for o in OBJECTS.get((name, ref), [])]

    def fake_api(method, route, /, body=None, raw=None, ok404=False, **kw):
        if method == "GET" and route.endswith("/refs/main/objects"):
            repo = route.split("/repositories/")[1].split("/")[0]
            return CONTENT[(repo, kw["path"])]
        raise AssertionError((method, route, kw))
    m.api = fake_api

    archive_A = m.archive_files("A", "cA1")
    gold = b"gold-bytes"
    # Happy path: A's payload + A's archive all present in B
    b_main = {"gold/x.parquet": gold, **archive_A}
    OBJECTS[("A", "cA1")] = [obj("gold/x.parquet", gold)]
    OBJECTS[("B", "main")] = [obj(p, d) for p, d in b_main.items()]
    CONTENT.update({("B", p): d for p, d in archive_A.items()})
    with contextlib.redirect_stdout(io.StringIO()):
        m.verify("A", "cA1", "B")
    # Missing archive file refuses
    OBJECTS[("B", "main")] = [obj(p, d) for p, d in b_main.items() if p != "_archive/A/tags.json"]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            m.verify("A", "cA1", "B")
    except SystemExit:
        pass
    else:
        raise AssertionError("verify accepted a missing archive file")
    # Corrupted archive content (same length) refuses
    OBJECTS[("B", "main")] = [obj(p, d) for p, d in b_main.items()]
    corrupted = dict(archive_A)
    p = "_archive/A/commits.jsonl"
    corrupted[p] = bytes([archive_A[p][0] ^ 1]) + archive_A[p][1:]
    OBJECTS[("B", "main")] = [obj(q, d) for q, d in {**b_main, **corrupted}.items()]
    CONTENT[("B", p)] = corrupted[p]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            m.verify("A", "cA1", "B")
    except SystemExit:
        pass
    else:
        raise AssertionError("verify accepted corrupted archive content")
# label: "recovered: verify() checks payload + archive content; missing/corrupted archive refuses"


def test_seed_retry_reproofs_source_head():
    """Recovered: seed retry re-proves the source head against the recorded seed commit; an advanced
    source refuses before any write."""
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.objects = lambda name, ref="main": ([{"path": "gold/x.parquet", "path_type": "object",
                                            "checksum": "abc", "size_bytes": 1}]
                                          if name == "new" else [])
    m.paged = lambda path, **kw: iter([{"id": "seed1", "metadata": {"rotation_from": "old",
                                                                     "rotation_from_commit": "commitOld1"}}])
    verified = []
    m.verify = lambda old, ref, new: verified.append((old, ref, new))

    def head_doc(commit):
        return {"id": commit, "message": "seed commit", "creation_date": 1700000000}

    m.head = lambda name: head_doc("commitOld1")
    with contextlib.redirect_stdout(io.StringIO()):
        m.seed("old", "new")
    assert verified == [("old", "commitOld1", "new")], verified
    # Source advanced since the seed: refuses
    m.head = lambda name: head_doc("commitOld2")
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            m.seed("old", "new")
    except SystemExit as e:
        assert "advanced" in str(e.code), e.code
    else:
        raise AssertionError("seed retry accepted an advanced source")
    assert verified == [("old", "commitOld1", "new")], "verify ran despite the refusal"
    # Seed commit without rotation_from_commit refuses
    m.paged = lambda path, **kw: iter([{"id": "seed1", "metadata": {"rotation_from": "old"}}])
    m.head = lambda name: head_doc("commitOld1")
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            m.seed("old", "new")
    except SystemExit as e:
        assert "rotation_from_commit" in str(e.code), e.code
    else:
        raise AssertionError("seed retry accepted a seed commit without rotation_from_commit")
# label: "recovered: seed retry re-proves source head; advanced source / missing commit record refuses"


def test_read_only_ab_c_identity_replacement():
    """Recovered: A->B->C — B (historical destination of A->B) starting B->C replaces the historical
    identity instead of mistaking it for an incomplete baseline."""
    mock = ProtectionMock()
    meta = base_fixtures(mock, old_meta={
        "rotation_from": "A", "rotation_id": "rotation-A-B", "rotation_resume_id": "rotation-A-B",
        "rotation_resumed_at": "2000-01-01T00:00:00Z", "rotated_at": "2000-01-01T00:00:00Z",
        "delete_not_before": "2000-01-31T00:00:00Z",
    }, new_meta={"rotation_from": "old", "rotation_id": "rotation-B-C", "rotation_old_bucket": "old-bucket"})
    m.now_utc = lambda: datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    with contextlib.redirect_stdout(io.StringIO()):
        m.read_only("old", "new")
    assert meta["old"]["rotation_id"] == "rotation-B-C", meta["old"]   # historical ID replaced
    # F16: STRICT equality to the expected fresh timestamp (not "A or A!=historical" — that tautology
    # would pass even if read_only_at were never updated from the historical value).
    assert meta["old"]["read_only_at"] == "2026-01-01T12:00:00Z", meta["old"]
    assert meta["old"]["delete_not_before"] == "2026-01-31T12:00:00Z", meta["old"]
# label: "recovered: A->B->C replaces historical destination identity, fresh read_only_at/DNB (strict equality, F16)"


# ============================================================ F1–F19 (independent Python review 2026-12)

# ---- F1/F2/F19: ONLY GET retries; POST/PUT/DELETE propagate immediately; F5: network error -> ApiError

def test_f1f2f19_only_get_retries():
    """F1/F2/F19: a 502 on POST/PUT/DELETE propagates after ONE call (no retry — a retried POST could
    duplicate a commit/merge/tag/metadata write; a retried conditional PUT has an ambiguous outcome).
    A 502 on GET DOES retry. F5: a final network error is wrapped in ApiError, never a raw URLError."""
    restore_originals("api_full")
    real_urlopen = m.urllib.request.urlopen
    real_sleep = m.time.sleep
    m.time.sleep = lambda s: None       # no real sleeping in tests

    def run(method, failures_before_success):
        calls = []

        class FakeUrlopen:
            def __call__(self, req, timeout=0):
                calls.append(req.method)
                if len(calls) <= failures_before_success:
                    raise urllib.error.HTTPError(req.full_url, 502, "Bad Gateway", {}, io.BytesIO(b"boom"))
                return FakeResponse(b"{}", {"Content-Type": "application/json"})
        m.urllib.request.urlopen = FakeUrlopen()
        try:
            m.api_full(method, "/repositories/x/branches", body={"name": "b"} if method == "POST" else None)
        except m.ApiError:
            pass
        return calls

    try:
        # POST 502: exactly ONE call, ApiError propagates (no retry)
        calls = run("POST", 99)
        assert calls == ["POST"], f"POST was retried on 502: {calls}"
        # PUT 502: exactly ONE call
        calls = run("PUT", 99)
        assert calls == ["PUT"], f"PUT was retried on 502: {calls}"
        # DELETE 502: exactly ONE call
        calls = run("DELETE", 99)
        assert calls == ["DELETE"], f"DELETE was retried on 502: {calls}"
        # GET 502 then success: retried (2 calls)
        calls = run("GET", 1)
        assert calls == ["GET", "GET"], f"GET was NOT retried on 502: {calls}"
    finally:
        m.urllib.request.urlopen = real_urlopen
        m.time.sleep = real_sleep
# label: "F1/F2/F19: POST/PUT/DELETE 502 => exactly 1 call (no retry); GET 502 => retries"


def test_f5_network_error_wrapped_in_apierror():
    """F5: a final network error (URLError/ConnectionError) is wrapped in ApiError(code=0), never a raw
    URLError leaking through — callers catch ApiError and a raw exception would bypass that handling."""
    restore_originals("api_full")
    real_urlopen = m.urllib.request.urlopen
    real_sleep = m.time.sleep
    m.time.sleep = lambda s: None

    class FakeUrlopen:
        def __call__(self, req, timeout=0):
            raise urllib.error.URLError("connection refused")
    m.urllib.request.urlopen = FakeUrlopen()
    try:
        # GET: retries 5 times then wraps in ApiError
        try:
            m.api_full("GET", "/repositories/x")
        except m.ApiError as e:
            assert e.code == 0, f"expected code 0, got {e.code}"
            assert "network error" in str(e), str(e)
        else:
            raise AssertionError("network error did not propagate")
        # POST: NO retry, immediate ApiError
        calls = []

        class CountingUrlopen:
            def __call__(self, req, timeout=0):
                calls.append(req.method)
                raise ConnectionError("refused")
        m.urllib.request.urlopen = CountingUrlopen()
        try:
            m.api_full("POST", "/repositories/x/branches", body={})
        except m.ApiError as e:
            assert e.code == 0, e.code
        else:
            raise AssertionError("network error on POST did not propagate")
        assert calls == ["POST"], f"POST was retried on network error: {calls}"
    finally:
        m.urllib.request.urlopen = real_urlopen
        m.time.sleep = real_sleep
# label: "F5: final network error wrapped in ApiError(code=0); POST network error => 1 call, no retry"


# ---- F3: baseline stale after 412 — rotation_protection_etag persisted and compared on retry

def test_f3_etag_changed_in_baseline_refuses():
    """F3: on retry, if the fresh GET ETag differs from the baseline's rotation_protection_etag, refuse
    BEFORE the PUT — the protection changed since the baseline (possibly a crashed retry whose PUT applied).
    The baseline is NOT overwritten."""
    mock = ProtectionMock()
    meta = base_fixtures(mock, old_meta={
        "rotation_previous_protection": json.dumps([{"pattern": "main"}]),
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket", "rotation_id": "rot-1",
        "rotation_protection_etag": '"etag-OLD"',     # baseline recorded a DIFFERENT ETag
        "rotation_state": "read-only", "rotated_to": "new",
        "read_only_at": "2026-01-01T00:00:00Z",
        "delete_not_before": "2026-01-31T00:00:00Z",
    })
    # The fresh GET returns the mock's current ETag ("etag-1"), which differs from the baseline's "etag-OLD"
    refuses(lambda: m.read_only("old", "new"), "changed since the rotation baseline")
    # No PUT happened, and the baseline was NOT overwritten
    assert not [c for c in mock.calls if c[0] == "PUT"], mock.calls
    assert meta["old"]["rotation_protection_etag"] == '"etag-OLD"', meta["old"]
    assert meta["old"]["rotation_previous_protection"] == json.dumps([{"pattern": "main"}]), meta["old"]
# label: "F3: ETag changed since baseline => REFUSE before PUT, baseline NOT overwritten"


def test_f3_etag_missing_in_baseline_refuses():
    """F3: a baseline without rotation_protection_etag is INCOMPLETE (the key is part of baseline_keys)
    and refuses — a retry must prove the protection did not change since the baseline."""
    mock = ProtectionMock()
    base_fixtures(mock, old_meta={
        "rotation_previous_protection": json.dumps([{"pattern": "main"}]),
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket", "rotation_id": "rot-1",
        # rotation_protection_etag intentionally ABSENT
        "rotation_state": "read-only", "rotated_to": "new",
        "read_only_at": "2026-01-01T00:00:00Z",
        "delete_not_before": "2026-01-31T00:00:00Z",
    })
    refuses(lambda: m.read_only("old", "new"), "incomplete rotation baseline")
# label: "F3: baseline missing rotation_protection_etag => incomplete baseline REFUSED"


def test_f3_writable_would_not_restore_stale_rules():
    """F3: because read_only refuses when the ETag changed, writable can never be reached with stale
    saved rules — the rotation is refused before any state is recorded. This test proves the refusal
    happens before the baseline write, so rotation_previous_protection keeps its ORIGINAL value."""
    mock = ProtectionMock(rules=[{"pattern": "*"}], etag='"etag-NEW"')
    original_rules = json.dumps([{"pattern": "main"}])
    meta = base_fixtures(mock, old_meta={
        "rotation_previous_protection": original_rules,
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket", "rotation_id": "rot-1",
        "rotation_protection_etag": '"etag-OLD"',
    })
    refuses(lambda: m.read_only("old", "new"), "changed since the rotation baseline")
    # The saved rules are untouched — writable would restore THESE, not the stale ones
    assert meta["old"]["rotation_previous_protection"] == original_rules, meta["old"]
# label: "F3: ETag mismatch refuses before baseline write; saved rules stay original (writable safe)"


# ---- F4: headers case-insensitive

def test_f4_etag_header_case_insensitive():
    """F4: the ETag header is looked up case-insensitively (etag/ETag/Etag/eTaG all work)."""
    restore_originals("api_full", "get_branch_protection")
    real_api_full = m.api_full
    try:
        for header_name in ("ETag", "etag", "Etag", "eTaG", "ETAG"):
            m.api_full = lambda method, route, /, _h=header_name, **kw: (
                [{"pattern": "main"}], {_h: '"abc123"'})
            rules, etag = m.get_branch_protection("old")
            assert etag == '"abc123"', f"header {header_name}: got {etag!r}"
            assert rules == [{"pattern": "main"}], rules
    finally:
        m.api_full = real_api_full
# label: "F4: ETag header lookup is case-insensitive (ETag/etag/Etag/eTaG/ETAG)"


# ---- F7: bucket_others validates entries and uses hostname (not netloc)

def test_f7_bucket_others_validates_and_uses_hostname():
    """F7/F17: bucket_others refuses malformed entries (non-dict, missing id/storage_namespace) and
    compares the URL HOSTNAME (without port), not netloc — s3://bucket:9000/x is the SAME bucket as
    s3://bucket/x."""
    restore_originals("bucket_others", "paged")
    real_paged = m.paged
    try:
        # Malformed entry: not a dict
        m.paged = lambda path, **kw: iter(["not-a-dict"])
        refuses(lambda: m.bucket_others("old", "b"), "malformed entry")
        # Malformed entry: missing storage_namespace
        m.paged = lambda path, **kw: iter([{"id": "x"}])
        refuses(lambda: m.bucket_others("old", "b"), "malformed entry")
        # Hostname comparison: s3://bucket:9000/path matches bucket "bucket" (netloc would be "bucket:9000")
        m.paged = lambda path, **kw: iter([
            {"id": "a", "storage_namespace": "s3://bucket:9000/path"},
            {"id": "b", "storage_namespace": "s3://bucket/other"},
            {"id": "c", "storage_namespace": "s3://other-bucket/path"},
        ])
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            m.bucket_others("old", "bucket", "")
        assert sorted(out.getvalue().split()) == ["a", "b"], out.getvalue()
    finally:
        m.paged = real_paged
# label: "F7/F17: bucket_others refuses malformed entries; hostname (not netloc) bucket comparison"


# ---- F8: metadata validates dict

def test_f8_metadata_validates_dict():
    """F8: metadata() refuses a non-dict JSON document (list/string); None is accepted as {} only for
    backward compatibility."""
    restore_originals("metadata", "api")
    real_api = m.api
    try:
        m.api = lambda method, route, /, **kw: ["not", "a", "dict"]
        refuses(lambda: m.metadata("old"), "not a JSON object")
        m.api = lambda method, route, /, **kw: "just a string"
        refuses(lambda: m.metadata("old"), "not a JSON object")
        m.api = lambda method, route, /, **kw: None
        assert m.metadata("old") == {}, "None should read as {} (backward compat)"
        m.api = lambda method, route, /, **kw: {"key": "value"}
        assert m.metadata("old") == {"key": "value"}
    finally:
        m.api = real_api
# label: "F8: metadata() refuses non-dict JSON; None reads as {} (compat); dict passes"


# ---- F9: _valid_etag also refuses C1 control chars (0x80–0x9F)

def test_f9_etag_refuses_c1_control_chars():
    """F9: _valid_etag refuses the C1 control range 0x80–0x9F in addition to C0/DEL."""
    for bad in ('"eta\x80g"', '"eta\x85g"', '"eta\x9fg"'):
        assert not m._valid_etag(bad), f"C1 char accepted: {bad!r}"
    assert m._valid_etag('"abc123"')
    assert m._valid_etag('"etag-with-ünicode-✓"')     # non-control unicode is fine
# label: "F9: _valid_etag refuses C1 control chars (0x80-0x9F); unicode letters pass"


# ---- F10: _fmt preserves microseconds

def test_f10_fmt_preserves_microseconds():
    """F10: _fmt preserves microseconds when present (no truncation of DNB/resume timestamps); when
    microsecond==0 the format stays backward-compatible (no fractional part)."""
    dt_us = datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=UTC)
    dt_no_us = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    assert m._fmt(dt_us) == "2026-01-01T12:00:00.123456Z", m._fmt(dt_us)
    assert m._fmt(dt_no_us) == "2026-01-01T12:00:00Z", m._fmt(dt_no_us)
    # Round-trip: parse_ts can read both formats back
    assert m.parse_ts(m._fmt(dt_us), "test") == dt_us
    assert m.parse_ts(m._fmt(dt_no_us), "test") == dt_no_us
# label: "F10: _fmt preserves microseconds when present; zero-microsecond stays compatible"


# ---- F13: head() refuses empty/malformed results

def test_f13_head_empty_results_refuses():
    """F13/R2: head() refuses empty/malformed results and every incomplete field consumed by seed/status."""
    restore_originals("head", "api")
    real_api = m.api
    try:
        m.api = lambda method, route, /, **kw: {"results": []}
        refuses(lambda: m.head("old"), "empty or malformed")
        m.api = lambda method, route, /, **kw: {"results": "not-a-list"}
        refuses(lambda: m.head("old"), "empty or malformed")
        m.api = lambda method, route, /, **kw: {"results": [{"no_id": "x"}]}
        refuses(lambda: m.head("old"), "malformed")
        m.api = lambda method, route, /, **kw: "not-a-dict"
        refuses(lambda: m.head("old"), "empty or malformed")
        for incomplete in ({"id": "abc123"},
                           {"id": "abc123", "message": "msg"},
                           {"id": "abc123", "creation_date": 1700000000},
                           {"id": "abc123", "message": "msg", "creation_date": True}):
            m.api = lambda method, route, /, _doc=incomplete, **kw: {"results": [_doc]}
            refuses(lambda: m.head("old"), "malformed id/message/creation_date")
        valid = {"id": "abc123", "message": "msg", "creation_date": 1700000000}
        m.api = lambda method, route, /, **kw: {"results": [valid]}
        assert m.head("old") == valid
    finally:
        m.api = real_api
# label: "F13/R2: head() validates results plus id/message/creation_date with a clean REFUSED"


def test_r1_seed_uses_validated_head():
    """R1: seed() must call head(), not bypass its schema with raw ['results'][0]."""
    restore_originals("api", "repo", "objects", "head")
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.objects = lambda name, ref="main": []

    def raw_api_forbidden(*args, **kwargs):
        raise AssertionError("seed bypassed head() and used the raw commits API")

    def malformed_head(name):
        sys.exit("REFUSED: malformed head commit")

    m.api = raw_api_forbidden
    m.head = malformed_head
    try:
        refuses(lambda: m.seed("old", "new"), "malformed head commit")
    finally:
        restore_originals("api", "repo", "objects", "head")
# label: "R1: seed() uses validated head() instead of raw results[0]"


def test_r2_status_incomplete_head_refuses():
    """R2: status() receives a clean REFUSED for a commit missing fields it later consumes."""
    restore_originals("api", "head", "repo", "paged", "metadata")
    m.repo = lambda name: {"storage_namespace": "s3://x-bucket", "default_branch": "main"}
    m.paged = lambda path, **kw: iter([])
    m.metadata = lambda name: {}
    m.api = lambda method, route, /, **kw: {"results": [{"id": "abc123"}]}
    try:
        refuses(lambda: m.status("x"), "malformed id/message/creation_date")
    finally:
        restore_originals("api", "head", "repo", "paged", "metadata")
# label: "R2: status() refuses an incomplete head without KeyError"


# ---- F14: parse_protection strict schema (only "pattern" key)

def test_f14_parse_protection_strict_schema():
    """F14: parse_protection refuses rules with EXTRA keys beyond "pattern" — strict schema, no silent
    pass-through of unknown fields that could change the restored protection's meaning."""
    # Extra key refuses
    try:
        m.parse_protection(json.dumps([{"pattern": "main", "extra": "field"}]))
    except ValueError as e:
        assert "strict schema" in str(e) or "only the" in str(e), str(e)
    else:
        raise AssertionError("parse_protection accepted a rule with an extra key")
    # Valid: exactly {"pattern": ...}
    assert m.parse_protection(json.dumps([{"pattern": "main"}])) == [{"pattern": "main"}]
    assert m.parse_protection(json.dumps([{"pattern": "*"}, {"pattern": "main"}])) == [
        {"pattern": "*"}, {"pattern": "main"}]
# label: "F14: parse_protection strict schema — extra keys refuse, only 'pattern' allowed"


# ---- F12: writable cleans NEW proof keys after undo

def test_f12_writable_cleans_new_proof_keys():
    """F12: after a successful undo, writable cleans ONLY the three read-only proof keys from NEW
    (rotation_read_only_id/at/delete_not_before), leaving unrelated metadata untouched. A cleanup failure
    is explicit (CRITICAL), not silent."""
    mock = ProtectionMock(rules=[{"pattern": "*"}], etag='"etag-9"')
    metadata_values = {"old": {
        "rotation_state": "read-only", "rotated_to": "new", "rotation_id": "rot-1",
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket",
        "rotation_previous_protection": json.dumps([{"pattern": "main"}]),
    }, "new": {"rotation_id": "rot-1",
               "rotation_read_only_id": "rot-1",
               "rotation_read_only_at": "2026-01-01T00:00:00Z",
               "rotation_delete_not_before": "2026-01-31T00:00:00Z",
               "unrelated_key": "must-survive"}}
    m.metadata = lambda name: dict(metadata_values[name])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.head = lambda name: {"id": "abc123"}
    mock.install()
    deleted = []

    def api(method, route, /, body=None, raw=None, ok404=False, **query):
        if method == "DELETE":
            deleted.append((route, dict(body or {})))
            return {}
        return mock.api_full(method, route, body=body, raw=raw, ok404=ok404, **query)[0]
    m.api = api
    with contextlib.redirect_stdout(io.StringIO()):
        m.writable("old")
    # OLD metadata delete happened
    old_deletes = [d for d in deleted if "/old/" in d[0]]
    assert old_deletes, deleted
    # NEW metadata delete happened with EXACTLY the three proof keys
    new_deletes = [d for d in deleted if "/new/" in d[0]]
    assert len(new_deletes) == 1, deleted
    assert set(new_deletes[0][1]["keys"]) == {"rotation_read_only_id", "rotation_read_only_at",
                                               "rotation_delete_not_before"}, new_deletes
    assert "unrelated_key" not in new_deletes[0][1]["keys"], new_deletes
# label: "F12: writable cleans ONLY the 3 proof keys from NEW after undo; unrelated metadata survives"


def test_f12_writable_new_cleanup_failure_is_critical():
    """F12: a failure to clean the NEW proof keys after a successful undo is CRITICAL and explicit,
    not silent — the operator is told exactly what to clean manually."""
    mock = ProtectionMock(rules=[{"pattern": "*"}], etag='"etag-9"')
    metadata_values = {"old": {
        "rotation_state": "read-only", "rotated_to": "new", "rotation_id": "rot-1",
        "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket",
        "rotation_previous_protection": json.dumps([{"pattern": "main"}]),
    }, "new": {"rotation_id": "rot-1", "rotation_read_only_id": "rot-1",
               "rotation_read_only_at": "2026-01-01T00:00:00Z",
               "rotation_delete_not_before": "2026-01-31T00:00:00Z"}}
    m.metadata = lambda name: dict(metadata_values[name])
    m.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket", "default_branch": "main"}
    m.head = lambda name: {"id": "abc123"}
    mock.install()

    def api(method, route, /, body=None, raw=None, ok404=False, **query):
        if method == "DELETE" and "/new/" in route:
            raise m.ApiError(500, "boom", "DELETE")
        if method == "DELETE":
            return {}
        return mock.api_full(method, route, body=body, raw=raw, ok404=ok404, **query)[0]
    m.api = api
    refuses(lambda: m.writable("old"), "CRITICAL")
# label: "F12: NEW proof cleanup failure after undo => CRITICAL with manual cleanup instructions"


# ---- F18: re-read new_meta/head/repo before the 1st state write

def test_f18_reread_detects_destination_change():
    """F18: read_only re-reads new_meta/head/repo immediately before the first state write. If
    rotation_id, head or bucket changed during the PUT/GET window, it refuses."""
    mock = ProtectionMock()
    meta = base_fixtures(mock)
    m.now_utc = lambda: datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    original_metadata = m.metadata
    call_count = {"old": 0, "new": 0}

    def changing_metadata(name):
        call_count[name] += 1                 # R3: count per repository, never a global call sequence
        if name == "new" and call_count[name] == 2:
            # Second read of NEW (the F18 re-read immediately before the state write): rotation_id changed.
            return {"rotation_from": "old", "rotation_id": "rot-CHANGED", "rotation_old_bucket": "old-bucket"}
        return original_metadata(name)
    m.metadata = changing_metadata
    refuses(lambda: m.read_only("old", "new"), "rotation_id changed")
    assert call_count["new"] == 2, call_count   # proves the F18 read fired; an added earlier read breaks the test
    assert "rotation_state" not in meta["old"], meta["old"]
# label: "F18: re-read before 1st state write detects rotation_id change => REFUSED"


# --------------------------------------------------------------------------- runner
_labels = {}
_current = None
with open(__file__) as _fh:
    for _line in _fh:
        _stripped = _line.strip()
        if _stripped.startswith("def test_"):
            _current = _stripped[4:].split("(")[0]
        elif _stripped.startswith("# label:") and _current:
            _labels[_current] = _stripped[len("# label:"):].strip().strip('"')
            _current = None

_tests = [(name, fn) for name, fn in globals().items() if name.startswith("test_") and callable(fn)]
for _name, _fn in _tests:
    check(_labels.get(_name, _name), _fn)

print()
print(f"passed: {len(PASS)}, failed: {len(FAIL)}")
if FAIL:
    print("FAILURES:")
    for f in FAIL:
        print("  -", f)
    sys.exit(1)
print("lakefs_rotate.py security tests: OK")
