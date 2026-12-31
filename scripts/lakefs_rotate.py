"""The lakeFS side of the yearly repository rotation (modbus ADR-021). Called by scripts/lakefs-rotate.sh, which opens
the port-forwards and passes the keys in the environment (never as arguments, never printed):
  LAKEFS_ENDPOINT, LAKEFS_ACCESS_KEY_ID, LAKEFS_SECRET_ACCESS_KEY   the lakeFS API (admin key)
  S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY                         the SeaweedFS S3 gateway (platform key)

    uv run -q --with boto3 python scripts/lakefs_rotate.py measure    <old>
    uv run -q --with boto3 python scripts/lakefs_rotate.py seed       <old> <new>      copy main of <old> into <new>
    uv run -q --with boto3 python scripts/lakefs_rotate.py bootstrap  <old> <new>      the start-up release + LATEST_STABLE
    uv run -q --with boto3 python scripts/lakefs_rotate.py read-only  <old> <new>      protect every branch of <old>
    uv run -q --with boto3 python scripts/lakefs_rotate.py source-head <old> <new>     re-prove the frozen source head before a delete
    uv run -q --with boto3 python scripts/lakefs_rotate.py status     <repo>           rotation metadata, releases, head
    uv run -q --with boto3 python scripts/lakefs_rotate.py merge-refused <repo>        proof: main refuses a merge without proof
    uv run -q --with boto3 python scripts/lakefs_rotate.py writable   <old>            UNDO read-only (only the local drill)

How the copy works (seed), and why it costs nothing: for every object on main of <old> (except _lakefs_actions/, the hooks,
which install_hooks.py installs itself), lakeFS gives an address inside the NEW repository's storage namespace
(getPhysicalAddress), SeaweedFS copies the bytes there itself (S3 CopyObject: server side, inside the VM, nothing goes
through this Mac or to Object Storage), and lakeFS records the object with the SAME checksum and size
(linkPhysicalAddress). The new repository owns real copies in its own bucket: deleting the old bucket later cannot break
it, and its own GC can delete them later like any other object. One commit, "rotation: state of <old> main", then one
merge into main (before the hooks exist: they would ask for G2/G3 proof of every hour the copy brings).
Also written in that commit (ADR-021, step 7): _archive/<old>/commits.jsonl (the log of main) and tags.json.
"""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
SEED = "rotation-seed"
SKIP = ("_lakefs_actions/",)                # the hooks: installed by quality/install_hooks.py in the new repository
POINTER = "_releases/LATEST_STABLE"
READ_ONLY_DAYS = 30                         # ADR-021, choice 2: 30 days read-only, then deleted


def now_utc() -> datetime:
    """The clock, injectable for tests (monkeypatch this function). Always timezone-aware UTC: a naive
    timestamp must never be compared against an aware one (TypeError) nor silently assumed UTC."""
    return datetime.now(UTC)


def parse_ts(value: str, what: str) -> datetime:
    """Parse a recorded timestamp, fail-closed: absent, non-string, naive or invalid all refuse with the reason.
    A naive timestamp (no offset) is refused, never assumed UTC: the deletion deadline must be unambiguous."""
    if not isinstance(value, str) or not value.strip():
        sys.exit(f"REFUSED: {what} is absent or empty ({value!r})")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        sys.exit(f"REFUSED: {what} is not a valid ISO-8601 timestamp ({value!r})")
    if parsed.tzinfo is None:
        sys.exit(f"REFUSED: {what} is naive (no timezone offset: {value!r}); refusing to assume UTC")
    return parsed.astimezone(UTC)


# ---------------------------------------------------------------- lakeFS API (stdlib only)
def _auth() -> str:
    raw = f"{os.environ['LAKEFS_ACCESS_KEY_ID']}:{os.environ['LAKEFS_SECRET_ACCESS_KEY']}".encode()
    return "Basic " + base64.b64encode(raw).decode()


class ApiError(RuntimeError):
    def __init__(self, code: int, body: str, what: str):
        super().__init__(f"{what}: HTTP {code} {body[:400]}")
        self.code = code


def api_full(method: str, route: str, /, body=None, raw: bytes | None = None, ok404: bool = False,
             extra_headers: dict | None = None, **query):
    """Like api() but returns (body, response-headers). The branch-protection ETag must come from the SAME
    response as the rules it scopes: a separate header read could pair rules with a stale ETag.

    F1/F2/F19 retry policy (conservative): ONLY idempotent GET reties on 502/503/504 or a network error.
    POST/PUT/DELETE propagate IMMEDIATELY — a retried POST could duplicate a commit/merge/tag/branch/metadata
    write, and a retried conditional PUT (If-Match) has an AMBIGUOUS outcome when the response is lost (the
    first PUT may have applied). After an ambiguous error the operator must re-GET and investigate, never
    retry blindly. F5: a final network error is wrapped in ApiError (code 0), never a raw URLError.

    F6 (documented, no caller affected): the keyword-only parameters body/raw/ok404/extra_headers shadow
    same-named lakeFS query parameters via **query. No current caller passes those names as query params;
    if one ever does, rename the kwargs rather than silently dropping the query parameter."""
    url = os.environ["LAKEFS_ENDPOINT"].rstrip("/") + "/api/v1" + route
    if query:
        url += "?" + urllib.parse.urlencode(query)
    headers = {"Authorization": _auth()}
    if extra_headers:
        headers.update(extra_headers)
    data = None
    if raw is not None:
        data, headers["Content-Type"] = raw, "application/octet-stream"
    elif body is not None:
        data, headers["Content-Type"] = json.dumps(body).encode(), "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    retryable = method == "GET"           # F1/F2/F19: ONLY GET reties; writes propagate immediately
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=600) as r:
                out = r.read()
                parsed = json.loads(out) if out and r.headers.get("Content-Type", "").startswith("application/json") else out
                return parsed, dict(r.headers)
        except urllib.error.HTTPError as e:
            text = e.read().decode(errors="replace")
            if e.code == 404 and ok404:
                return None, dict(e.headers or {})
            # 412 (Precondition Failed: the If-Match ETag is stale) and 428 never retry: retrying a
            # conditional write without a fresh GET could overwrite a concurrent change.
            if retryable and e.code in (502, 503, 504) and attempt < 4:     # port-forward hiccup: retry
                time.sleep(2 * (attempt + 1)); continue
            raise ApiError(e.code, text, f"{method} {route}") from None
        except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
            if not retryable or attempt == 4:
                # F5: a final network error is an ApiError (code 0 = no HTTP response), never a raw URLError
                # leaking through — callers catch ApiError, and a raw exception would bypass that handling.
                raise ApiError(0, f"network error: {e}", f"{method} {route}") from None
            time.sleep(2 * (attempt + 1))


def api(method: str, route: str, /, body=None, raw: bytes | None = None, ok404: bool = False, **query):
    """Backward-compatible wrapper: returns only the body, exactly as before api_full existed."""
    body_out, _ = api_full(method, route, body=body, raw=raw, ok404=ok404, **query)
    return body_out


def _valid_etag(etag) -> bool:
    """An ETag is valid only as a non-empty string with NO control characters: C0 (< 0x20), DEL (0x7F) AND
    the C1 range (0x80–0x9F) could inject headers or corrupt the conditional request (F9)."""
    return (isinstance(etag, str) and bool(etag.strip())
            and not any(ord(c) < 0x20 or ord(c) == 0x7F or 0x80 <= ord(c) <= 0x9F for c in etag))


def _header(headers: dict, name: str):
    """Case-insensitive header lookup (F4): HTTP headers are case-insensitive and a fake or proxy may
    return 'etag', 'ETag', 'Etag' or any other casing."""
    lname = name.lower()
    for k, v in headers.items():
        if k.lower() == lname:
            return v
    return None


def get_branch_protection(name: str) -> tuple[list, str]:
    """GET the branch-protection rules AND the ETag of the SAME response. A missing or malformed ETag
    refuses BEFORE any PUT: a conditional write without a valid If-Match could clobber a concurrent change."""
    body, headers = api_full("GET", f"/repositories/{q(name)}/settings/branch_protection")
    etag = _header(headers, "ETag")               # F4: case-insensitive (etag/ETag/Etag/...)
    if not _valid_etag(etag):
        sys.exit(f"REFUSED: GET branch_protection of {name} returned no valid ETag (absent, empty or with "
                 f"control characters); refusing a conditional PUT without If-Match (the rules could be stale)")
    if not isinstance(body, list):
        sys.exit(f"REFUSED: GET branch_protection of {name} returned a non-list body ({type(body).__name__})")
    return body, etag


def put_branch_protection(name: str, rules: list, etag: str) -> None:
    """PUT the rules with If-Match: <etag> VERBATIM from the GET that read them. A 412 (stale ETag)
    propagates as ApiError: NO automatic retry and NO metadata write afterwards — the caller must re-GET
    and re-decide. The etag is passed as a header value, never interpolated into the URL or body."""
    if not _valid_etag(etag):
        sys.exit(f"REFUSED: refusing PUT branch_protection of {name} with an invalid If-Match value "
                 f"(absent, empty or with control characters)")
    api_full("PUT", f"/repositories/{q(name)}/settings/branch_protection", body=rules,
             extra_headers={"If-Match": etag})


def q(s: str) -> str:
    return urllib.parse.quote(s, safe="")


def paged(path: str, **query):
    after = ""
    while True:
        page = api("GET", path, amount=1000, after=after, **query)
        yield from page["results"]
        if not page["pagination"]["has_more"]:
            return
        after = page["pagination"]["next_offset"]


def repo(name: str) -> dict | None:
    return api("GET", f"/repositories/{q(name)}", ok404=True)


def head(name: str) -> dict:
    """The current head commit of main. F13/R2: an empty or malformed results list is a clean REFUSED, never
    an IndexError/KeyError leaking through. Every field consumed by seed/status is validated here: id and
    message are strings, creation_date is an integer (bool is not accepted). A partial response is no proof."""
    page = api("GET", f"/repositories/{q(name)}/refs/main/commits", amount=1)
    results = page.get("results") if isinstance(page, dict) else None
    if not isinstance(results, list) or not results or not isinstance(results[0], dict):
        sys.exit(f"REFUSED: the commits listing of {name} returned empty or malformed results; "
                 f"a partial API response is not proof of the head")
    commit = results[0]
    created = commit.get("creation_date")
    if (not isinstance(commit.get("id"), str) or not commit["id"]
            or not isinstance(commit.get("message"), str)
            or not isinstance(created, int) or isinstance(created, bool)):
        sys.exit(f"REFUSED: the head commit of {name} has a malformed id/message/creation_date; "
                 f"a partial API response is not proof of the head")
    return commit


def objects(name: str, ref: str = "main") -> list[dict]:
    return [o for o in paged(f"/repositories/{q(name)}/refs/{q(ref)}/objects/ls", presign="false")
            if o.get("path_type") == "object"]


def bucket_of(r: dict) -> tuple[str, str]:
    """(bucket, prefix) of a repository's storage namespace, e.g. s3://<bucket>/<p> -> ("<bucket>", "<p>")."""
    u = urllib.parse.urlparse(r["storage_namespace"])
    return u.netloc, u.path.lstrip("/")


def split_address(addr: str) -> tuple[str, str]:
    u = urllib.parse.urlparse(addr)          # s3://<bucket>/<key>
    return u.netloc, urllib.parse.unquote(u.path.lstrip("/"))


def metadata(name: str) -> dict:
    """F8: the metadata document must be a dict. None is accepted only for backward compatibility (an
    absent document reads as {}); a list, string or other non-dict JSON refuses — treating it as {} would
    silently drop every rotation proof."""
    doc = api("GET", f"/repositories/{q(name)}/metadata")
    if doc is None:
        return {}
    if not isinstance(doc, dict):
        sys.exit(f"REFUSED: the metadata of {name} is not a JSON object ({type(doc).__name__}); "
                 f"refusing to treat a malformed document as empty metadata")
    return doc


def set_metadata(name: str, values: dict) -> None:
    api("POST", f"/repositories/{q(name)}/metadata", {"metadata": values})


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                        aws_secret_access_key=os.environ["S3_SECRET_KEY"], region_name="us-east-1",
                        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5},
                                      max_pool_connections=16))


def mb(n: int) -> str:
    return f"{n / 1e6:,.1f} MB"


# ---------------------------------------------------------------- measure (the dry run shows this)
def measure(old: str) -> dict:
    r = repo(old)
    if r is None:
        sys.exit(f"REFUSED: repository {old} does not exist")
    bucket, prefix = bucket_of(r)
    objs = objects(old)
    by_top, bytes_top = Counter(), Counter()
    for o in objs:
        t = o["path"].split("/", 1)[0]
        by_top[t] += 1; bytes_top[t] += o["size_bytes"]
    copied = [o for o in objs if not o["path"].startswith(SKIP)]
    elsewhere = sorted({split_address(o["physical_address"])[0] for o in objs} - {bucket})
    # the whole bucket, as SeaweedFS sees it: objects of main + history no GC has freed yet + lakeFS metadata (_lakefs/)
    total = n_total = meta = 0
    for page in s3().get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            total += o["Size"]; n_total += 1
            if o["Key"].startswith((prefix + "/" if prefix else "") + "_lakefs/"):
                meta += o["Size"]
    branches = sum(1 for _ in paged(f"/repositories/{q(old)}/branches"))
    tags = [t["id"] for t in paged(f"/repositories/{q(old)}/tags")]
    print(f"repository {old}: storage namespace {r['storage_namespace']}, {branches} branches, {len(tags)} tags")
    print(f"  main: {len(objs)} objects, {mb(sum(o['size_bytes'] for o in objs))}")
    for t in sorted(by_top):
        print(f"    {t + '/':<18} {by_top[t]:>7} objects  {mb(bytes_top[t]):>12}")
    print(f"  TO COPY (main without _lakefs_actions/): {len(copied)} objects, {mb(sum(o['size_bytes'] for o in copied))}")
    print(f"  bucket {bucket}: {n_total} objects, {mb(total)} in all, of which lakeFS metadata (_lakefs/) {mb(meta)}")
    if elsewhere:
        print(f"  WARNING: main has objects outside its bucket ({', '.join(elsewhere)}): they are copied too")
    return {"objects": len(copied), "bytes": sum(o["size_bytes"] for o in copied), "bucket_bytes": total}


# ---------------------------------------------------------------- seed: main of old -> main of new
def archive_files(old: str, old_ref: str) -> dict[str, bytes]:
    """ADR-021 step 7: the traceability files of a rotation, as {path: bytes}, recomputed from the old repository.
    Shared by seed (which writes them under _archive/<old>/) and verify (which recomputes and compares them), so
    the two can never drift apart."""
    lines = [json.dumps({k: c.get(k) for k in ("id", "parents", "committer", "message", "creation_date", "metadata")},
                        ensure_ascii=False) for c in paged(f"/repositories/{q(old)}/refs/{q(old_ref)}/commits")]
    tags = {t["id"]: t["commit_id"] for t in paged(f"/repositories/{q(old)}/tags")}
    return {f"_archive/{old}/commits.jsonl": ("\n".join(lines) + "\n").encode(),
            f"_archive/{old}/tags.json": json.dumps(tags, indent=1, sort_keys=True).encode()}


def seed_record(old: str, new: str) -> dict | None:
    """The metadata of the seed commit that copied <old> main into <new> (rotation_from/rotation_from_commit),
    or None when <new> has no such commit. The commit is immutable evidence, unlike repository metadata."""
    for c in paged(f"/repositories/{q(new)}/refs/main/commits"):
        info = c.get("metadata")
        if isinstance(info, dict) and info.get("rotation_from") == old:
            return info
    return None


def assert_source_head(old: str, new: str, recorded: str, when: str) -> None:
    """Re-read the CURRENT head of <old> and require it to still be the commit <recorded> that the seed of
    <new> captured. main only moves forward, so a different head means the old repository advanced since the
    seed (the pause did not hold): refuse clearly instead of continuing the rotation on a stale copy. This
    check must not rely on the pause; it runs on the first execution too, not only on retries."""
    current = head(old)["id"]
    if current != recorded:
        sys.exit(f"REFUSED: main of {old} has advanced to {current[:16]} since {new} was seeded from "
                 f"{recorded[:16]} ({when}); the pause did not hold. {new} holds a stale copy: refusing to "
                 f"continue the rotation. Investigate what wrote to {old} while paused, then redo the seed "
                 f"into a fresh repository.")


def seed(old: str, new: str, workers: int = 8) -> None:
    ro, rn = repo(old), repo(new)
    if ro is None or rn is None:
        sys.exit(f"REFUSED: both repositories must exist ({old}: {ro is not None}, {new}: {rn is not None})")
    new_bucket, _ = bucket_of(rn)
    if bucket_of(ro)[0] == new_bucket:
        sys.exit(f"REFUSED: {old} and {new} share the bucket {new_bucket} (ADR-021: one bucket per repository)")
    have = objects(new)
    if [o for o in have if not o["path"].startswith(SKIP)]:
        info = seed_record(old, new)
        if info is not None:                  # an earlier --apply already seeded it and stopped later: only verify
            ref = info.get("rotation_from_commit", "")
            if not ref:
                sys.exit(f"REFUSED: the seed commit of {new} names rotation_from={old} but no rotation_from_commit")
            assert_source_head(old, new, ref, "retry of an earlier seed")
            print(f"seed: {new} was already seeded from {old} at {ref[:16]} (earlier run): verifying only")
            verify(old, ref, new)
            return
        sys.exit(f"REFUSED: main of {new} is not empty ({len(have)} objects): a seed goes only into a new repository")
    old_head = head(old)                 # R1: same validated schema as status; never raw ["results"][0]
    print(f"seed: main of {old} at {old_head['id'][:16]} ({datetime.fromtimestamp(old_head['creation_date'], UTC):%Y-%m-%d %H:%M} UTC)")
    started = time.monotonic()
    src = [o for o in objects(old, old_head["id"]) if not o["path"].startswith(SKIP)]     # a fixed commit, not a moving main
    print(f"  listed {len(src)} objects in {time.monotonic() - started:.1f} s")
    if api("GET", f"/repositories/{q(new)}/branches/{SEED}", ok404=True) is not None:
        api("DELETE", f"/repositories/{q(new)}/branches/{SEED}")      # a seed that died half-way: start again
    api("POST", f"/repositories/{q(new)}/branches", {"name": SEED, "source": "main"})
    client = s3()

    def one(o: dict) -> tuple[str, int]:
        path = o["path"]
        src_bucket, src_key = split_address(o["physical_address"])
        loc = api("GET", f"/repositories/{q(new)}/branches/{SEED}/staging/backing", path=path, presign="false")
        dst_bucket, dst_key = split_address(loc["physical_address"])
        if dst_bucket != new_bucket:
            raise RuntimeError(f"lakeFS gave an address outside {new_bucket}: {loc['physical_address']}")
        res = client.copy_object(Bucket=dst_bucket, Key=dst_key, CopySource={"Bucket": src_bucket, "Key": src_key},
                                 MetadataDirective="COPY")
        etag = res["CopyObjectResult"]["ETag"].strip('"')
        if "-" not in o["checksum"] and etag != o["checksum"]:
            raise RuntimeError(f"{path}: copy has ETag {etag}, lakeFS recorded {o['checksum']}")
        size = client.head_object(Bucket=dst_bucket, Key=dst_key)["ContentLength"]
        if size != o["size_bytes"]:
            raise RuntimeError(f"{path}: copy has {size} bytes, lakeFS recorded {o['size_bytes']}")
        meta = {"staging": loc, "checksum": o["checksum"], "size_bytes": o["size_bytes"],
                "user_metadata": o.get("metadata") or {}}
        if o.get("content_type"):
            meta["content_type"] = o["content_type"]
        api("PUT", f"/repositories/{q(new)}/branches/{SEED}/staging/backing", meta, path=path)
        return path, o["size_bytes"]

    done = moved = 0
    t0 = time.monotonic()
    with ThreadPoolExecutor(workers) as pool:
        for _, size in pool.map(one, src):
            done += 1; moved += size
            if done % 500 == 0 or done == len(src):
                rate = done / max(time.monotonic() - t0, 0.001)
                print(f"  copied {done}/{len(src)} ({mb(moved)}), {rate:.0f} objects/s", flush=True)
    copy_s = time.monotonic() - t0

    # ADR-021 step 7: what traceability needs from the old repository, as plain files in the new one
    t1 = time.monotonic()
    archive = archive_files(old, old_head["id"])
    for path, data in archive.items():
        api("POST", f"/repositories/{q(new)}/branches/{SEED}/objects", raw=data, path=path)
    n_commits = archive[f"_archive/{old}/commits.jsonl"].count(b"\n")
    n_tags = len(json.loads(archive[f"_archive/{old}/tags.json"]))
    print(f"  archive: {n_commits} commits of main and {n_tags} tags of {old} in _archive/{old}/ "
          f"({time.monotonic() - t1:.1f} s)")
    # First execution, not only the retry: the copy above took minutes, so re-read the CURRENT head of the
    # source immediately before recording the seed commit and merging. If main of <old> moved, the copy is
    # stale and the rotation must stop here, before anything is committed into <new>.
    assert_source_head(old, new, old_head["id"], "before the seed commit and merge")
    info = {"rotation_from": old, "rotation_from_commit": old_head["id"], "objects": str(len(src)), "bytes": str(moved)}
    api("POST", f"/repositories/{q(new)}/branches/{SEED}/commits",
        {"message": f"rotation: state of {old} main ({old_head['id'][:12]})", "metadata": info})
    merged = api("POST", f"/repositories/{q(new)}/refs/{SEED}/merge/main",
                 {"message": f"rotation: state of {old} main", "metadata": info})
    api("DELETE", f"/repositories/{q(new)}/branches/{SEED}")
    print(f"  seed merged into main of {new}: {merged.get('reference', '')[:16]}")
    verify(old, old_head["id"], new)
    # ...and once more at the end of the seed: the head of the source must still be the recorded commit.
    assert_source_head(old, new, old_head["id"], "after the seed")
    print(f"seed done: {len(src)} objects, {mb(moved)}, copy {copy_s:.1f} s, total {time.monotonic() - started:.1f} s")


def verify(old: str, old_ref: str, new: str) -> None:
    """Every object of the old main is on the new main with the same checksum and size. That includes the
    _archive/<older>/ of EARLIER rotations, which the seed copied like any other object (ignoring all of _archive/
    on the new side broke B->C: the archive of A is ordinary payload in B and must arrive in C). The only paths
    allowed to exist solely in the new repository are this rotation's own _archive/<old>/; it is verified, not
    ignored: the file set must be exactly {commits.jsonl, tags.json} and each file's bytes are recomputed from the
    old repository (archive_files) and compared."""
    a = {o["path"]: (o["checksum"], o["size_bytes"]) for o in objects(old, old_ref) if not o["path"].startswith(SKIP)}
    prefix = f"_archive/{old}/"
    listed = {o["path"]: o for o in objects(new) if not o["path"].startswith(SKIP)}
    b = {p: (o["checksum"], o["size_bytes"]) for p, o in listed.items() if not p.startswith(prefix)}
    fresh = {p: o for p, o in listed.items() if p.startswith(prefix)}
    missing = sorted(set(a) - set(b)); extra = sorted(set(b) - set(a))
    differ = sorted(p for p in set(a) & set(b) if a[p] != b[p])
    expected = archive_files(old, old_ref)
    arc_missing = sorted(set(expected) - set(fresh))
    arc_extra = sorted(set(fresh) - set(expected))
    arc_differ = []
    for p in sorted(set(expected) & set(fresh)):
        want = expected[p]
        if fresh[p]["size_bytes"] != len(want):
            arc_differ.append(p); continue
        got = api("GET", f"/repositories/{q(new)}/refs/main/objects", path=p)
        # F11: compare RAW BYTES only. Re-serializing a JSON response (json.dumps of the parsed body)
        # could mask a byte-level difference (key order, whitespace, encoding) — the archive files are
        # evidence and must match byte-exact, not just semantically.
        if isinstance(got, (dict, list)):
            arc_differ.append(p)     # served as parsed JSON: the raw bytes are unavailable -> cannot prove
            continue
        if got != want:
            arc_differ.append(p)
    print(f"  verify: {len(a)} in {old}, {len(b)} in {new} (+{len(fresh)} files of _archive/{old}/): "
          f"missing {len(missing)}, extra {len(extra)}, different {len(differ)}, archive missing {len(arc_missing)}, "
          f"archive extra {len(arc_extra)}, archive different {len(arc_differ)}")
    bad = missing + extra + differ + arc_missing + arc_extra + arc_differ
    if bad:
        for p in bad[:10]:
            print("   ", p)
        sys.exit("VERIFY FAILED")


# ---------------------------------------------------------------- start-up release and LATEST_STABLE
def bootstrap(old: str, new: str) -> None:
    """The release the old LATEST_STABLE pointed at (or, without one, the newest release of the old repository) gets
    its tag again in the new repository, ON THE SAME NAME: its manifest came with the copy, and the hook
    release_pre_create_tag checks manifest, G3 and checksums against what is now in the new main. Then LATEST_STABLE
    must name it: if the copied pointer already does, nothing to do; else it is written by a merge (the hook
    release_pointer_pre_merge accepts only an existing release whose G3 did not fail)."""
    import re
    release_tag = re.compile(r"^gold-v\d+\.\d+\.\d+_\d{12}$")
    def pointer(name):
        try:
            return json.loads(api("GET", f"/repositories/{q(name)}/refs/main/objects", path=POINTER))
        except ApiError as e:
            if e.code == 404:
                return None
            raise
    old_ptr = pointer(old)
    old_releases = sorted((t["id"] for t in paged(f"/repositories/{q(old)}/tags") if release_tag.match(t["id"])),
                          key=lambda t: (t.rsplit("_", 1)[1], t))
    if old_ptr and old_ptr.get("release"):
        tag, why = old_ptr["release"], f"the old LATEST_STABLE ({'frozen' if old_ptr.get('frozen') else 'not frozen'})"
    elif old_releases:
        tag, why = old_releases[-1], "the newest release (the old repository had no LATEST_STABLE)"
    else:
        sys.exit(f"REFUSED: {old} has no release and no LATEST_STABLE: nothing to start from")
    print(f"start-up release: {tag} ({why})")
    manifest = json.loads(api("GET", f"/repositories/{q(new)}/refs/main/objects", path=f"_releases/{tag}/manifest.json"))
    print(f"  manifest in {new}: day {manifest['covers']['day']}, G3 {manifest['gates']['g3']}")
    if api("GET", f"/repositories/{q(new)}/tags/{q(tag)}", ok404=True) is None:
        t0 = time.monotonic()
        api("POST", f"/repositories/{q(new)}/tags", {"id": tag, "ref": "main"})
        print(f"  tag {tag} created on main of {new} (hook release_pre_create_tag passed, {time.monotonic() - t0:.1f} s)")
    else:
        print(f"  tag {tag} already in {new}")
    new_ptr = pointer(new)
    if new_ptr and new_ptr.get("release") == tag:
        print(f"  LATEST_STABLE of {new} already names {tag} (copied from {old})")
    else:
        body = {"release": tag, "set_at": _fmt(now_utc()),
                "reason": f"release de arranque da rotacao {old} -> {new}"}
        if old_ptr and old_ptr.get("frozen"):
            body["frozen"] = True
        branch = f"pointer-rotation-{int(time.time())}"
        api("POST", f"/repositories/{q(new)}/branches", {"name": branch, "source": "main"})
        try:
            api("POST", f"/repositories/{q(new)}/branches/{branch}/objects",
                raw=json.dumps(body, ensure_ascii=False, sort_keys=True).encode(), path=POINTER)
            meta = {"release": tag, "reason": body["reason"], "frozen": str(bool(body.get("frozen"))).lower()}
            api("POST", f"/repositories/{q(new)}/branches/{branch}/commits", {"message": f"LATEST_STABLE -> {tag}", "metadata": meta})
            api("POST", f"/repositories/{q(new)}/refs/{branch}/merge/main", {"message": f"LATEST_STABLE -> {tag}", "metadata": meta})
        finally:
            api("DELETE", f"/repositories/{q(new)}/branches/{branch}", ok404=True)
        print(f"  LATEST_STABLE of {new} -> {tag} (merged; hook release_pointer_pre_merge passed)")
    old_repo = repo(old)
    if old_repo is None:
        sys.exit(f"REFUSED: {old} does not exist; cannot record the rotation source bucket")
    old_bucket = bucket_of(old_repo)[0]
    existing = metadata(new)
    same_rotation = existing.get("rotation_from") == old
    if same_rotation and existing.get("rotation_old_bucket") not in (None, "", old_bucket):
        sys.exit(f"REFUSED: source bucket changed during rotation {old} -> {new}")
    rotation_id = existing.get("rotation_id", "") if same_rotation else ""
    started = existing.get("rotation_started_at", "") if same_rotation else ""
    now = now_utc()
    if not rotation_id:
        rotation_id = now.strftime("%Y%m%dT%H%M%S.%fZ")  # unique per rotation, preserved by retries
    if not started:
        started = _fmt(now)
    set_metadata(new, {"rotation_from": old, "rotation_id": rotation_id, "rotation_started_at": started,
                       "rotation_bootstrap_release": tag, "rotation_old_bucket": old_bucket})


# ---------------------------------------------------------------- the old repository: read-only, then deleted
RESTRICTIVE = [{"pattern": "*"}]


def _fmt(dt: datetime) -> str:
    """F10: format a UTC timestamp preserving MICROSECONDS when present (a DNB of read_only_at+30d must not
    be truncated to whole seconds, or the boundary comparison loses up to 999ms). When microsecond==0 the
    format stays "%Y-%m-%dT%H:%M:%SZ" for backward compatibility with already-recorded timestamps."""
    dt = dt.astimezone(UTC)
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _require_main_default(repo_doc: dict | None, name: str) -> None:
    """The rotation only ever freezes/deletes the repository whose default branch is main: every check above
    reads refs/main. A repository whose default branch is not main refuses, in Python AND in the shell."""
    if repo_doc is None:
        sys.exit(f"REFUSED: repository {name} does not exist")
    default = repo_doc.get("default_branch")
    if default != "main":
        sys.exit(f"REFUSED: repository {name} has default_branch={default!r}, expected 'main'; "
                 f"the rotation only handles repositories whose default branch is main")


def read_only(old: str, new: str) -> None:
    if old == new:
        sys.exit(f"REFUSED: old and new are the same repository ({old}); a rotation needs two distinct repositories")
    rules, etag = get_branch_protection(old)     # rules + ETag of the SAME response; absent ETag refuses here
    meta = metadata(old)
    new_meta = metadata(new)
    old_repo, new_repo = repo(old), repo(new)
    _require_main_default(old_repo, old)
    _require_main_default(new_repo, new)
    rotation_id = new_meta.get("rotation_id", "")
    if new_meta.get("rotation_from") != old or not rotation_id:
        sys.exit(f"REFUSED: {new} has no current rotation_id for {old} -> {new}")
    source_bucket = bucket_of(old_repo)[0]
    if new_meta.get("rotation_old_bucket") != source_bucket:
        sys.exit(f"REFUSED: {new} does not prove source bucket {source_bucket}")
    new_head = head(new)["id"]
    new_bucket = bucket_of(new_repo)[0]
    if meta.get("rotated_to") not in (None, "", new):
        sys.exit(f"REFUSED: {old} is already rotated to {meta['rotated_to']}, not {new}")
    # Immediately before the FIRST write, re-prove the source head on the first execution too (seed's retry
    # path checks it as well): main of <old> must still be the exact commit the seed of <new> recorded.
    # main only moves forward, so a different head means the pause did not hold and <new> holds a stale copy.
    record = seed_record(old, new)
    if not record or not record.get("rotation_from_commit"):
        sys.exit(f"REFUSED: {new} has no seed commit recording rotation_from={old} with a rotation_from_commit; "
                 f"cannot prove {old} did not advance since the seed, refusing to make it read-only")
    assert_source_head(old, new, record["rotation_from_commit"], "immediately before read-only")
    # Save original protection AND the destination baseline BEFORE the first PUT. The ID scopes every later
    # resume/undo check to THIS rotation; a retry must prove the same ID, head and bucket.
    # F3: the baseline ALSO records rotation_protection_etag — the ETag of the GET that read the rules being
    # saved. After a 412 (stale ETag), a retry does a FRESH GET whose ETag will differ if the protection
    # changed since the baseline was recorded. Comparing the two detects the change and refuses BEFORE the
    # PUT, instead of silently overwriting rotation_previous_protection with rules read under a new ETag.
    expected = {"rotation_new_head": new_head, "rotation_new_bucket": new_bucket, "rotation_id": rotation_id,
                "rotation_protection_etag": etag}
    baseline_keys = {"rotation_previous_protection", *expected.keys()}
    present = baseline_keys & meta.keys()
    # In A->B->C, B still carries only the identity of the rotation where it was the DESTINATION. That is not an
    # incomplete B->C baseline: replace that historical ID and record a fresh baseline. Any other partial/complete
    # baseline remains fail-closed, because it could be a crashed retry or a repository with an ambiguous history.
    historical_destination = (present == {"rotation_id"} and meta.get("rotation_id") != rotation_id
                              and bool(meta.get("rotation_from")) and not meta.get("rotation_state")
                              and not meta.get("rotated_to"))
    if present and not historical_destination:
        if present != baseline_keys:
            sys.exit(f"REFUSED: incomplete rotation baseline in {old}: {sorted(present)}")
        if any(meta[key] != value for key, value in expected.items()):
            # F3: distinguish an ETag mismatch (the protection changed since the baseline — possibly a
            # crashed retry whose PUT applied) from an identity mismatch. Both refuse; neither overwrites
            # the baseline. The operator must investigate and recover manually.
            if meta.get("rotation_protection_etag") != etag:
                sys.exit(f"REFUSED: the branch protection of {old} changed since the rotation baseline was "
                         f"recorded (baseline ETag {meta.get('rotation_protection_etag')!r}, fresh GET ETag "
                         f"{etag!r}). A previous PUT may have applied before crashing, or someone changed the "
                         f"protection manually. The baseline is NOT overwritten. Investigate the current "
                         f"protection of {old} and recover manually before retrying.")
            sys.exit(f"REFUSED: {new} changed since the recorded rotation baseline; refusing retry")
    else:
        set_metadata(old, {"rotation_previous_protection": json.dumps(rules), **expected})
    # Retention timestamps: a retry VALIDATES the recorded ones instead of reusing them blindly. read_only_at
    # exists only after the restrictive protection was verified effective (below); delete_not_before is
    # EXACTLY read_only_at + 30 days, never rotation_started_at + 30 (the seed can take hours).
    same_rotation = meta.get("rotation_id") == rotation_id
    read_only_at = meta.get("read_only_at", "") if same_rotation else ""
    delete_not_before = meta.get("delete_not_before", "") if same_rotation else ""
    if read_only_at or delete_not_before:
        ro_at = parse_ts(read_only_at, f"read_only_at of {old}")
        dnb = parse_ts(delete_not_before, f"delete_not_before of {old}")
        if dnb != ro_at + timedelta(days=READ_ONLY_DAYS):
            sys.exit(f"REFUSED: delete_not_before {delete_not_before} is not read_only_at {read_only_at} "
                     f"+ {READ_ONLY_DAYS} days; refusing to reuse inconsistent retention timestamps")
        if meta.get("rotated_at") and parse_ts(meta["rotated_at"], f"rotated_at of {old}") != ro_at:
            sys.exit(f"REFUSED: rotated_at {meta['rotated_at']} differs from read_only_at {read_only_at}")
    # Conditional PUT with the ETag of the GET above. A 412 propagates (no retry, no metadata afterwards).
    put_branch_protection(old, RESTRICTIVE, etag)
    # Read-back: prove the EFFECTIVE protection is exactly the restrictive one before recording any state.
    effective, _ = get_branch_protection(old)
    if effective != RESTRICTIVE:
        sys.exit(f"REFUSED: after the PUT, the effective branch protection of {old} is {effective!r}, not "
                 f"exactly {RESTRICTIVE!r}; refusing to record read-only state over an unverified protection")
    # Re-prove the source head in the window between the protection PUT and the state metadata. If main of
    # <old> advanced there, the restrictive protection STAYS applied (writes are never reopened) and the
    # rotation refuses loudly instead of recording read-only over a moved source.
    current = head(old)["id"]
    if current != record["rotation_from_commit"]:
        sys.exit(f"REFUSED: main of {old} advanced to {current[:16]} between the branch-protection PUT and the "
                 f"read-only metadata (seeded from {record['rotation_from_commit'][:16]}). The restrictive "
                 f"protection (pattern *) STAYS applied — writes are NOT reopened. {new} holds a stale copy: "
                 f"investigate what wrote to {old} while paused, then redo the seed into a fresh repository.")
    # Item 8: read_only_at is the VERIFIED read-only transition time — captured FRESH after the protection
    # read-back AND the source-head re-check, never at function entry (the PUT+GET can take seconds).
    if not read_only_at:
        verified_at = now_utc()
        read_only_at = _fmt(verified_at)
        delete_not_before = _fmt(verified_at + timedelta(days=READ_ONLY_DAYS))
    # F18: re-read new_meta/head/repo IMMEDIATELY BEFORE the first state write. The entry-time reads could
    # be stale after the PUT/GET window: if rotation_id, head or bucket changed, refuse rather than record
    # a baseline/proof against a destination that moved.
    fresh_new_meta = metadata(new)
    fresh_new_head = head(new)["id"]
    fresh_new_repo = repo(new)
    if fresh_new_repo is None:
        sys.exit(f"REFUSED: {new} disappeared before the read-only state write")
    if fresh_new_meta.get("rotation_id") != rotation_id:
        sys.exit(f"REFUSED: {new} rotation_id changed from {rotation_id!r} to "
                 f"{fresh_new_meta.get('rotation_id')!r} during read-only; refusing to record state")
    if fresh_new_head != new_head:
        sys.exit(f"REFUSED: {new} main moved from {new_head[:16]} to {fresh_new_head[:16]} during read-only; "
                 f"refusing to record state over a moved destination")
    if bucket_of(fresh_new_repo)[0] != new_bucket:
        sys.exit(f"REFUSED: {new} storage bucket changed during read-only; refusing to record state")
    # Item 16: the destination proof carries an explicit rotation_read_only_id == rotation_id, so the
    # timestamps are semantically linked to THIS rotation, not just floating values in mutable metadata.
    proof = {"rotation_read_only_id": rotation_id,
             "rotation_read_only_at": read_only_at,
             "rotation_delete_not_before": delete_not_before}
    # Item 10: validate the destination proof BEFORE the first STATE write on OLD. A mismatched pre-existing
    # proof refuses here, while OLD is not yet recorded read-only. Uses the SAME fresh_new_meta read by F18
    # above (no write happened between the two checks).
    existing_proof = {k: fresh_new_meta.get(k, "") for k in proof}
    if any(existing_proof.values()) and existing_proof != proof:
        sys.exit(f"REFUSED: {new} already records a different read-only proof {existing_proof} for this "
                 f"rotation; refusing to overwrite it with {proof}. OLD state was NOT changed.")
    # First STATE write: OLD becomes read-only. After this point the restrictive protection and the state
    # are both in place; the destination proof write below is the second step of an explicit two-repository
    # sequence (NOT atomic across repositories — documented in the runbook).
    set_metadata(old, {"rotation_state": "read-only", "rotated_to": new,
                       "rotated_at": read_only_at, "read_only_at": read_only_at,
                       "delete_not_before": delete_not_before})
    if not any(existing_proof.values()):
        try:
            set_metadata(new, proof)
        except Exception as e:
            sys.exit(f"CRITICAL: {old} is read-only (rotation_state recorded) but writing the destination "
                     f"proof to {new} failed: {e}. The rotation is INCONSISTENT: {new} lacks "
                     f"rotation_read_only_id/at/delete_not_before for rotation_id={rotation_id}. "
                     f"Do NOT resume or delete. Re-run read-only {old} {new} to retry the proof write "
                     f"(it is idempotent), or write the proof manually: {proof}")
    print(f"{old}: every branch protected (pattern *: no writes, no commits on any branch, verified by read-back); "
          f"rotation_id={rotation_id}, read_only_at={read_only_at}, delete_not_before={delete_not_before}")


def source_head(old: str, new: str) -> None:
    """Re-prove, immediately before deleting <old>, that main of <old> is still exactly the commit the seed of
    <new> recorded: the read-only protection must have kept the source frozen for the whole 30 days. Called by
    lakefs-rotate.sh delete-old between the confirmation and the DELETE (skip when <old> is already absent)."""
    if old == new:
        sys.exit(f"REFUSED: old and new are the same repository ({old}); refusing the source-head proof")
    record = seed_record(old, new)
    if not record or not record.get("rotation_from_commit"):
        sys.exit(f"REFUSED: {new} has no seed commit recording rotation_from={old} with a rotation_from_commit; "
                 f"cannot prove {old} stayed frozen since the seed, refusing the delete")
    assert_source_head(old, new, record["rotation_from_commit"], "immediately before the delete")
    print(f"{old}: main still at the seeded commit {record['rotation_from_commit'][:16]}")


def resume_precondition(old: str, new: str) -> dict:
    """Prove the destination before the first unpause; allow an explicit retry after a partial resume."""
    if old == new:
        sys.exit(f"REFUSED: old and new are the same repository ({old}); refusing the resume precondition")
    meta = metadata(old)
    destination_meta = metadata(new)
    rotation_id = meta.get("rotation_id", "")
    bad = []
    if meta.get("rotation_state") != "read-only" or meta.get("rotated_to") != new:
        bad.append(f"{old} is not the read-only source of a rotation to {new}")
    if not rotation_id or destination_meta.get("rotation_id") != rotation_id \
            or destination_meta.get("rotation_from") != old:
        bad.append(f"{old} and {new} do not share the current rotation_id")
    baseline = meta.get("rotation_new_head", "")
    bucket = meta.get("rotation_new_bucket", "")
    if not baseline or not bucket:
        bad.append("rotation_new_head/rotation_new_bucket are absent")
    # The retention timestamps must be present and consistent BEFORE resume: resume is the point of no
    # return (undo becomes forbidden), so a rotation without a provable read_only_at/DNB must not resume.
    ro_at = dnb = None
    try:
        ro_at = parse_ts(meta.get("read_only_at", ""), f"read_only_at of {old}")
        dnb = parse_ts(meta.get("delete_not_before", ""), f"delete_not_before of {old}")
        if dnb != ro_at + timedelta(days=READ_ONLY_DAYS):
            bad.append(f"delete_not_before is not read_only_at + {READ_ONLY_DAYS} days")
    except SystemExit as e:
        bad.append(str(e.code))
    # Item 9: the destination proof is REQUIRED, not optional. BOTH exact values plus the explicit
    # rotation_read_only_id must be present in NEW and match OLD/rotation_id exactly. Missing (None/"")
    # refuses — there is no "accept absent" path and no automatic repair.
    if destination_meta.get("rotation_read_only_id") != rotation_id:
        bad.append(f"{new} has rotation_read_only_id={destination_meta.get('rotation_read_only_id')!r}, "
                   f"expected {rotation_id!r}: the destination proof is missing or linked to another rotation")
    if destination_meta.get("rotation_read_only_at") != meta.get("read_only_at"):
        bad.append(f"{new} has rotation_read_only_at={destination_meta.get('rotation_read_only_at')!r}, "
                   f"expected exactly {meta.get('read_only_at')!r} (missing or mismatched destination proof)")
    if destination_meta.get("rotation_delete_not_before") != meta.get("delete_not_before"):
        bad.append(f"{new} has rotation_delete_not_before={destination_meta.get('rotation_delete_not_before')!r}, "
                   f"expected exactly {meta.get('delete_not_before')!r} (missing or mismatched destination proof)")
    # Item 9: default_branch=='main' on BOTH source and destination.
    source = repo(old)
    if source is None:
        bad.append(f"source repository {old} does not exist")
    elif source.get("default_branch") != "main":
        bad.append(f"source repository {old} has default_branch={source.get('default_branch')!r}, expected 'main'")
    destination = repo(new)
    if destination is None:
        bad.append(f"destination repository {new} does not exist")
    elif destination.get("default_branch") != "main":
        bad.append(f"destination repository {new} has default_branch={destination.get('default_branch')!r}, expected 'main'")
    resumed = bool(rotation_id) and meta.get("rotation_resume_id") == rotation_id
    if resumed and not meta.get("rotation_resumed_at"):
        bad.append("current rotation has rotation_resume_id but no rotation_resumed_at")
    if resumed and meta.get("rotation_resumed_at"):
        try:
            resumed_at = parse_ts(meta["rotation_resumed_at"], "rotation_resumed_at")
            if ro_at is not None and resumed_at < ro_at:
                bad.append("rotation_resumed_at is before read_only_at: resume cannot precede read-only")
        except SystemExit as e:
            bad.append(str(e.code))
    if not bad:
        if bucket_of(destination)[0] != bucket:
            bad.append(f"{new} is not in the recorded bucket {bucket}")
        # Only a resume marked with THIS rotation_id relaxes the head check on retry. A timestamp left by an
        # earlier A->B rotation is historical and cannot authorize B->C.
        if not resumed and head(new)["id"] != baseline:
            bad.append(f"{new} main moved before the first resume (expected {baseline})")
    if bad:
        for message in bad:
            print(f"REFUSED: {message}", file=sys.stderr)
        raise SystemExit(1)
    return meta


def resume_check(old: str, new: str) -> None:
    resume_precondition(old, new)
    print(f"{new}: destination, bucket and rotation state verified")


def mark_resumed(old: str, new: str) -> None:
    """Record the point after which undo-read-only is forbidden, even if resume later fails.
    Item 11: send ONLY the marker deltas (rotation_resume_id, rotation_resumed_at), never a full metadata
    snapshot {**meta}: a snapshot read at T0 and written at T1 would overwrite concurrent metadata changes
    made between the read and the write."""
    meta = resume_precondition(old, new)
    rotation_id = meta["rotation_id"]
    current_resume = meta.get("rotation_resume_id") == rotation_id
    stamp = meta.get("rotation_resumed_at") if current_resume else _fmt(now_utc())
    delta = {"rotation_resume_id": rotation_id, "rotation_resumed_at": stamp}
    if not current_resume:
        set_metadata(old, delta)
    new_meta = metadata(new)                 # independent evidence if old was deleted and only bucket removal remains
    if new_meta.get("rotation_resume_id") != rotation_id or new_meta.get("rotation_resumed_at") != stamp:
        set_metadata(new, delta)
    print(f"{old}: resume {rotation_id} recorded; undo-read-only is no longer allowed")


def parse_protection(raw) -> list:
    """The branch-protection rules saved before the rotation. Raises ValueError with the reason when the value is
    absent or malformed: undo restores EXACTLY what was there, so it must never fall back to a guessed rule (the
    old default '[{"pattern": "main"}]' could silently reopen a repository whose real protection was different).
    Every repository this platform creates is born with main protected (scripts/lakefs-repo.sh), so an empty list
    is impossible metadata too and is refused.
    F14: STRICT schema — each rule must be an object with EXACTLY the key "pattern" (a non-empty string). Extra
    keys refuse: if the real lakeFS API returns additional fields, they must be added here deliberately after
    documenting their semantics, never silently passed through (an unknown field could change the restored
    protection's meaning)."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("absent")
    try:
        rules = json.loads(raw)
    except ValueError:
        raise ValueError("not valid JSON") from None
    if not isinstance(rules, list) or not rules:
        raise ValueError('not a non-empty list of {"pattern": ...} rules')
    for r in rules:
        if not isinstance(r, dict) or set(r.keys()) != {"pattern"} \
                or not isinstance(r["pattern"], str) or not r["pattern"]:
            raise ValueError('not a non-empty list of {"pattern": ...} rules (strict schema: only the '
                             '"pattern" key is allowed; extra keys refuse)')
    return rules


def undo_precondition(old: str) -> str:
    """Return the new repository only if going back is still provably safe for THIS rotation."""
    meta = metadata(old)
    new = meta.get("rotated_to", "")
    if new and new == old:
        sys.exit(f"REFUSED: {old} records rotated_to={new}, the same repository; refusing the undo precondition")
    rotation_id = meta.get("rotation_id", "")
    bad = []
    if meta.get("rotation_state") != "read-only" or not new or not rotation_id:
        bad.append(f"{old} has no active read-only rotation with a rotation_id")
    if rotation_id and meta.get("rotation_resume_id") == rotation_id:
        bad.append(f"resume {rotation_id} already started; fix forward, do not reopen {old}")
    baseline = meta.get("rotation_new_head", "")
    bucket = meta.get("rotation_new_bucket", "")
    if not baseline or not bucket:
        bad.append("rotation_new_head/rotation_new_bucket are absent")
    try:
        parse_protection(meta.get("rotation_previous_protection"))
    except ValueError as why:
        bad.append(f"rotation_previous_protection is {why}; undo must restore a provable protection, not a guess")
    if new and rotation_id and metadata(new).get("rotation_id") != rotation_id:
        bad.append(f"{new} does not share rotation_id {rotation_id}")
    destination = repo(new) if new and not bad else None
    if new and not bad and destination is None:
        bad.append(f"destination repository {new} does not exist")
    if not bad:
        if bucket_of(destination)[0] != bucket:
            bad.append(f"{new} is not in the recorded bucket {bucket}")
        if head(new)["id"] != baseline:
            bad.append(f"{new} main moved from the recorded rotation head {baseline}")
    if bad:
        for message in bad:
            print(f"REFUSED: {message}", file=sys.stderr)
        raise SystemExit(1)
    return new


def undo_check(old: str) -> None:
    print(undo_precondition(old))


def writable(old: str) -> None:
    """UNDO read-only (only the local drill). Restores the exact saved protection via a conditional PUT,
    then removes the rotation metadata from OLD and — F12 — the read-only PROOF keys from NEW.
    F12: only the three proof keys written by read_only (rotation_read_only_id/at/delete_not_before) are
    cleaned on NEW, never a blanket prefix match that could drop unrelated metadata. A failure to clean
    NEW is EXPLICIT (CRITICAL), not silent: the operator must finish the cleanup manually."""
    new = undo_precondition(old)           # repeats every check, including rotation_previous_protection
    meta = metadata(old)
    try:
        prev = parse_protection(meta.get("rotation_previous_protection"))
    except ValueError as why:
        sys.exit(f"REFUSED: rotation_previous_protection of {old} is {why}; refusing to guess the protection")
    # Fresh GET immediately before the PUT: the ETag must scope the rules this PUT writes, and a 412
    # (concurrent change since the GET) propagates without retry and without the metadata delete below.
    _, etag = get_branch_protection(old)
    put_branch_protection(old, prev, etag)
    keys = [k for k in meta if k.startswith("rotat") or k in ("delete_not_before", "read_only_at")]
    if keys:
        api("DELETE", f"/repositories/{q(old)}/metadata", {"keys": keys})
    # F12: clean ONLY the read-only proof keys on NEW (the destination), after the undo succeeded on OLD.
    proof_keys = ["rotation_read_only_id", "rotation_read_only_at", "rotation_delete_not_before"]
    new_meta = metadata(new)
    present_proof = [k for k in proof_keys if k in new_meta]
    if present_proof:
        try:
            api("DELETE", f"/repositories/{q(new)}/metadata", {"keys": present_proof})
        except Exception as e:
            sys.exit(f"CRITICAL: {old} was made writable and its rotation metadata removed, but cleaning the "
                     f"read-only proof {present_proof} from {new} failed: {e}. Finish the cleanup manually: "
                     f"DELETE /repositories/{new}/metadata with keys {present_proof}. Do NOT start a new "
                     f"rotation from {new} until the stale proof is removed.")
    print(f"{old}: protection back to {prev} (If-Match conditional PUT); rotation metadata removed "
          f"({', '.join(keys) or 'none'})" +
          (f"; read-only proof removed from {new} ({', '.join(present_proof)})" if present_proof else ""))


def bucket_exists(name: str) -> None:
    """Print exactly true/false from the structured S3 API; SDK errors propagate non-zero."""
    buckets = s3().list_buckets().get("Buckets", [])
    print("true" if any(bucket.get("Name") == name for bucket in buckets) else "false")


def bucket_others(old: str, bucket: str, exclude: str = "") -> None:
    """List every repository in bucket, following lakeFS pagination (deletion precondition).
    <exclude> is an EXPLICIT space-separated list of repository IDs to leave out; the caller decides exactly
    who is excluded (normal delete: only OLD, before its DELETE; after OLD is 404 and for --bucket-only:
    NOBODY, so a recreated OLD or a late-sharing repository is detected). There is no implicit exclusion:
    passing nothing excludes nothing.
    F7/F17: every listed repository must be a dict with a string id and storage_namespace (a malformed entry
    refuses, never silently skipped), and the bucket comparison uses the URL HOSTNAME (without port), not
    netloc — s3://bucket:9000/path and s3://bucket/path are the SAME bucket."""
    skip = set(exclude.split()) if exclude else set()
    others = []
    for r in paged("/repositories"):
        if not isinstance(r, dict) or not isinstance(r.get("id"), str) or not isinstance(r.get("storage_namespace"), str):
            sys.exit(f"REFUSED: the repository listing returned a malformed entry ({r!r}); "
                     f"a partial listing cannot prove the bucket is empty")
        if r["id"] in skip:
            continue
        host = urllib.parse.urlparse(r["storage_namespace"]).hostname or ""
        if host == bucket:
            others.append(r["id"])
    print(" ".join(others))


def check_retention(old: str, new: str, old_meta: dict, new_meta: dict, old_present: bool) -> None:
    """Fail-closed validation of the retention proof before ANY delete (normal or --bucket-only).
    Requires, when applicable:
      - ONE rotation_id shared by OLD and NEW (OLD present) or recorded in NEW alone (--bucket-only);
      - read_only_at present, timezone-aware, and delete_not_before EXACTLY read_only_at + 30 days
        (rotation_started_at + 30 days is NEVER accepted: the seed can take hours and --bucket-only must
        not inherit it);
      - Item 16: when OLD is present, NEW's destination proof (rotation_read_only_id/at/delete_not_before)
        must match OLD's read_only_at/delete_not_before and the shared rotation_id EXACTLY — normal delete
        never accepts missing/mismatched destination proof;
      - resume markers consistent with the same rotation_id, and rotation_resumed_at >= read_only_at
        (a resume cannot precede the read-only it resumes);
      - now >= delete_not_before (the 30 days are over).
    An old rotation without this proof refuses --bucket-only; there is no unsafe fallback."""
    bad = []
    rotation_id = new_meta.get("rotation_id", "")
    if not rotation_id:
        bad.append(f"{new} has no rotation_id; the retention proof is absent")
    if old_present:
        if old_meta.get("rotation_id") != rotation_id:
            bad.append(f"{old} and {new} do not share rotation_id {rotation_id!r}")
        if old_meta.get("rotation_state") != "read-only" or old_meta.get("rotated_to") != new:
            bad.append(f"{old} is not the read-only source of the rotation to {new}")
        ro_text = old_meta.get("read_only_at", "")
        dnb_text = old_meta.get("delete_not_before", "")
        resume_id = old_meta.get("rotation_resume_id", "")
        resumed_text = old_meta.get("rotation_resumed_at", "")
        # Item 16: cross-check NEW's destination proof EXACTLY (normal delete path).
        if new_meta.get("rotation_read_only_id") != rotation_id:
            bad.append(f"{new} has rotation_read_only_id={new_meta.get('rotation_read_only_id')!r}, "
                       f"expected {rotation_id!r}: destination proof missing or linked to another rotation")
        if new_meta.get("rotation_read_only_at") != ro_text:
            bad.append(f"{new} has rotation_read_only_at={new_meta.get('rotation_read_only_at')!r}, "
                       f"expected exactly {ro_text!r} (OLD/NEW proof mismatch)")
        if new_meta.get("rotation_delete_not_before") != dnb_text:
            bad.append(f"{new} has rotation_delete_not_before={new_meta.get('rotation_delete_not_before')!r}, "
                       f"expected exactly {dnb_text!r} (OLD/NEW proof mismatch)")
    else:
        # --bucket-only: OLD is absent; the proof lives in NEW, linked to the rotation_id.
        if new_meta.get("rotation_from") != old:
            bad.append(f"{new} has rotation_from={new_meta.get('rotation_from')!r}, expected {old}")
        ro_text = new_meta.get("rotation_read_only_at", "")
        dnb_text = new_meta.get("rotation_delete_not_before", "")
        resume_id = new_meta.get("rotation_resume_id", "")
        resumed_text = new_meta.get("rotation_resumed_at", "")
        if new_meta.get("rotation_read_only_id") != rotation_id:
            bad.append(f"{new} has rotation_read_only_id={new_meta.get('rotation_read_only_id')!r}, "
                       f"expected {rotation_id!r}: destination proof missing or linked to another rotation")
        if not ro_text or not dnb_text:
            bad.append(f"{new} records no rotation_read_only_at/rotation_delete_not_before for rotation "
                       f"{rotation_id}; an old rotation without this proof cannot use --bucket-only")
    if resume_id != rotation_id or not resumed_text:
        bad.append("the current rotation resume was never recorded (rotation_resume_id/rotation_resumed_at)")
    ro_at = dnb = resumed = None
    try:
        ro_at = parse_ts(ro_text, "read_only_at")
        dnb = parse_ts(dnb_text, "delete_not_before")
        if dnb != ro_at + timedelta(days=READ_ONLY_DAYS):
            bad.append(f"delete_not_before {dnb_text} is not read_only_at {ro_text} + {READ_ONLY_DAYS} days")
    except SystemExit as e:
        bad.append(str(e.code))
    if resumed_text:
        try:
            resumed = parse_ts(resumed_text, "rotation_resumed_at")
            if ro_at is not None and resumed < ro_at:
                bad.append(f"rotation_resumed_at {resumed_text} is before read_only_at {ro_text}")
        except SystemExit as e:
            bad.append(str(e.code))
    if dnb is not None and now_utc() < dnb:
        bad.append(f"the {READ_ONLY_DAYS} days are not over (delete_not_before {dnb_text}, now {_fmt(now_utc())})")
    if bad:
        for message in bad:
            print(f"REFUSED: {message}", file=sys.stderr)
        raise SystemExit(1)


def status(name: str) -> None:
    r = repo(name)
    if r is None:
        sys.exit(f"{name}: does not exist")
    head_doc = head(name)               # F13: head() validates empty/malformed results with a clean REFUSED
    import re
    rel = sorted((t for t in paged(f"/repositories/{q(name)}/tags") if re.match(r"^gold-v\d+\.\d+\.\d+_\d{12}$", t["id"])),
                 key=lambda t: t["id"].rsplit("_", 1)[1])
    try:
        ptr = json.loads(api("GET", f"/repositories/{q(name)}/refs/main/objects", path=POINTER))
    except ApiError as e:
        # Item 17: only a PROVEN 404 means the pointer is absent. 401/403/500 propagate — they must never
        # be silently turned into "no LATEST_STABLE" (which could authorize a delete over an unreadable repo).
        if e.code == 404:
            ptr = None
        else:
            raise
    print(json.dumps({"repository": name, "storage_namespace": r["storage_namespace"],
                      "protection": api("GET", f"/repositories/{q(name)}/settings/branch_protection"),
                      "metadata": metadata(name),
                      "main": {"commit": head_doc["id"][:16], "message": head_doc["message"][:80],
                               "at": datetime.fromtimestamp(head_doc["creation_date"], UTC).strftime("%Y-%m-%d %H:%M:%S UTC")},
                      "releases": [t["id"] for t in rel][-5:], "release_count": len(rel),
                      "latest_stable": ptr}, indent=1, ensure_ascii=False))


def merge_refused(name: str) -> None:
    """Proof that the hooks work in a repository: a silver hour WITHOUT its G2 attestation must not reach main."""
    branch = f"hook-proof-{int(time.time())}"
    api("POST", f"/repositories/{q(name)}/branches", {"name": branch, "source": "main"})
    try:
        api("POST", f"/repositories/{q(name)}/branches/{branch}/objects", raw=b"not a parquet, and no proof",
            path="silver/dt=2000-01-01/hour=00/data.parquet")
        api("POST", f"/repositories/{q(name)}/branches/{branch}/commits", {"message": "proof: silver without G2"})
        try:
            api("POST", f"/repositories/{q(name)}/refs/{branch}/merge/main", {"message": "must be refused"})
        except ApiError as e:
            print(f"merge refused as expected: HTTP {e.code}: {str(e)[:300]}")
            return
        sys.exit("FAILED: the merge without proof reached main (the hooks are not working)")
    finally:
        api("DELETE", f"/repositories/{q(name)}/branches/{branch}", ok404=True)


def _cli_check_retention(old: str, new: str, old_present: str) -> None:
    """CLI wrapper: check-retention <old> <new> <old-present:true|false>. Reads both metadata docs fresh.
    Item 17: accept EXACTLY 'true'/'false' (anything else refuses), and verify the ACTUAL repository
    presence/absence via repo() — never trust the caller's boolean alone."""
    if old == new:
        sys.exit(f"REFUSED: old and new are the same repository ({old})")
    if old_present not in ("true", "false"):
        sys.exit(f"REFUSED: old-present must be exactly 'true' or 'false', got {old_present!r}")
    present = old_present == "true"
    actual = repo(old)
    if present and actual is None:
        sys.exit(f"REFUSED: caller claims {old} is present but the repository does not exist (HTTP 404)")
    if not present and actual is not None:
        sys.exit(f"REFUSED: caller claims {old} is absent but the repository EXISTS "
                 f"(storage_namespace={actual.get('storage_namespace')!r}); refusing --bucket-only over a live repository")
    old_meta = metadata(old) if present else {}
    check_retention(old, new, old_meta, metadata(new), present)
    print(f"retention proof verified for rotation {old} -> {new} (old present: {present}, verified via API)")


if __name__ == "__main__":
    cmd, *args = sys.argv[1:] or ["help"]
    # F15: explicit arity per command. A wrong argument count prints the usage line and exits non-zero,
    # never a raw TypeError from fns[cmd](*args) (which would be confusing and could mask the real error).
    fns = {"measure": (measure, 1, "measure <old>"),
           "seed": (seed, 2, "seed <old> <new>"),
           "verify": (lambda o, n: verify(o, "main", n), 2, "verify <old> <new>"),
           "bootstrap": (bootstrap, 2, "bootstrap <old> <new>"),
           "read-only": (read_only, 2, "read-only <old> <new>"),
           "source-head": (source_head, 2, "source-head <old> <new>"),
           "resume-check": (resume_check, 2, "resume-check <old> <new>"),
           "mark-resumed": (mark_resumed, 2, "mark-resumed <old> <new>"),
           "undo-check": (undo_check, 1, "undo-check <old>"),
           "writable": (writable, 1, "writable <old>"),
           "status": (status, 1, "status <repo>"),
           "bucket-exists": (bucket_exists, 1, "bucket-exists <bucket>"),
           "bucket-others": (bucket_others, None, "bucket-others <old> <bucket> [exclude]"),
           "merge-refused": (merge_refused, 1, "merge-refused <repo>"),
           "check-retention": (_cli_check_retention, 3, "check-retention <old> <new> <old-present:true|false>")}
    if cmd not in fns:
        sys.exit(__doc__)
    fn, arity, usage = fns[cmd]
    if arity is not None and len(args) != arity:
        sys.exit(f"usage: lakefs_rotate.py {usage}")
    if cmd == "bucket-others" and not (2 <= len(args) <= 3):
        sys.exit(f"usage: lakefs_rotate.py {usage}")
    fn(*args)
