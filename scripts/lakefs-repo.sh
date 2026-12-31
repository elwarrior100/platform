#!/usr/bin/env bash
# Creates a project's lakeFS repository (and its SeaweedFS bucket) on a fresh cluster, protects its main branch and
# sets its garbage collection rules. Idempotent.
# Usage: ./scripts/lakefs-repo.sh <repository> <bucket>      the two values of envs/<env>/lake/lake.env (modbus ADR-021)
#
# Each project gets its own lakeFS repository (ADR-010). The project then installs its own hooks
# (for modbus: quality/install_hooks.py). The admin credentials are read from the lakefs-auth Secret and passed to
# curl through a private config file, never as arguments.
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <repository> <bucket>" >&2
  exit 2
fi
REPO=$1
BUCKET=$2
# Validate before show_target, kubectl, a shell command, a URL or JSON. Besides OS-shell injection, weed shell
# interprets separators itself; positional parameters below are therefore defense in depth, not a replacement.
name_ok() {
  [[ "$1" =~ ^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$ ]] || {
    echo "REFUSED: not a valid repository/bucket name: $1" >&2
    exit 2
  }
}
name_ok "$REPO"
name_ok "$BUCKET"

export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"
show_target

TMP="$(mktemp -d)"
chmod 700 "$TMP"
PF=""
cleanup() {
  local rc=$?
  trap - EXIT
  if [ -n "$PF" ]; then
    kill "$PF" 2>/dev/null || true
    wait "$PF" 2>/dev/null || true
  fi
  rm -rf "$TMP"
  exit "$rc"
}
trap cleanup EXIT

# Read into files, not command substitution: the latter strips trailing newlines and can turn a failed/empty read
# into apparently valid credentials. No secret value is printed or placed in argv.
read_secret_file() {
  local key="$1" destination="$2"
  if ! secret_value data lakefs-auth "$key" > "$destination"; then
    echo "REFUSED: cannot read lakefs-auth key $key" >&2
    return 1
  fi
  if [ ! -s "$destination" ]; then
    echo "REFUSED: lakefs-auth key $key is missing or empty" >&2
    return 1
  fi
  chmod 600 "$destination"
}

wait_secret data lakefs-auth
read_secret_file ADMIN_ACCESS_KEY_ID "$TMP/access-key"
read_secret_file ADMIN_SECRET_ACCESS_KEY "$TMP/secret-key"

# curl's quoted config syntax processes backslash, quote, newline, CR and tab. Escape bytes in Python so even a
# trailing newline survives; the file is 0600 inside the 0700 temporary directory and is removed by the EXIT trap.
AK_FILE="$TMP/access-key" SK_FILE="$TMP/secret-key" OUT="$TMP/curl.cfg" python3 -c '
import os

def read(path):
    with open(path, "rb") as f:
        return f.read()

def escape(value):
    return (value.replace(b"\\", b"\\\\")
                 .replace(b"\"", b"\\\"")
                 .replace(b"\n", b"\\n")
                 .replace(b"\r", b"\\r")
                 .replace(b"\t", b"\\t"))

with open(os.environ["OUT"], "wb") as f:
    f.write(b"user = \"" + escape(read(os.environ["AK_FILE"])) + b":" +
            escape(read(os.environ["SK_FILE"])) + b"\"\n")
'
chmod 600 "$TMP/curl.cfg"
CURL_CONFIG="$TMP/curl.cfg"

kubectl -n data rollout status statefulset/seaweedfs --timeout=300s >/dev/null
kubectl -n data rollout status deployment/lakefs --timeout=300s >/dev/null

# The local port is allocated dynamically: a fixed port can be held by an unrelated listener, and a bare TCP
# connect (nc -z) proves only that something listens, not that it is lakeFS. LAKEFS_REPO_PORT is accepted ONLY
# with LAKEFS_REPO_TEST_MODE=1 for offline loopback tests; production cannot pin a squattable port by environment.
if [ -n "${LAKEFS_REPO_PORT:-}" ]; then
  [ "${LAKEFS_REPO_TEST_MODE:-}" = 1 ] || {
    echo "REFUSED: LAKEFS_REPO_PORT requires explicit LAKEFS_REPO_TEST_MODE=1 (offline tests only)" >&2
    exit 2
  }
  PORT=$LAKEFS_REPO_PORT
else
  PORT=$(python3 -c 'import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()')
fi
case "$PORT" in
  ''|*[!0-9]*) echo "REFUSED: invalid port-forward port: $PORT" >&2; exit 2 ;;
esac
# Reject overlong strings before test(1): an overflowing integer must not turn the range check into a false pass.
if [ "${#PORT}" -gt 5 ]; then
  echo "REFUSED: port-forward port has more than five digits: $PORT" >&2
  exit 2
fi
if [ "$PORT" -lt 1 ] || [ "$PORT" -gt 65535 ]; then
  echo "REFUSED: port-forward port outside 1-65535: $PORT" >&2
  exit 2
fi
# bind(0)/close has an inherent TOCTOU window: another process may win the port. The child/identity checks then
# refuse closed (availability can suffer); this window must never be treated as proof of endpoint identity.
API="http://127.0.0.1:$PORT/api/v1"

# Start the forward before any mutation and require a live, non-zombie child throughout.
kubectl -n data port-forward svc/lakefs "$PORT:8000" >"$TMP/port-forward.log" 2>&1 &
PF=$!
pf_running() {
  local state
  kill -0 "$PF" 2>/dev/null || return 1
  state=$(ps -o stat= -p "$PF" 2>/dev/null | tr -d '[:space:]')
  [ -n "$state" ] || return 1
  case "$state" in
    Z*) return 1 ;;
  esac
  return 0
}

# HTTP responses are kept in private files. Transport errors, invalid status lines and every unexpected HTTP status
# are errors; an HTTP error body is never interpreted as a successful absence or as a compliant setting.
HTTP_BODY=""
HTTP_HEADERS=""
HTTP_CODE=""
request() {
  local method="$1" url="$2"
  shift 2
  HTTP_BODY="$TMP/http-body"
  HTTP_HEADERS="$TMP/http-headers"
  : > "$HTTP_BODY"
  : > "$HTTP_HEADERS"
  if ! HTTP_CODE=$(curl -sS --noproxy '*' --connect-timeout 5 --max-time 30 \
      -D "$HTTP_HEADERS" -o "$HTTP_BODY" -w '%{http_code}' -X "$method" "$url" "$@"); then
    echo "REFUSED: HTTP transport failure for $method $url" >&2
    return 2
  fi
  [[ "$HTTP_CODE" =~ ^[0-9]{3}$ ]] || {
    echo "REFUSED: invalid HTTP status for $method $url: $HTTP_CODE" >&2
    return 2
  }
}
require_2xx() {
  local method="$1" url="$2"
  case "$HTTP_CODE" in
    2??) return 0 ;;
    *) echo "REFUSED: HTTP $HTTP_CODE for $method $url" >&2; return 1 ;;
  esac
}

parse_setup() {
  python3 -c '
import json, sys
with open(sys.argv[1], encoding="utf-8", newline="") as f:
    value = json.load(f)
if not isinstance(value, dict) or type(value.get("state")) is not str \
    or type(value.get("comm_prefs_missing")) is not bool:
    raise SystemExit("setup_lakefs response has invalid state/comm_prefs_missing")
print(value["state"], "true" if value["comm_prefs_missing"] else "false")
' "$1"
}

# Identity probe, without any credential: the endpoint must answer a strictly valid setup_lakefs response before
# the first credentialed request. This blocks accidental port squatting and wrong services; it is NOT cryptographic
# proof of identity (a deliberate mimic can reproduce the schema), so the dynamic port, test-only override and local
# single-user trust boundary remain necessary. A definitive HTTP 200 with an invalid schema or an unknown state
# refuses immediately; transport errors and other statuses are retried while the forward starts.
SETUP_STATE=""
COMM_PREFS_MISSING=""
ready=0
for _ in $(seq 1 30); do
  if ! pf_running; then
    echo "REFUSED: lakeFS port-forward exited before becoming ready" >&2
    cat "$TMP/port-forward.log" >&2
    exit 1
  fi
  PROBE_BODY="$TMP/probe-body"
  : > "$PROBE_BODY"
  if PROBE_CODE=$(curl -sS --noproxy '*' --connect-timeout 2 --max-time 5 \
      -o "$PROBE_BODY" -w '%{http_code}' "$API/setup_lakefs" 2>/dev/null) && [ "$PROBE_CODE" = 200 ]; then
    if PROBE_PARSED=$(parse_setup "$PROBE_BODY" 2>/dev/null); then
      read -r SETUP_STATE COMM_PREFS_MISSING <<< "$PROBE_PARSED"
      case "$SETUP_STATE" in
        not_initialized|initialized) ready=1; break ;;
        *) echo "REFUSED: listener on port $PORT is not lakeFS (setup state: $SETUP_STATE)" >&2; exit 1 ;;
      esac
    else
      echo "REFUSED: listener on port $PORT answered setup_lakefs with an invalid schema; not lakeFS" >&2
      exit 1
    fi
  fi
  sleep 1
done
[ "$ready" -eq 1 ] || {
  echo "REFUSED: lakeFS port-forward did not become ready on port $PORT" >&2
  cat "$TMP/port-forward.log" >&2
  exit 1
}
pf_running || { echo "REFUSED: lakeFS port-forward is not running" >&2; exit 1; }

# lakeFS 1.86.0 validates setup_comm_prefs email and refuses an empty address (400), refuses the endpoint before
# setup (412) and refuses it when prefs are not missing/subscription is disabled (409). This script has no real
# email to submit, so it NEVER posts empty preferences. If the server says preferences are required, stop before
# bucket/repository mutations and ask the operator to configure a real email or disable the subscription.
if [ "$COMM_PREFS_MISSING" = true ]; then
  echo "REFUSED: lakeFS requires communication preferences with a real email; refusing to send an empty address." >&2
  echo "For this automated flow, disable email subscription first, or use a separately reviewed setup with a real email and the SAME vault keys; do not create replacement admin credentials in the UI." >&2
  exit 1
fi

# SeaweedFS bucket listing: a marker distinguishes a successful empty list from a failed/truncated command. Every
# nonempty line must have the observed "name<TAB>size:" shape; error text is never treated as an empty bucket list.
bucket_list() {
  kubectl -n data exec seaweedfs-0 -- sh -c \
    'set -e; echo s3.bucket.list | weed shell; printf "\n__LAKEFS_REPO_LIST_END_7F3A__\n"'
}
bucket_state() {
  python3 -c '
import re, sys
marker = "__LAKEFS_REPO_LIST_END_7F3A__"
text = sys.stdin.read()
if text.count(marker) != 1:
    raise SystemExit("bucket listing has no unique completion marker")
body = text.split(marker)[0]
names = []
for line in body.splitlines():
    if not line.strip():
        continue
    match = re.match(r"^\s*(\S+)\s+size:", line)
    if not match:
        raise SystemExit("unrecognized weed shell listing line")
    names.append(match.group(1))
print("present" if sys.argv[1] in names else "absent")
' "$1"
}
read_bucket_state() {
  local listing state
  if ! listing=$(bucket_list); then
    echo "REFUSED: cannot list SeaweedFS buckets" >&2
    return 2
  fi
  if ! state=$(printf '%s\n' "$listing" | bucket_state "$BUCKET"); then
    echo "REFUSED: malformed SeaweedFS bucket listing" >&2
    return 2
  fi
  case "$state" in
    present|absent) printf '%s\n' "$state" ;;
    *) echo "REFUSED: unknown bucket state: $state" >&2; return 2 ;;
  esac
}

if ! STATE=$(read_bucket_state); then
  exit 1
fi
case "$STATE" in
  present)
    echo "bucket $BUCKET already exists"
    ;;
  absent)
    # The allowlist blocks weed-shell separators; the positional parameter keeps the value out of OS-shell syntax.
    if ! kubectl -n data exec seaweedfs-0 -- sh -c \
      'echo "s3.bucket.create -name $1" | weed shell' _ "$BUCKET" >/dev/null; then
      echo "REFUSED: bucket create command failed for $BUCKET" >&2
      exit 1
    fi
    if ! STATE=$(read_bucket_state); then
      exit 1
    fi
    [ "$STATE" = present ] || { echo "REFUSED: bucket $BUCKET is still absent after create" >&2; exit 1; }
    echo "bucket $BUCKET created and verified"
    ;;
esac

# A fresh lakeFS is not_initialized. Generate setup JSON from the secret files with a real encoder; no credential is
# interpolated into shell source, JSON source or argv. After setup, RE-READ setup_lakefs: the server is authoritative
# for initialized state and communication preferences. Empty setup_comm_prefs is never sent (see the 1.86.0 contract
# above); a real email is an explicit operator decision, not something this script invents.
if [ "$SETUP_STATE" = not_initialized ]; then
  AK_FILE="$TMP/access-key" SK_FILE="$TMP/secret-key" OUT="$TMP/setup.json" python3 -c '
import json, os
with open(os.environ["AK_FILE"], encoding="utf-8", newline="") as f:
    ak = f.read()
with open(os.environ["SK_FILE"], encoding="utf-8", newline="") as f:
    sk = f.read()
with open(os.environ["OUT"], "w", encoding="utf-8") as f:
    json.dump({"username": "admin", "key": {"access_key_id": ak, "secret_access_key": sk}}, f,
              separators=(",", ":"))
'
  chmod 600 "$TMP/setup.json"
  request POST "$API/setup_lakefs" -H 'Content-Type: application/json' --data-binary @"$TMP/setup.json"
  require_2xx POST "$API/setup_lakefs"
  rm -f "$TMP/setup.json"
  request GET "$API/setup_lakefs"
  [ "$HTTP_CODE" = 200 ] || { echo "REFUSED: cannot verify lakeFS setup after initialization" >&2; exit 1; }
  if ! VERIFIED_PARSED=$(parse_setup "$HTTP_BODY"); then
    echo "REFUSED: malformed setup verification JSON" >&2
    exit 1
  fi
  read -r SETUP_STATE COMM_PREFS_MISSING <<< "$VERIFIED_PARSED"
  [ "$SETUP_STATE" = initialized ] || {
    echo "REFUSED: lakeFS setup did not reach initialized (state: $SETUP_STATE)" >&2
    exit 1
  }
  echo "lakeFS initialised (admin user with the vault access key)"
fi
if [ "$COMM_PREFS_MISSING" = true ]; then
  echo "REFUSED: lakeFS initialization left communication preferences required; no empty email was sent." >&2
  echo "For this automated flow, disable email subscription first, or use a separately reviewed setup with a real email and the SAME vault keys; do not create replacement admin credentials in the UI." >&2
  exit 1
fi

# A repository object is accepted only as a valid object whose name is exactly $REPO, storage_namespace is exactly
# s3://$BUCKET and default_branch is exactly the string "main": missing, null, non-string or wrong values refuse. The same
# validator guards the GET of an existing repository and the post-create verification.
validate_repository() {
  EXPECTED_NAMESPACE="s3://$BUCKET" EXPECTED_REPO="$REPO" python3 -c '
import json, os, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
if not isinstance(value, dict):
    raise SystemExit("repository response is not an object")
name = value.get("name")
namespace = value.get("storage_namespace")
branch = value.get("default_branch")
if type(name) is not str or name != os.environ["EXPECTED_REPO"]:
    raise SystemExit("repository response has a different, missing or non-string name")
if type(namespace) is not str or namespace != os.environ["EXPECTED_NAMESPACE"]:
    raise SystemExit("repository has a different, missing or non-string storage_namespace")
if type(branch) is not str or branch != "main":
    raise SystemExit("repository has a different, missing or non-string default_branch")
' "$1"
}

# Repository GET is tri-state: 200 = present, 404 = proven absent, everything else = refusal. In particular 401,
# 403 and 500 never enter the creation branch.
request GET "$API/repositories/$REPO" -K "$CURL_CONFIG"
case "$HTTP_CODE" in
  200)
    validate_repository "$HTTP_BODY" || {
      echo "REFUSED: repository $REPO is not in s3://$BUCKET with default branch main" >&2
      exit 1
    }
    echo "repository $REPO already exists"
    ;;
  404)
    REPO="$REPO" BUCKET="$BUCKET" OUT="$TMP/repository.json" python3 -c '
import json, os
with open(os.environ["OUT"], "w", encoding="utf-8") as f:
    json.dump({"name": os.environ["REPO"], "storage_namespace": "s3://" + os.environ["BUCKET"],
               "default_branch": "main"}, f, separators=(",", ":"))
'
    chmod 600 "$TMP/repository.json"
    request POST "$API/repositories" -K "$CURL_CONFIG" -H 'Content-Type: application/json' \
      --data-binary @"$TMP/repository.json"
    require_2xx POST "$API/repositories"
    rm -f "$TMP/repository.json"
    request GET "$API/repositories/$REPO" -K "$CURL_CONFIG"
    [ "$HTTP_CODE" = 200 ] || { echo "REFUSED: cannot verify repository $REPO after create" >&2; exit 1; }
    validate_repository "$HTTP_BODY" || { echo "REFUSED: repository verification failed for $REPO" >&2; exit 1; }
    echo "repository $REPO created and verified (s3://$BUCKET, branch main)"
    ;;
  *)
    echo "REFUSED: repository $REPO returned HTTP $HTTP_CODE; absence is not proven" >&2
    exit 1
    ;;
esac

# Branch protection is parsed as a list of objects, never searched as a substring. Existing valid rules are preserved
# when main is added. The PUT uses the ETag required by the runbook and refuses a missing/malformed one.
request GET "$API/repositories/$REPO/settings/branch_protection" -K "$CURL_CONFIG"
require_2xx GET "$API/repositories/$REPO/settings/branch_protection"
if ! RULE_STATE=$(OUT="$TMP/branch-rules.json" python3 -c '
import json, os, sys
with open(sys.argv[1], encoding="utf-8") as f:
    rules = json.load(f)
if not isinstance(rules, list):
    raise SystemExit("branch protection is not a list")
for rule in rules:
    if not isinstance(rule, dict) or type(rule.get("pattern")) is not str or not rule["pattern"]:
        raise SystemExit("invalid branch protection rule")
present = any(rule["pattern"] == "main" for rule in rules)
if not present:
    rules.append({"pattern": "main"})
with open(os.environ["OUT"], "w", encoding="utf-8") as f:
    json.dump(rules, f, separators=(",", ":"))
print("present" if present else "absent")
' "$HTTP_BODY"); then
  echo "REFUSED: malformed branch protection JSON" >&2
  exit 1
fi
if [ "$RULE_STATE" = present ]; then
  echo "main of $REPO already protected"
else
  if ! ETAG=$(python3 -c '
import sys
values = []
with open(sys.argv[1], encoding="utf-8") as f:
    for line in f:
        if line.lower().startswith("etag:"):
            values.append(line.split(":", 1)[1].strip())
if len(values) != 1 or not values[0] or any(ord(c) < 32 for c in values[0]):
    raise SystemExit("missing, duplicate or invalid ETag")
print(values[0])
' "$HTTP_HEADERS"); then
    echo "REFUSED: branch protection GET has no valid ETag; refusing PUT" >&2
    exit 1
  fi
  request PUT "$API/repositories/$REPO/settings/branch_protection" -K "$CURL_CONFIG" \
    -H "If-Match: $ETAG" -H 'Content-Type: application/json' --data-binary @"$TMP/branch-rules.json"
  require_2xx PUT "$API/repositories/$REPO/settings/branch_protection"
  request GET "$API/repositories/$REPO/settings/branch_protection" -K "$CURL_CONFIG"
  require_2xx GET "$API/repositories/$REPO/settings/branch_protection"
  # The post-PUT GET must be a strictly valid rule list (objects with a non-empty string pattern) and must equal
  # the COMPLETE intended list written to branch-rules.json, compared as a multiset so a server-side reorder is
  # tolerated but a dropped, altered, added or empty-pattern rule fails. "Contains main" is not enough.
  if ! python3 -c '
import json, sys

def load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)

def valid(rules):
    return isinstance(rules, list) and all(
        isinstance(r, dict) and type(r.get("pattern")) is str and r["pattern"] for r in rules)

def canonical(rules):
    return sorted(json.dumps(r, sort_keys=True, separators=(",", ":")) for r in rules)

got = load(sys.argv[1])
want = load(sys.argv[2])
if not valid(got):
    raise SystemExit("branch protection verification returned an invalid rule list")
if not valid(want):
    raise SystemExit("intended branch rules file is invalid")
if canonical(got) != canonical(want):
    raise SystemExit("branch protection after PUT differs from the intended rules")
' "$HTTP_BODY" "$TMP/branch-rules.json"; then
    echo "REFUSED: branch protection verification failed for $REPO" >&2
    exit 1
  fi
  echo "main of $REPO protected (merges only)"
fi

# GC rules (ADR-015): history stays readable for 15 days. ONE strict validator is used for the initial GET and the
# post-PUT verification: default_retention_days must be present with exact type int (bool and float, e.g. 15.0,
# refuse), branches must be present and be null or a list, and the legacy retention_days key marks a different
# state. The desired state is 15 days with branches null or [] (the real API represents an empty branch list as
# null); any other retention or branch state is "different" and is never accepted as verified.
gc_rule_state() {
  python3 -c '
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    value = json.load(f)
if not isinstance(value, dict):
    raise SystemExit("GC rules response is not an object")
if "default_retention_days" not in value or type(value["default_retention_days"]) is not int:
    raise SystemExit("default_retention_days is missing or not an exact int")
if "branches" not in value or not (value["branches"] is None or isinstance(value["branches"], list)):
    raise SystemExit("branches is missing or neither null nor a list")
unknown = set(value) - {"default_retention_days", "branches", "retention_days"}
if unknown:
    raise SystemExit("GC rules response has unknown keys: " + ", ".join(sorted(unknown)))
if "retention_days" in value:
    print("different")
elif value["default_retention_days"] == 15 and (value["branches"] is None or value["branches"] == []):
    print("set")
else:
    print("different")
' "$1"
}
want='{"default_retention_days":15,"branches":[]}'
request GET "$API/repositories/$REPO/settings/gc_rules" -K "$CURL_CONFIG"
require_2xx GET "$API/repositories/$REPO/settings/gc_rules"
if ! GC_STATE=$(gc_rule_state "$HTTP_BODY"); then
  echo "REFUSED: malformed GC rules JSON" >&2
  exit 1
fi
if [ "$GC_STATE" = set ]; then
  echo "GC rules of $REPO already set (15 days)"
else
  request PUT "$API/repositories/$REPO/settings/gc_rules" -K "$CURL_CONFIG" \
    -H 'Content-Type: application/json' --data-binary "$want"
  require_2xx PUT "$API/repositories/$REPO/settings/gc_rules"
  request GET "$API/repositories/$REPO/settings/gc_rules" -K "$CURL_CONFIG"
  require_2xx GET "$API/repositories/$REPO/settings/gc_rules"
  VERIFIED_GC_STATE=""
  if VERIFIED_GC_STATE=$(gc_rule_state "$HTTP_BODY") && [ "$VERIFIED_GC_STATE" = set ]; then
    echo "GC rules of $REPO set and verified: 15 days"
  else
    echo "REFUSED: GC rules verification failed for $REPO" >&2
    exit 1
  fi
fi
