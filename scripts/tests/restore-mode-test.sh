#!/usr/bin/env bash
# Behavioral tests for restore-mode.sh using a STATEFUL fake kubectl (JSON state file + FAKE_ERRORS injection);
# no cluster or cloud account is touched. Fixtures: scripts/tests/fixtures/restore-mode/*.json; small variants are
# derived in-tmp with RFC 7396 merge patches (null deletes a key). The fake persists patches/scales, so on->off
# cycles run against one evolving state, and the test simulates the Argo CD root re-apply between the two.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
FIXTURES="$ROOT/scripts/tests/fixtures/restore-mode"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin" "$TMP/derived"

cat > "$TMP/bin/kubectl" <<'PY'
#!/usr/bin/env python3
"""Stateful fake kubectl for the restore-mode tests: JSON state file + FAKE_ERRORS injection. No cluster."""
import json
import os
import sys

args = sys.argv[1:]
log = os.environ.get("FAKE_LOG")
if log:
    with open(log, "a") as fh:
        fh.write(" ".join(args) + "\n")
state_path = os.environ["FAKE_STATE"]
with open(state_path) as fh:
    state = json.load(fh)


def save():
    tmp = state_path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(state, fh, indent=1, sort_keys=True)
    os.replace(tmp, state_path)


def fail(key):
    print("simulated API error (%s)" % key, file=sys.stderr)
    raise SystemExit(1)


errors = set(e for e in os.environ.get("FAKE_ERRORS", "").split(",") if e)


def injected(key):
    """Is <key> injected? A key suffixed ':once' fails only the first time (transient API error)."""
    if key in errors:
        return True
    if key + ":once" in errors:
        marker = os.environ["FAKE_STATE"] + ".once." + key.replace("/", "_").replace(":", "_")
        if os.path.exists(marker):
            return False
        open(marker, "w").write("fired")
        return True
    return False


def opt(flag, default=""):
    if flag in args:
        i = args.index(flag)
        if i + 1 < len(args):
            return args[i + 1]
    return default


if args[:2] == ["get", "nodes"]:
    print(state.get("nodeName", "fake-node"))
    raise SystemExit(0)

i = next((k for k, a in enumerate(args) if a in ("get", "patch", "scale")), None)
if i is None:
    fail("unexpected-args:" + " ".join(args))
verb = args[i]
ns = opt("-n")
resource = args[i + 1] if i + 1 < len(args) else ""
name = ""
if i + 2 < len(args) and not args[i + 2].startswith("-"):
    name = args[i + 2]
jsonpath = next((a for a in args if a.startswith("jsonpath=")), "")

if verb == "patch":
    payload = opt("-p")
    key = "%s/%s" % (ns, name) if ns else name
    if resource == "application":
        if injected("patch-application:" + name):
            fail("patch-application:" + name)
        apps = state.setdefault("applications", {})
        if name not in apps:
            fail("patch-application-missing:" + name)
        apps[name]["automated"] = '"automated":null' not in payload
    elif resource == "applicationset":
        sets = state.setdefault("applicationsets", {})
        if name not in sets:
            fail("patch-applicationset-missing:" + name)
        sets[name]["automated"] = '"automated":null' not in payload
    elif resource == "cronjob":
        if injected("patch-cronjob:" + key):
            fail("patch-cronjob:" + key)
        cjs = state.setdefault("cronjobs", {})
        if key not in cjs:
            fail("patch-cronjob-missing:" + key)
        cjs[key]["suspend"] = '"suspend":true' in payload
    else:
        fail("unexpected-patch:" + resource)
    save()
    raise SystemExit(0)

if verb == "scale":
    key = "%s/%s" % (ns, name)
    if "scale-deployment:" + key in errors:
        fail("scale-deployment:" + key)
    replicas = 0
    for a in args:
        if a.startswith("--replicas="):
            replicas = int(a.split("=", 1)[1])
    deps = state.setdefault("deployments", {})
    if key not in deps:
        fail("scale-deployment-missing:" + key)
    deps[key]["replicas"] = replicas
    deps[key]["statusReplicas"] = replicas      # pods terminate instantly in the fake
    save()
    raise SystemExit(0)

# verb == "get"
if resource == "applications":
    if "get-applications" in errors:
        fail("get-applications")
    apps = state.get("applications", {})
    if "status.sync.status" in jsonpath:
        if "get-applications-health" in errors:
            fail("get-applications-health")
        for n, a in apps.items():
            print("%s=%s=%s" % (n, a.get("sync", ""), a.get("health", "")))
    elif "syncPolicy" in jsonpath:
        for n, a in apps.items():
            print("%s=%s" % (n, "map[prune:true selfHeal:true]" if a.get("automated") else ""))
    else:
        for n in apps:
            print(n)
elif resource == "applicationsets":
    if "get-applicationsets" in errors:
        fail("get-applicationsets")
    sets = state.get("applicationsets", {})
    if "ResourcesUpToDate" in jsonpath:
        if "get-applicationsets-health" in errors:
            fail("get-applicationsets-health")
        for n, s in sets.items():
            print("%s=%s=%s" % (n, s.get("resourcesUpToDate") or "", s.get("errorOccurred") or ""))
    elif "syncPolicy" in jsonpath:
        for n, s in sets.items():
            print("%s=%s" % (n, "map[prune:true selfHeal:true]" if s.get("automated") else ""))
    else:
        for n in sets:
            print(n)
elif resource == "deployment":
    key = "%s/%s" % (ns, name)
    if "get-deployment:" + key in errors:
        fail("get-deployment:" + key)
    dep = state.get("deployments", {}).get(key)
    if dep is None:
        raise SystemExit(0)                     # --ignore-not-found: successful and empty
    if "spec=" in jsonpath:
        print("%s spec=%s pods=%s" % (name, dep.get("replicas", 0), dep.get("statusReplicas", 0)))
    elif jsonpath.endswith("{.spec.replicas}"):
        print(dep.get("replicas", 0))
    elif jsonpath.endswith("{.status.replicas}"):
        r = dep.get("statusReplicas", 0)
        print("" if r == 0 else r)              # status.replicas disappears at 0, like the real API
    else:
        print(name)
elif resource == "cronjob":
    key = "%s/%s" % (ns, name)
    if "get-cronjob:" + key in errors:
        fail("get-cronjob:" + key)
    cj = state.get("cronjobs", {}).get(key)
    if cj is None:
        raise SystemExit(0)
    if "suspend" in jsonpath:
        s = cj.get("suspend")
        print("%s suspend=%s" % (name, "true" if s is True else ("false" if s is False else "")))
    else:
        print(name)
elif resource == "pods":
    if "get-pods" in errors:
        fail("get-pods")
    pods = state.get("pods", [])
    if any("kubernetes_executor" in a for a in args):
        for p in pods:
            if p.get("airflowExecutor") and p.get("phase") != "Succeeded":
                print("%s=%s" % (p["name"], p.get("phase", "")))
    elif "labels" in jsonpath:
        for p in pods:
            job = p.get("job")
            style = p.get("jobLabel", "both")
            legacy = job if job and style in ("legacy", "both") else ""
            new = job if job and style in ("new", "both") else ""
            print("%s/%s/%s/%s" % (p["namespace"], legacy, new, p.get("phase", "")))
elif resource == "jobs":
    if "get-jobs" in errors:
        fail("get-jobs")
    for j in state.get("jobs", []):
        def f(v):
            return "" if v is None else str(v)
        def fb(v):  # boolean field, as jsonpath prints it
            return "" if v is None else ("true" if v else "false")
        print("%s/%s=%s=%s=%s=%s=%s=%s=" % (
            j["namespace"], j["name"], f(j.get("active")), f(j.get("succeeded")),
            f(j.get("failed")), f(j.get("complete")), f(j.get("failedCondition")), fb(j.get("suspend"))))
else:
    fail("unexpected-resource:" + resource)
PY

cat > "$TMP/bin/seq" <<'SH'
#!/bin/sh
# One iteration is enough for these tests and keeps the off-timeout tests fast.
echo 1
SH

cat > "$TMP/bin/rm" <<'SH'
#!/bin/sh
# Fake rm for fault injection: FAKE_RM_FAIL=pre|main|both makes removing the corresponding restore-mode
# record fail; every other removal delegates to the real rm.
fail=0
for a in "$@"; do
  case "$a" in
    *restore-mode-pre-suspended-cronjobs)
      if [ "${FAKE_RM_FAIL:-}" = pre ] || [ "${FAKE_RM_FAIL:-}" = both ]; then fail=1; fi ;;
    *restore-mode-suspended-cronjobs)
      if [ "${FAKE_RM_FAIL:-}" = main ] || [ "${FAKE_RM_FAIL:-}" = both ]; then fail=1; fi ;;
  esac
done
if [ "$fail" = 1 ]; then
  echo "simulated rm failure (FAKE_RM_FAIL=${FAKE_RM_FAIL:-})" >&2
  exit 1
fi
exec /bin/rm "$@"
SH
chmod +x "$TMP/bin/kubectl" "$TMP/bin/seq" "$TMP/bin/rm"

export FAKE_LOG="$TMP/kubectl.log"
export FAKE_STATE="$TMP/state.json"
STATE_FILE="$TMP/restore-mode-suspended-cronjobs"   # what the script derives from KUBECONFIG=$TMP/config
PRE_FILE="$TMP/restore-mode-pre-suspended-cronjobs"
: > "$FAKE_LOG"

CRONWRITERS="ingest/spool-retention data/lakefs-gc openmetadata/openmetadata-window mlflow/mlflow-window backup/pg-backup backup/lake-sync ops/lake-restore-drill"

reset_state() { # <fixture-file>: fresh cluster state, empty log, no suspend records, no one-shot markers
  cp "$1" "$FAKE_STATE"
  : > "$FAKE_LOG"
  rm -f "$STATE_FILE" "$PRE_FILE" "$FAKE_STATE".once.*
}

seed_state_file() { # the record `on` would have left: every CRONWRITER (used by the off-only scenarios)
  tr ' ' '\n' <<< "$CRONWRITERS" | sort > "$STATE_FILE"
}

derive_fixture() { # <base-file> <out-name> <rfc7396-patch>: null deletes a key, objects merge, lists replace
  python3 - "$1" "$TMP/derived/$2.json" "$3" <<'PY'
import json, sys
def merge(dst, patch):
    for k, v in patch.items():
        if v is None:
            dst.pop(k, None)
        elif isinstance(v, dict) and isinstance(dst.get(k), dict):
            merge(dst[k], v)
        else:
            dst[k] = v
base = json.load(open(sys.argv[1]))
merge(base, json.loads(sys.argv[3]))
with open(sys.argv[2], "w") as fh:
    json.dump(base, fh, indent=1, sort_keys=True)
PY
}

simulate_argo_reapply() { # <fixture-file>: the root app re-applies git (applications/applicationsets/deployments/
  python3 - "$FAKE_STATE" "$1" <<'PY'
import json, os, sys
state = json.load(open(sys.argv[1]))
fixture = json.load(open(sys.argv[2]))
for section in ("applications", "applicationsets", "deployments", "cronjobs"):
    state[section] = fixture.get(section, {})
tmp = sys.argv[1] + ".tmp"
with open(tmp, "w") as fh:
    json.dump(state, fh, indent=1, sort_keys=True)
os.replace(tmp, sys.argv[1])
PY
}

simulate_argo_cronjob_reset() { # Argo CD re-applies git mid-restore: no suspend field -> every CronJob false
  python3 - "$FAKE_STATE" <<'PY'
import json, os, sys
state = json.load(open(sys.argv[1]))
for cj in state.get("cronjobs", {}).values():
    cj["suspend"] = False
tmp = sys.argv[1] + ".tmp"
with open(tmp, "w") as fh:
    json.dump(state, fh, indent=1, sort_keys=True)
os.replace(tmp, sys.argv[1])
PY
}

state_get() { # <dotted.path>: print a value from the fake cluster state (True/False for booleans)
  python3 - "$FAKE_STATE" "$1" <<'PY'
import json, sys
cur = json.load(open(sys.argv[1]))
for part in sys.argv[2].split("."):
    cur = cur[part]
print(cur)
PY
}

run_mode() { # <action> [comma-separated FAKE_ERRORS] [FAKE_RM_FAIL=pre|main|both]
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_STATE="$FAKE_STATE" FAKE_ERRORS="${2:-}" \
    FAKE_RM_FAIL="${3:-}" KUBECONFIG="$TMP/config" "$ROOT/scripts/restore-mode.sh" "$1" 2>&1)
  RC=$?
  set -e
}

assert_rc() {
  [ "$RC" -eq "$1" ] || { echo "expected rc=$1, got $RC: $OUTPUT" >&2; exit 1; }
}
assert_output() {
  grep -F "$1" <<< "$OUTPUT" >/dev/null || { echo "missing '$1' in: $OUTPUT" >&2; exit 1; }
}
assert_log() {
  grep -F "$1" "$FAKE_LOG" >/dev/null || { echo "missing '$1' in kubectl log" >&2; exit 1; }
}
assert_no_log() {
  if grep -F "$1" "$FAKE_LOG" >/dev/null; then echo "unexpected '$1' in kubectl log" >&2; exit 1; fi
}
assert_no_log2() { # <pattern1> <pattern2>: no log line contains both
  if grep -F "$1" "$FAKE_LOG" | grep -F "$2" >/dev/null; then
    echo "unexpected log line containing '$1' and '$2'" >&2; exit 1
  fi
}
assert_state_lines() { # <expected line count of the suspend record>
  [ -f "$STATE_FILE" ] || { echo "state file missing" >&2; exit 1; }
  local n
  n=$(wc -l < "$STATE_FILE" | tr -d ' ')
  [ "$n" = "$1" ] || { echo "state file has $n lines, expected $1: $(cat "$STATE_FILE")" >&2; exit 1; }
}
assert_state_has() { grep -Fxq "$1" "$STATE_FILE" || { echo "state file missing $1" >&2; exit 1; }; }
assert_state_lacks() {
  if [ -f "$STATE_FILE" ] && grep -Fxq "$1" "$STATE_FILE"; then
    echo "state file unexpectedly has $1" >&2; exit 1
  fi
}
assert_state_gone() { [ ! -f "$STATE_FILE" ] || { echo "state file should be gone" >&2; exit 1; }; }
assert_pre_lines() { # <expected line count of the pre-suspended record>
  [ -f "$PRE_FILE" ] || { echo "pre-suspended record missing" >&2; exit 1; }
  local n
  n=$(wc -l < "$PRE_FILE" | tr -d ' ')
  [ "$n" = "$1" ] || { echo "pre-suspended record has $n lines, expected $1: $(cat "$PRE_FILE")" >&2; exit 1; }
}
assert_pre_has() { grep -Fxq "$1" "$PRE_FILE" || { echo "pre-suspended record missing $1" >&2; exit 1; }; }
assert_pre_gone() { [ ! -f "$PRE_FILE" ] || { echo "pre-suspended record should be gone" >&2; exit 1; }; }
log_line2() { grep -nF "$1" "$FAKE_LOG" | grep -F "$2" | head -1 | cut -d: -f1; }
log_line2_after() { # <pattern1> <pattern2> <after-line>: first line AFTER <after-line> containing both
  grep -nF "$1" "$FAKE_LOG" | grep -F "$2" | awk -F: -v after="$3" '$1 > after {print $1; exit}'
}
log_last_line2() { grep -nF "$1" "$FAKE_LOG" | grep -F "$2" | tail -1 | cut -d: -f1; }
count_log2() { grep -F "$1" "$FAKE_LOG" | grep -cF "$2" || true; }

# ---------------------------------------------------------------- check scenarios
reset_state "$FIXTURES/restore-on.json"
run_mode check;                 assert_rc 0

reset_state "$FIXTURES/notfound.json"
run_mode check;                 assert_rc 0

reset_state "$FIXTURES/running.json"
run_mode check;                 assert_rc 1; assert_output "auto-sync still on"

derive_fixture "$FIXTURES/restore-on.json" suspend-missing \
  '{"cronjobs": {"backup/pg-backup": {"suspend": null}}}'
reset_state "$TMP/derived/suspend-missing.json"
run_mode check;                 assert_rc 1; assert_output "pg-backup is not suspended"

derive_fixture "$FIXTURES/restore-on.json" active-job \
  '{"jobs": [{"namespace": "backup", "name": "pg-backup-28312", "active": 1}]}'
reset_state "$TMP/derived/active-job.json"
run_mode check;                 assert_rc 1; assert_output "still active"

reset_state "$FIXTURES/restore-on.json"
run_mode check get-applications; assert_rc 1; assert_output "cannot read the Argo CD applications"

# Any pod of a Job in a non-terminal phase fails, whatever .status says: active=0 does not skip the pod
# inspection (pg-backup-28311), and not even a true Complete condition does (lake-sync-99). Both job-name label
# spellings are exercised (legacy job-name and batch.kubernetes.io/job-name).
derive_fixture "$FIXTURES/restore-on.json" job-nonterminal-pods '{
  "jobs": [{"namespace": "backup", "name": "pg-backup-28311", "active": 0},
           {"namespace": "backup", "name": "lake-sync-99", "succeeded": 1, "complete": "True"}],
  "pods": [{"namespace": "backup", "name": "pg-backup-28311-abcde", "job": "pg-backup-28311",
            "jobLabel": "legacy", "phase": "Running"},
           {"namespace": "backup", "name": "lake-sync-99-xyzzy", "job": "lake-sync-99",
            "jobLabel": "new", "phase": "Pending"}]}'
reset_state "$TMP/derived/job-nonterminal-pods.json"
run_mode check;                 assert_rc 1
assert_output "non-terminal phase"
assert_output "backup/pg-backup-28311"; assert_output "backup/lake-sync-99"

# failed=1 with a Pending pod fails: the count is not terminal proof (the Job can still retry).
derive_fixture "$FIXTURES/restore-on.json" job-failed-pending '{
  "jobs": [{"namespace": "backup", "name": "pg-backup-28308", "failed": 1}],
  "pods": [{"namespace": "backup", "name": "pg-backup-28308-pod", "job": "pg-backup-28308", "phase": "Pending"}]}'
reset_state "$TMP/derived/job-failed-pending.json"
run_mode check;                 assert_rc 1
assert_output "non-terminal phase"; assert_output "backup/pg-backup-28308"

# A Job without .status.active and without a true Complete/Failed condition fails closed EVEN WITH NO POD: the
# window between the Job's creation and the controller's first status/pods.
derive_fixture "$FIXTURES/restore-on.json" job-unknown-no-pods \
  '{"jobs": [{"namespace": "backup", "name": "pg-backup-28311"}]}'
reset_state "$TMP/derived/job-unknown-no-pods.json"
run_mode check;                 assert_rc 1
assert_output "alone proves nothing"; assert_output "fails closed"
assert_output "backup/pg-backup-28311"

# ... and succeeded/failed COUNTS alone are not terminal proof either.
derive_fixture "$FIXTURES/restore-on.json" job-counts-not-proof \
  '{"jobs": [{"namespace": "backup", "name": "pg-backup-28310", "succeeded": 1},
             {"namespace": "backup", "name": "lake-sync-98", "failed": 1}]}'
reset_state "$TMP/derived/job-counts-not-proof.json"
run_mode check;                 assert_rc 1
assert_output "backup/pg-backup-28310"; assert_output "backup/lake-sync-98"

# active=0 alone proves nothing either: failed=1 with its (terminal) Failed pod but NO condition and not
# suspended still fails closed.
derive_fixture "$FIXTURES/restore-on.json" job-active0-failed-pod '{
  "jobs": [{"namespace": "backup", "name": "pg-backup-28307", "active": 0, "failed": 1}],
  "pods": [{"namespace": "backup", "name": "pg-backup-28307-pod", "job": "pg-backup-28307", "phase": "Failed"}]}'
reset_state "$TMP/derived/job-active0-failed-pod.json"
run_mode check;                 assert_rc 1
assert_output "alone proves nothing"; assert_output "backup/pg-backup-28307"

# ... but active=0 with spec.suspend=true and no non-terminal pod passes (a suspended Job cannot start pods).
derive_fixture "$FIXTURES/restore-on.json" job-suspended '{
  "jobs": [{"namespace": "backup", "name": "pg-backup-28306", "active": 0, "suspend": true}],
  "pods": [{"namespace": "backup", "name": "pg-backup-28306-old", "job": "pg-backup-28306", "phase": "Succeeded"}]}'
reset_state "$TMP/derived/job-suspended.json"
run_mode check;                 assert_rc 0

# Orphan pods: a non-terminal pod labelled for a Job that is NOT in the Jobs listing fails closed (deleted Job,
# lingering pod) — even when the Jobs listing is empty.
derive_fixture "$FIXTURES/restore-on.json" job-orphan-pod '{
  "jobs": [],
  "pods": [{"namespace": "backup", "name": "ghost-abcde", "job": "ghost-job", "phase": "Running"}]}'
reset_state "$TMP/derived/job-orphan-pod.json"
run_mode check;                 assert_rc 1
assert_output "orphan"; assert_output "backup/ghost-job"

# Terminal proof is a true Complete/Failed condition or spec.suspend=true: succeeded=1 with Complete=True passes
# even while the Succeeded pod is still there; active=0 passes only when suspended; Failed=True with its Failed
# pod passes.
derive_fixture "$FIXTURES/restore-on.json" job-terminal '{
  "jobs": [{"namespace": "backup", "name": "pg-backup-28310", "succeeded": 1, "complete": "True"},
           {"namespace": "backup", "name": "pg-backup-28309", "active": 0, "suspend": true},
           {"namespace": "backup", "name": "lake-sync-97", "failed": 1, "failedCondition": "True"}],
  "pods": [{"namespace": "backup", "name": "pg-backup-28310-xyz", "job": "pg-backup-28310", "phase": "Succeeded"},
           {"namespace": "backup", "name": "lake-sync-97-abc", "job": "lake-sync-97", "phase": "Failed"}]}'
reset_state "$TMP/derived/job-terminal.json"
run_mode check;                 assert_rc 0

# ---------------------------------------------------------------- on scenarios
reset_state "$FIXTURES/restore-on.json"
run_mode on;  assert_rc 0
run_mode on;  assert_rc 0                                      # second run must be idempotent
assert_output "already suspended before restore mode"
if grep -F -- "--type json" "$FAKE_LOG" >/dev/null; then
  echo "non-idempotent JSON remove patch was used" >&2; exit 1
fi
assert_log "applicationset projects --type merge"
assert_state_lines 0                                           # main record: nothing this flow suspended
assert_pre_lines 7                                             # all 7 were already suspended before restore mode
for c in $CRONWRITERS; do assert_pre_has "$c"; done

# Full on -> off cycle on a running cluster: everything this flow suspended is recorded and resumed.
reset_state "$FIXTURES/running.json"
run_mode on;  assert_rc 0; assert_output "restore mode ON"
assert_log "scale deployment writer --replicas=0"
assert_state_lines 7
for c in $CRONWRITERS; do assert_state_has "$c"; done
assert_pre_gone                                                # none was pre-suspended
simulate_argo_reapply "$FIXTURES/running.json"                # root auto-sync re-applies git
run_mode off; assert_rc 0
assert_output "resumed cronjob: backup/pg-backup"
[ "$(grep -cF '"suspend":false' "$FAKE_LOG")" = 7 ] || { echo "expected 7 resumed CronJobs" >&2; exit 1; }
assert_state_gone
assert_pre_gone
run_mode check; assert_rc 1; assert_output "auto-sync still on"   # negative control: off really turned it back on

# A CronJob suspended BEFORE restore mode is preserved even when Argo CD re-applies suspend=false from git:
# `on` records it in the pre-suspended record, and `off` re-applies suspend=true once Argo CD is healthy.
derive_fixture "$FIXTURES/running.json" pre-suspended '{"cronjobs": {"backup/pg-backup": {"suspend": true}}}'
reset_state "$TMP/derived/pre-suspended.json"
run_mode on;  assert_rc 0
assert_state_lines 6
assert_state_lacks "backup/pg-backup"
assert_state_has "backup/lake-sync"
assert_pre_lines 1
assert_pre_has "backup/pg-backup"
simulate_argo_reapply "$FIXTURES/running.json"   # root re-applies git: no suspend field -> ALL false, pg-backup too
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "False" ] || {
  echo "Argo CD should have reset pg-backup to suspend=false" >&2; exit 1; }
run_mode off; assert_rc 0
assert_output "re-suspended cronjob: backup/pg-backup"
assert_output "kept suspended: backup/pg-backup"
assert_output "resumed cronjob: backup/lake-sync"
grep -F "patch cronjob pg-backup" "$FAKE_LOG" | grep -F '"suspend":true' >/dev/null || {
  echo "pg-backup was not re-suspended with suspend=true" >&2; exit 1; }
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || { echo "pg-backup should be suspended again" >&2; exit 1; }
[ "$(state_get cronjobs.backup/lake-sync.suspend)" = "False" ] || { echo "lake-sync should be resumed" >&2; exit 1; }
assert_state_gone
assert_pre_gone

# A pre-suspended CronJob that Argo CD resets to suspend=false mid-restore stays pre-suspended across a second
# `on`: it is re-suspended WITHOUT entering the main record (PRE wins), and `off` never resumes it.
reset_state "$TMP/derived/pre-suspended.json"
run_mode on;  assert_rc 0
assert_pre_has "backup/pg-backup"
simulate_argo_cronjob_reset                          # Argo CD re-applies git: every CronJob back to suspend=false
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "False" ] || {
  echo "Argo CD should have reset pg-backup to suspend=false" >&2; exit 1; }
run_mode on;  assert_rc 0                            # second `on` re-asserts restore mode
assert_output "re-suspended cronjob (suspended before restore mode"
assert_state_lacks "backup/pg-backup"                # NOT added to the main record: PRE wins
assert_pre_has "backup/pg-backup"
assert_state_lines 6
assert_pre_lines 1
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "the second on should have re-suspended pg-backup" >&2; exit 1; }
simulate_argo_reapply "$FIXTURES/running.json"       # root re-applies git at off: ALL false again
run_mode off; assert_rc 0
assert_output "kept suspended: backup/pg-backup"
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "pg-backup must stay suspended after off" >&2; exit 1; }
[ "$(state_get cronjobs.backup/lake-sync.suspend)" = "False" ] || {
  echo "lake-sync should be resumed" >&2; exit 1; }
assert_state_gone
assert_pre_gone

# The inverse: a CronJob this flow suspended (main record only) goes back into the MAIN record on a second `on`
# and is resumed at `off`, even across an Argo CD reset in between.
reset_state "$FIXTURES/running.json"
run_mode on;  assert_rc 0
assert_state_has "backup/pg-backup"
assert_pre_gone
simulate_argo_cronjob_reset
run_mode on;  assert_rc 0
assert_state_has "backup/pg-backup"
assert_pre_gone                                       # never pre-suspended: not in the PRE record
assert_state_lines 7
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "the second on should have re-suspended pg-backup into the main record" >&2; exit 1; }
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off; assert_rc 0
assert_output "resumed cronjob: backup/pg-backup"
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "False" ] || {
  echo "pg-backup should be resumed after off" >&2; exit 1; }
assert_state_gone
assert_pre_gone

# Records in BOTH files (older versions could leave an entry in both): the pre-suspended record wins at `off`.
reset_state "$TMP/derived/pre-suspended.json"
run_mode on;  assert_rc 0
echo "backup/pg-backup" >> "$STATE_FILE"             # legacy: pg-backup in both records
sort -u "$STATE_FILE" -o "$STATE_FILE"
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off; assert_rc 0
assert_output "kept suspended: backup/pg-backup"
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "pg-backup (in both records) must stay suspended: PRE wins" >&2; exit 1; }
[ "$(state_get cronjobs.backup/lake-sync.suspend)" = "False" ] || {
  echo "lake-sync should be resumed" >&2; exit 1; }
assert_state_gone
assert_pre_gone

# off_rollback also re-applies suspend=true on the pre-suspended record (Argo CD had reset it to false).
reset_state "$TMP/derived/pre-suspended.json"
run_mode on;  assert_rc 0
simulate_argo_reapply "$FIXTURES/running.json"     # Argo resets ALL cronjobs to suspend=false
run_mode off get-applications-health; assert_rc 1   # off fails at the Argo health wait, before resuming anything
assert_output "rolling back"
grep -F "patch cronjob pg-backup" "$FAKE_LOG" | grep -F '"suspend":true' >/dev/null || {
  echo "rollback did not re-suspend the pre-suspended pg-backup" >&2; exit 1; }
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "pg-backup should be suspended after the rollback" >&2; exit 1; }
assert_state_lines 6
assert_pre_lines 1

# ---------------------------------------------------------------- off: rm failure rolls back (fault injection)
# The ERR trap stays armed until both records are removed: a failed rm must call off_fail and roll back.
# rm of the MAIN record fails (FIRST rm) -> both records survive; the rollback re-suspends both, and a second
# `off` (after Argo re-applies git again) still has every record and completes.
reset_state "$TMP/derived/pre-suspended.json"
run_mode on;  assert_rc 0
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off "" main; assert_rc 1
assert_output "cannot remove"; assert_output "rolling back"
assert_state_lines 6
assert_pre_lines 1
[ "$(state_get applications.root.automated)" = "False" ] || { echo "root should be paused again" >&2; exit 1; }
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "pg-backup should be suspended after the rollback" >&2; exit 1; }
[ "$(state_get cronjobs.backup/lake-sync.suspend)" = "True" ] || {
  echo "lake-sync should be re-suspended by the rollback" >&2; exit 1; }
# the rollback re-suspended BOTH records: pg-backup (pre) got a second suspend=true patch (the first `on` never
# patched it), and lake-sync (main) was re-suspended AFTER the resume loop had resumed it
[ "$(count_log2 'patch cronjob pg-backup' '"suspend":true')" = 2 ] || {
  echo "rollback did not re-suspend pg-backup (pre record) after the rm failure" >&2; exit 1; }
sf=$(log_line2 'patch cronjob lake-sync' '"suspend":false')     # resumed by off before the rm failure
st=$(log_last_line2 'patch cronjob lake-sync' '"suspend":true') # re-suspended by the rollback
[ -n "$sf" ] && [ -n "$st" ] && [ "$st" -gt "$sf" ] || {
  echo "rollback did not re-suspend lake-sync (main record) after the rm failure" >&2; exit 1; }
# second `off`: both records survived, so after Argo re-applies git again it completes normally
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off; assert_rc 0
assert_output "resumed cronjob: backup/lake-sync"
assert_output "kept suspended: backup/pg-backup"
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "pg-backup must stay suspended after the second off" >&2; exit 1; }
[ "$(state_get cronjobs.backup/lake-sync.suspend)" = "False" ] || {
  echo "lake-sync should be resumed by the second off" >&2; exit 1; }
assert_state_gone
assert_pre_gone

# rm of the PRE-suspended record fails (SECOND rm) -> the main record is already gone; the rollback still
# re-suspends BOTH records from the snapshots, and the next `off` REFUSES (fail-closed) instead of resuming
# with a lost pre-suspended record.
reset_state "$TMP/derived/pre-suspended.json"
run_mode on;  assert_rc 0
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off "" pre; assert_rc 1
assert_output "cannot remove"; assert_output "rolling back"
assert_state_gone                                                # main record already removed by the first rm
assert_pre_lines 1
[ "$(state_get applications.root.automated)" = "False" ] || { echo "root should be paused again" >&2; exit 1; }
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "pg-backup should be suspended after the rollback" >&2; exit 1; }
[ "$(state_get cronjobs.backup/lake-sync.suspend)" = "True" ] || {
  echo "lake-sync should be re-suspended by the rollback" >&2; exit 1; }
# the MAIN file is already gone: lake-sync's re-suspend after its resume proves the rollback used the snapshot;
# pg-backup got its second suspend=true patch from the PRE record
sf=$(log_line2 'patch cronjob lake-sync' '"suspend":false')
st=$(log_last_line2 'patch cronjob lake-sync' '"suspend":true')
[ -n "$sf" ] && [ -n "$st" ] && [ "$st" -gt "$sf" ] || {
  echo "rollback did not re-suspend lake-sync from the MAIN snapshot after the file was removed" >&2; exit 1; }
[ "$(count_log2 'patch cronjob pg-backup' '"suspend":true')" = 2 ] || {
  echo "rollback did not re-suspend pg-backup (pre record) after the rm failure" >&2; exit 1; }
# second `off`: no main record -> REFUSED, changing nothing (fail-closed)
: > "$FAKE_LOG"
run_mode off; assert_rc 1
assert_output "REFUSED"
assert_no_log "patch"

# ---------------------------------------------------------------- off refuses without the record
reset_state "$FIXTURES/running.json"
run_mode off; assert_rc 1
assert_output "REFUSED"; assert_output "no record"
assert_no_log "patch"                                          # nothing was changed

# ---------------------------------------------------------------- off: root patch failure rolls back
# The ERR trap is armed BEFORE the first mutation: a failed (or ambiguous) root patch must not exit without
# a rollback. The error is one-shot (:once) so the rollback's own re-pause succeeds.
reset_state "$FIXTURES/running.json"
run_mode on;  assert_rc 0
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off patch-application:root:once; assert_rc 1
assert_output "cannot reactivate the root application"; assert_output "rolling back"
assert_state_lines 7                                            # the records survive
# the rollback ran: pg-backup was suspended by `on`, reset to false by the re-apply, and re-suspended again
[ "$(count_log2 'patch cronjob pg-backup' '"suspend":true')" = 2 ] || {
  echo "rollback did not run after the root patch failure" >&2; exit 1; }
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || {
  echo "pg-backup should be re-suspended by the rollback" >&2; exit 1; }
[ "$(state_get applications.root.automated)" = "False" ] || { echo "root should be paused again" >&2; exit 1; }

# ---------------------------------------------------------------- off fails after root reactivation -> rollback
# Fixture "root after failure": root already reactivated, Argo re-applied git (writers up), CronJobs suspended.
reset_state "$FIXTURES/off-root-failure.json"
seed_state_file
run_mode off get-applications-health; assert_rc 1
assert_output "cannot verify Argo CD health"; assert_output "rolling back"
off_root=$(log_line2 "patch application root" '"automated":{"prune"')
rb_root=$(log_line2_after "patch application root" '"automated":null' "$off_root")
[ -n "$off_root" ] && [ -n "$rb_root" ] || {
  echo "rollback did not re-pause the root app after the off patch" >&2; exit 1; }
assert_log "scale deployment writer --replicas=0"               # writers put back to 0
assert_no_log '"suspend":false'                                 # no CronJob was resumed
assert_state_lines 7                                            # the record survives a failed off
[ "$(state_get applications.root.automated)" = "False" ] || { echo "root should be paused again" >&2; exit 1; }
[ "$(state_get deployments.ingest/writer.replicas)" = "0" ] || { echo "writer should be back at 0" >&2; exit 1; }
[ "$(state_get cronjobs.backup/pg-backup.suspend)" = "True" ] || { echo "pg-backup should be suspended" >&2; exit 1; }

reset_state "$FIXTURES/off-root-failure.json"
seed_state_file
run_mode off get-applications; assert_rc 1
assert_output "cannot verify Argo CD auto-sync"; assert_output "rolling back"
assert_no_log '"suspend":false'

reset_state "$FIXTURES/off-root-failure.json"
seed_state_file
run_mode off get-applicationsets; assert_rc 1
assert_output "cannot verify Argo CD auto-sync"; assert_output "rolling back"
assert_no_log '"suspend":false'

# Argo stays paused / unhealthy: off fails and rolls back instead of resuming anything.
reset_state "$FIXTURES/restore-on.json"
seed_state_file
run_mode off; assert_rc 1
assert_output "still without auto-sync"; assert_output "rolling back"
assert_no_log '"suspend":false'
assert_state_lines 7

derive_fixture "$FIXTURES/off-root-failure.json" off-unhealthy '{"applications": {"root": {"health": "Progressing"}}}'
reset_state "$TMP/derived/off-unhealthy.json"
seed_state_file
run_mode off; assert_rc 1; assert_output "not ready"; assert_output "rolling back"
assert_no_log '"suspend":false'

derive_fixture "$FIXTURES/off-root-failure.json" off-sets-not-ready \
  '{"applicationsets": {"projects": {"resourcesUpToDate": "False"}}}'
reset_state "$TMP/derived/off-sets-not-ready.json"
seed_state_file
run_mode off; assert_rc 1; assert_output "not ready"
assert_no_log '"suspend":false'

derive_fixture "$FIXTURES/off-root-failure.json" off-sets-error-condition \
  '{"applicationsets": {"projects": {"errorOccurred": "True"}}}'
reset_state "$TMP/derived/off-sets-error-condition.json"
seed_state_file
run_mode off; assert_rc 1; assert_output "not ready"
assert_no_log '"suspend":false'

# Argo CD 3.5.6 without the ResourcesUpToDate condition: off succeeds and resumes the record.
derive_fixture "$FIXTURES/off-root-failure.json" off-sets-legacy \
  '{"applicationsets": {"projects": {"resourcesUpToDate": null, "errorOccurred": null}}}'
reset_state "$TMP/derived/off-sets-legacy.json"
seed_state_file
run_mode off; assert_rc 0
assert_log '"suspend":false'
assert_state_gone
assert_pre_gone                                                # existing state file, no pre-suspended record: OK

# ---------------------------------------------------------------- off fails mid-resume -> rollback re-suspends
reset_state "$FIXTURES/running.json"
run_mode on;  assert_rc 0
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off get-cronjob:openmetadata/openmetadata-window; assert_rc 1
assert_output "cannot read cronjob openmetadata/openmetadata-window while resuming"
assert_output "rolling back"
sf=$(log_line2 "patch cronjob spool-retention" '"suspend":false')     # resumed before the failure
st=$(log_last_line2 "patch cronjob spool-retention" '"suspend":true') # re-suspended by the rollback
[ -n "$sf" ] && [ -n "$st" ] && [ "$st" -gt "$sf" ] || {
  echo "rollback did not re-suspend the already-resumed spool-retention" >&2; exit 1; }
for c in openmetadata-window mlflow-window pg-backup lake-sync lake-restore-drill; do
  assert_no_log2 "patch cronjob $c" '"suspend":false'                 # never resumed
done
assert_state_lines 7
[ "$(state_get applications.root.automated)" = "False" ] || { echo "root should be paused again" >&2; exit 1; }
[ "$(state_get cronjobs.ingest/spool-retention.suspend)" = "True" ] || { echo "spool-retention should be suspended" >&2; exit 1; }

# An unguarded patch failure is caught by the ERR trap and rolls back too. The error is one-shot (:once): the
# rollback's re-suspend of the same CronJob must succeed (a persistent error would make the rollback INCOMPLETE).
reset_state "$FIXTURES/running.json"
run_mode on;  assert_rc 0
simulate_argo_reapply "$FIXTURES/running.json"
run_mode off patch-cronjob:backup/lake-sync:once; assert_rc 1
assert_output "unexpected command failure"; assert_output "rolling back"
off_root=$(log_line2 "patch application root" '"automated":{"prune"')
rb_root=$(log_line2_after "patch application root" '"automated":null' "$off_root")
[ -n "$off_root" ] && [ -n "$rb_root" ] || {
  echo "ERR trap did not roll back the root app" >&2; exit 1; }
assert_state_lines 7
[ "$(state_get cronjobs.backup/lake-sync.suspend)" = "True" ] || { echo "lake-sync should be re-suspended" >&2; exit 1; }

echo "restore-mode tests: OK"
