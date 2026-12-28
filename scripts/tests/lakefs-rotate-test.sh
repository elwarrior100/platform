#!/usr/bin/env bash
# Offline behavioral tests for lakefs-rotate.sh; fake kubectl/curl/nc, no cluster or cloud account.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin"
export FAKE_LOG="$TMP/calls.log"
: > "$FAKE_LOG"

cat > "$TMP/bin/kubectl" <<'PY'
#!/usr/bin/env python3
import base64, json, os, sys, time
args = sys.argv[1:]
scenario = os.environ.get("FAKE_SCENARIO", "safe")
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write("kubectl " + " ".join(args) + "\n")

def job(ns, name, status, spec=None):
    j = {"metadata": {"namespace": ns, "name": name}, "status": status}
    if spec is not None:
        j["spec"] = spec
    return j

def pod(ns, name, labels, phase):
    p = {"metadata": {"namespace": ns, "name": name, "labels": labels}}
    if phase is not None:
        p["status"] = {"phase": phase}
    return p

def fake_jobs(scenario):
    if scenario == "active-job":
        return [job("backup", "pg-backup", {"active": 1})]
    if scenario == "invalid-job":
        return [job("backup", "pg-backup", {"active": "abc"})]
    if scenario == "job-negative":
        return [job("backup", "pg-backup", {"active": -1})]
    if scenario == "job-unknown":
        return [job("backup", "pg-backup", {})]                      # no active, no conditions: UNKNOWN
    if scenario == "job-complete":
        return [job("backup", "pg-backup", {"conditions": [{"type": "Complete", "status": "True"}]})]
    if scenario == "job-failed-condition":
        return [job("backup", "pg-backup", {"conditions": [{"type": "Failed", "status": "True"}]})]
    if scenario == "job-condition-false":
        return [job("backup", "pg-backup", {"conditions": [{"type": "Complete", "status": "False"}]})]
    if scenario == "job-failed-pending-pod":
        return [job("backup", "pg-backup", {"failed": 1})]           # failed count is NOT terminal proof
    if scenario == "job-zero-failed-pod":
        return [job("backup", "pg-backup", {"active": 0, "failed": 1})]  # active=0 + failed count: still not proof
    if scenario == "job-suspended":
        return [job("backup", "pg-backup", {"active": 0}, {"suspend": True})]
    if scenario == "job-orphan-pod":
        return []                                   # the pod's Job is not in the Jobs listing at all
    if scenario in ("job-zero-running-pod", "job-zero-clean", "job-zero-nophase-pod"):
        return [job("backup", "pg-backup", {"active": 0})]
    return []

def fake_pods(scenario):
    if scenario == "job-failed-pending-pod":
        return [pod("backup", "pg-backup-xyz", {"job-name": "pg-backup"}, "Pending")]
    if scenario == "job-zero-running-pod":
        return [pod("backup", "pg-backup-abc", {"batch.kubernetes.io/job-name": "pg-backup"}, "Running")]
    if scenario == "job-zero-nophase-pod":
        return [pod("backup", "pg-backup-np", {"job-name": "pg-backup"}, None)]
    if scenario == "job-zero-clean":
        return [pod("backup", "pg-backup-ok", {"job-name": "pg-backup"}, "Succeeded")]
    if scenario == "job-zero-failed-pod":
        return [pod("backup", "pg-backup-f", {"job-name": "pg-backup"}, "Failed")]
    if scenario == "job-orphan-pod":
        return [pod("backup", "ghost-pod", {"job-name": "ghost-job"}, "Pending")]
    if scenario == "orphan-terminal-pod":
        return [pod("backup", "ghost-done", {"job-name": "ghost-job"}, "Succeeded")]
    return []

def listing(items):
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))

if args[:2] == ["get", "nodes"]:
    print("fake-node"); raise SystemExit(0)
if "port-forward" in args:
    time.sleep(300)
if "exec" in args:
    if any("s3.bucket.delete" in arg for arg in args):
        if scenario in ("bucket-delete-ok", "bucket-stuck"):
            open(os.environ["FAKE_LOG"] + ".bucket-deleted", "w").close()
        raise SystemExit(0)
    if scenario == "bucket-present":
        print("new-bucket  2026-01-01")
    raise SystemExit(0)
if any(word in args for word in ("patch", "scale", "wait")):
    raise SystemExit(0)
if "get" not in args:
    raise SystemExit(0)
i = args.index("get")
resource = args[i + 1]
name = args[i + 2] if len(args) > i + 2 else ""
jsonpath = next((a for a in args if a.startswith("jsonpath=")), "")
if resource == "namespace":
    if scenario == "env-error":
        print("simulated namespace API error", file=sys.stderr); raise SystemExit(1)
    if scenario in ("oracle", "oracle-incomplete"):
        print("backup")
elif resource == "cronjob":
    if scenario == "env-error" and name in ("lake-sync", "cost-guard"):
        print("simulated environment API error", file=sys.stderr); raise SystemExit(1)
    if name == "lake-sync":
        if scenario == "oracle": print(name)
        # local and oracle-incomplete: NotFound, successfully empty with --ignore-not-found
    elif name == "cost-guard":
        if scenario in ("oracle", "oracle-incomplete"): print(name)
    else:
        print(name)
elif resource == "applicationsets":
    if scenario == "api-error":
        print("simulated API error", file=sys.stderr); raise SystemExit(1)
    print("projects" if "syncPolicy" not in jsonpath else "projects=")
elif resource == "applications":
    print("root\ningest" if "syncPolicy" not in jsonpath else "root=\ningest=")
elif resource == "pods":
    if any(a.startswith("jsonpath=") for a in args):
        # the Airflow task-pod wait in pause (text jsonpath with a -l selector)
        if scenario == "pending": print("task=Pending")
        elif scenario == "pod-error": raise SystemExit(1)
    elif scenario == "pods-list-error":
        print("simulated pods API error", file=sys.stderr); raise SystemExit(1)
    else:
        listing(fake_pods(scenario))     # structured listing for assert_no_active_jobs
elif resource == "jobs":
    if any(a.startswith("jsonpath=") for a in args):
        raise SystemExit(0)              # selector jsonpath reads (e.g. the Oracle restore-drill lookup): none kept
    elif scenario == "jobs-list-error":
        print("simulated jobs API error", file=sys.stderr); raise SystemExit(1)
    else:
        listing(fake_jobs(scenario))     # structured listing for assert_no_active_jobs
elif resource == "configmaps":
    # structured JSON (kubectl -o json), as all_repo_consumers now requests; the inventory follows the declared
    # environment (local: ingest/airflow/data; oracle: + backup/ops), like envs/<env>/lake/kustomization.yaml
    if scenario == "consumers-invalid-json":
        print("this is not json {"); raise SystemExit(0)
    namespaces = ["data", "ingest", "airflow"] + (["backup", "ops"] if os.environ.get("LAKEFS_ROTATE_ENV") == "oracle" else [])
    repo = os.environ.get("FAKE_CONSUMER_REPO", "new")
    count = 0
    if scenario in ("consumers-flip-delete", "consumers-flip-undo"):
        # mutable fake: the answer CHANGES between the first and the second read (the check-then-act race)
        count_file = os.environ["FAKE_LOG"] + ".consumers-count"
        try:
            count = int(open(count_file).read() or "0")
        except OSError:
            count = 0
        open(count_file, "w").write(str(count + 1))
    items = []
    def add(ns, value):
        item = {"metadata": {"name": "lake-repository", "namespace": ns}}
        if value is not None:
            item["data"] = {"LAKEFS_REPOSITORY": value}
        items.append(item)
    for ns in namespaces:
        if scenario == "consumers-flip-delete":
            add(ns, "old" if (count >= 1 and ns == "ingest") else "new")
        elif scenario == "consumers-flip-undo":
            add(ns, "new" if (count >= 1 and ns == "data") else "old")
        elif scenario == "undo-safe":
            add(ns, "old")
        elif scenario == "consumers-missing" and ns == "airflow":
            continue
        elif scenario == "mixed" and ns == "ingest":
            add(ns, "old")
        elif scenario == "consumers-malformed" and ns == "ingest":
            add(ns, "Bad_Value!")
        elif scenario == "consumers-absent-value" and ns == "ingest":
            add(ns, None)
        else:
            add(ns, repo)
    if scenario == "consumers-duplicate":
        add("data", repo)
    print(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))
elif resource == "secret":
    print(base64.b64encode(b"SENTINEL-SECRET-VALUE").decode())   # sentinel: any leak into argv/log is caught
elif resource == "deployment":
    if scenario == "scheduler-running" and name == "airflow-scheduler": print("0/1")
    elif scenario == "writer-running" and name == "writer": print("0/1")
    else: print("0/0")
elif resource == "nodes":
    print("fake-node")
else:
    print(f"unexpected resource {resource}: {args}", file=sys.stderr); raise SystemExit(2)
PY

cat > "$TMP/bin/curl" <<'PY'
#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
scenario = os.environ.get("FAKE_SCENARIO", "safe")
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write("curl " + " ".join(args) + "\n")
url = args[-1]
if "-w" in args and "%{http_code}" in args:
    if url.endswith("/repositories/old"):
        print("404" if scenario in ("bucket-only-ready", "bucket-only-historical") else "200")
    else:
        print("500")
    raise SystemExit(0)
if url.endswith("/metadata"):
    meta = {"rotation_state": "read-only", "rotated_to": "new",
            "rotation_id": "rotation-A-B", "rotation_resume_id": "rotation-A-B",
            "delete_not_before": "2000-01-01T00:00:00Z"}
    if scenario != "no-resume":
        meta["rotation_resumed_at"] = "2026-01-01T00:00:00Z"
    if scenario == "historical-resume":
        meta["rotation_resume_id"] = "rotation-previous"
    print(json.dumps(meta))
elif url.endswith("/repositories/old"):
    if scenario == "missing-repo":
        print(json.dumps({}))
    elif scenario == "malformed-bucket":
        # a crafted API value: if any shell ever evaluated it, the pwned file would appear
        pwned = os.path.join(os.path.dirname(os.environ["FAKE_LOG"]), "pwned")
        print(json.dumps({"storage_namespace": f"s3://old$(touch {pwned})"}))
    else:
        print(json.dumps({"storage_namespace": "s3://old-bucket"}))
else:
    print(f"unexpected curl URL: {url}", file=sys.stderr); raise SystemExit(2)
PY

cat > "$TMP/bin/uv" <<'SH'
#!/bin/sh
echo "uv $*" >> "$FAKE_LOG"
case " $* " in
  *" resume-check "*)
    if [ "$FAKE_SCENARIO" = resume-check-error ]; then
      echo "REFUSED: simulated resume-check failure" >&2
      exit 1
    fi
    echo "new: destination, bucket and rotation state verified"
    exit 0
    ;;
  *" undo-check "*)
    echo "new"
    exit 0
    ;;
  *" source-head "*)
    if [ "$FAKE_SCENARIO" = source-advanced ]; then
      echo "REFUSED: main of old has advanced to def456 since new was seeded from abc123 (immediately before the delete); the pause did not hold" >&2
      exit 1
    fi
    echo "old: main still at the seeded commit abc123"
    exit 0
    ;;
  *" status "*)
    if [ "$FAKE_SCENARIO" = bucket-only-historical ]; then
      cat <<'JSON'
{"repository":"new","storage_namespace":"s3://new-bucket","metadata":{"rotation_from":"old","rotation_id":"current","rotation_resume_id":"previous","rotation_started_at":"2000-01-02T00:00:00Z","rotation_old_bucket":"old-bucket","rotation_resumed_at":"2000-01-01T00:00:00Z"},"releases":["gold-v1.0.0_202601010000"],"release_count":25,"latest_stable":{"release":"gold-v1.0.0_202601010000"}}
JSON
    else
      cat <<'JSON'
{"repository":"new","storage_namespace":"s3://new-bucket","metadata":{"rotation_from":"old","rotation_id":"rotation-A-B","rotation_resume_id":"rotation-A-B","rotation_started_at":"2000-01-01T00:00:00Z","rotation_old_bucket":"old-bucket","rotation_resumed_at":"2000-01-02T00:00:00Z"},"releases":["gold-v1.0.0_202601010000"],"release_count":25,"latest_stable":{"release":"gold-v1.0.0_202601010000"}}
JSON
    fi
    exit 0
    ;;
  *" bucket-others "*)
    echo ""
    exit 0
    ;;
  *" bucket-exists "*)
    case "$FAKE_SCENARIO" in
      bucket-present|bucket-stuck) echo true ;;
      bucket-error) echo "Error: s3.bucket.list failed" ;;
      bucket-empty) ;;
      bucket-exit-error) exit 1 ;;
      bucket-delete-ok)
        if [ -f "$FAKE_LOG.bucket-deleted" ]; then echo false; else echo true; fi
        ;;
      *) echo false ;;
    esac
    exit 0
    ;;
esac
exit "${FAKE_UV_RC:-0}"
SH
cat > "$TMP/bin/nc" <<'SH'
#!/bin/sh
exit 0
SH
cat > "$TMP/bin/seq" <<'SH'
#!/bin/sh
echo 1
SH
cat > "$TMP/bin/sleep" <<'SH'
#!/bin/sh
exit 0
SH
chmod +x "$TMP/bin/kubectl" "$TMP/bin/curl" "$TMP/bin/uv" "$TMP/bin/nc" "$TMP/bin/seq" "$TMP/bin/sleep"
# Bash 3.2 (macOS) does not reliably source process substitution here; use a real temporary file.
sed '/^case "\$CMD" in/,$d' "$ROOT/scripts/lakefs-rotate.sh" > "$TMP/rotate-lib.sh"

run_lib() {
  local function=$1 scenario=$2 declared=local
  case "$scenario" in oracle|oracle-incomplete|oracle-missing) declared=oracle ;; esac
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO="$scenario" LAKEFS_ROTATE_ENV="$declared" KUBECONFIG="$TMP/config" \
    bash -c 'fn=$2; source "$1"; "$fn"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$function" 2>&1)
  RC=$?
  set -e
}
run_pause() { run_lib pause "$1"; }
assert_rc() {
  [ "$RC" -eq "$1" ] || { echo "expected rc=$1, got $RC: $OUTPUT" >&2; exit 1; }
}
assert_output() {
  grep -F -- "$1" <<< "$OUTPUT" >/dev/null || { echo "missing '$1' in: $OUTPUT" >&2; exit 1; }
}
assert_log_lacks() {
  ! grep -F -- "$1" "$FAKE_LOG" >/dev/null || { echo "unexpected '$1' in the call log" >&2; exit 1; }
}

: > "$FAKE_LOG"
run_pause safe; assert_rc 0
! grep -F -- "--type json" "$FAKE_LOG" >/dev/null
grep -F -- "applicationset projects --type merge" "$FAKE_LOG" >/dev/null
grep -F -- '"suspend":true' "$FAKE_LOG" >/dev/null
run_pause oracle; assert_rc 0; assert_output "environment: oracle"
run_pause env-error; assert_rc 1; assert_output "cannot verify the environment"
run_pause oracle-incomplete; assert_rc 1; assert_output "--env oracle but markers are missing"
run_pause oracle-missing; assert_rc 1; assert_output "--env oracle but markers are missing"
run_pause pending; assert_rc 1; assert_output "Pending"
run_pause active-job; assert_rc 1; assert_output "Jobs still active"
run_pause invalid-job; assert_rc 1; assert_output "invalid active count"
run_pause job-negative; assert_rc 1; assert_output "invalid active count"
# fail-closed Job quiescence: absent .status.active is UNKNOWN (never zero); only a real terminal condition
# or numeric active=0 with NO nonterminal pod passes, and any nonterminal pod refuses whatever the counts say
run_pause job-unknown; assert_rc 1; assert_output "UNKNOWN"
run_pause job-condition-false; assert_rc 1; assert_output "UNKNOWN"
run_pause job-complete; assert_rc 0
run_pause job-failed-condition; assert_rc 0
run_pause job-suspended; assert_rc 0                    # spec.suspend=true + active=0 + no nonterminal pod passes
run_pause job-zero-clean; assert_rc 1; assert_output "active=0 alone proves nothing"   # active=0 alone no longer passes
run_pause job-zero-failed-pod; assert_rc 1; assert_output "active=0 alone proves nothing"  # failed=1 count is not proof either
run_pause job-zero-running-pod; assert_rc 1; assert_output "Running"
run_pause job-zero-nophase-pod; assert_rc 1; assert_output "phase absent"
run_pause job-failed-pending-pod; assert_rc 1; assert_output "Pending"
run_pause job-orphan-pod; assert_rc 1; assert_output "not in the Jobs listing"
run_pause orphan-terminal-pod; assert_rc 0               # a terminal-phase orphan pod does not refuse
run_pause jobs-list-error; assert_rc 1; assert_output "cannot read Jobs"
run_pause pods-list-error; assert_rc 1; assert_output "cannot read Pods"
run_pause api-error; assert_rc 1
run_pause pod-error; assert_rc 1; assert_output "cannot read Airflow task pods"
run_pause scheduler-running; assert_rc 1; assert_output "airflow/airflow-scheduler did not reach zero pods"
run_pause writer-running; assert_rc 1; assert_output "ingest/writer did not reach zero pods"

run_bucket() {
  local scenario=$1
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO="$scenario" LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'source "$1"; bucket_exists new-bucket' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
run_bucket safe; assert_rc 1                         # proven absent by structured false
run_bucket bucket-present; assert_rc 0
run_bucket bucket-error; assert_rc 2; assert_output "unrecognized ListBuckets response"
run_bucket bucket-empty; assert_rc 2; assert_output "unrecognized ListBuckets response"
run_bucket bucket-exit-error; assert_rc 2; assert_output "S3 ListBuckets failed"

run_delete_bucket() {
  local scenario=$1 bucket=${2:-new-bucket}
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO="$scenario" LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'b=$2; source "$1"; delete_bucket_verified "$b"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$bucket" 2>&1)
  RC=$?
  set -e
}
rm -f "$FAKE_LOG.bucket-deleted"
run_delete_bucket bucket-delete-ok; assert_rc 0; assert_output "deletion verified absent"
run_delete_bucket bucket-stuck; assert_rc 1; assert_output "still exists after the delete command"
run_delete_bucket safe; assert_rc 0; assert_output "already absent"

# delete_bucket_verified validates the name BEFORE any shell or API sees it: a crafted value is refused and no
# payload runs (the value would create $PWNED if anything evaluated it)
: > "$FAKE_LOG"
PWNED="$TMP/pwned"
run_delete_bucket safe "old\$(touch $PWNED)"
assert_rc 1
assert_output "not a valid repository/bucket name"
[ ! -e "$PWNED" ] || { echo "payload executed through the bucket name" >&2; exit 1; }
assert_log_lacks "weed shell"
assert_log_lacks "bucket-exists"

# weed shell interprets ';' as a command separator. The positional sh parameter alone would not stop that;
# name_ok must refuse the value before kubectl, the S3 API or weed shell sees it.
rm -f "$FAKE_LOG.bucket-deleted"
: > "$FAKE_LOG"
run_delete_bucket safe 'old; s3.bucket.delete -name new-bucket'
assert_rc 1
assert_output "not a valid repository/bucket name"
assert_log_lacks "weed shell"
assert_log_lacks "bucket-exists"
[ ! -e "$FAKE_LOG.bucket-deleted" ] || { echo "weed-shell separator reached the delete path" >&2; exit 1; }

# verified_value: exactly one unambiguous BUCKET=/NEW= line, never zero or several
run_verified_value() {
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'f=$2; k=$3; source "$1"; verified_value "$f" "$k"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$1" "$2" 2>&1)
  RC=$?
  set -e
}
printf 'BUCKET=a\nBUCKET=b\nNEW=x\n' > "$TMP/ambiguous.txt"
run_verified_value "$TMP/ambiguous.txt" BUCKET; assert_rc 1; assert_output "exactly one non-empty BUCKET= line"
printf 'NEW=x\n' > "$TMP/nobucket.txt"
run_verified_value "$TMP/nobucket.txt" BUCKET; assert_rc 1; assert_output "got 0"
printf 'BUCKET=ok-bucket\nNEW=x\n' > "$TMP/one.txt"
run_verified_value "$TMP/one.txt" BUCKET; assert_rc 0; assert_output "ok-bucket"

: > "$FAKE_LOG"
run_lib unpause safe; assert_rc 0
if grep -F '"suspend":false' "$FAKE_LOG" >/dev/null; then
  echo "unpause resumed CronJobs before verification" >&2; exit 1
fi

run_reconcile() {
  local modbus=$1 uv_rc=$2
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe FAKE_UV_RC="$uv_rc" \
    LAKEFS_ROTATE_ENV=local MODBUS_DIR="$modbus" KUBECONFIG="$TMP/config" \
    bash -c 'source "$1"; reconcile_new new' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
run_reconcile "$TMP/missing" 0; assert_rc 1; assert_output "reconciliation of new is mandatory"
# the complete modbus checkout fixture used by the preflight/reconcile/delete-old tests below
mkdir -p "$TMP/modbus/ingest" "$TMP/modbus/pipelines" "$TMP/modbus/tests/phase3"
: > "$TMP/modbus/tests/phase3/reconcile.py"
run_reconcile "$TMP/modbus" 1; assert_rc 1; assert_output "reconciliation of new failed"

# ---- MODBUS_DIR default and preflight_modbus: the checkout must be complete BEFORE pause or any mutation ----
run_modbus_default() {
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'unset MODBUS_DIR; source "$1"; printf "MODBUS_DIR=%s\n" "$MODBUS_DIR"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
run_modbus_default; assert_rc 0
grep -F -- "MODBUS_DIR=$ROOT/../modbus_data_platform" <<< "$OUTPUT" >/dev/null \
  || { echo "wrong MODBUS_DIR default: $OUTPUT" >&2; exit 1; }
! grep -F -- "modbus_data_plataform" <<< "$OUTPUT" >/dev/null \
  || { echo "MODBUS_DIR default still has the plataform typo" >&2; exit 1; }

run_preflight() {
  local modbus=$1
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local MODBUS_DIR="$modbus" KUBECONFIG="$TMP/config" \
    bash -c 'source "$1"; preflight_modbus' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
  RC=$?
  set -e
}
run_preflight "$TMP/missing"; assert_rc 1; assert_output "REFUSED: modbus checkout"
run_preflight "$TMP/missing"; assert_output "ingest/"
run_preflight "$TMP/modbus"; assert_rc 0
rm -rf "$TMP/modbus/pipelines"; run_preflight "$TMP/modbus"; assert_rc 1; assert_output "pipelines/"
mkdir -p "$TMP/modbus/pipelines"
rm -f "$TMP/modbus/tests/phase3/reconcile.py"; run_preflight "$TMP/modbus"; assert_rc 1; assert_output "tests/phase3/reconcile.py"
: > "$TMP/modbus/tests/phase3/reconcile.py"
rm -rf "$TMP/modbus/ingest"; run_preflight "$TMP/modbus"; assert_rc 1; assert_output "ingest/"
mkdir -p "$TMP/modbus/ingest"

# rotate refuses an incomplete checkout BEFORE pause or any other mutation (no port-forward, patch or scale)
: > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/missing" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" rotate old new new-bucket --env local --apply 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "REFUSED: modbus checkout"
assert_log_lacks "port-forward"
assert_log_lacks "patch"
assert_log_lacks "scale"

# resume refuses an incomplete checkout before mark-resumed/unpause; a complete one reaches the dry-run exit
: > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/missing" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" resume old new --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "REFUSED: modbus checkout"
assert_log_lacks "mark-resumed"
assert_log_lacks "scale"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" resume old new --env local 2>&1)
RC=$?
set -e
assert_rc 0
assert_output "dry run: --apply to unpause and verify"

# ---- check_consumers: the structured parser itself (duplicate/malformed/absent/missing/invalid JSON) ----
cm_json() {   # cm_json <out-file> <ns=repo>...   ("-" as repo = ConfigMap without data)
  python3 - "$@" <<'PY'
import json, sys
out, pairs = sys.argv[1], sys.argv[2:]
items = []
for pair in pairs:
    ns, _, repo = pair.partition("=")
    item = {"metadata": {"name": "lake-repository", "namespace": ns}}
    if repo != "-":
        item["data"] = {"LAKEFS_REPOSITORY": repo}
    items.append(item)
json.dump({"apiVersion": "v1", "kind": "List", "items": items}, open(out, "w"))
PY
}
run_consumers() {   # run_consumers <env> <expected> <json-file>
  local env=$1 scenario=safe
  [ "$env" = oracle ] && scenario=oracle
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO="$scenario" LAKEFS_ROTATE_ENV="$env" KUBECONFIG="$TMP/config" \
    bash -c 'e=$2; x=$3; f=$4; source "$1"; check_consumers "$e" "$x" "$f"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$env" "$2" "$3" 2>&1)
  RC=$?
  set -e
}
cm_json "$TMP/c.json" data=new ingest=new airflow=new
run_consumers local new "$TMP/c.json"; assert_rc 0; assert_output "consumers verified (local)"
# a local run must NOT require the Oracle namespaces (backup/ops absent here is correct)
cm_json "$TMP/c.json" data=new ingest=new airflow=new backup=new ops=new
run_consumers local new "$TMP/c.json"; assert_rc 0
run_consumers oracle new "$TMP/c.json"; assert_rc 0; assert_output "consumers verified (oracle)"
# ...but an Oracle run DOES require them, and local requires its own
cm_json "$TMP/c.json" data=new ingest=new airflow=new
run_consumers oracle new "$TMP/c.json"; assert_rc 1; assert_output "expected consumer backup/lake-repository is absent"
cm_json "$TMP/c.json" data=new ingest=new
run_consumers local new "$TMP/c.json"; assert_rc 1; assert_output "expected consumer airflow/lake-repository is absent"
cm_json "$TMP/c.json" data=new data=new ingest=new airflow=new
run_consumers local new "$TMP/c.json"; assert_rc 1; assert_output "duplicate lake-repository ConfigMap in namespace data"
cm_json "$TMP/c.json" data=new "ingest=Bad_Value!" airflow=new
run_consumers local new "$TMP/c.json"; assert_rc 1; assert_output "missing or malformed LAKEFS_REPOSITORY"
cm_json "$TMP/c.json" data=new ingest=- airflow=new
run_consumers local new "$TMP/c.json"; assert_rc 1; assert_output "missing or malformed LAKEFS_REPOSITORY"
cm_json "$TMP/c.json" data=new ingest=old airflow=new
run_consumers local new "$TMP/c.json"; assert_rc 1; assert_output "ingest/lake-repository names old, expected new"
echo "not json {" > "$TMP/c.json"
run_consumers local new "$TMP/c.json"; assert_rc 1; assert_output "as JSON"
echo '{"foo": 1}' > "$TMP/c.json"
run_consumers local new "$TMP/c.json"; assert_rc 1; assert_output "not a Kubernetes List"

: > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=mixed KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "ingest/lake-repository names old, expected new"
assert_log_lacks "-X DELETE"

# the same parser guards the real delete-old flow: duplicate, malformed, absent value, missing, invalid JSON
for scenario in consumers-duplicate consumers-malformed consumers-absent-value consumers-missing consumers-invalid-json; do
  : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO="$scenario" KUBECONFIG="$TMP/config" \
    "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
  RC=$?
  set -e
  assert_rc 1
  assert_log_lacks "-X DELETE"
  case "$scenario" in
    consumers-duplicate) assert_output "duplicate lake-repository ConfigMap in namespace data" ;;
    consumers-malformed|consumers-absent-value) assert_output "missing or malformed LAKEFS_REPOSITORY" ;;
    consumers-missing) assert_output "expected consumer airflow/lake-repository is absent" ;;
    consumers-invalid-json) assert_output "as JSON" ;;
  esac
done

set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=no-resume KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "resume was never recorded"

set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=historical-resume KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "current rotation resume was never recorded"
assert_log_lacks "-X DELETE"

: > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
RC=$?
set -e
assert_rc 0
assert_output "dry run: every condition holds"
assert_output "consumers verified (local)"
grep -F -- "resume-check old new" "$FAKE_LOG" >/dev/null
assert_log_lacks "-X DELETE"
assert_log_lacks "s3.bucket.delete"

# delete-old refuses an incomplete modbus checkout before the reconciliation and any delete
: > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/missing" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "REFUSED: modbus checkout"
assert_log_lacks "-X DELETE"
assert_log_lacks "s3.bucket.delete"

set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=resume-check-error LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "simulated resume-check failure"
grep -F -- "resume-check old new" "$FAKE_LOG" >/dev/null
assert_log_lacks "-X DELETE"

set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV='' KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old 2>&1)
RC=$?
set -e
assert_rc 2
assert_output "declare the environment explicitly"

set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=missing-repo LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "REFUSED: old does not exist"
! grep -F "ok: " <<< "$OUTPUT" >/dev/null

# a crafted bucket value coming back from the API is refused before any delete, and no payload runs
: > "$FAKE_LOG"
PWNED="$TMP/pwned"
rm -f "$PWNED"
set +e
OUTPUT=$(printf 'old\n' | PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=malformed-bucket LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local --apply 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "not a valid repository/bucket name"
[ ! -e "$PWNED" ] || { echo "payload executed through the API bucket value" >&2; exit 1; }
assert_log_lacks "-X DELETE"
assert_log_lacks "weed shell"

: > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=bucket-only-ready LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old new old-bucket --bucket-only --env local 2>&1)
RC=$?
set -e
assert_rc 0
assert_output "delete ONLY bucket"
assert_log_lacks "-X DELETE"
assert_log_lacks "s3.bucket.delete"

set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=bucket-only-historical LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old new old-bucket --bucket-only --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "current rotation_id"
assert_output "before rotation_started_at"

set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=bucket-only-present LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old new old-bucket --bucket-only --env local 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "--bucket-only requires old to be absent"

# ---- delete-old --apply: happy path, then the check-then-act race with a MUTABLE fake ----
: > "$FAKE_LOG"; rm -f "$FAKE_LOG.consumers-count"
set +e
OUTPUT=$(printf 'old\n' | PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local --apply 2>&1)
RC=$?
set -e
assert_rc 0
assert_output "lakeFS repository old deleted"
grep -F -- "-X DELETE" "$FAKE_LOG" >/dev/null
grep -F -- "source-head old new" "$FAKE_LOG" >/dev/null || { echo "delete-old did not re-prove the source head before the DELETE" >&2; exit 1; }
# credentials never in argv: no -u flag and no sentinel anywhere in the call log; curl used the config file
grep -F -- "-K " "$FAKE_LOG" >/dev/null || { echo "curl did not use the config file" >&2; exit 1; }
! grep -E '(^| )-u( |$)' "$FAKE_LOG" >/dev/null || { echo "curl -u present in argv" >&2; exit 1; }
assert_log_lacks "SENTINEL"

# the consumers flipped back to old between the first check and the confirmation: the re-read must catch it
: > "$FAKE_LOG"; rm -f "$FAKE_LOG.consumers-count"
set +e
OUTPUT=$(printf 'old\n' | PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=consumers-flip-delete LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local --apply 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "ingest/lake-repository names old, expected new"
assert_log_lacks "-X DELETE"

# delete-old --apply re-proves the frozen source head immediately before the DELETE: an advanced source refuses
: > "$FAKE_LOG"; rm -f "$FAKE_LOG.consumers-count"
set +e
OUTPUT=$(printf 'old\n' | PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=source-advanced LAKEFS_ROTATE_ENV=local \
  MODBUS_DIR="$TMP/modbus" KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" delete-old old --env local --apply 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "advanced"
grep -F -- "source-head old new" "$FAKE_LOG" >/dev/null
assert_log_lacks "-X DELETE"
assert_log_lacks "s3.bucket.delete"

# ---- undo-read-only: happy path and the same race guard before py writable ----
: > "$FAKE_LOG"; rm -f "$FAKE_LOG.consumers-count"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=undo-safe LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" undo-read-only old --env local --apply 2>&1)
RC=$?
set -e
assert_rc 0
assert_output "every consumer still names old"
grep -F "writable old" "$FAKE_LOG" >/dev/null

: > "$FAKE_LOG"; rm -f "$FAKE_LOG.consumers-count"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=consumers-flip-undo LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  "$ROOT/scripts/lakefs-rotate.sh" undo-read-only old --env local --apply 2>&1)
RC=$?
set -e
assert_rc 1
assert_output "data/lake-repository names new, expected old"
assert_log_lacks "writable"

# ---- the curl credentials file: 0600 inside the 0700 TMP, sentinel in the file, absent from argv ----
: > "$FAKE_LOG"
set +e
OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
  bash -c 'source "$1"; connect >/dev/null 2>&1; api_code "/repositories/old" >/dev/null; mode=$(stat -c "%a" "$CURL_CONFIG" 2>/dev/null || stat -f "%Lp" "$CURL_CONFIG"); printf "%s\n" "$mode"; grep -c SENTINEL "$CURL_CONFIG"' \
  "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>&1)
RC=$?
set -e
assert_rc 0
grep -qx "600" <<< "$OUTPUT" || { echo "curl config is not mode 600: $OUTPUT" >&2; exit 1; }
grep -qx "1" <<< "$OUTPUT" || { echo "curl config does not hold the credentials: $OUTPUT" >&2; exit 1; }
grep -F -- "-K " "$FAKE_LOG" >/dev/null || { echo "api_code did not use the config file" >&2; exit 1; }
! grep -E '(^| )-u( |$)' "$FAKE_LOG" >/dev/null || { echo "curl -u present in argv" >&2; exit 1; }
assert_log_lacks "SENTINEL"
# and the script source itself must not pass credentials with -u any more
if grep -nE 'curl[^|&]*[[:space:]]-u[[:space:]]' "$ROOT/scripts/lakefs-rotate.sh" >/dev/null; then
  echo "lakefs-rotate.sh still passes credentials with curl -u" >&2; exit 1
fi

# ---- curl config escaping: quotes, backslashes and newlines in the keys must round-trip exactly ----
run_escape() {
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    bash -c 'val=$2; source "$1"; curl_cfg_escape "$val"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" "$1" 2>"$TMP/escape.err")
  RC=$?
  set -e
}
run_escape 'plain-KEY_123'; assert_rc 0
[ "$OUTPUT" = 'plain-KEY_123' ] || { echo "escape changed a plain value: [$OUTPUT]" >&2; exit 1; }
run_escape 'a"b'; assert_rc 0
[ "$OUTPUT" = 'a\"b' ] || { echo "quote not escaped: [$OUTPUT]" >&2; exit 1; }
run_escape 'a\b'; assert_rc 0
[ "$OUTPUT" = 'a\\b' ] || { echo "backslash not escaped: [$OUTPUT]" >&2; exit 1; }
run_escape "$(printf 'x\ny')"; assert_rc 0
[ "$OUTPUT" = 'x\ny' ] || { echo "newline not escaped: [$OUTPUT]" >&2; exit 1; }

# round-trip through connect() and REAL curl against a local server: nasty credentials must arrive byte-exact
# in the Authorization header (a raw newline in the config used to yield EMPTY credentials)
NASTY_ID='a"b\c'
NASTY_SECRET=$(printf 'x\ny"z\\w')
if command -v curl >/dev/null 2>&1 && command -v python3 >/dev/null 2>&1; then
  REAL_CURL=$(command -v curl)
  : > "$TMP/auth.txt"; : > "$TMP/port.txt"
  python3 - "$TMP/port.txt" "$TMP/auth.txt" <<'PY' &
import http.server, sys, threading, time
port_file, out_file = sys.argv[1], sys.argv[2]
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with open(out_file, "a") as f:
            f.write(self.headers.get("Authorization", "") + "\n")
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
    def log_message(self, *a): pass
srv = http.server.HTTPServer(("127.0.0.1", 0), H)
open(port_file, "w").write(str(srv.server_address[1]))
threading.Thread(target=srv.serve_forever, daemon=True).start()
time.sleep(30)
PY
  SRV=$!
  for _ in $(seq 1 50); do [ -s "$TMP/port.txt" ] && break; sleep 0.1; done
  [ -s "$TMP/port.txt" ] || { echo "local test server did not start" >&2; kill "$SRV" 2>/dev/null; exit 1; }
  set +e
  CFG=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO=safe LAKEFS_ROTATE_ENV=local KUBECONFIG="$TMP/config" \
    NASTY_ID="$NASTY_ID" NASTY_SECRET="$NASTY_SECRET" \
    bash -c 'source "$1"
secret_value() {
  case "$3" in
    ADMIN_ACCESS_KEY_ID) printf "%s" "$NASTY_ID" ;;
    ADMIN_SECRET_ACCESS_KEY) printf "%s" "$NASTY_SECRET" ;;
    *) printf "%s" "s3-$3" ;;
  esac
}
connect >/dev/null 2>&1
cat "$CURL_CONFIG"' "$ROOT/scripts/lakefs-rotate.sh" "$TMP/rotate-lib.sh" 2>/dev/null)
  RC=$?
  set -e
  assert_rc 0
  expected_cfg=$(printf 'user = "a\\"b\\\\c:x\\ny\\"z\\\\w"')
  [ "$CFG" = "$expected_cfg" ] || { echo "curl config not escaped correctly: [$CFG]" >&2; kill "$SRV" 2>/dev/null; exit 1; }
  printf '%s\n' "$CFG" > "$TMP/roundtrip.cfg"; chmod 600 "$TMP/roundtrip.cfg"
  : > "$TMP/auth.txt"
  if ! "$REAL_CURL" -s -K "$TMP/roundtrip.cfg" -o /dev/null "http://127.0.0.1:$(cat "$TMP/port.txt")/"; then
    echo "real curl failed against the local server" >&2; kill "$SRV" 2>/dev/null; exit 1
  fi
  kill "$SRV" 2>/dev/null; wait "$SRV" 2>/dev/null || true   # wait returns 143 for the SIGTERMed server; do not let set -e eat it
  auth=$(head -1 "$TMP/auth.txt")
  decoded=$(printf '%s' "${auth#Basic }" | base64 -d 2>/dev/null)
  expected=$(printf '%s:%s' "$NASTY_ID" "$NASTY_SECRET")
  [ "$decoded" = "$expected" ] || { echo "credentials did not round-trip: got [$decoded] want [$expected]" >&2; exit 1; }
else
  echo "note: curl or python3 unavailable; skipping the real-curl round-trip test"
fi

PYTHONDONTWRITEBYTECODE=1 python3 - "$ROOT/scripts/lakefs_rotate.py" <<'PY'
import contextlib
import importlib.util
import io
import json
import sys

spec = importlib.util.spec_from_file_location("lakefs_rotate", sys.argv[1])
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

# A sharing repository on page 2 must block deletion just like one on page 1.
pages = {
    "": {"results": [{"id": "old", "storage_namespace": "s3://old-bucket"},
                     {"id": "unrelated", "storage_namespace": "s3://other"}],
         "pagination": {"has_more": True, "next_offset": "page-2"}},
    "page-2": {"results": [{"id": "sharing", "storage_namespace": "s3://old-bucket"}],
               "pagination": {"has_more": False, "next_offset": ""}},
}
module.api = lambda method, path, **query: pages[query.get("after", "")]
out = io.StringIO()
with contextlib.redirect_stdout(out):
    module.bucket_others("old", "old-bucket")
assert out.getvalue().split() == ["sharing"], out.getvalue()

class FakeS3:
    def list_buckets(self):
        return {"Buckets": [{"Name": "present"}]}
module.s3 = lambda: FakeS3()
for name, expected in (("present", "true"), ("absent", "false")):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        module.bucket_exists(name)
    assert out.getvalue().strip() == expected

def repo_by_name(name):
    return {"storage_namespace": "s3://old-bucket" if name == "old" else "s3://new-bucket"}

# bootstrap retries preserve the rotation identity/start; a new rotation never inherits A->B timestamps.
tag = "gold-v1.0.0_202601010000"
def bootstrap_api(method, route, /, body=None, raw=None, ok404=False, **query):
    if method == "GET" and route.endswith("/refs/main/objects"):
        if query.get("path") == module.POINTER:
            return json.dumps({"release": tag}).encode()
        if query.get("path") == f"_releases/{tag}/manifest.json":
            return json.dumps({"covers": {"day": "2026-01-01"}, "gates": {"g3": "pass"}}).encode()
    if method == "GET" and route.endswith(f"/tags/{tag}"):
        return {"id": tag}
    raise AssertionError((method, route, query))
module.api = bootstrap_api
module.paged = lambda path: [{"id": tag}]
module.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket"}
metadata_values = {"new": {"rotation_from": "old", "rotation_id": "rotation-A-B",
                            "rotation_started_at": "2000-01-01T00:00:00Z", "rotation_old_bucket": "old-bucket"}}
module.metadata = lambda name: dict(metadata_values[name])
captured = {}
module.set_metadata = lambda name, values: captured.update(values)
with contextlib.redirect_stdout(io.StringIO()):
    module.bootstrap("old", "new")
assert captured["rotation_id"] == "rotation-A-B"
assert captured["rotation_started_at"] == "2000-01-01T00:00:00Z"
metadata_values["new"] = {"rotation_from": "previous", "rotation_id": "rotation-A-B",
                           "rotation_started_at": "2000-01-01T00:00:00Z", "rotation_old_bucket": "previous-bucket"}
captured.clear()
with contextlib.redirect_stdout(io.StringIO()):
    module.bootstrap("old", "new")
assert captured["rotation_id"] != "rotation-A-B"
assert captured["rotation_started_at"] != "2000-01-01T00:00:00Z"
assert captured["rotation_old_bucket"] == "old-bucket"

# read-only records head/bucket/ID and saves the original protection before applying '*'.
# read_only re-proves the source head against the seed commit recorded in the destination (first execution too)
module.paged = lambda path, **query: iter([{"id": "seed1", "metadata": {"rotation_from": "old", "rotation_from_commit": "abc123"}}])
captured = {}
metadata_values = {"old": {}, "new": {"rotation_from": "old", "rotation_id": "rotation-A-B",
                                      "rotation_old_bucket": "old-bucket"}}
module.metadata = lambda name: dict(metadata_values[name])
module.head = lambda name: {"id": "abc123"}
module.repo = repo_by_name
def read_only_api(method, route, *args, **kwargs):
    if method == "GET" and route.endswith("branch_protection"):
        return [{"pattern": "main"}]
    return {}
module.api = read_only_api
module.set_metadata = lambda name, values: captured.update(values)
with contextlib.redirect_stdout(io.StringIO()):
    module.read_only("old", "new")
assert captured["rotation_new_head"] == "abc123"
assert captured["rotation_new_bucket"] == "new-bucket"
assert captured["rotation_id"] == "rotation-A-B"
assert json.loads(captured["rotation_previous_protection"]) == [{"pattern": "main"}]

# A->B->C: B was the destination of A->B and still has that ID/resume. Starting B->C must replace the identity,
# not mistake it for an incomplete baseline and not reuse the historical rotated_at/delete_not_before.
metadata_values = {
    "old": {"rotation_from": "A", "rotation_id": "rotation-A-B", "rotation_resume_id": "rotation-A-B",
            "rotation_resumed_at": "2000-01-01T00:00:00Z", "rotated_at": "2000-01-01T00:00:00Z",
            "delete_not_before": "2000-01-31T00:00:00Z"},
    "new": {"rotation_from": "old", "rotation_id": "rotation-B-C", "rotation_old_bucket": "old-bucket"},
}
captured.clear()
with contextlib.redirect_stdout(io.StringIO()):
    module.read_only("old", "new")
assert captured["rotation_id"] == "rotation-B-C"
assert captured["rotation_new_head"] == "abc123"
assert captured["rotated_at"] != "2000-01-01T00:00:00Z"
assert captured["delete_not_before"] != "2000-01-31T00:00:00Z"
assert "rotation_resume_id" not in captured and "rotation_resumed_at" not in captured

# A retry preserves both the original protection and the original baseline; a moved head is refused.
baseline_meta = {"rotation_previous_protection": json.dumps([{"pattern": "main"}]),
                 "rotation_new_head": "abc123", "rotation_new_bucket": "new-bucket",
                 "rotation_id": "rotation-A-B", "rotated_at": "2000-01-01T00:00:00Z",
                 "delete_not_before": "2000-01-31T00:00:00Z"}
captured.clear()
metadata_values = {"old": dict(baseline_meta), "new": {"rotation_from": "old", "rotation_id": "rotation-A-B",
                                                      "rotation_old_bucket": "old-bucket"}}
module.metadata = lambda name: dict(metadata_values[name])
module.api = lambda method, route, *args, **kwargs: ([{"pattern": "*"}]
    if method == "GET" and route.endswith("branch_protection") else {})
with contextlib.redirect_stdout(io.StringIO()):
    module.read_only("old", "new")
for key in ("rotation_previous_protection", "rotation_new_head", "rotation_new_bucket", "rotation_id"):
    assert key not in captured, (key, captured)  # final metadata does not rewrite the baseline
assert captured["rotated_at"] == baseline_meta["rotated_at"]
assert captured["delete_not_before"] == baseline_meta["delete_not_before"]
module.head = lambda name: {"id": "abc123" if name == "old" else "def456"}   # the NEW head moved; old is still frozen
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.read_only("old", "new")
except SystemExit as error:
    assert error.code != 0
else:
    raise AssertionError("retry accepted a moved head and could rewrite the baseline")
module.head = lambda name: {"id": "abc123"}

# read_only refuses, BEFORE any write, when the source advanced since the seed (first-execution guard) or when
# the destination carries no seed record of the source head.
metadata_values = {"old": {}, "new": {"rotation_from": "old", "rotation_id": "rotation-A-B",
                                      "rotation_old_bucket": "old-bucket"}}
captured.clear()
put_calls = []
def counting_api(method, route, *args, **kwargs):
    if method == "PUT":
        put_calls.append(route)
    return read_only_api(method, route, *args, **kwargs)
module.api = counting_api
module.head = lambda name: {"id": "abc123" if name == "new" else "def456"}   # old advanced since the seed
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.read_only("old", "new")
except SystemExit as error:
    assert "advanced" in str(error.code), error.code
else:
    raise AssertionError("read_only accepted a source that advanced since the seed")
assert captured == {} and put_calls == [], (captured, put_calls)   # refused before the first write
module.paged = lambda path, **query: iter([])                      # no seed commit records the source head
module.head = lambda name: {"id": "abc123"}
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.read_only("old", "new")
except SystemExit as error:
    assert "rotation_from_commit" in str(error.code), error.code
else:
    raise AssertionError("read_only accepted a destination without the seed record")
assert captured == {} and put_calls == [], (captured, put_calls)
# restore the fixtures the following tests rely on
module.paged = lambda path, **query: iter([{"id": "seed1", "metadata": {"rotation_from": "old", "rotation_from_commit": "abc123"}}])
module.api = read_only_api

# read_only re-proves the source head AGAIN in the window between the branch-protection PUT and the
# rotation_state metadata: a source that advanced there keeps the restrictive protection and is refused.
metadata_values = {"old": {}, "new": {"rotation_from": "old", "rotation_id": "rotation-A-B",
                                      "rotation_old_bucket": "old-bucket"}}
captured.clear()
put_calls.clear()
flip = {"head": "abc123"}
def flipping_api(method, route, *args, **kwargs):
    if method == "PUT" and route.endswith("branch_protection"):
        put_calls.append(route)
        flip["head"] = "def456"               # old advances in the PUT -> metadata window
        return {}
    return read_only_api(method, route, *args, **kwargs)
module.api = flipping_api
module.head = lambda name: {"id": flip["head"]}
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.read_only("old", "new")
except SystemExit as error:
    assert "STAYS applied" in str(error.code), error.code
else:
    raise AssertionError("read_only accepted a source that advanced between the PUT and the metadata")
assert len(put_calls) == 1, put_calls                 # the restrictive protection WAS applied and stays
assert "rotation_state" not in captured, captured     # ...but read-only was not recorded over the moved source
module.api = read_only_api
module.head = lambda name: {"id": "abc123"}

# B->C has independent source/destination fixtures. Markers left by A->B are historical, not proof for this rotation.
# rotation_previous_protection is part of possible source metadata: undo must be able to prove what it restores.
source_base = {"rotation_state": "read-only", "rotated_to": "C", "rotation_new_head": "abc123",
               "rotation_new_bucket": "c-bucket", "rotation_id": "rotation-B-C", "rotation_from": "A",
               "rotation_old_bucket": "a-bucket",
               "rotation_previous_protection": json.dumps([{"pattern": "main"}])}
destination_base = {"rotation_from": "B", "rotation_id": "rotation-B-C", "rotation_old_bucket": "b-bucket"}
metadata_values = {"B": dict(source_base), "C": dict(destination_base)}
module.metadata = lambda name: dict(metadata_values[name])

def use_rotation(source_meta=None, destination_meta=None, current="abc123", destination_exists=True):
    metadata_values["B"] = dict(source_meta or source_base)
    metadata_values["C"] = dict(destination_meta or destination_base)
    module.head = lambda name: {"id": current}
    def rotation_repo(name):
        if name == "B":
            return {"storage_namespace": "s3://b-bucket"}
        if name == "C" and destination_exists:
            return {"storage_namespace": "s3://c-bucket"}
        return None
    module.repo = rotation_repo

def refused(call):
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            call()
    except SystemExit as error:
        assert error.code != 0
    else:
        raise AssertionError("operation should have been refused")

use_rotation()
assert module.undo_precondition("B") == "C"
historical_destination = {**destination_base, "rotation_id": "rotation-A-B"}
current_resume = {**source_base, "rotation_resume_id": "rotation-B-C", "rotation_resumed_at": "2026-01-01T00:00:00Z"}
for label, source_meta, destination_meta, current in (
    ("current resume", current_resume, destination_base, "abc123"),
    ("missing baseline", {k: v for k, v in source_base.items() if k != "rotation_new_head"}, destination_base, "abc123"),
    ("moved head", source_base, destination_base, "def456"),
    ("destination with historical A->B ID", source_base, historical_destination, "abc123"),
):
    use_rotation(source_meta, destination_meta, current)
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            module.undo_precondition("B")
    except SystemExit as error:
        assert error.code == 1, (label, error.code)
    else:
        raise AssertionError(f"undo precondition accepted {label}")

# A historical A->B resume neither blocks nor authorizes undo of B->C; the current head is still checked.
historical_source = {**source_base, "rotation_resume_id": "rotation-A-B", "rotation_resumed_at": "2000-01-01T00:00:00Z"}
use_rotation(historical_source)
assert module.undo_precondition("B") == "C"
use_rotation(historical_source, current="def456")
refused(lambda: module.undo_precondition("B"))

use_rotation(destination_exists=False)
refused(lambda: module.resume_precondition("B", "C"))       # destination absent
refused(lambda: module.status("missing"))                   # status is non-zero, not a false success
use_rotation(current="def456")
refused(lambda: module.resume_precondition("B", "C"))       # head moved before FIRST resume
use_rotation(destination_meta=historical_destination)
refused(lambda: module.resume_precondition("B", "C"))       # destination ID is checked independently
use_rotation(historical_source, current="def456")
refused(lambda: module.resume_precondition("B", "C"))       # A->B cannot relax the B->C head check
use_rotation(current_resume, current="def456")
assert module.resume_precondition("B", "C")["rotated_to"] == "C"  # partial retry of THIS rotation is allowed
use_rotation(current_resume, historical_destination, "def456")
refused(lambda: module.resume_precondition("B", "C"))       # even a partial retry needs the same destination ID

use_rotation()
calls = []
module.set_metadata = lambda name, values: calls.append((name, values))
with contextlib.redirect_stdout(io.StringIO()):
    module.mark_resumed("B", "C")
assert {name for name, _ in calls} == {"B", "C"}, calls
assert all(values.get("rotation_resume_id") == "rotation-B-C" for _, values in calls), calls
assert all("rotation_resumed_at" in values for _, values in calls)
stamp = calls[0][1]["rotation_resumed_at"]
assert all(values["rotation_resumed_at"] == stamp for _, values in calls)
# An idempotent retry writes nothing and cannot move the resume timestamp.
for name, values in calls:
    metadata_values[name].update(values)
calls.clear()
with contextlib.redirect_stdout(io.StringIO()):
    module.mark_resumed("B", "C")
assert calls == [], calls

# ---- undo/writable require a PROVABLE rotation_previous_protection; the old[{"pattern": "main"}] fallback is gone ----
for label, break_it in (
    ("absent", lambda m: m.pop("rotation_previous_protection")),
    ("malformed JSON", lambda m: m.__setitem__("rotation_previous_protection", "not json{")),
    ("object instead of list", lambda m: m.__setitem__("rotation_previous_protection", json.dumps({"pattern": "main"}))),
    ("empty list", lambda m: m.__setitem__("rotation_previous_protection", "[]")),
    ("rule without pattern", lambda m: m.__setitem__("rotation_previous_protection", json.dumps([{"branches": ["main"]}]))),
    ("empty pattern", lambda m: m.__setitem__("rotation_previous_protection", json.dumps([{"pattern": ""}]))),
):
    broken = dict(source_base); break_it(broken)
    use_rotation(broken)
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            module.undo_precondition("B")
    except SystemExit as error:
        assert error.code == 1, (label, error.code)
    else:
        raise AssertionError(f"undo_precondition accepted a previous protection that is {label}")

# writable restores EXACTLY the saved rules and removes the rotation metadata
use_rotation()
api_calls = []
def writable_api(method, route, /, body=None, raw=None, ok404=False, **query):
    api_calls.append((method, route, body))
    return {}
module.api = writable_api
with contextlib.redirect_stdout(io.StringIO()):
    module.writable("B")
puts = [c for c in api_calls if c[0] == "PUT" and c[1].endswith("branch_protection")]
assert len(puts) == 1 and puts[0][2] == [{"pattern": "main"}], api_calls
deletes = [c for c in api_calls if c[0] == "DELETE" and c[1].endswith("/metadata")]
assert deletes and "rotation_state" in deletes[0][2]["keys"], api_calls

# writable's own guard (even with undo_precondition bypassed) refuses absent/malformed BEFORE any PUT
real_undo = module.undo_precondition
module.undo_precondition = lambda old: "C"
for label, break_it in (("absent", lambda m: m.pop("rotation_previous_protection")),
                        ("malformed", lambda m: m.__setitem__("rotation_previous_protection", "[]"))):
    broken = dict(source_base); break_it(broken)
    metadata_values["B"] = broken
    api_calls.clear()
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            module.writable("B")
    except SystemExit as error:
        assert error.code != 0, label
    else:
        raise AssertionError(f"writable accepted a previous protection that is {label}")
    assert not [c for c in api_calls if c[0] == "PUT"], (label, api_calls)
module.undo_precondition = real_undo

# ---- verify(): earlier archives are ordinary payload; this rotation's _archive/<old>/ is verified by CONTENT ----
import hashlib

def obj(path, data):
    return {"path": path, "path_type": "object", "checksum": hashlib.md5(data).hexdigest(), "size_bytes": len(data)}

commits_log = {
    "A": [{"id": "commitA1", "parents": [], "committer": "ci", "message": "a1", "creation_date": 1, "metadata": {}}],
    "B": [{"id": "commitB1", "parents": [], "committer": "ci", "message": "b1", "creation_date": 2, "metadata": {}},
          {"id": "commitB2", "parents": ["commitB1"], "committer": "ci", "message": "b2", "creation_date": 3, "metadata": {}}],
}
tags_log = {"A": [{"id": "gold-v1.0.0_202601010000", "commit_id": "commitA1"}], "B": []}

def fake_paged(path, **query):
    repo = path.split("/repositories/")[1].split("/")[0]
    if path.endswith("/commits"):
        return iter(commits_log[repo])
    if path.endswith("/tags"):
        return iter(tags_log[repo])
    raise AssertionError(path)

OBJECTS, CONTENT = {}, {}
def fake_objects(name, ref="main"):
    return [dict(o) for o in OBJECTS.get((name, ref), [])]
def fake_api(method, route, /, body=None, raw=None, ok404=False, **query):
    if method == "GET" and route.endswith("/refs/main/objects"):
        repo = route.split("/repositories/")[1].split("/")[0]
        return CONTENT[(repo, query["path"])]
    raise AssertionError((method, route, query))

module.paged = fake_paged
module.objects = fake_objects
module.api = fake_api
archive_A = module.archive_files("A", "commitA1")
archive_B = module.archive_files("B", "commitB2")
gold, silver = b"gold-bytes", b"silver-bytes"

def fill(listings, contents):
    OBJECTS.clear(); CONTENT.clear()
    for key, items in listings.items():
        OBJECTS[key] = [obj(p, d) for p, d in items.items()]
    CONTENT.update(contents)

def verify_fails(old, ref, new, label):
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            module.verify(old, ref, new)
    except SystemExit as error:
        assert error.code != 0, label
    else:
        raise AssertionError("verify accepted " + label)

b_main = {"gold/x.parquet": gold, "silver/y.parquet": silver, **archive_A}
# first rotation A->B: A has no archive of its own; B carries the fresh _archive/A/ with the exact seed content
fill({("A", "commitA1"): {"gold/x.parquet": gold, "silver/y.parquet": silver}, ("B", "main"): b_main},
     {("B", p): d for p, d in archive_A.items()})
with contextlib.redirect_stdout(io.StringIO()):
    module.verify("A", "commitA1", "B")

# second rotation B->C: _archive/A/ is payload of B and must arrive in C; _archive/B/ is verified by content
c_main = {"gold/x.parquet": gold, "silver/y.parquet": silver, **archive_A, **archive_B}
fill({("B", "commitB2"): b_main, ("C", "main"): c_main},
     {("C", p): d for p, d in c_main.items() if p.startswith("_archive/")})
with contextlib.redirect_stdout(io.StringIO()):
    module.verify("B", "commitB2", "C")

# the earlier archive must actually arrive: C without _archive/A/tags.json fails
c_missing_old = {k: v for k, v in c_main.items() if k != "_archive/A/tags.json"}
fill({("B", "commitB2"): b_main, ("C", "main"): c_missing_old},
     {("C", p): d for p, d in c_missing_old.items() if p.startswith("_archive/")})
verify_fails("B", "commitB2", "C", "B->C with the earlier archive incomplete")

# corrupted content of the fresh archive, SAME length: the size check passes, the content check must catch it
p = "_archive/B/commits.jsonl"
corrupted = dict(archive_B)
corrupted[p] = bytes([archive_B[p][0] ^ 1]) + archive_B[p][1:]
assert len(corrupted[p]) == len(archive_B[p])
c_corrupted = {"gold/x.parquet": gold, "silver/y.parquet": silver, **archive_A, **corrupted}
fill({("B", "commitB2"): b_main, ("C", "main"): c_corrupted},
     {("C", q): d for q, d in c_corrupted.items() if q.startswith("_archive/")})
verify_fails("B", "commitB2", "C", "B->C with corrupted _archive/B/ content")

# an unexpected extra file inside the fresh archive fails
c_extra = dict(c_main); c_extra["_archive/B/extra.txt"] = b"unexpected"
fill({("B", "commitB2"): b_main, ("C", "main"): c_extra},
     {("C", q): d for q, d in c_extra.items() if q.startswith("_archive/")})
verify_fails("B", "commitB2", "C", "B->C with an extra archive file")

# the fresh archive missing one of its two files fails
c_less = {k: v for k, v in c_main.items() if k != "_archive/B/tags.json"}
fill({("B", "commitB2"): b_main, ("C", "main"): c_less},
     {("C", q): d for q, d in c_less.items() if q.startswith("_archive/")})
verify_fails("B", "commitB2", "C", "B->C with _archive/B/tags.json absent")

# a payload object with a different checksum still fails
c_tampered = dict(c_main); c_tampered["gold/x.parquet"] = b"tampered"
fill({("B", "commitB2"): b_main, ("C", "main"): c_tampered},
     {("C", q): d for q, d in archive_B.items()})
verify_fails("B", "commitB2", "C", "B->C with a tampered payload object")

# ---- seed retry: rotation_from_commit must still be the CURRENT head of old; an advanced old is refused ----
module.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket"}
OBJECTS.clear(); CONTENT.clear()
OBJECTS[("new", "main")] = [obj("gold/x.parquet", gold)]
seed_commit = [{"id": "seed1", "metadata": {"rotation_from": "old", "rotation_from_commit": "commitOld1"}}]
module.paged = lambda path, **query: iter(seed_commit)
verified = []
module.verify = lambda old, ref, new: verified.append((old, ref, new))
module.head = lambda name: {"id": "commitOld1"}
with contextlib.redirect_stdout(io.StringIO()):
    module.seed("old", "new")
assert verified == [("old", "commitOld1", "new")], verified

module.head = lambda name: {"id": "commitOld2"}       # old advanced since the seed (the pause did not hold)
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.seed("old", "new")
except SystemExit as error:
    assert "advanced" in str(error.code), error.code
else:
    raise AssertionError("seed retry accepted an old repository that advanced")
assert verified == [("old", "commitOld1", "new")], "verify ran despite the refusal"

module.paged = lambda path, **query: iter([{"id": "seed1", "metadata": {"rotation_from": "old"}}])  # no commit recorded
module.head = lambda name: {"id": "commitOld1"}
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.seed("old", "new")
except SystemExit as error:
    assert "rotation_from_commit" in str(error.code), error.code
else:
    raise AssertionError("seed retry accepted a seed commit without rotation_from_commit")

# ---- seed FIRST execution: the source head is re-read before the merge and at the end, not only on retry ----
seed_state = {"head": "commitOld1", "commit_post": 0, "merge": 0}

def first_run_api(method, route, /, body=None, raw=None, ok404=False, **query):
    if method == "GET" and route == "/repositories/old/refs/main/commits":
        return {"results": [{"id": seed_state["head"], "creation_date": 1700000000}]}
    if method == "GET" and route == "/repositories/new/branches/rotation-seed":
        return None                                   # ok404: no leftover seed branch
    if method == "GET" and route == "/repositories/new/branches/rotation-seed/staging/backing":
        return {"physical_address": "s3://new-bucket/staging/loc1"}
    if method == "POST" and route == "/repositories/new/branches":
        return {}
    if method == "PUT" and route == "/repositories/new/branches/rotation-seed/staging/backing":
        return {}
    if method == "POST" and route == "/repositories/new/branches/rotation-seed/objects":
        return {}
    if method == "POST" and route == "/repositories/new/branches/rotation-seed/commits":
        seed_state["commit_post"] += 1
        return {}
    if method == "POST" and route == "/repositories/new/refs/rotation-seed/merge/main":
        seed_state["merge"] += 1
        return {"reference": "merge1"}
    if method == "DELETE" and route == "/repositories/new/branches/rotation-seed":
        return {}
    raise AssertionError((method, route, query))

def first_run_objects(name, ref="main"):
    if name == "new":
        return []                                     # empty destination main: first execution
    if name == "old" and ref == "commitOld1":
        return [{"path": "gold/x.parquet", "path_type": "object", "checksum": hashlib.md5(gold).hexdigest(),
                 "size_bytes": len(gold), "physical_address": "s3://old-bucket/data/gold/x.parquet",
                 "metadata": {}, "content_type": "application/octet-stream"}]
    raise AssertionError((name, ref))

def first_run_paged(path, **query):
    if path == "/repositories/old/refs/commitOld1/commits":
        return iter([{"id": "commitOld1", "parents": [], "committer": "ci", "message": "old main",
                      "creation_date": 1, "metadata": {}}])
    if path == "/repositories/old/tags":
        return iter([{"id": "gold-v1.0.0_202601010000", "commit_id": "commitOld1"}])
    raise AssertionError(path)

class FirstRunS3:
    def copy_object(self, Bucket, Key, CopySource, MetadataDirective):
        return {"CopyObjectResult": {"ETag": '"%s"' % hashlib.md5(gold).hexdigest()}}
    def head_object(self, Bucket, Key):
        return {"ContentLength": len(gold)}

module.api = first_run_api
module.objects = first_run_objects
module.paged = first_run_paged
module.s3 = lambda: FirstRunS3()
module.repo = lambda name: {"storage_namespace": f"s3://{name}-bucket"}
module.head = lambda name: {"id": seed_state["head"], "creation_date": 1700000000}
module.verify = lambda old, ref, new: verified.append((old, ref, new))
verified.clear()

# happy path: the copy, the merge and both head re-reads all see the same frozen source
with contextlib.redirect_stdout(io.StringIO()):
    module.seed("old", "new")
assert seed_state["commit_post"] == 1 and seed_state["merge"] == 1, seed_state
assert verified == [("old", "commitOld1", "new")], verified

# the source advances DURING the copy: refused before the seed commit/merge, main of new stays untouched
seed_state.update(head="commitOld1", commit_post=0, merge=0)
verified.clear()
class AdvancingS3(FirstRunS3):
    def copy_object(self, Bucket, Key, CopySource, MetadataDirective):
        seed_state["head"] = "commitOld2"             # something wrote to old while paused
        return super().copy_object(Bucket, Key, CopySource, MetadataDirective)
module.s3 = lambda: AdvancingS3()
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.seed("old", "new")
except SystemExit as error:
    assert "advanced" in str(error.code), error.code
else:
    raise AssertionError("first-run seed accepted a source that advanced during the copy")
assert seed_state["commit_post"] == 0 and seed_state["merge"] == 0, seed_state
assert verified == [], verified

# the source advances during verify (after the merge): refused at the end of the seed
seed_state.update(head="commitOld1", commit_post=0, merge=0)
verified.clear()
module.s3 = lambda: FirstRunS3()
def advancing_verify(old, ref, new):
    verified.append((old, ref, new))
    seed_state["head"] = "commitOld2"
module.verify = advancing_verify
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.seed("old", "new")
except SystemExit as error:
    assert "advanced" in str(error.code), error.code
else:
    raise AssertionError("first-run seed accepted a source that advanced after the merge")
assert seed_state["merge"] == 1, seed_state

# ---- source-head: the delete-time re-proof of the frozen source ----
module.paged = lambda path, **query: iter([{"id": "seed1", "metadata": {"rotation_from": "old", "rotation_from_commit": "commitOld1"}}])
module.head = lambda name: {"id": "commitOld1"}
out = io.StringIO()
with contextlib.redirect_stdout(out):
    module.source_head("old", "new")
assert "commitOld1" in out.getvalue()
module.head = lambda name: {"id": "commitOld2"}
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.source_head("old", "new")
except SystemExit as error:
    assert "advanced" in str(error.code), error.code
else:
    raise AssertionError("source-head accepted an advanced source")
module.paged = lambda path, **query: iter([])
try:
    with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
        module.source_head("old", "new")
except SystemExit as error:
    assert "rotation_from_commit" in str(error.code), error.code
else:
    raise AssertionError("source-head accepted a destination without the seed record")

assert '"rotation_old_bucket"' in open(sys.argv[1]).read()  # real bootstrap records retry evidence
print("lakefs rotate helper tests: OK")
PY

echo "lakefs-rotate tests: OK"
