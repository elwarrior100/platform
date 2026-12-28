#!/usr/bin/env bash
# Yearly rotation of the project's lakeFS repository (modbus ADR-021): a new repository in its own SeaweedFS bucket,
# seeded with the state of the old main, while the old one stays 30 days read-only and is then deleted.
# Every command is a DRY RUN unless --apply: it measures, checks and prints what it would do.
# Every command requires --env local|oracle (or LAKEFS_ROTATE_ENV=local|oracle); markers only cross-check it.
#
#   ./scripts/lakefs-rotate.sh rotate <old> <new> <new-bucket> [--apply] [--accept-full-overlap]
#        checks: the new repository and bucket do not exist; the real size of the old one; free disk for the copy;
#                the lake.env of this cluster still names <old>; on Oracle, "never in the 2 days after a FULL bundle of
#                the old bucket" (newest catalog of the lake copy; --accept-full-overlap to go on anyway, ADR-021 §5.2.4)
#        --apply: 1 pause (Argo CD auto-sync off, writer and Airflow scheduler at 0; the collector keeps filling the
#                 spool) · 2 new bucket + repository, main protected, GC rules (scripts/lakefs-repo.sh) · 3 copy of the
#                 old main inside SeaweedFS (scripts/lakefs_rotate.py seed: server-side copies, EUR 0, no Object Storage
#                 request) · 4 hooks (the project's quality/install_hooks.py) · 5 start-up release + LATEST_STABLE ·
#                 6 the old repository read-only (every branch protected); it leaves the GC and the lake copy by
#                 itself when lake.env changes (both read the CURRENT name only)
#   then, by hand: envs/<env>/lake/lake.env -> the new name and bucket; commit, push (Oracle: promote-oracle.sh)
#   ./scripts/lakefs-rotate.sh resume <old> <new> [--apply] [--keep-argo-paused]
#        Marks resume (undo becomes forbidden), turns Argo CD auto-sync back on and verifies the new ConfigMap, writer,
#        first bronze commit and mandatory spool <-> bronze reconciliation; on Oracle also a dump, the first (FULL) copy
#        and the restore drill. CronJobs stay suspended until every check succeeds. --keep-argo-paused: only for the
#        local drill, whose changes are not in git (it scales the writer and scheduler back by hand)
#   ./scripts/lakefs-rotate.sh delete-old <old> [--apply]
#        only after its 30 days, if <new> passed the reconciliation, the restore drill and a month of releases; you
#        type the old name by hand. Deletes the lakeFS repository and then its bucket, verifying absence via S3.
#   ./scripts/lakefs-rotate.sh delete-old <old> <new> <old-bucket> --bucket-only --env local|oracle [--apply]
#        recovery only after the repository was already deleted: revalidates the new repository's recorded rotation,
#        30 days, consumers, releases, drill and reconciliation before retrying just the verified bucket deletion.
#   ./scripts/lakefs-rotate.sh status <repository>
#   ./scripts/lakefs-rotate.sh undo-read-only <old> [--apply]     back to its protection before the rotation (only
#        before resume, every consumer still on <old>, and new main exactly at rotation_new_head; also local drill)
#
# Runbook: docs/runbook.md, "Yearly lakeFS repository rotation". The modbus checkout is $MODBUS_DIR (default: next to
# this repository). Keys are read from the cluster and passed in the environment only, never printed.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
MODBUS_DIR="${MODBUS_DIR:-$ROOT/../modbus_data_platform}"
# shellcheck source=scripts/lib.sh
. "$ROOT/scripts/lib.sh"; show_target

CMD="${1:-}"; shift || true
APPLY=false; ACCEPT_FULL=false; KEEP_ARGO=false; BUCKET_ONLY=false; POS=()
ENV="${LAKEFS_ROTATE_ENV:-}"
while [ $# -gt 0 ]; do
  case "$1" in
    --apply) APPLY=true ;; --accept-full-overlap) ACCEPT_FULL=true ;; --keep-argo-paused) KEEP_ARGO=true ;;
    --bucket-only) BUCKET_ONLY=true ;;
    --env) [ $# -ge 2 ] || { echo "--env needs local or oracle" >&2; exit 2; }; ENV=$2; shift ;;
    --env=*) ENV="${1#*=}" ;;
    --*) echo "unknown option $1" >&2; exit 1 ;; *) POS+=("$1") ;;
  esac
  shift
done
case "$ENV" in
  local|oracle) ;;
  *) echo "REFUSED: declare the environment explicitly with --env local|oracle or LAKEFS_ROTATE_ENV=local|oracle" >&2; exit 2 ;;
esac
name_ok() { [[ "$1" =~ ^[a-z0-9][a-z0-9-]{2,62}$ ]] || { echo "not a valid repository/bucket name: $1" >&2; exit 1; }; }

# The declaration is mandatory; markers are a cross-check, never a way to infer local from missing Oracle resources.
verify_env() {
  local backup_ns lake_sync cost_guard
  if ! backup_ns=$(kubectl get namespace backup --ignore-not-found -o jsonpath='{.metadata.name}'); then
    echo "REFUSED: cannot read the backup namespace; cannot verify the environment" >&2; exit 1
  fi
  if ! lake_sync=$(kubectl -n backup get cronjob lake-sync --ignore-not-found -o jsonpath='{.metadata.name}'); then
    echo "REFUSED: cannot read backup/lake-sync; cannot verify the environment" >&2; exit 1
  fi
  if ! cost_guard=$(kubectl -n ops get cronjob cost-guard --ignore-not-found -o jsonpath='{.metadata.name}'); then
    echo "REFUSED: cannot read ops/cost-guard; cannot verify the environment" >&2; exit 1
  fi
  if [ "$ENV" = oracle ]; then
    if [ "$backup_ns" != backup ] || [ "$lake_sync" != lake-sync ] || [ "$cost_guard" != cost-guard ]; then
      echo "REFUSED: --env oracle but markers are missing (backup=$backup_ns lake-sync=$lake_sync cost-guard=$cost_guard)" >&2
      exit 1
    fi
  elif [ -n "$backup_ns" ] || [ -n "$lake_sync" ] || [ -n "$cost_guard" ]; then
    echo "REFUSED: --env local but Oracle markers exist (backup=$backup_ns lake-sync=$lake_sync cost-guard=$cost_guard)" >&2
    exit 1
  fi
}
verify_env
echo "environment: $ENV (explicit; markers verified)" >&2

TMP="$(mktemp -d)"; chmod 700 "$TMP"; CURL_CONFIG="$TMP/curl.cfg"; PIDS=()
cleanup() {
  local rc=$?
  trap - EXIT
  for p in "${PIDS[@]:-}"; do
    [ -n "$p" ] && { kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; }
  done
  rm -rf "$TMP"
  exit "$rc"                                      # a terminated port-forward must not mask the real result
}
trap cleanup EXIT
START=$(date +%s); LAST=$START; TIMES=""
phase() {   # phase "<name>": closes the previous phase's clock and starts the next
  local now; now=$(date +%s)
  [ -n "${PHASE:-}" ] && TIMES="$TIMES$(printf '  %-34s %5d s' "$PHASE" $((now - LAST)))"$'\n'
  PHASE="$1"; LAST=$now
  [ -n "$1" ] && echo && echo "== $1 ($(date -u +%H:%M:%S) UTC)"
  return 0
}
summary() { phase ""; echo; echo "times:"; printf '%s' "$TIMES"; echo "  total                              $(( $(date +%s) - START )) s"; }

forward() {   # forward <ns> <target> <local port> <remote port>
  kubectl -n "$1" port-forward "$2" "$3:$4" >/dev/null 2>&1 & PIDS+=($!)
  for _ in $(seq 1 30); do nc -z 127.0.0.1 "$3" 2>/dev/null && return 0; sleep 1; done
  echo "port-forward to $1/$2 failed" >&2; exit 1
}
# curl_cfg_escape <value>: escape a value for a double-quoted curl config string. curl's config parser
# processes \", \\, \n, \r and \t inside double quotes (verified against curl 8.7.1: a RAW newline breaks the
# line-based parse and yields EMPTY credentials; an unescaped quote or backslash corrupts them), so escape the
# backslash first, then the quote, then the control characters. Every other byte passes through unchanged.
curl_cfg_escape() {
  local v=$1
  v=${v//\\/\\\\}
  v=${v//\"/\\\"}
  v=${v//$'\n'/\\n}
  v=${v//$'\r'/\\r}
  v=${v//$'\t'/\\t}
  printf '%s' "$v"
}
connect() {
  forward data svc/lakefs 18010 8000
  forward data pod/seaweedfs-0 18343 8333
  LAKEFS_ACCESS_KEY_ID="$(secret_value data lakefs-auth ADMIN_ACCESS_KEY_ID)"
  LAKEFS_SECRET_ACCESS_KEY="$(secret_value data lakefs-auth ADMIN_SECRET_ACCESS_KEY)"
  S3_ACCESS_KEY="$(secret_value data seaweedfs-auth S3_ACCESS_KEY)"
  S3_SECRET_KEY="$(secret_value data seaweedfs-auth S3_SECRET_KEY)"
  export LAKEFS_ENDPOINT=http://127.0.0.1:18010 S3_ENDPOINT=http://127.0.0.1:18343
  export LAKEFS_ACCESS_KEY_ID LAKEFS_SECRET_ACCESS_KEY S3_ACCESS_KEY S3_SECRET_KEY
  # curl reads the basic-auth pair from this private config file (0600 inside the 0700 $TMP, removed by the EXIT
  # trap): the keys never appear in argv, the process list or any log (same pattern as scripts/lakefs-repo.sh).
  # The values are escaped for the config syntax: a key containing a quote, backslash or newline must round-trip
  # into the Authorization header exactly, not corrupt the parse (curl_cfg_escape above).
  ( umask 077; printf 'user = "%s:%s"\n' "$(curl_cfg_escape "$LAKEFS_ACCESS_KEY_ID")" "$(curl_cfg_escape "$LAKEFS_SECRET_ACCESS_KEY")" > "$CURL_CONFIG" )
  chmod 600 "$CURL_CONFIG"
}
py() { uv run -q --with boto3 python -I "$ROOT/scripts/lakefs_rotate.py" "$@"; }
lakefs_curl() {   # curl with the lakeFS credentials from the private config file, never from argv (-u)
  [ -n "${CURL_CONFIG:-}" ] && [ -f "$CURL_CONFIG" ] \
    || { echo "REFUSED: no lakeFS curl credentials file (connect first)" >&2; return 1; }
  curl -K "$CURL_CONFIG" "$@"
}
api_code() { lakefs_curl -s -o /dev/null -w '%{http_code}' "$LAKEFS_ENDPOINT/api/v1$1"; }
bucket_exists() {
  local answer
  if ! answer=$(py bucket-exists "$1"); then
    echo "REFUSED: S3 ListBuckets failed; cannot prove whether bucket $1 exists" >&2
    return 2
  fi
  case "$answer" in
    true) return 0 ;;
    false) return 1 ;;
    *) echo "REFUSED: unrecognized ListBuckets response for $1: $answer" >&2; return 2 ;;
  esac
}

delete_bucket_verified() {
  local bucket=$1 rc
  name_ok "$bucket"     # the allowlist BEFORE the value nears a shell or the S3 API (defense in depth: callers validate too)
  if bucket_exists "$bucket"; then
    # Positional parameter keeps the value out of OS-shell syntax. name_ok above is additionally the barrier
    # against weed-shell command separators (weed shell itself interprets ';'), so both layers are required.
    if ! kubectl -n data exec seaweedfs-0 -- sh -c 'echo "s3.bucket.delete -name $1" | weed shell' _ "$bucket" >/dev/null; then
      echo "ERROR: bucket delete command failed for $bucket" >&2; return 1
    fi
  else
    rc=$?
    [ "$rc" -eq 1 ] || return "$rc"
    echo "bucket $bucket is already absent; nothing to delete"
    return 0
  fi
  if bucket_exists "$bucket"; then
    echo "ERROR: bucket $bucket still exists after the delete command" >&2; return 1
  else
    rc=$?
    [ "$rc" -eq 1 ] || return "$rc"
  fi
  echo "bucket $bucket deletion verified absent"
}

# verified_value <file> <key>: the single "<key>=<value>" line the check scripts print. Refuses when absent, empty
# or ambiguous (zero or several lines), so a crafted or duplicated API value can never steer the deletion.
verified_value() {
  local file=$1 key=$2 value count
  value=$(sed -n "s/^$key=//p" "$file")
  count=$(printf '%s\n' "$value" | grep -c . || true)   # grep -c exits 1 on a zero count; do not let set -e eat the refusal
  [ "$count" = 1 ] || { echo "REFUSED: expected exactly one non-empty $key= line in the verified checks, got $count" >&2; return 1; }
  printf '%s' "$value"
}
cm_repo() { kubectl -n "$1" get configmap lake-repository --ignore-not-found -o jsonpath='{.data.LAKEFS_REPOSITORY}'; }

# Every consumer, not only data: a repository is safe to delete only when all existing lake-repository ConfigMaps
# point at the expected one. Structured JSON (kubectl -o json), never namespace=value text: check_consumers parses
# and validates it fail-closed. kubectl errors propagate.
all_repo_consumers() {
  kubectl get configmaps --all-namespaces -o json
}

# check_consumers <env> <expected-repository> <configmaps.json>: validate the structured ConfigMap list. Refuses
# (REFUSED on stderr, rc 1) invalid JSON, duplicate namespaces, missing/malformed LAKEFS_REPOSITORY values,
# consumers that name another repository, and expected consumers that are absent. The expected inventory is
# derived from envs/<env>/lake/kustomization.yaml (the only place it is written), so a local run never requires
# the Oracle namespaces (and an Oracle run always requires them). Prints one summary line on success.
check_consumers() {
  python3 - "$ROOT" "$1" "$2" "$3" <<'PY'
import json, re, sys
root, env, expected, path = sys.argv[1:5]
try:
    with open(path) as fh:
        doc = json.load(fh)
except (OSError, ValueError) as e:
    sys.exit(f"REFUSED: cannot read the lake-repository ConfigMaps as JSON: {e}")
items = doc.get("items") if isinstance(doc, dict) else None
if not isinstance(items, list):
    sys.exit("REFUSED: the ConfigMap listing is not a Kubernetes List (no .items)")
try:
    with open(f"{root}/envs/{env}/lake/kustomization.yaml") as fh:
        kustomization = fh.read()
except OSError as e:
    sys.exit(f"REFUSED: cannot derive the expected consumers from envs/{env}/lake: {e}")
wanted = sorted({m.group(1) for line in kustomization.splitlines()
                 if "lake-repository" in line and "namespace:" in line
                 for m in [re.search(r"namespace:\s*([a-z0-9][a-z0-9-]*)", line)] if m})
if not wanted:
    sys.exit(f"REFUSED: envs/{env}/lake/kustomization.yaml declares no lake-repository namespace")
name_re = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}$")
seen, seen_ns, bad = {}, set(), []
for item in items:
    if not isinstance(item, dict):
        bad.append("the ConfigMap listing contains a non-object item"); continue
    meta = item.get("metadata") or {}
    if meta.get("name") != "lake-repository":
        continue
    ns = meta.get("namespace")
    value = (item.get("data") or {}).get("LAKEFS_REPOSITORY")
    if not isinstance(ns, str) or not ns:
        bad.append("a lake-repository ConfigMap has no metadata.namespace"); continue
    if ns in seen_ns:
        bad.append(f"duplicate lake-repository ConfigMap in namespace {ns}"); continue
    seen_ns.add(ns)
    if not isinstance(value, str) or not name_re.match(value):
        bad.append(f"{ns}/lake-repository has a missing or malformed LAKEFS_REPOSITORY ({value!r})"); continue
    seen[ns] = value
for ns in wanted:
    if ns not in seen:
        bad.append(f"expected consumer {ns}/lake-repository is absent (inventory: envs/{env}/lake)")
for ns, value in sorted(seen.items()):
    if value != expected:
        bad.append(f"{ns}/lake-repository names {value}, expected {expected}")
if bad:
    for message in bad:
        print("REFUSED: " + message, file=sys.stderr)
    sys.exit(1)
print(f"consumers verified ({env}): " + ", ".join(f"{ns}={value}" for ns, value in sorted(seen.items())))
PY
}

ROTATION_CRONWRITERS="ingest/spool-retention data/lakefs-gc backup/pg-backup backup/lake-sync ops/lake-restore-drill"
set_cron_suspend() {
  local wanted=$1 c ns cj out
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    if ! out=$(kubectl -n "$ns" get cronjob "$cj" --ignore-not-found -o jsonpath='{.metadata.name}'); then
      echo "cannot read cronjob $c" >&2; return 1
    fi
    [ -n "$out" ] || continue
    kubectl -n "$ns" patch cronjob "$cj" --type merge -p "{\"spec\":{\"suspend\":$wanted}}" >/dev/null
    echo "cronjob $c suspend=$wanted"
  done
}

# assert_no_active_jobs: FAIL-CLOSED proof that no Job can still write to the lake. A Job without
# .status.active is UNKNOWN, never zero, and active=0 ALONE proves nothing: a job passes only with
#   - real terminal proof (a Complete/Failed condition with status "True"), or
#   - spec.suspend=true (a suspended Job creates no Pods),
# and ANY pod of the job (labels job-name / batch.kubernetes.io/job-name) in a nonterminal phase
# (Pending/Running/Unknown/absent) refuses the pause whatever the counts say; active>0, negative or
# invalid also always refuses. A nonterminal pod whose Job is absent from the Jobs listing entirely
# (orphan: deleted Job, pod still running) refuses too. Structured JSON (kubectl -o json), parsed
# fail-closed: a malformed listing refuses.
assert_no_active_jobs() {
  local jobs="$TMP/jobs.json" pods="$TMP/pods.json"
  if ! kubectl get jobs --all-namespaces -o json > "$jobs"; then
    echo "cannot read Jobs" >&2; return 1
  fi
  if ! kubectl get pods --all-namespaces -o json > "$pods"; then
    echo "cannot read Pods (needed to prove the Jobs inactive)" >&2; return 1
  fi
  python3 - "$jobs" "$pods" <<'PY'
import json, sys

def load(path, what):
    try:
        with open(path) as fh:
            doc = json.load(fh)
    except (OSError, ValueError) as e:
        sys.exit(f"REFUSED: cannot read the {what} listing as JSON: {e}")
    items = doc.get("items") if isinstance(doc, dict) else None
    if not isinstance(items, list):
        sys.exit(f"REFUSED: the {what} listing is not a Kubernetes List (no .items)")
    return items

def as_dict(value):
    return value if isinstance(value, dict) else {}

jobs = load(sys.argv[1], "Job")
pods = load(sys.argv[2], "Pod")
TERMINAL_POD_PHASES = {"Succeeded", "Failed"}

# Pods that still belong to a Job, by either label the controllers use. A pod with no phase is UNKNOWN and
# counts as nonterminal: only Succeeded/Failed are proof that it stopped.
nonterminal = {}
for pod in pods:
    if not isinstance(pod, dict):
        sys.exit("REFUSED: the Pod listing contains a non-object item")
    meta = as_dict(pod.get("metadata"))
    labels = as_dict(meta.get("labels"))
    name = labels.get("job-name") or labels.get("batch.kubernetes.io/job-name")
    if not name:
        continue
    phase = as_dict(pod.get("status")).get("phase") or ""
    if phase not in TERMINAL_POD_PHASES:
        key = (meta.get("namespace") or "", name)
        nonterminal.setdefault(key, []).append(f"{meta.get('name', '?')} (phase {phase or 'absent'})")

bad, active, seen_keys = [], [], set()
for job in jobs:
    if not isinstance(job, dict):
        sys.exit("REFUSED: the Job listing contains a non-object item")
    meta = as_dict(job.get("metadata"))
    ns, name = meta.get("namespace") or "", meta.get("name") or ""
    if not ns or not name:
        bad.append("a Job has no metadata.namespace/name")
        continue
    seen_keys.add((ns, name))
    ref = f"{ns}/{name}"
    status = job.get("status")
    if status is None:
        status = {}
    elif not isinstance(status, dict):
        bad.append(f"Job {ref} has a malformed status")
        continue
    spec = job.get("spec")
    if spec is None:
        spec = {}
    elif not isinstance(spec, dict):
        bad.append(f"Job {ref} has a malformed spec")
        continue
    if nonterminal.get((ns, name)):
        bad.append(f"Job {ref} still has nonterminal pod(s): {', '.join(nonterminal[(ns, name)])}")
        continue
    count = status.get("active")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            bad.append(f"invalid active count for Job {ref} ({count!r})")
            continue
        if count > 0:
            active.append(f"{ref}({count})")
            continue
    conditions = status.get("conditions")
    if conditions is None:
        conditions = []
    elif not isinstance(conditions, list):
        bad.append(f"Job {ref} has malformed conditions")
        continue
    terminal = any(isinstance(c, dict) and c.get("type") in ("Complete", "Failed") and c.get("status") == "True"
                   for c in conditions)
    if terminal or spec.get("suspend") is True:
        continue                              # real terminal proof, or a suspended Job creates no Pods
    if count is None:
        bad.append(f"Job {ref} has no status.active, no Complete/Failed condition true and spec.suspend is not "
                   f"true: UNKNOWN, not assumed inactive")
    else:
        bad.append(f"Job {ref} has active=0 but no Complete/Failed condition true and spec.suspend is not true: "
                   f"active=0 alone proves nothing")
# a nonterminal pod whose Job is not in the Jobs listing at all (deleted Job, pod still running) refuses too
for (ns, name), pod_list in sorted(nonterminal.items()):
    if (ns, name) not in seen_keys:
        bad.append(f"nonterminal pod(s) of Job {ns}/{name}, which is not in the Jobs listing: {', '.join(pod_list)}")
if active:
    bad.append("Jobs still active: " + " ".join(active))
if bad:
    for message in bad:
        print("REFUSED: " + message, file=sys.stderr)
    sys.exit(1)
print(f"no Job can write: {len(jobs)} Job(s) checked, pod phases inspected")
PY
}

wait_deployment_zero() {
  local ns=$1 deployment=$2 state=""
  for _ in $(seq 1 90); do
    if ! state=$(kubectl -n "$ns" get deployment "$deployment" -o jsonpath='{.spec.replicas}{"/"}{.status.replicas}'); then
      echo "cannot read deployment $ns/$deployment while waiting for quiescence" >&2; return 1
    fi
    case "$state" in 0/|0/0) return 0 ;; esac
    sleep 10
  done
  echo "deployment $ns/$deployment did not reach zero pods (last state: $state)" >&2
  return 1
}

# preflight_modbus: prove the modbus checkout is complete BEFORE pause or any other mutation. A wrong
# MODBUS_DIR (a typo, a missing clone) must refuse here, not halfway through the rotation with the lake
# already paused and the new repository half-seeded. rotate needs pipelines/ (the hooks install), resume and
# delete-old need ingest/ and tests/phase3/reconcile.py (the mandatory spool <-> bronze reconciliation).
preflight_modbus() {
  local missing=""
  [ -d "$MODBUS_DIR/ingest" ] || missing="$missing ingest/"
  [ -d "$MODBUS_DIR/pipelines" ] || missing="$missing pipelines/"
  [ -f "$MODBUS_DIR/tests/phase3/reconcile.py" ] || missing="$missing tests/phase3/reconcile.py"
  if [ -n "$missing" ]; then
    echo "REFUSED: modbus checkout at $MODBUS_DIR is incomplete (missing:$missing)." >&2
    echo "Set MODBUS_DIR to the real modbus_data_platform checkout (default: next to this repository) and rerun." >&2
    return 1
  fi
  echo "ok: modbus checkout at $MODBUS_DIR has ingest/, pipelines/ and tests/phase3/reconcile.py"
}

reconcile_new() {
  local new=$1
  if [ ! -d "$MODBUS_DIR/ingest" ]; then
    echo "REFUSED: no modbus ingest checkout at $MODBUS_DIR; reconciliation of $new is mandatory" >&2
    return 1
  fi
  forward data svc/postgres 15442 5432
  INGEST_DSN="$(secret_value ingest ingest-db DATABASE_URL | sed 's#postgres.data.svc.cluster.local:5432#127.0.0.1:15442#')"
  if ! ( cd "$MODBUS_DIR/ingest" && INGEST_DSN="$INGEST_DSN" LAKEFS_REPOSITORY="$new" \
         uv run -q python "$MODBUS_DIR/tests/phase3/reconcile.py" ); then
    echo "REFUSED: reconciliation of $new failed; do not delete the old repository" >&2
    return 1
  fi
}

# ---- pause / unpause (the same mechanism as restore-mode.sh, but only the writers of the lake stop; lakeFS stays up)
pause() {
  kubectl -n argocd patch application root --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  sets_out=$(kubectl -n argocd get applicationsets -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  for s in $sets_out; do
    kubectl -n argocd patch applicationset "$s" --type merge \
      -p '{"spec":{"template":{"spec":{"syncPolicy":{"automated":null}}}}}' >/dev/null
  done
  app_out=$(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  for a in $app_out; do
    kubectl -n argocd patch application "$a" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  done
  echo "Argo CD auto-sync paused"
  set_cron_suspend true
  kubectl -n ingest scale deployment writer --replicas=0 >/dev/null
  kubectl -n airflow scale deployment airflow-scheduler --replicas=0 >/dev/null
  wait_deployment_zero ingest writer
  wait_deployment_zero airflow airflow-scheduler
  echo "writer and Airflow scheduler have zero pods (the collector keeps filling the spool); waiting for Airflow tasks..."
  left=""
  for _ in $(seq 1 90); do
    if ! left=$(kubectl -n airflow get pods -l kubernetes_executor=True -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.name}={.status.phase}{"\n"}{end}'); then
      echo "cannot read Airflow task pods" >&2; exit 1
    fi
    left=$(printf '%s\n' "$left" | grep -v -e '=Failed$' -e '^$' | tr -d ' ' || true)
    [ -z "$left" ] && break; sleep 10
  done
  [ -z "${left:-}" ] || { echo "Airflow tasks still active after 15 min (Running or Pending): $left" >&2; exit 1; }
  assert_no_active_jobs
  echo "no Airflow task or Job active: nothing writes to the lake"
}
unpause() {
  if [ "$KEEP_ARGO" = true ]; then
    kubectl -n ingest scale deployment writer --replicas=1 >/dev/null
    kubectl -n airflow scale deployment airflow-scheduler --replicas=1 >/dev/null
    echo "writer and scheduler back to 1 by hand; Argo CD stays PAUSED (--keep-argo-paused, local drill)"
  else
    kubectl -n argocd patch application root --type merge \
      -p '{"spec":{"syncPolicy":{"automated":{"prune":true,"selfHeal":true}}}}' >/dev/null
    echo "Argo CD root auto-sync back on: it re-applies every application from git (ConfigMap, replicas)"
  fi
  # CronJobs stay suspended until writer, first bronze, reconciliation and required backup/drill all succeed.
}

oracle_copy_checks() {   # ADR-021 §5.1 and §5.2: the lake copy in Object Storage during the transition
  local old_bucket="$1" sub="" ns latest full days
  [ "$old_bucket" = lake ] || sub="$old_bucket/"
  ns=$(oci os ns get --query data --raw-output)
  latest=$(oci os object list -ns "$ns" -bn platform-lake-backup --prefix "catalog/$sub" --all --query 'data[].name' --output json \
    | python3 -c 'import json,sys; p=sys.argv[1]; n=[x for x in json.load(sys.stdin) if "/" not in x[len(p):]]; print(max(n) if n else "")' "catalog/$sub")
  [ -n "$latest" ] || { echo "  no catalog of the copy of $old_bucket: the 2-day rule cannot be checked" >&2; return 1; }
  oci os object get -ns "$ns" -bn platform-lake-backup --name "$latest" --file "$TMP/cat.gz" >/dev/null
  full=$(gunzip -c "$TMP/cat.gz" | python3 -c 'import sys
bundles = sorted(line.split("\t")[1] for line in sys.stdin if "\t" in line and "-full" in line.split("\t")[1])
print(bundles[-1][:8] if bundles else "")')
  [ -n "$full" ] || { echo "  no full bundle is referred by $latest; cannot apply the 2-day rule" >&2; return 1; }
  days=$(python3 -c 'import datetime,sys; print((datetime.date.today()-datetime.datetime.strptime(sys.argv[1],"%Y%m%d").date()).days)' "$full")
  echo "  newest full bundle of $old_bucket: $full ($days day(s) ago; catalog $latest)"
  oci os bucket get -ns "$ns" -bn platform-lake-backup --fields approximateSize --query 'data."approximate-size"' --raw-output \
    | python3 -c 'import sys; b=int(sys.stdin.read()); print(f"  lake copy now: {b/1e9:.1f} GB; during the 9 days of the transition add one full copy of the new bucket (alarms at 12 GB for this bucket and 15 GB in all may fire: expected, see the runbook)")'
  if [ "$days" -lt 2 ]; then
    if [ "$ACCEPT_FULL" = true ]; then
      echo "  WARNING: within 2 days of a full bundle of the old bucket; going on (--accept-full-overlap): prune the old"
      echo "  copy by hand once the new one has its full verified: ./scripts/lake-backup-prune.sh --copy $old_bucket --retired --new-copy $NEW_BUCKET --repository $NEW --drill-job <kept-ops-job>"
    else
      echo "REFUSED: never rotate within 2 days after a full bundle of the old bucket (ADR-021 §5.1): two fulls of the"
      echo "old + one of the new could pass 20 GB. Wait $(( 2 - days )) day(s), or --accept-full-overlap (§5.2.4)."
      return 1
    fi
  fi
}

case "$CMD" in
  rotate)
    [ ${#POS[@]} -eq 3 ] || { echo "usage: $0 rotate <old> <new> <new-bucket> --env local|oracle [--apply] [--accept-full-overlap]" >&2; exit 1; }
    OLD="${POS[0]}"; NEW="${POS[1]}"; NEW_BUCKET="${POS[2]}"; name_ok "$OLD"; name_ok "$NEW"; name_ok "$NEW_BUCKET"
    [ "$OLD" != "$NEW" ] || { echo "old and new are the same" >&2; exit 1; }
    phase "checks"
    preflight_modbus     # BEFORE connect/pause/any mutation: a wrong MODBUS_DIR refuses here, not mid-rotation
    connect
    [ "$(api_code "/repositories/$OLD")" = 200 ] || { echo "REFUSED: $OLD does not exist" >&2; exit 1; }
    code=$(api_code "/repositories/$NEW")
    if [ "$code" = 404 ]; then
      if bucket_exists "$NEW_BUCKET"; then
        echo "REFUSED: bucket $NEW_BUCKET exists but repository $NEW does not (possible interrupted first run)." >&2
        echo "Inspect the bucket. If it is empty, either remove it or run scripts/lakefs-repo.sh $NEW $NEW_BUCKET once, then rerun this command." >&2
        exit 1
      else
        rc=$?
        [ "$rc" -eq 1 ] || exit "$rc"       # 1 = proven absent; 2 = listing error, never treat as absent
      fi
      echo "ok: $OLD exists, $NEW and bucket $NEW_BUCKET do not"
    elif [ "$code" = 200 ] && lakefs_curl -s "$LAKEFS_ENDPOINT/api/v1/repositories/$NEW" \
         | grep -q "\"storage_namespace\":\"s3://$NEW_BUCKET\""; then
      # an earlier --apply stopped half-way: every step below is idempotent (the seed only goes into an empty main,
      # or is recognised as done by its commit metadata)
      echo "CONTINUING: $NEW already exists in s3://$NEW_BUCKET (an earlier --apply stopped); the steps are idempotent"
    else
      echo "REFUSED: $NEW already exists (HTTP $code), not in s3://$NEW_BUCKET" >&2; exit 1
    fi
    have=$(cm_repo data)
    if [ -z "$have" ]; then
      echo "note: no ConfigMap data/lake-repository in this cluster (lake.env not deployed yet): the components use their default"
    elif [ "$have" != "$OLD" ]; then
      echo "REFUSED: this cluster's lake.env names $have, not $OLD" >&2; exit 1
    else
      echo "ok: lake.env of this cluster names $OLD"
    fi
    py measure "$OLD" | tee "$TMP/measure.txt"
    need=$(sed -n 's/.*TO COPY.*objects, \([0-9,.]*\) MB/\1/p' "$TMP/measure.txt" | tr -d ,)
    free=$(kubectl -n data exec seaweedfs-0 -- df -Pk /data | awk 'NR==2 {print $4}')
    python3 -c 'import sys; need, free = float(sys.argv[1]) * 1e6, int(sys.argv[2]) * 1024
print(f"disk: the copy needs {need/1e9:.2f} GB, SeaweedFS has {free/1e9:.1f} GB free")
sys.exit(0 if free > 2 * need + 2e9 else "REFUSED: less than twice the copy + 2 GB free on the SeaweedFS volume")' "$need" "$free"
    OLD_BUCKET=$(lakefs_curl -s "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD" \
      | python3 -c 'import json,sys,urllib.parse; print(urllib.parse.urlparse(json.load(sys.stdin)["storage_namespace"]).netloc)')
    if [ "$ENV" = oracle ]; then
      echo "lake copy in Object Storage (a few read requests):"
      oracle_copy_checks "$OLD_BUCKET" || exit 1
    else
      echo "local cluster: no Object Storage copy here, so the rule \"never within 2 days of a full bundle of the old"
      echo "bucket\" and the 12/15 GB alarms do not apply (on Oracle this script checks the newest catalog and refuses)"
    fi
    if [ "$APPLY" != true ]; then
      phase ""
      cat <<EOF

PLAN (dry run; nothing changed). With --apply:
  1. pause: Argo CD auto-sync off; ingest/writer and airflow-scheduler to 0 (the collector keeps the spool)
  2. scripts/lakefs-repo.sh $NEW $NEW_BUCKET: bucket, repository s3://$NEW_BUCKET, main protected, GC rules
  3. copy main of $OLD (above: TO COPY) into $NEW, inside SeaweedFS; + _archive/$OLD/ (commits of main, tags)
  4. hooks: $MODBUS_DIR/quality/install_hooks.py with LAKEFS_REPOSITORY=$NEW
  5. start-up release + LATEST_STABLE in $NEW
  6. $OLD read-only (branch protection "*"), metadata rotated_to=$NEW, delete_not_before = +30 days
  then by hand: envs/$ENV/lake/lake.env = $NEW / $NEW_BUCKET, commit, push$([ "$ENV" = oracle ] && echo ", promote-oracle.sh"); then
  $0 resume $OLD $NEW --env $ENV --apply
EOF
      exit 0
    fi
    phase "1 pause"
    pause
    phase "2 new bucket and repository"
    "$ROOT/scripts/lakefs-repo.sh" "$NEW" "$NEW_BUCKET"
    phase "3 copy (seed)"
    py seed "$OLD" "$NEW"
    phase "4 hooks"
    ( cd "$MODBUS_DIR/pipelines" && LAKEFS_REPOSITORY="$NEW" uv run -q python ../quality/install_hooks.py )
    phase "5 start-up release"
    py bootstrap "$OLD" "$NEW"
    phase "6 old repository read-only"
    py read-only "$OLD" "$NEW"
    summary
    cat <<EOF

DONE. The lake is PAUSED (writer and scheduler at 0, Argo CD auto-sync off). Now:
  1. envs/$ENV/lake/lake.env:  LAKEFS_REPOSITORY=$NEW  and  LAKE_BUCKET=$NEW_BUCKET
  2. commit + push$([ "$ENV" = oracle ] && echo "; ./scripts/promote-oracle.sh")
  3. $0 resume $OLD $NEW --env $ENV --apply
To go back instead (nothing was written in $NEW yet): $0 undo-read-only $OLD --env $ENV --apply, then
./scripts/restore-mode.sh off (Argo CD puts everything back from git, still on $OLD).
EOF
    ;;

  resume)
    [ ${#POS[@]} -eq 2 ] || { echo "usage: $0 resume <old> <new> --env local|oracle [--apply] [--keep-argo-paused]" >&2; exit 1; }
    OLD="${POS[0]}"; NEW="${POS[1]}"
    connect
    py resume-check "$OLD" "$NEW"
    preflight_modbus     # before mark-resumed/unpause: resume needs the reconciliation checkout, refuse early
    if [ "$APPLY" != true ]; then echo "dry run: --apply to unpause and verify"; exit 0; fi
    py mark-resumed "$OLD" "$NEW"       # repeats the destination check immediately before unpause
    phase "1 unpause"
    unpause
    phase "2 writer on $NEW"
    for _ in $(seq 1 60); do [ "$(cm_repo ingest)" = "$NEW" ] && break; sleep 10; done
    [ "$(cm_repo ingest)" = "$NEW" ] || { echo "ConfigMap ingest/lake-repository does not name $NEW after 10 min (lake.env committed and synced?)" >&2; exit 1; }
    kubectl -n ingest delete pod -l app=writer --wait=false >/dev/null 2>&1 || true   # reads the ConfigMap at start
    kubectl -n ingest rollout status deployment writer --timeout=300s >/dev/null
    echo "writer restarted; LAKEFS_REPOSITORY in its pod: $(kubectl -n ingest exec deploy/writer -- printenv LAKEFS_REPOSITORY)"
    phase "3 first bronze commit in $NEW"
    since=$(date +%s); got=""
    for _ in $(seq 1 120); do
      got=$(lakefs_curl -s "$LAKEFS_ENDPOINT/api/v1/repositories/$NEW/refs/main/commits?amount=20" \
        | python3 -c 'import json,sys; s=int(sys.argv[1]); r=[c for c in json.load(sys.stdin)["results"] if c["message"].startswith("bronze") and c["creation_date"]>=s-60]; print(r[0]["message"] if r else "")' "$since")
      [ -n "$got" ] && break; sleep 10
    done
    [ -n "$got" ] || { echo "no bronze commit in $NEW after 20 min" >&2; exit 1; }
    echo "bronze in $NEW: $got"
    phase "4 reconciliation spool <-> bronze"
    reconcile_new "$NEW"
    phase "5 backups"
    if [ "$ENV" = oracle ]; then
      t=$(date +%Y%m%d%H%M)
      kubectl -n backup create job "pg-backup-rotation-$t" --from=cronjob/pg-backup >/dev/null
      kubectl -n backup wait --for=condition=complete "job/pg-backup-rotation-$t" --timeout=1800s >/dev/null
      echo "dump done; first copy of the new bucket (FULL: its catalog folder is empty)..."
      kubectl -n backup create job "lake-sync-rotation-$t" --from=cronjob/lake-sync >/dev/null
      kubectl -n backup wait --for=condition=complete "job/lake-sync-rotation-$t" --timeout=3600s >/dev/null
      kubectl -n backup logs "job/lake-sync-rotation-$t" -c bundle | tail -5
      "$ROOT/scripts/lake-restore-test.sh"
    else
      echo "local cluster: no dump, lake copy or restore drill here (Oracle only)"
    fi
    phase "6 resume CronJobs"
    set_cron_suspend false
    summary
    echo; echo "$OLD stays read-only until $(date -u -v+30d +%Y-%m-%d 2>/dev/null || date -u -d '+30 days' +%Y-%m-%d); then: $0 delete-old $OLD --env $ENV"
    ;;

  delete-old)
    if [ "$BUCKET_ONLY" = true ]; then
      [ ${#POS[@]} -eq 3 ] || { echo "usage: $0 delete-old <old> <new> <old-bucket> --bucket-only --env local|oracle [--apply]" >&2; exit 1; }
      OLD="${POS[0]}"; NEW="${POS[1]}"; OLD_BUCKET="${POS[2]}"
      name_ok "$OLD"; name_ok "$NEW"; name_ok "$OLD_BUCKET"
      connect
      code=$(api_code "/repositories/$OLD")
      [ "$code" = 404 ] || { echo "REFUSED: --bucket-only requires $OLD to be absent (HTTP $code)" >&2; exit 1; }
      py status "$NEW" > "$TMP/new.json"
      python3 - "$TMP/new.json" "$OLD" "$NEW" "$OLD_BUCKET" > "$TMP/check.txt" <<'PY' || { cat "$TMP/check.txt"; exit 1; }
import datetime, json, sys
s = json.load(open(sys.argv[1])); old, new, bucket = sys.argv[2:5]
m = s.get("metadata", {}); bad = []
if s.get("repository") != new: bad.append(f"status is for {s.get('repository')}, not {new}")
if m.get("rotation_from") != old: bad.append(f"new repository has rotation_from={m.get('rotation_from')}, expected {old}")
if m.get("rotation_old_bucket") != bucket: bad.append("new repository does not prove the supplied old bucket")
rotation_id = m.get("rotation_id", "")
resumed_text = m.get("rotation_resumed_at", "")
if not rotation_id or m.get("rotation_resume_id") != rotation_id or not resumed_text:
    bad.append("new repository has no resume marker for the current rotation_id")
start = m.get("rotation_started_at", "")
try:
    started = datetime.datetime.fromisoformat(start.replace("Z", "+00:00"))
    resumed = datetime.datetime.fromisoformat(resumed_text.replace("Z", "+00:00"))
    if resumed < started:
        bad.append(f"rotation_resumed_at {resumed_text} is before rotation_started_at {start}")
    if datetime.datetime.now(datetime.timezone.utc) < started + datetime.timedelta(days=30):
        bad.append(f"its 30 days are not over (rotation_started_at {start})")
except (ValueError, TypeError):
    bad.append(f"invalid rotation timestamps started={start!r} resumed={resumed_text!r}")
print("BUCKET=" + bucket); print("NEW=" + new)
for message in bad: print("REFUSED: " + message)
sys.exit(1 if bad else 0)
PY
    else
      [ ${#POS[@]} -eq 1 ] || { echo "usage: $0 delete-old <old> --env local|oracle [--apply]" >&2; exit 1; }
      OLD="${POS[0]}"; name_ok "$OLD"
      connect
      lakefs_curl -s "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD/metadata" > "$TMP/meta.json"
      lakefs_curl -s "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD" > "$TMP/repo.json"
    python3 - "$TMP/meta.json" "$TMP/repo.json" "$OLD" > "$TMP/check.txt" <<'PY' || { cat "$TMP/check.txt"; exit 1; }
import datetime, json, sys, urllib.parse
meta, repo, old = json.load(open(sys.argv[1])), json.load(open(sys.argv[2])), sys.argv[3]
bad = []
if "storage_namespace" not in repo: sys.exit(f"REFUSED: {old} does not exist")
if meta.get("rotation_state") != "read-only": bad.append(f"{old} was never rotated (no rotation_state=read-only)")
rotation_id = meta.get("rotation_id", "")
if not rotation_id or meta.get("rotation_resume_id") != rotation_id or not meta.get("rotation_resumed_at"):
    bad.append("current rotation resume was never recorded; delete-old requires the verified resume workflow")
new = meta.get("rotated_to", "")
if not new: bad.append(f"{old} has no rotated_to metadata")
nb = meta.get("delete_not_before", "")
if not nb or datetime.datetime.now(datetime.timezone.utc) < datetime.datetime.fromisoformat(nb.replace("Z", "+00:00")):
    bad.append(f"its 30 days are not over (delete_not_before {nb or '?'})")
print("BUCKET=" + urllib.parse.urlparse(repo["storage_namespace"]).netloc); print("NEW=" + new)
for b in bad: print("REFUSED: " + b)
sys.exit(1 if bad else 0)
PY
    fi
    # exactly one unambiguous BUCKET=/NEW= out of the verified checks, then the name allowlist on both
    OLD_BUCKET=$(verified_value "$TMP/check.txt" BUCKET) || exit 1
    NEW=$(verified_value "$TMP/check.txt" NEW) || exit 1
    name_ok "$OLD_BUCKET"; name_ok "$NEW"
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot read all lake-repository ConfigMaps" >&2; exit 1
    fi
    check_consumers "$ENV" "$NEW" "$TMP/consumers.json" || exit 1
    echo "ok: $OLD rotated to $NEW (the current one), its 30 days are over; its bucket: $OLD_BUCKET"
    if [ "$BUCKET_ONLY" != true ]; then
      py resume-check "$OLD" "$NEW"       # proves both repositories share THIS rotation_id and resume marker
    fi
    # nothing else may live in that bucket
    if ! others=$(py bucket-others "$OLD" "$OLD_BUCKET"); then
      echo "REFUSED: cannot list every repository that shares bucket $OLD_BUCKET" >&2; exit 1
    fi
    [ -z "$others" ] || { echo "REFUSED: the bucket $OLD_BUCKET also holds $others" >&2; exit 1; }
    # a month of releases in the new one
    py status "$NEW" > "$TMP/new.json"
    python3 - "$TMP/new.json" <<'PY' || exit 1
import datetime, json, sys
s = json.load(open(sys.argv[1])); m = s["metadata"]
start = m.get("rotation_started_at", "")
days = {t.rsplit("_", 1)[1][:8] for t in s["releases"]}
print(f"new repository {s['repository']}: {s['release_count']} releases, LATEST_STABLE {(s['latest_stable'] or {}).get('release')}")
if s["release_count"] < 25 or not s["latest_stable"]:
    sys.exit("REFUSED: fewer than 25 releases (a month) or no LATEST_STABLE in the new repository")
PY
    if [ "$ENV" = oracle ]; then
      job=$(kubectl -n ops get jobs -l app=lake-restore-drill -o jsonpath='{range .items[?(@.status.succeeded==1)]}{.metadata.name}{"\n"}{end}' | sort | tail -1)
      [ -n "$job" ] && kubectl -n ops logs "job/$job" -c check | grep -q "^$NEW: main .*: OK$" \
        || { echo "REFUSED: no successful restore drill of $NEW in the kept Jobs (run ./scripts/lake-restore-test.sh)" >&2; exit 1; }
      echo "ok: restore drill $job passed on $NEW"
    else
      echo "local cluster: no restore drill here (Oracle only)"
    fi
    preflight_modbus     # before reconcile_new and any delete: the checkout must be complete and provable
    reconcile_new "$NEW"
    if [ "$APPLY" != true ]; then
      if [ "$BUCKET_ONLY" = true ]; then
        echo "dry run: every condition holds; --apply to delete ONLY bucket $OLD_BUCKET (repository $OLD is already absent)"
      else
        echo "dry run: every condition holds; --apply to delete $OLD and the bucket $OLD_BUCKET"
      fi
      exit 0
    fi
    if [ "$BUCKET_ONLY" = true ]; then
      printf 'This deletes ONLY bucket %s (no undo). Type the old repository name: ' "$OLD_BUCKET"
    else
      printf 'This deletes the lakeFS repository AND the bucket %s (no undo). Type the repository name: ' "$OLD_BUCKET"
    fi
    read -r answer
    [ "$answer" = "$OLD" ] || { echo "not confirmed; nothing deleted"; exit 1; }
    # Re-read and re-validate the consumers NOW, after the confirmation and immediately before the delete: the
    # earlier read must not be the one that authorizes it (check-then-act race; a consumer can flip back to $OLD
    # during the long release/drill/reconciliation checks above).
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot re-read the lake-repository ConfigMaps immediately before the delete" >&2; exit 1
    fi
    check_consumers "$ENV" "$NEW" "$TMP/consumers.json" || exit 1
    if [ "$BUCKET_ONLY" != true ]; then
      # Immediately before the delete, re-prove that main of $OLD is still exactly the commit the seed
      # recorded: read-only must have kept the source frozen for the whole 30 days (same check-then-act
      # race guard as the consumers re-read above). --bucket-only skips it: $OLD is already absent.
      py source-head "$OLD" "$NEW"
      lakefs_curl -sS --fail-with-body -X DELETE "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD" >/dev/null
      echo "lakeFS repository $OLD deleted"
    fi
    delete_bucket_verified "$OLD_BUCKET"
    echo "Next: ./scripts/seaweedfs-lake-reader.sh (only the current bucket) and --apply"
    ;;

  status)
    [ ${#POS[@]} -eq 1 ] || { echo "usage: $0 status <repository> --env local|oracle" >&2; exit 1; }
    connect; py status "${POS[0]}"
    ;;

  undo-read-only)   # only BEFORE resume and while every consumer and the new main are provably unchanged
    [ ${#POS[@]} -eq 1 ] || { echo "usage: $0 undo-read-only <old> --env local|oracle --apply" >&2; exit 1; }
    OLD="${POS[0]}"; name_ok "$OLD"
    connect
    if ! NEW=$(py undo-check "$OLD"); then exit 1; fi
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot read all lake-repository ConfigMaps before undo" >&2; exit 1
    fi
    check_consumers "$ENV" "$OLD" "$TMP/consumers.json" || exit 1
    echo "ok: $NEW is still at the recorded rotation head and every consumer still names $OLD"
    [ "$APPLY" = true ] || { echo "dry run: --apply puts back the protection it had before the rotation"; exit 0; }
    # Same race guard as delete-old: re-read and re-validate immediately before py writable changes the protection;
    # the read above authorized nothing.
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot re-read the lake-repository ConfigMaps immediately before the undo" >&2; exit 1
    fi
    check_consumers "$ENV" "$OLD" "$TMP/consumers.json" || exit 1
    py writable "$OLD"       # repeats the metadata/head check immediately before changing protection
    ;;

  *) sed -n '2,30p' "$0"; exit 1 ;;
esac
