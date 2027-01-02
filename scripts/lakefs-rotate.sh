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
#        Requires the pause baseline from rotate --apply (missing/malformed refuses). Marks resume (undo becomes
#        forbidden), then — with Argo and ALL write CronJobs STILL suspended — verifies the new ConfigMap (narrow
#        per-namespace lake-config sync from lake.env, never a root sync), writer (every pod printenv-checked),
#        first bronze commit and mandatory spool <-> bronze reconciliation; on Oracle also a dump, the first (FULL)
#        copy and the restore drill. ONLY after every check passes does finalize run, in this order: reassert +
#        structured read-back of every CronJob suspend=true -> reactivate Argo per baseline -> convergence window
#        with a second read-back (catches delayed Git resets, including suspend-field removal) -> selectively
#        restore MAIN\\PRE CronJobs (PRE never receives false) -> final read-back of CronJobs + Argo -> re-read
#        ALL consumers requiring NEW. Any failure re-suspends and retains the baseline for retry.
#        --keep-argo-paused: only for the local drill, whose changes are not in git (Argo stays paused).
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
#
# Pause/resume is a FAIL-CLOSED state machine (2026-12 hardening): the first pause persists a baseline of the
# Argo CD auto-sync state, of every write CronJob (MAIN = initially active, PRE = already suspend=true, ABSENT)
# and of the writer/Airflow replicas, keyed by cluster/context/rotation, BEFORE mutating anything. Retries load
# the baseline and never reclassify; a missing or malformed baseline refuses. During writer/bronze/
# reconciliation/backup/drill Argo and ALL write CronJobs stay suspended; only after every check passes are
# they reasserted (suspend=true read-back, catching a late Git/Argo reset) and then selectively restored:
# MAIN CronJobs go back to suspend=false, PRE NEVER does. A check failure reactivates nothing and keeps the
# records for retry. The lake.env ConfigMap is applied while Argo is paused only through a narrow per-namespace
# ConfigMap apply (never a root sync). Baseline state: $LAKEFS_ROTATE_STATE_DIR (default ~/.lakefs-rotate-state).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
MODBUS_DIR="${MODBUS_DIR:-$ROOT/../modbus_data_platform}"
STATE_DIR="${LAKEFS_ROTATE_STATE_DIR:-$HOME/.lakefs-rotate-state}"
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
name_ok() { [[ "$1" =~ ^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$ ]] || { echo "not a valid repository/bucket name: $1" >&2; exit 1; }; }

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

# free_port: a dynamic local port allocated by the OS. Fixed ports + `nc -z` prove nothing: the port can be
# occupied by another process (nc succeeds against the WRONG endpoint) and an open TCP socket is not the
# expected service. The endpoint identity is verified over HTTP below, before any credentialed request.
free_port() {
  python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

# child_alive <pid>: the port-forward child must be alive AND not a zombie. kill -0 alone succeeds on a
# zombie (the port would never open, or a previous forward still holds it).
child_alive() {
  local pid=$1 stat
  kill -0 "$pid" 2>/dev/null || return 1
  stat=$(ps -o stat= -p "$pid" 2>/dev/null | tr -d ' ') || return 1
  case "$stat" in *Z*) return 1 ;; esac
  [ -n "$stat" ] || return 1
}

forward() {   # forward <ns> <target> <remote port> <identity path> <identity regex>
  # Dynamic local port; the child must stay alive (not zombie); the endpoint must answer the identity probe
  # with the expected signature BEFORE any credentialed request goes through it.
  local ns=$1 target=$2 remote=$3 id_path=$4 id_re=$5 port pid answer
  port=$(free_port) || { echo "cannot allocate a local port for $ns/$target" >&2; return 1; }
  kubectl -n "$ns" port-forward "$target" "$port:$remote" >/dev/null 2>&1 &
  pid=$!; PIDS+=("$pid")
  for _ in $(seq 1 30); do
    child_alive "$pid" || { echo "port-forward to $ns/$target died (or is a zombie)" >&2; return 1; }
    # --noproxy '*': a corporate proxy env must never intercept a loopback probe (same as lakefs-repo.sh).
    answer=$(curl -s --noproxy '*' -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$port$id_path" 2>/dev/null) || answer=""
    if [ -n "$answer" ] && [ "$answer" != 000 ]; then
      if curl -s --noproxy '*' --max-time 2 "http://127.0.0.1:$port$id_path" 2>/dev/null | grep -q "$id_re"; then
        FORWARDED_PORT=$port
        return 0
      fi
      echo "port-forward to $ns/$target answers on port $port but NOT with the expected identity ($id_path ~ $id_re): refusing to send credentials to an unknown endpoint" >&2
      return 1
    fi
    sleep 1
  done
  echo "port-forward to $ns/$target failed (no identity answer on a dynamic port)" >&2
  return 1
}

# pg_probe <port>: postgres identity proof for a non-HTTP service — the SSLRequest negotiation must answer
# 'S' (SSL accepted) or 'N' (SSL refused). Anything else is not postgres; nothing credentialed is sent before this.
pg_probe() {
  python3 - "$1" <<'PY'
import socket, struct, sys
try:
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=2)
    s.sendall(struct.pack("!II", 8, 80877103))          # SSLRequest
    answer = s.recv(1)
    s.close()
except OSError:
    sys.exit(1)
sys.exit(0 if answer in (b"S", b"N") else 1)
PY
}

forward_pg() {   # forward_pg <ns> <target> <remote port>: like forward, with the postgres identity probe
  local ns=$1 target=$2 remote=$3 port pid
  port=$(free_port) || { echo "cannot allocate a local port for $ns/$target" >&2; return 1; }
  kubectl -n "$ns" port-forward "$target" "$port:$remote" >/dev/null 2>&1 &
  pid=$!; PIDS+=("$pid")
  for _ in $(seq 1 30); do
    child_alive "$pid" || { echo "port-forward to $ns/$target died (or is a zombie)" >&2; return 1; }
    if pg_probe "$port" 2>/dev/null; then
      FORWARDED_PORT=$port
      return 0
    fi
    sleep 1
  done
  echo "port-forward to $ns/$target failed (no postgres identity answer on a dynamic port)" >&2
  return 1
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
# secret_to_file <ns> <name> <key> <out-file>: the secret value in a 0600 file (inside the 0700 $TMP). The
# value never transits a command substitution of kubectl output (which leaks through xtrace, ps or pipes);
# an absent, undecodable or EMPTY value refuses — an empty credential must never reach the API.
secret_to_file() {
  local ns=$1 name=$2 key=$3 out=$4
  if ! kubectl -n "$ns" get secret "$name" -o jsonpath="{.data.$key}" > "$TMP/.b64" 2>/dev/null; then
    echo "REFUSED: cannot read secret $ns/$name key $key" >&2; rm -f "$TMP/.b64"; return 1
  fi
  if [ ! -s "$TMP/.b64" ]; then
    echo "REFUSED: secret $ns/$name key $key is absent or empty" >&2; rm -f "$TMP/.b64"; return 1
  fi
  if ! ( umask 077; base64 -d < "$TMP/.b64" > "$out" ) 2>/dev/null; then
    echo "REFUSED: secret $ns/$name key $key does not base64-decode" >&2; rm -f "$TMP/.b64" "$out"; return 1
  fi
  rm -f "$TMP/.b64"
  if [ ! -s "$out" ]; then
    echo "REFUSED: secret $ns/$name key $key decodes to an empty value" >&2; rm -f "$out"; return 1
  fi
  chmod 600 "$out"
}

# load_secret <file> <VARNAME>: export the value of a 0600 secret file into VARNAME using the read BUILTIN
# with -d '' (NUL delimiter): the WHOLE file is read, preserving embedded newlines, trailing newlines, CR,
# tabs, quotes and backslashes byte-exact. No command substitution: $(...) strips trailing newlines and
# would corrupt a multiline secret. read -d '' returns 1 at EOF (no NUL found) — that is the NORMAL case
# for a text file, not an error; the content variable is fully populated either way (L6: documented here).
# L1: a NUL byte inside the file would truncate the read silently (read stops at the delimiter) — refuse it.
load_secret() {
  local file=$1 var=$2 content=""
  if [ ! -f "$file" ]; then
    echo "REFUSED: secret file $file is missing" >&2; return 1
  fi
  if [ ! -r "$file" ]; then
    echo "REFUSED: secret file $file is not readable" >&2; return 1
  fi
  if [ ! -s "$file" ]; then
    echo "REFUSED: secret file $file is empty" >&2; return 1
  fi
  # L1: refuse a NUL byte BEFORE reading — read -d '' would stop there and silently truncate the secret.
  # (Bash variables cannot hold NUL, so grep $'\x00' cannot detect it; Python reads the raw bytes.)
  if python3 -c 'import sys; sys.exit(0 if b"\x00" in open(sys.argv[1], "rb").read() else 1)' "$file" 2>/dev/null; then
    echo "REFUSED: secret file $file contains a NUL byte; a credential must be text, refusing" >&2; return 1
  fi
  IFS= read -r -d '' content < "$file" || true   # rc=1 at EOF without NUL: expected, content is complete
  if [ -z "$content" ]; then
    echo "REFUSED: secret file $file holds an empty value" >&2; return 1
  fi
  printf -v "$var" '%s' "$content"
  export "$var"
}

connect() {
  # Dynamic ports + identity probe BEFORE any credentialed request (forward above): a fixed port answered by
  # the wrong process must never receive the lakeFS keys.
  forward data svc/lakefs 8000 /api/v1/health 'healthy' \
    || { echo "REFUSED: cannot verify the lakeFS endpoint identity" >&2; return 1; }
  LAKEFS_ENDPOINT="http://127.0.0.1:$FORWARDED_PORT"
  forward data pod/seaweedfs-0 8333 / 'ListAllMyBuckets\|AccessDenied\|<Error' \
    || { echo "REFUSED: cannot verify the SeaweedFS S3 endpoint identity" >&2; return 1; }
  S3_ENDPOINT="http://127.0.0.1:$FORWARDED_PORT"
  secret_to_file data lakefs-auth ADMIN_ACCESS_KEY_ID "$TMP/lakefs-id"
  secret_to_file data lakefs-auth ADMIN_SECRET_ACCESS_KEY "$TMP/lakefs-secret"
  secret_to_file data seaweedfs-auth S3_ACCESS_KEY "$TMP/s3-id"
  secret_to_file data seaweedfs-auth S3_SECRET_KEY "$TMP/s3-secret"
  load_secret "$TMP/lakefs-id" LAKEFS_ACCESS_KEY_ID
  load_secret "$TMP/lakefs-secret" LAKEFS_SECRET_ACCESS_KEY
  load_secret "$TMP/s3-id" S3_ACCESS_KEY
  load_secret "$TMP/s3-secret" S3_SECRET_KEY
  export LAKEFS_ENDPOINT S3_ENDPOINT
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
  # --noproxy '*': every request goes through a loopback port-forward; a proxy env must never intercept it.
  curl --noproxy '*' -K "$CURL_CONFIG" "$@"
}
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
name_re = re.compile(r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$")   # L7: EXACTLY the name_ok regex (start+end alphanumeric, 3-63 chars)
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

# LakeFS rotation scope (restore-mode.sh is deliberately wider because it also restores Postgres).
# CronJob exclusions verified in the manifests: openmetadata/openmetadata-window and mlflow/mlflow-window only
# GET/PATCH Kubernetes scaling for their own deployments (platform/k8s/openmetadata-window/openmetadata-window.yaml
# and platform/k8s/mlflow/mlflow.yaml), with no lakeFS config/credentials. Ops freshness jobs are read-only
# (Modbus ADR-030 §3; restore-mode.sh documents the same exception). Backup/lake jobs stay here because their
# consistency window overlaps the copy even when their destination is OCI rather than lakeFS.
ROTATION_CRONWRITERS="ingest/spool-retention data/lakefs-gc backup/pg-backup backup/lake-sync ops/lake-restore-drill"
# Every Airflow component that can CREATE task pods: the scheduler AND the API server (a triggered DAG through
# the API creates tasks without the scheduler). Scaling only the scheduler leaves the API trigger path open.
# Deployment exclusions, with evidence: ingest/collector has only ingest-db, while writer alone receives
# lakefs-credentials (projects/modbus/k8s/ingest/ingest.yaml; ADR-030 §3), so the collector only fills the spool.
# Airflow's lakeFS key/repository is in workers.env for TASK pods only; scheduler/API/DAG processor do not talk
# to lakeFS (platform/airflow/values.yaml:95-107), and dag-processor does not create task pods. data/lakefs must
# stay up because the rotation uses its API. Superset/OpenMetadata/Despesas/MLflow have no lakeFS key or
# lake-repository ConfigMap (ADR-030 §3 and envs/*/lake/kustomization.yaml); their own databases belong to
# restore-mode's wider inventory, not to this lakeFS rotation.
ROTATION_DEPLOYMENTS="ingest/writer airflow/airflow-scheduler airflow/airflow-api-server"

# ---- pause/resume fail-closed state machine ---------------------------------------------
# The baseline is keyed by cluster/context/rotation and persisted BEFORE the first mutation. Retries load it
# and never reclassify; a missing or malformed baseline refuses (never assumes a state). CronJobs are
# classified MAIN (spec.suspend not true: initially active, will be restored) vs PRE (already suspend=true:
# NEVER restored) vs ABSENT. On duplication PRE wins.
rotation_context() {
  if [ -n "${LAKEFS_ROTATE_CONTEXT:-}" ]; then printf '%s' "$LAKEFS_ROTATE_CONTEXT"; return 0; fi
  kubectl config current-context 2>/dev/null
}
rotation_cluster() {
  if [ -n "${LAKEFS_ROTATE_CLUSTER:-}" ]; then printf '%s' "$LAKEFS_ROTATE_CLUSTER"; return 0; fi
  local ctx
  ctx=$(rotation_context) || return 1
  kubectl config view -o jsonpath="{.contexts[?(@.name==\"$ctx\")].context.cluster}" 2>/dev/null
}
baseline_file() {   # baseline_file <old> <new>: the state file for THIS cluster/context/rotation
  local old=$1 new=$2 ctx cluster key
  ctx=$(rotation_context) || { echo "REFUSED: cannot determine the kubectl context for the baseline key" >&2; return 1; }
  cluster=$(rotation_cluster) || { echo "REFUSED: cannot determine the cluster for the baseline key" >&2; return 1; }
  if [ -z "$ctx" ] || [ -z "$cluster" ]; then
    echo "REFUSED: empty context/cluster; cannot key the pause baseline fail-closed" >&2; return 1
  fi
  # L10: Python hashlib instead of shasum — portable across macOS/Linux (shasum exists on macOS but not
  # always on Linux; sha256sum has a different output format). Python3 is already a hard dependency.
  key=$(printf '%s\n%s\n%s->%s' "$ctx" "$cluster" "$old" "$new" | python3 -c 'import hashlib,sys; print(hashlib.sha256(sys.stdin.buffer.read()).hexdigest())')
  [ -n "$key" ] || { echo "REFUSED: cannot hash the baseline key" >&2; return 1; }
  printf '%s/%s.json' "$STATE_DIR" "$key"
}

# validate_baseline <file> <old> <new>: rigid schema validation of a loaded baseline. Malformed refuses.
# Overlap between the main and pre lists resolves to PRE (PRE wins on duplication), loudly.
validate_baseline() {
  python3 - "$1" "$2" "$3" "$ROTATION_CRONWRITERS" "$ROTATION_DEPLOYMENTS" <<'PY'
import json, sys
path, old, new, cron_refs, deploy_refs = sys.argv[1:6]
cron_refs, deploy_refs = set(cron_refs.split()), set(deploy_refs.split())
try:
    with open(path) as fh:
        doc = json.load(fh)
except (OSError, ValueError) as e:
    sys.exit(f"REFUSED: cannot read the pause baseline {path}: {e}")
if not isinstance(doc, dict) or doc.get("version") != 2:
    sys.exit(f"REFUSED: the pause baseline {path} has an unsupported version/schema "
             f"(expected version 2 with full automated objects; version 1 stored only booleans and "
             f"cannot restore policies verbatim — delete it and re-capture with a fresh pause)")
if doc.get("rotation") != f"{old}->{new}":
    sys.exit(f"REFUSED: the pause baseline is for rotation {doc.get('rotation')!r}, not {old}->{new}")
for key in ("context", "cluster", "created_at"):
    if not isinstance(doc.get(key), str) or not doc[key]:
        sys.exit(f"REFUSED: the pause baseline has no valid {key}")
argo = doc.get("argo")
if not isinstance(argo, dict) or not isinstance(argo.get("appsets"), dict) \
        or not isinstance(argo.get("applications"), dict):
    sys.exit("REFUSED: the pause baseline has a malformed argo section")
# H2: automated entries are the FULL object (dict) or None — never a bare bool (version 1 format)
def valid_automated(value, what):
    if value is None:
        return
    if not isinstance(value, dict):
        sys.exit(f"REFUSED: the pause baseline has a malformed {what} (not an object or null): {value!r}")
    for field in ("prune", "selfHeal", "allowEmpty"):
        if field in value and not isinstance(value[field], bool):
            sys.exit(f"REFUSED: the pause baseline has a non-boolean {what}.{field}")
if "root_automated" not in argo:
    sys.exit("REFUSED: the pause baseline has no argo.root_automated key")
valid_automated(argo["root_automated"], "argo.root_automated")
for group, mapping in (("appsets", argo["appsets"]), ("applications", argo["applications"])):
    for name, automated in mapping.items():
        if not isinstance(name, str) or not name:
            sys.exit(f"REFUSED: the pause baseline has a malformed argo {group} entry name {name!r}")
        valid_automated(automated, f"argo.{group}.{name}")
cron = doc.get("cronjobs")
if not isinstance(cron, dict):
    sys.exit("REFUSED: the pause baseline has no cronjobs section")
lists = {}
for state in ("main", "pre", "absent"):
    value = cron.get(state)
    if not isinstance(value, list) or any(not isinstance(r, str) or not r for r in value):
        sys.exit(f"REFUSED: the pause baseline cronjobs.{state} is not a list of refs")
    unknown = set(value) - cron_refs
    if unknown:
        sys.exit(f"REFUSED: the pause baseline names unknown CronJobs {sorted(unknown)}")
    if len(set(value)) != len(value):
        sys.exit(f"REFUSED: the pause baseline cronjobs.{state} has duplicate refs")
    lists[state] = set(value)
overlap = lists["main"] & lists["pre"]
if overlap:
    print(f"note: baseline duplication {sorted(overlap)}: PRE wins (they stay suspended)", file=sys.stderr)
    lists["main"] -= overlap
if lists["main"] & lists["absent"] or lists["pre"] & lists["absent"]:
    sys.exit("REFUSED: the pause baseline classifies a CronJob as both present and absent")
deploys = doc.get("deployments")
if not isinstance(deploys, dict):
    sys.exit("REFUSED: the pause baseline has no deployments section")
for ref, replicas in deploys.items():
    if ref not in deploy_refs or isinstance(replicas, bool) or not isinstance(replicas, int) or replicas < 0:
        sys.exit(f"REFUSED: the pause baseline has a malformed deployment entry {ref!r}={replicas!r}")
print(f"baseline valid: rotation {old}->{new}, {len(lists['main'])} MAIN, {len(lists['pre'])} PRE, "
      f"{len(lists['absent'])} ABSENT CronJobs", file=sys.stderr)
PY
}

# capture_baseline <old> <new>: persist the baseline BEFORE any mutation. An existing baseline is validated
# and reused (retries never reclassify); a malformed one refuses.
capture_baseline() {
  local old=$1 new=$2 file ctx cluster c ns cj d
  file=$(baseline_file "$old" "$new") || return 1
  if [ -f "$file" ]; then
    echo "baseline exists ($file): validating and reusing it (retries never reclassify)" >&2
    validate_baseline "$file" "$old" "$new"
    return $?
  fi
  ctx=$(rotation_context) && cluster=$(rotation_cluster) || {
    echo "REFUSED: cannot read the context/cluster for the baseline" >&2; return 1; }
  mkdir -p "$STATE_DIR" && chmod 700 "$STATE_DIR" || {
    echo "REFUSED: cannot create the state directory $STATE_DIR" >&2; return 1; }
  if ! kubectl -n argocd get application root -o json > "$TMP/base-root.json" 2>/dev/null; then
    echo "REFUSED: cannot read argocd/root for the baseline" >&2; return 1
  fi
  if ! kubectl -n argocd get applicationsets -o json > "$TMP/base-sets.json" 2>/dev/null; then
    echo "REFUSED: cannot read argocd applicationsets for the baseline" >&2; return 1
  fi
  if ! kubectl -n argocd get applications -o json > "$TMP/base-apps.json" 2>/dev/null; then
    echo "REFUSED: cannot read argocd applications for the baseline" >&2; return 1
  fi
  : > "$TMP/base-cron.jsonl"
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    if ! kubectl -n "$ns" get cronjob "$cj" -o json --ignore-not-found > "$TMP/base-cj.json" 2>/dev/null; then
      echo "REFUSED: cannot read cronjob $c for the baseline" >&2; return 1
    fi
    if ! python3 - "$c" "$TMP/base-cj.json" >> "$TMP/base-cron.jsonl" <<'PY'
import json, sys
ref, path = sys.argv[1:3]
raw = open(path).read().strip()
if not raw:
    print(json.dumps({"ref": ref, "state": "absent"}))
else:
    try:
        doc = json.loads(raw)
    except ValueError:
        sys.exit(f"REFUSED: cronjob {ref} returned malformed JSON for the baseline")
    spec = doc.get("spec")
    if not isinstance(spec, dict):
        sys.exit(f"REFUSED: cronjob {ref} has no spec object; cannot classify MAIN/PRE fail-closed")
    suspend = spec.get("suspend", False)
    if not isinstance(suspend, bool):
        sys.exit(f"REFUSED: cronjob {ref} has a non-boolean spec.suspend ({suspend!r}); refusing to classify")
    print(json.dumps({"ref": ref, "state": "pre" if suspend else "main"}))
PY
    then
      return 1
    fi
  done
  : > "$TMP/base-deploy.jsonl"
  for d in $ROTATION_DEPLOYMENTS; do
    ns=${d%/*}; cj=${d#*/}
    if ! kubectl -n "$ns" get deployment "$cj" -o json --ignore-not-found > "$TMP/base-d.json" 2>/dev/null; then
      echo "REFUSED: cannot read deployment $d for the baseline" >&2; return 1
    fi
    if ! python3 - "$d" "$TMP/base-d.json" >> "$TMP/base-deploy.jsonl" <<'PY'
import json, sys
ref, path = sys.argv[1:3]
raw = open(path).read().strip()
if not raw:
    print(json.dumps({"ref": ref, "replicas": None}))
else:
    try:
        doc = json.loads(raw)
    except ValueError:
        sys.exit(f"REFUSED: deployment {ref} returned malformed JSON for the baseline")
    spec = doc.get("spec")
    replicas = spec.get("replicas") if isinstance(spec, dict) else None
    if replicas is None:
        replicas = 1                          # Kubernetes default when spec.replicas is absent
    if isinstance(replicas, bool) or not isinstance(replicas, int) or replicas < 0:
        sys.exit(f"REFUSED: deployment {ref} has invalid spec.replicas ({replicas!r})")
    print(json.dumps({"ref": ref, "replicas": replicas}))
PY
    then
      return 1
    fi
  done
  if ! python3 - "$TMP" "$file" "$old" "$new" "$ctx" "$cluster" <<'PY'
import json, sys
from datetime import datetime, timezone
tmp, out, old, new, ctx, cluster = sys.argv[1:7]
def load(name):
    try:
        with open(f"{tmp}/{name}") as fh:
            return json.load(fh)
    except (OSError, ValueError) as e:
        sys.exit(f"REFUSED: cannot parse {name} for the baseline: {e}")
root = load("base-root.json")
if not isinstance(root, dict) or not isinstance(root.get("spec"), dict):
    sys.exit("REFUSED: argocd/root has no spec object for the baseline")
# Item 18 + H2: RIGID schema — a malformed syncPolicy/automated (string, list, etc.) REFUSES, it is never
# silently treated as "not automated". H2: return the FULL automated object (or None), not a bool — the
# baseline must restore it VERBATIM (prune:false/selfHeal:false and additional valid fields included).
def rigid_automated(spec, what):
    """Return the spec.syncPolicy.automated object (dict) or None, or refuse on malformed schema."""
    sync = spec.get("syncPolicy")
    if sync is None:
        return None                           # no syncPolicy at all: automated is absent
    if not isinstance(sync, dict):
        sys.exit(f"REFUSED: {what} has a malformed syncPolicy (not an object): {sync!r}")
    automated = sync.get("automated")
    if automated is None:
        return None                           # syncPolicy present, automated absent: manual sync
    if not isinstance(automated, dict):
        sys.exit(f"REFUSED: {what} has a malformed syncPolicy.automated (not an object): {automated!r}")
    # H2: validate the known fields are well-typed; unknown additional fields are preserved verbatim
    for field in ("prune", "selfHeal", "allowEmpty"):
        if field in automated and not isinstance(automated[field], bool):
            sys.exit(f"REFUSED: {what} has a non-boolean automated.{field} ({automated[field]!r})")
    return automated
root_automated = rigid_automated(root["spec"], "argocd/root")
def automated_map(name):
    doc = load(name)
    items = doc.get("items") if isinstance(doc, dict) else None
    if not isinstance(items, list):
        sys.exit(f"REFUSED: {name} is not a Kubernetes List for the baseline")
    out = {}
    for item in items:
        if not isinstance(item, dict):
            sys.exit(f"REFUSED: {name} contains a non-object item")
        meta = item.get("metadata")
        if not isinstance(meta, dict) or not isinstance(meta.get("name"), str) or not meta["name"]:
            sys.exit(f"REFUSED: {name} contains an item without metadata.name")
        spec = item.get("spec")
        if not isinstance(spec, dict):
            sys.exit(f"REFUSED: {name}/{meta['name']} has no spec object")
        if name == "base-sets.json":
            template = spec.get("template")
            if template is not None and not isinstance(template, dict):
                sys.exit(f"REFUSED: applicationset {meta['name']} has a malformed template")
            spec = ((template or {}).get("spec"))
            if spec is not None and not isinstance(spec, dict):
                sys.exit(f"REFUSED: applicationset {meta['name']} has a malformed template.spec")
            spec = spec or {}
        out[meta["name"]] = rigid_automated(spec, f"{name}/{meta['name']}")
    return out
cron = {"main": [], "pre": [], "absent": []}
with open(f"{tmp}/base-cron.jsonl") as fh:
    for line in fh:
        line = line.strip()
        if not line:
            continue
        entry = json.loads(line)
        cron[entry["state"]].append(entry["ref"])
deploys = {}
with open(f"{tmp}/base-deploy.jsonl") as fh:
    for line in fh:
        line = line.strip()
        if not line:
            continue
        entry = json.loads(line)
        if entry["replicas"] is not None:
            deploys[entry["ref"]] = entry["replicas"]
if "ingest/writer" not in deploys:
    sys.exit("REFUSED: ingest/writer does not exist; cannot pause a lake whose writer is unknown")
baseline = {"version": 2, "context": ctx, "cluster": cluster, "rotation": f"{old}->{new}",
            "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "argo": {"root_automated": root_automated,
                     "appsets": automated_map("base-sets.json"),
                     "applications": automated_map("base-apps.json")},
            "cronjobs": cron, "deployments": deploys}
# H2/L2: atomic write — temp file + chmod 600 + os.replace, never a partial baseline file
import os as _os
_tmp_out = out + ".tmp." + str(_os.getpid())
with open(_tmp_out, "w") as fh:
    json.dump(baseline, fh, indent=1, sort_keys=True)
_os.chmod(_tmp_out, 0o600)
_os.replace(_tmp_out, out)
print(f"baseline persisted at {out}: root_automated={root_automated}, "
      f"MAIN={cron['main']}, PRE={cron['pre']}, ABSENT={cron['absent']}, deployments={deploys}", file=sys.stderr)
PY
  then
    return 1
  fi
  chmod 600 "$file"
  validate_baseline "$file" "$old" "$new"
}

# baseline_field <file> <field>: read one field of a VALIDATED baseline without eval. <field> is one of the
# fixed keys below; anything else refuses. A python error propagates non-zero (callers check).
baseline_field() {
  python3 - "$1" "$2" <<'PY'
import json, sys
path, field = sys.argv[1:3]
try:
    with open(path) as fh:
        doc = json.load(fh)
except (OSError, ValueError) as e:
    sys.exit(f"REFUSED: cannot read the baseline {path}: {e}")
cron = doc.get("cronjobs") or {}
main, pre = set(cron.get("main") or []), set(cron.get("pre") or [])
argo = doc.get("argo") or {}
def is_on(v):
    """H2: automated is the full object (dict) or None. 'On' means a non-null object."""
    return isinstance(v, dict)
fields = {
    "cron_main_restorable": " ".join(sorted(main - pre)),   # MAIN minus PRE: PRE wins on duplication
    "cron_pre": " ".join(sorted(pre)),
    "cron_absent": " ".join(sorted(set(cron.get("absent") or []))),   # L4: baseline-ABSENT CronJobs
    "appsets_all": " ".join(sorted((argo.get("appsets") or {}).keys())),
    "appsets_automated": " ".join(sorted(k for k, v in (argo.get("appsets") or {}).items() if is_on(v))),
    "apps_all": " ".join(sorted((argo.get("applications") or {}).keys())),
    "apps_automated": " ".join(sorted(k for k, v in (argo.get("applications") or {}).items() if is_on(v) and k != "root")),
    "root_automated": "True" if is_on(argo.get("root_automated")) else "False",
}
if field.startswith("deploy:"):
    value = (doc.get("deployments") or {}).get(field[len("deploy:"):])
    print("" if value is None else value)
elif field == "root_automated_json":
    # H2: the FULL automated object as compact JSON (or "null"), for verbatim restore
    print(json.dumps(argo.get("root_automated"), separators=(",", ":")))
elif field.startswith("appset_automated_json:"):
    name = field[len("appset_automated_json:"):]
    print(json.dumps((argo.get("appsets") or {}).get(name), separators=(",", ":")))
elif field.startswith("app_automated_json:"):
    name = field[len("app_automated_json:"):]
    print(json.dumps((argo.get("applications") or {}).get(name), separators=(",", ":")))
elif field in fields:
    print(fields[field])
else:
    sys.exit(f"REFUSED: unknown baseline field {field!r}")
PY
}

# pause_apply <old> <new>: suspend Argo + ALL write CronJobs + writer/Airflow per the baseline. Idempotent.
pause_apply() {
  local old=$1 new=$2 file c ns cj d replicas
  file=$(baseline_file "$old" "$new") || return 1
  [ -f "$file" ] || { echo "REFUSED: no pause baseline for $old->$new; refusing to mutate without one" >&2; return 1; }
  validate_baseline "$file" "$old" "$new" || return 1
  kubectl -n argocd patch application root --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  for c in $(baseline_field "$file" appsets_all); do
    kubectl -n argocd patch applicationset "$c" --type merge \
      -p '{"spec":{"template":{"spec":{"syncPolicy":{"automated":null}}}}}' >/dev/null
  done
  for c in $(baseline_field "$file" apps_all); do
    [ "$c" = root ] && continue
    kubectl -n argocd patch application "$c" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  done
  echo "Argo CD auto-sync paused (root, ApplicationSets, Applications)"
  # ALL present write CronJobs get suspend=true (MAIN and PRE alike: PRE is reasserted, never classified away)
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    if ! kubectl -n "$ns" get cronjob "$cj" --ignore-not-found -o jsonpath='{.metadata.name}' > "$TMP/cj-name" 2>/dev/null; then
      echo "REFUSED: cannot read cronjob $c while pausing" >&2; return 1
    fi
    [ -s "$TMP/cj-name" ] || continue
    kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null
    echo "cronjob $c suspend=true"
  done
  for d in $ROTATION_DEPLOYMENTS; do
    ns=${d%/*}; cj=${d#*/}
    replicas=$(baseline_field "$file" "deploy:$d")
    [ -n "$replicas" ] && [ "$replicas" != "None" ] || continue
    kubectl -n "$ns" scale deployment "$cj" --replicas=0 >/dev/null
    echo "deployment $d scaled to 0 (baseline replicas: $replicas)"
  done
  wait_deployment_zero ingest writer
  wait_deployment_zero airflow airflow-scheduler
  wait_deployment_zero airflow airflow-api-server
  echo "writer and ALL Airflow trigger paths (scheduler AND api-server) have zero pods; waiting for Airflow tasks..."
  local left=""
  for _ in $(seq 1 90); do
    if ! left=$(kubectl -n airflow get pods -l kubernetes_executor=True -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.name}={.status.phase}{"\n"}{end}'); then
      echo "cannot read Airflow task pods" >&2; return 1
    fi
    left=$(printf '%s\n' "$left" | grep -v -e '=Failed$' -e '^$' | tr -d ' ' || true)
    [ -z "$left" ] && break; sleep 10
  done
  [ -z "${left:-}" ] || { echo "Airflow tasks still active after 15 min (Running or Pending): $left" >&2; return 1; }
  assert_no_active_jobs
  echo "no Airflow task or Job active: nothing writes to the lake"
}

# cronjob_suspend_state <ns> <name>: STRUCTURED read of a CronJob's suspend state. Prints exactly one of:
#   absent     — NotFound (--ignore-not-found empty output)
#   true       — present, spec.suspend is explicitly true
#   false      — present, spec.suspend is explicitly false
#   unset      — present, spec.suspend field ABSENT (Kubernetes default is false: an Argo reset that REMOVES
#                the field un-suspends the CronJob — this must be detected as drift, not skipped)
#   malformed  — present but spec is not an object or suspend is not a boolean: refuse, never guess
# Item 7: a bare `{.spec.suspend}` jsonpath cannot distinguish NotFound from present-with-absent-field;
# both print empty. The structured JSON read below separates them fail-closed.
cronjob_suspend_state() {
  local ns=$1 name=$2
  kubectl -n "$ns" get cronjob "$name" --ignore-not-found -o json 2>/dev/null | python3 -c '
import json, sys
raw = sys.stdin.read().strip()
if not raw:
    print("absent"); raise SystemExit(0)
try:
    doc = json.loads(raw)
except ValueError:
    print("malformed"); raise SystemExit(0)
if not isinstance(doc, dict):
    print("malformed"); raise SystemExit(0)
spec = doc.get("spec")
if not isinstance(spec, dict):
    print("malformed"); raise SystemExit(0)
suspend = spec.get("suspend")
if suspend is None:
    print("unset")          # field absent: K8s default false — an Argo reset removed it
elif not isinstance(suspend, bool):
    print("malformed")
else:
    print("true" if suspend else "false")
'
}

# verify_pause_intact <old> <new> [check_deployments]: at resume start and before finalize, prove the pause
# still holds. A late Git/Argo reset (automated back on, a CronJob un-suspended or its suspend field REMOVED)
# is drift: re-suspend everything and REFUSE — writes may have happened while the checks ran.
# Item 14: checks EVERY baseline ApplicationSet and Application (not only root). Root off does not stop
# another Application's own automation. The deployment check (writer/Airflow at 0) is SKIPPED when
# check_deployments=no: resume_finalize calls this AFTER the writer was intentionally scaled up for the
# bronze check, so demanding 0 replicas there would always refuse.
verify_pause_intact() {
  local old=$1 new=$2 check_deployments=${3:-yes} file drift="" c ns cj state automated d replicas
  file=$(baseline_file "$old" "$new") || return 1
  [ -f "$file" ] || { echo "REFUSED: no pause baseline for $old->$new; cannot verify the pause" >&2; return 1; }
  validate_baseline "$file" "$old" "$new" || return 1
  # --- Argo: root AND every baseline ApplicationSet/Application must have automated off ---
  automated=$(kubectl -n argocd get application root -o jsonpath='{.spec.syncPolicy.automated}' 2>/dev/null) || {
    echo "REFUSED: cannot read argocd/root while verifying the pause" >&2; return 1; }
  if [ -n "$automated" ]; then
    drift="$drift argocd/root-automated-back-on"
    kubectl -n argocd patch application root --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  fi
  for c in $(baseline_field "$file" appsets_all); do
    automated=$(kubectl -n argocd get applicationset "$c" -o jsonpath='{.spec.template.spec.syncPolicy.automated}' 2>/dev/null) || {
      echo "REFUSED: cannot read applicationset $c while verifying the pause" >&2; return 1; }
    if [ -n "$automated" ]; then
      drift="$drift applicationset/$c-automated-back-on"
      kubectl -n argocd patch applicationset "$c" --type merge \
        -p '{"spec":{"template":{"spec":{"syncPolicy":{"automated":null}}}}}' >/dev/null
    fi
  done
  for c in $(baseline_field "$file" apps_all); do
    [ "$c" = root ] && continue
    automated=$(kubectl -n argocd get application "$c" -o jsonpath='{.spec.syncPolicy.automated}' 2>/dev/null) || {
      echo "REFUSED: cannot read application $c while verifying the pause" >&2; return 1; }
    if [ -n "$automated" ]; then
      drift="$drift application/$c-automated-back-on"
      kubectl -n argocd patch application "$c" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
    fi
  done
  # --- L4: a CronJob that was ABSENT in the baseline but is PRESENT now appeared after the capture ---
  # Suspending it silently would leave it suspended FOREVER (the baseline never restores what it does not
  # know). Refuse clearly instead: the operator must re-capture the baseline deliberately.
  for c in $(baseline_field "$file" cron_absent); do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj") || {
      echo "REFUSED: cannot read cronjob $c while verifying the pause" >&2; return 1; }
    if [ "$state" != "absent" ]; then
      echo "REFUSED: cronjob $c was ABSENT in the pause baseline but is now present (state=$state)." >&2
      echo "It appeared after the baseline was captured; suspending it would leave it suspended forever." >&2
      echo "Re-capture the baseline deliberately (new pause) before continuing." >&2
      return 1
    fi
  done
  # --- CronJobs: structured state; absent field (unset) and false are BOTH drift ---
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj") || {
      echo "REFUSED: cannot read cronjob $c while verifying the pause" >&2; return 1; }
    case "$state" in
      absent) ;;                                   # NotFound: nothing to re-suspend
      true) ;;                                     # correctly suspended
      false|unset)
        drift="$drift $c-suspend=$state"
        kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null
        ;;
      malformed)
        echo "REFUSED: cronjob $c has a malformed spec; cannot verify the pause fail-closed" >&2; return 1
        ;;
    esac
  done
  # --- Item 14: writer/Airflow trigger deployments must still be at 0 replicas (skipped at finalize) ---
  if [ "$check_deployments" = "yes" ]; then
    for d in $ROTATION_DEPLOYMENTS; do
      ns=${d%/*}; cj=${d#*/}
      replicas=$(baseline_field "$file" "deploy:$d")
      [ -n "$replicas" ] || continue             # was absent in the baseline: nothing to check
      state=$(kubectl -n "$ns" get deployment "$cj" --ignore-not-found -o jsonpath='{.spec.replicas}' 2>/dev/null) || {
        echo "REFUSED: cannot read deployment $d while verifying the pause" >&2; return 1; }
      if [ -n "$state" ] && [ "$state" != "0" ]; then
        drift="$drift $d-replicas=$state"
        kubectl -n "$ns" scale deployment "$cj" --replicas=0 >/dev/null
      fi
    done
  fi
  if [ -n "$drift" ]; then
    echo "REFUSED: the pause was broken while the checks ran (drift:$drift). Everything was re-suspended," >&2
    echo "but writes may have reached the lake: do NOT continue this rotation. Investigate, then re-verify" >&2
    echo "the seed/source head before any resume or delete." >&2
    return 1
  fi
  echo "pause intact: Argo root automated is off and every present write CronJob is suspend=true"
}

# verify_pre_git_suspend <file> <env>: M2/F2/F3/F5 — BEFORE reactivating Argo, prove in Git that every
# PRE CronJob declares spec.suspend: true. Searches the APPLICABLE Git tree (envs/<env> plus shared projects/
# and platform/ — F2: spool-retention lives in projects/modbus/k8s/, not envs/), matching kind CronJob +
# metadata.name + metadata.namespace against the ref ns/name. Any duplicate ns/name in that scope refuses as
# ambiguous, even with equal suspend; the same name in another environment is out of scope.
# F3: suspend counts ONLY as a DIRECT child of the CronJob document's top-level spec (exact indent);
# jobTemplate.spec.suspend does NOT count (a Job template suspend is not a CronJob suspend).
# F5: inline comments are stripped before validating the value; arbitrary trailing text refuses.
# LOW-3: flow-style metadata/spec or a CronJob without parseable metadata.name is REFUSED with its path
# (never silently ignored, including when another valid manifest could otherwise mask the duplicate).
# LOW-4: data/lakefs-gc is Oracle-only (envs/oracle/apps/lakefs-gc.yaml); a local PRE ref for it is
# cluster/inventory drift and refuses — do not invent a local manifest to make the proof pass.
# The parser is INDENTATION-AWARE (no PyYAML available) — it is NOT claimed to be a YAML parser.
verify_pre_git_suspend() {
  local file=$1 env=$2
  local pre_list
  pre_list=$(baseline_field "$file" cron_pre) || return 1
  [ -n "$pre_list" ] || return 0       # no PRE CronJobs: nothing to prove in Git
  # F2: default scope is THIS environment plus shared projects/platform. The test override names an envs base.
  local search_roots
  if [ -n "${ROTATION_ENVS_ROOT:-}" ]; then
    search_roots="$ROTATION_ENVS_ROOT/$env"
  else
    search_roots="$ROOT/envs/$env $ROOT/projects $ROOT/platform"
  fi
  python3 - $search_roots -- $pre_list <<'PY'
import os, sys

argv = sys.argv[1:]
sep = argv.index("--")
roots = argv[:sep]
missing_roots = [r for r in roots if not os.path.isdir(r)]
if missing_roots:
    print(f"REFUSED: Git search root(s) missing/unreadable: {missing_roots}", file=sys.stderr)
    sys.exit(1)
refs = argv[sep + 1:]
# ref is ns/name; match on BOTH metadata.namespace and metadata.name (F2)
want = {}
for r in refs:
    ns, _, name = r.partition("/")
    want[(ns, name)] = r

def strip_comment(val):
    """F5: remove an inline comment ('  # ...') before validating; arbitrary trailing text refuses."""
    if "#" in val:
        val = val.split("#", 1)[0].rstrip()
    return val.strip()

def parse_cronjob_doc(doc):
    """Indentation-aware parse of ONE YAML document -> (namespace, name, suspend) or None.
    Only DIRECT children of top-level metadata/spec count (indent exactly section_indent+2). Nested labels,
    jobTemplate.spec and other mappings are ignored, and returning to indent+2 after a nested block still works.
    Flow-style metadata/spec or an unidentifiable CronJob (no parseable metadata.name) raises ValueError;
    the caller refuses with the manifest path. Non-CronJob documents return None.
    This is deliberately not claimed to be a full YAML parser; unsupported/ambiguous shapes fail closed later."""
    kind = None
    flow_style = None
    section = None          # current top-level key: metadata or spec
    section_indent = -1
    namespace = None
    name = None
    suspend = None
    for line in doc.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip())
        if indent == 0:
            key, sep, value = stripped.partition(":")
            if sep and key == "kind":
                kind = strip_comment(value)
            if sep and key in ("metadata", "spec") and value.lstrip().startswith(("{", "[")):
                flow_style = key
            section = key if sep and key in ("metadata", "spec") else None
            section_indent = indent
            continue
        # Direct children only. Deeper lines are nested content, even after a previous nested block ends.
        if section is None or indent != section_indent + 2:
            continue
        if stripped.startswith(("{", "[")):
            # Flow mapping/sequence as the value on the NEXT line (metadata:\n  {...}). Do not ignore it.
            flow_style = section
            continue
        key, sep, value = stripped.partition(":")
        if not sep:
            continue
        if section == "metadata":
            if key == "name" and name is None:
                name = strip_comment(value)
            elif key == "namespace" and namespace is None:
                namespace = strip_comment(value)
        elif section == "spec" and key == "suspend" and suspend is None:
            raw = strip_comment(value)
            low = raw.lower()
            if low == "true":
                suspend = True
            elif low == "false":
                suspend = False
            else:
                suspend = raw       # NIT-2: keep the raw invalid value; the caller adds "invalid" once.
    if kind != "CronJob":
        return None
    if flow_style:
        raise ValueError(f"flow-style {flow_style} mapping is unsupported; use block-style YAML")
    if not name:
        # A CronJob doc we cannot identify must never disappear silently: beside a valid proof it could
        # otherwise bypass the duplicate/ambiguity guard.
        raise ValueError("metadata.name is missing or uses an unsupported shape")
    return namespace or "", name, suspend

found = {}
found_paths = {}
for root in roots:
    for dirpath, _dirs, files in os.walk(root):
        for fn in sorted(files):
            if not fn.endswith((".yaml", ".yml")):
                continue
            path = os.path.join(dirpath, fn)
            try:
                text = open(path).read()
            except OSError as exc:
                print(f"REFUSED: cannot read Git manifest {path}: {exc}", file=sys.stderr)
                sys.exit(1)
            docs, current = [], []
            for line in text.splitlines():
                if line.strip() == "---":
                    if current:
                        docs.append("\n".join(current)); current = []
                else:
                    current.append(line)
            if current:
                docs.append("\n".join(current))
            for doc in docs:
                try:
                    result = parse_cronjob_doc(doc)
                except ValueError as exc:
                    print(f"REFUSED: {path}: {exc}", file=sys.stderr)
                    sys.exit(1)
                if result is None:
                    continue
                ns, name, suspend = result
                key = (ns, name)
                if key in want:
                    if key in found:
                        print(f"REFUSED: CronJob {want[key]} appears in multiple Git manifests: "
                              f"{found_paths[key]} ({found[key]!r}) and {path} ({suspend!r}); "
                              "duplicate ownership is ambiguous", file=sys.stderr)
                        sys.exit(1)
                    found[key] = suspend
                    found_paths[key] = path

bad = []
for key, ref in want.items():
    if key not in found:
        bad.append(f"{ref}: no CronJob manifest matching namespace={key[0]!r} name={key[1]!r} in the Git tree")
    elif found[key] is not True:
        v = found[key]
        desc = "absent" if v is None else ("false" if v is False else f"invalid {v!r}")
        bad.append(f"{ref}: Git manifest does not declare spec.suspend: true ({desc}) — "
                   f"Argo would un-suspend it on reactivation")
if bad:
    for b in bad:
        print(f"REFUSED: PRE CronJob {b}", file=sys.stderr)
    print("REFUSED: declare spec.suspend: true for every PRE CronJob in Git and commit before resuming; "
          "the baseline is retained", file=sys.stderr)
    sys.exit(1)
print(f"Git proves suspend: true for {len(found)} PRE CronJob(s): {sorted(v for v in want.values() if (v.split('/',1)[0], v.split('/',1)[1]) in found)}", file=sys.stderr)
PY
}

# finalize_rollback <old> <new> <file>: H1 — failure-atomic rollback after Argo reactivation. ANY failure
# in resume_finalize steps 3-7 must leave the system FULLY paused: automated:null on root+ALL baseline
# appsets/apps, ROTATION_DEPLOYMENTS=0, every present CronJob suspend=true. The baseline is retained.
# A rollback failure is CRITICAL and verified, never faked as success.
finalize_rollback() {
  local old=$1 new=$2 file=$3 c ns cj d dep state automated replicas rb_failed=""
  echo "ROLLBACK: re-establishing the full pause after a finalize failure" >&2
  # 1. Argo: automated:null on root + ALL baseline appsets/apps (not just the ones step 3 touched)
  kubectl -n argocd patch application root --type merge \
    -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null 2>&1 || rb_failed="$rb_failed root"
  for c in $(baseline_field "$file" appsets_all); do
    kubectl -n argocd patch applicationset "$c" --type merge \
      -p '{"spec":{"template":{"spec":{"syncPolicy":{"automated":null}}}}}' >/dev/null 2>&1 || rb_failed="$rb_failed appset/$c"
  done
  for c in $(baseline_field "$file" apps_all); do
    [ "$c" = root ] && continue
    kubectl -n argocd patch application "$c" --type merge \
      -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null 2>&1 || rb_failed="$rb_failed app/$c"
  done
  # 2. Deployments back to 0 (writer + ALL Airflow trigger paths)
  for d in $ROTATION_DEPLOYMENTS; do
    ns=${d%/*}; dep=${d#*/}
    kubectl -n "$ns" scale deployment "$dep" --replicas=0 >/dev/null 2>&1 || rb_failed="$rb_failed scale:$d"
  done
  # 3. Every PRESENT CronJob suspend=true. F1: NotFound (absent) is SKIPPED, not a failure — on the local
  # cluster backup/ops namespaces do not exist, and a NotFound patch must not print CRITICAL over a state
  # that is already fully paused. Only a PRESENT CronJob that refuses the patch is a real failure.
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj" 2>/dev/null) || state="read-error"
    case "$state" in
      absent) continue ;;                    # F1: NotFound — nothing to suspend, not an error
      malformed|read-error)
        # LOW-2: never patch blind after a read failure; the state is UNKNOWN, so report it honestly.
        rb_failed="$rb_failed read:$c"
        continue
        ;;
    esac
    if ! kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null 2>&1; then
      rb_failed="$rb_failed cron:$c"
    fi
  done
  if [ -n "$rb_failed" ]; then
    echo "CRITICAL: rollback partially failed:$rb_failed — the system may NOT be fully paused." >&2
    echo "CRITICAL: verify manually: kubectl -n argocd get application root -o jsonpath='{.spec.syncPolicy.automated}'" >&2
    echo "CRITICAL: and every CronJob/deployment in ROTATION_CRONWRITERS/ROTATION_DEPLOYMENTS." >&2
    return 1
  fi
  # 4. Verify the rollback actually held (structured read-back). A read error is UNKNOWN, never "off".
  if ! automated=$(kubectl -n argocd get application root -o jsonpath='{.spec.syncPolicy.automated}' 2>/dev/null); then
    echo "CRITICAL: rollback read-back of argocd/root failed — pause unverified" >&2
    return 1
  fi
  if [ -n "$automated" ]; then
    echo "CRITICAL: rollback verified FAILED — argocd/root automated is still on" >&2; return 1
  fi
  for d in $ROTATION_DEPLOYMENTS; do
    ns=${d%/*}; dep=${d#*/}
    if ! replicas=$(kubectl -n "$ns" get deployment "$dep" -o jsonpath='{.spec.replicas}' 2>/dev/null); then
      echo "CRITICAL: rollback read-back of deployment $d failed — pause unverified" >&2
      return 1
    fi
    if [ "$replicas" != "0" ]; then
      echo "CRITICAL: rollback verified FAILED — deployment $d has replicas='${replicas:-absent}', expected 0" >&2
      return 1
    fi
  done
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj") || state="malformed"
    case "$state" in
      absent|true) ;;
      *) echo "CRITICAL: rollback verified FAILED — cronjob $c is '$state', expected true/absent" >&2; return 1 ;;
    esac
  done
  echo "ROLLBACK complete: Argo off, deployments at 0 (every ROTATION_DEPLOYMENTS entry read back), all present CronJobs suspend=true (verified)" >&2
  return 0
}

# resume_finalize <old> <new>: ONLY after every check passed. H1: failure-atomic — ANY failure after
# step 3 (Argo reactivation) triggers finalize_rollback (full pause re-established, baseline retained).
# H2: Argo automated policies are restored VERBATIM from the baseline (full object, not hardcoded
# prune:true,selfHeal:true). M1: root is ALWAYS read at steps 4 and 6 — a late root-on refuses even
# when the baseline had it OFF or --keep-argo-paused is set.
resume_finalize() {
  local old=$1 new=$2 file c ns cj state d replicas bad="" automated_json automated
  file=$(baseline_file "$old" "$new") || return 1
  [ -f "$file" ] || { echo "REFUSED: no pause baseline for $old->$new; refusing to finalize" >&2; return 1; }
  validate_baseline "$file" "$old" "$new" || return 1

  # ---- Step 1: the pause must still be intact (root + ALL appsets/apps + CronJobs).
  verify_pause_intact "$old" "$new" no || return 1

  # ---- Step 2: reassert + structured read-back suspend=true on every present CronJob ----
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj") || {
      echo "REFUSED: cannot read cronjob $c before the selective restore" >&2; return 1; }
    case "$state" in
      absent) continue ;;
      true) ;;
      false|unset)
        kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null
        ;;
      malformed)
        echo "REFUSED: cronjob $c has a malformed spec" >&2; return 1 ;;
    esac
    state=$(cronjob_suspend_state "$ns" "$cj") || {
      echo "REFUSED: cannot read back cronjob $c after the reassert" >&2; return 1; }
    [ "$state" = "true" ] || { echo "REFUSED: cronjob $c read-back is '$state', expected 'true'" >&2; return 1; }
  done
  echo "step 2: reassert+structured read-back — every present write CronJob is suspend=true"

  # ---- M2: BEFORE reactivating Argo, prove in Git that every PRE CronJob declares suspend: true ----
  # If Git says false/absent, Argo would un-suspend the PRE CronJob the moment it is reactivated.
  # Refusing HERE (before any reactivation) is safe; detecting it after step 3 would need a rollback.
  if [ "$KEEP_ARGO" != true ]; then
    verify_pre_git_suspend "$file" "$ENV" || return 1
  fi

  # ---- Step 3: reactivate Argo per baseline VERBATIM (H2) — unless --keep-argo-paused ----
  # From here on, ANY failure must roll back (H1). Steps 1-2 fail safe (nothing was reactivated yet).
  if [ "$KEEP_ARGO" = true ]; then
    echo "step 3: Argo CD stays PAUSED (--keep-argo-paused): the operator re-enables it deliberately"
  else
    automated_json=$(baseline_field "$file" root_automated_json) || return 1
    if [ "$automated_json" != "null" ]; then
      kubectl -n argocd patch application root --type merge \
        -p "{\"spec\":{\"syncPolicy\":{\"automated\":$automated_json}}}" >/dev/null \
        || { echo "REFUSED: cannot reactivate argocd/root" >&2; finalize_rollback "$old" "$new" "$file"; return 1; }
      echo "step 3: Argo CD root auto-sync restored VERBATIM ($automated_json)"
    else
      echo "step 3: Argo CD root stays without auto-sync (the baseline had it off)"
    fi
    for c in $(baseline_field "$file" appsets_all); do
      automated_json=$(baseline_field "$file" "appset_automated_json:$c") || return 1
      [ "$automated_json" = "null" ] && continue
      kubectl -n argocd patch applicationset "$c" --type merge \
        -p "{\"spec\":{\"template\":{\"spec\":{\"syncPolicy\":{\"automated\":$automated_json}}}}}" >/dev/null \
        || { echo "REFUSED: cannot reactivate applicationset $c" >&2; finalize_rollback "$old" "$new" "$file"; return 1; }
    done
    for c in $(baseline_field "$file" apps_all); do
      [ "$c" = root ] && continue
      automated_json=$(baseline_field "$file" "app_automated_json:$c") || return 1
      [ "$automated_json" = "null" ] && continue
      kubectl -n argocd patch application "$c" --type merge \
        -p "{\"spec\":{\"syncPolicy\":{\"automated\":$automated_json}}}" >/dev/null \
        || { echo "REFUSED: cannot reactivate application $c" >&2; finalize_rollback "$old" "$new" "$file"; return 1; }
    done
  fi

  # ---- Step 4: convergence window — a DELAYED Git reset can flip things AFTER Argo reactivation ----
  sleep "${ROTATION_CONVERGENCE_SLEEP:-5}"
  bad=""
  for c in $ROTATION_CRONWRITERS; do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj") || state="malformed"
    case "$state" in
      absent|true) ;;
      false|unset)
        kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":true}}' >/dev/null
        bad="$bad $c(suspend=$state)"
        ;;
      malformed) bad="$bad $c(malformed)" ;;
    esac
  done
  # M1: ALWAYS read root at step 4 — even when the baseline had it OFF or KEEP_ARGO is set.
  # F4: a root read ERROR refuses/rolls back — it must NEVER be treated as "off" (fail-open).
  if ! automated=$(kubectl -n argocd get application root -o jsonpath='{.spec.syncPolicy.automated}' 2>/dev/null); then
    echo "REFUSED: cannot read argocd/root at the convergence read-back; state unknown" >&2
    finalize_rollback "$old" "$new" "$file"; return 1
  fi
  if [ -n "$automated" ] && { [ "$KEEP_ARGO" = true ] || [ "$(baseline_field "$file" root_automated)" != "True" ]; }; then
    kubectl -n argocd patch application root --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
    bad="$bad argocd/root(automated-back-on,expected-off)"
  fi
  # Item 2/15: a delayed Git reset can also reactivate an Application/ApplicationSet that the baseline had OFF.
  for c in $(baseline_field "$file" appsets_all); do
    case " $(baseline_field "$file" appsets_automated) " in
      *" $c "*) continue ;;
    esac
    automated=$(kubectl -n argocd get applicationset "$c" -o jsonpath='{.spec.template.spec.syncPolicy.automated}' 2>/dev/null) || {
      echo "REFUSED: cannot read applicationset $c at the convergence read-back" >&2
      finalize_rollback "$old" "$new" "$file"; return 1; }
    if [ -n "$automated" ]; then
      kubectl -n argocd patch applicationset "$c" --type merge \
        -p '{"spec":{"template":{"spec":{"syncPolicy":{"automated":null}}}}}' >/dev/null
      bad="$bad applicationset/$c(automated-back-on)"
    fi
  done
  for c in $(baseline_field "$file" apps_all); do
    [ "$c" = root ] && continue
    case " $(baseline_field "$file" apps_automated) " in
      *" $c "*) continue ;;
    esac
    automated=$(kubectl -n argocd get application "$c" -o jsonpath='{.spec.syncPolicy.automated}' 2>/dev/null) || {
      echo "REFUSED: cannot read application $c at the convergence read-back" >&2
      finalize_rollback "$old" "$new" "$file"; return 1; }
    if [ -n "$automated" ]; then
      kubectl -n argocd patch application "$c" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
      bad="$bad application/$c(automated-back-on)"
    fi
  done
  if [ -n "$bad" ]; then
    echo "REFUSED: after reactivating Argo, a delayed Git reset flipped:$bad — rolling back to full pause." >&2
    echo "Declare suspend: true for PRE CronJobs in the applicable Git manifests (envs/<env>, projects or platform)." >&2
    echo "The baseline is retained; fix Git and re-run resume." >&2
    finalize_rollback "$old" "$new" "$file"
    return 1
  fi
  echo "step 4: convergence read-back — every present CronJob still suspend=true after Argo reactivation"

  # ---- Step 5: selectively restore MAIN\PRE to suspend=false (PRE never receives false) ----
  for c in $(baseline_field "$file" cron_main_restorable); do
    ns=${c%/*}; cj=${c#*/}
    kubectl -n "$ns" patch cronjob "$cj" --type merge -p '{"spec":{"suspend":false}}' >/dev/null \
      || { echo "REFUSED: cannot restore cronjob $c" >&2; finalize_rollback "$old" "$new" "$file"; return 1; }
    state=$(cronjob_suspend_state "$ns" "$cj") || {
      echo "REFUSED: cannot read back cronjob $c after restoring it" >&2
      finalize_rollback "$old" "$new" "$file"; return 1; }
    [ "$state" = "false" ] || { echo "REFUSED: cronjob $c read-back is '$state' after restore" >&2
      finalize_rollback "$old" "$new" "$file"; return 1; }
    echo "step 5: cronjob $c restored to suspend=false (MAIN in the baseline)"
  done
  for c in $(baseline_field "$file" cron_pre); do
    echo "step 5: cronjob $c stays suspend=true (PRE in the baseline: never restored by this script)"
  done

  # ---- Deployments back to their baseline replicas ----
  for d in $ROTATION_DEPLOYMENTS; do
    ns=${d%/*}; cj=${d#*/}
    replicas=$(baseline_field "$file" "deploy:$d")
    [ -n "$replicas" ] || continue
    kubectl -n "$ns" scale deployment "$cj" --replicas="$replicas" >/dev/null \
      || { echo "REFUSED: cannot scale deployment $d back to $replicas" >&2
           finalize_rollback "$old" "$new" "$file"; return 1; }
    echo "deployment $d back to $replicas replica(s) (baseline)"
  done

  # ---- Step 6: final structured read-back of every CronJob AND Argo state (M1: root ALWAYS read) ----
  bad=""
  for c in $(baseline_field "$file" cron_main_restorable); do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj") || state="malformed"
    [ "$state" = "false" ] || bad="$bad $c(expected-false,got-$state)"
  done
  for c in $(baseline_field "$file" cron_pre); do
    ns=${c%/*}; cj=${c#*/}
    state=$(cronjob_suspend_state "$ns" "$cj") || state="malformed"
    [ "$state" = "true" ] || bad="$bad $c(expected-true,got-$state)"
  done
  # M1: root is ALWAYS read at step 6. Baseline OFF or KEEP_ARGO + root on => refuse.
  # F4: a root read ERROR refuses/rolls back — never treated as "off".
  if ! automated=$(kubectl -n argocd get application root -o jsonpath='{.spec.syncPolicy.automated}' 2>/dev/null); then
    echo "REFUSED: cannot read argocd/root at the final read-back; state unknown" >&2
    finalize_rollback "$old" "$new" "$file"; return 1
  fi
  if [ "$KEEP_ARGO" != true ] && [ "$(baseline_field "$file" root_automated)" = "True" ]; then
    [ -n "$automated" ] || bad="$bad argocd/root(expected-automated-on,got-off)"
  elif [ -n "$automated" ]; then
    bad="$bad argocd/root(expected-off,got-on)"
  fi
  if [ -n "$bad" ]; then
    echo "REFUSED: final read-back mismatch:$bad — rolling back to full pause (H1)." >&2
    finalize_rollback "$old" "$new" "$file"
    return 1
  fi
  echo "step 6: final read-back — MAIN=false, PRE=true, Argo per baseline: all verified"

  # ---- Step 7: re-read ALL consumers and require NEW (H1: failure here also rolls back) ----
  if ! all_repo_consumers > "$TMP/consumers.json"; then
    echo "REFUSED: cannot re-read the lake-repository ConfigMaps at finalize" >&2
    finalize_rollback "$old" "$new" "$file"; return 1
  fi
  check_consumers "$ENV" "$new" "$TMP/consumers.json" || {
    echo "REFUSED: consumers do not all name $new at finalize" >&2
    finalize_rollback "$old" "$new" "$file"; return 1; }
  echo "step 7: all consumers name $new (final verification)"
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

def rigid_dict(value, what):
    """Schema-rigid: a malformed field REFUSES, it never silently becomes {} (a malformed labels map would make
    a Job's pods invisible to this check)."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        sys.exit(f"REFUSED: {what} is malformed (not an object): {value!r}")
    return value

def rigid_str(value, what):
    if not isinstance(value, str) or not value:
        sys.exit(f"REFUSED: {what} is missing or not a non-empty string: {value!r}")
    return value

jobs = load(sys.argv[1], "Job")
pods = load(sys.argv[2], "Pod")
TERMINAL_POD_PHASES = {"Succeeded", "Failed"}

# Pod -> Job ownership via ownerReferences (the controller sets them on every Job pod). A pod that carries a
# job-name LABEL but no Job ownerReference has UNKNOWN ownership and refuses: guessing from labels alone could
# attribute a pod to the wrong Job (or to none). A pod with neither is not a Job pod.
nonterminal = {}
for pod in pods:
    if not isinstance(pod, dict):
        sys.exit("REFUSED: the Pod listing contains a non-object item")
    meta = rigid_dict(pod.get("metadata"), "a Pod metadata")
    ns = rigid_str(meta.get("namespace"), "a Pod metadata.namespace")
    pod_name = rigid_str(meta.get("name"), "a Pod metadata.name")
    labels = rigid_dict(meta.get("labels"), f"Pod {ns}/{pod_name} labels")
    for key, value in labels.items():
        if not isinstance(key, str) or not isinstance(value, str):
            sys.exit(f"REFUSED: Pod {ns}/{pod_name} has a malformed label {key!r}={value!r}")
    owners = meta.get("ownerReferences")
    if owners is not None and not isinstance(owners, list):
        sys.exit(f"REFUSED: Pod {ns}/{pod_name} has malformed ownerReferences (not a list)")
    job_owner = None
    job_owners = []
    for ref in owners or []:
        if not isinstance(ref, dict):
            sys.exit(f"REFUSED: Pod {ns}/{pod_name} has a malformed ownerReference entry")
        if ref.get("kind") == "Job":
            job_owners.append(rigid_str(ref.get("name"), f"Pod {ns}/{pod_name} Job ownerReference name"))
    # Item 18: MULTIPLE distinct Job ownerReferences refuse — "last one wins" could attribute a pod to the
    # wrong Job and hide a running writer.
    if len(set(job_owners)) > 1:
        sys.exit(f"REFUSED: Pod {ns}/{pod_name} has multiple distinct Job ownerReferences {job_owners}: "
                 f"ownership ambiguous, refusing to guess")
    if job_owners:
        job_owner = job_owners[0]
    label_name = labels.get("job-name") or labels.get("batch.kubernetes.io/job-name")
    if label_name is not None and not isinstance(label_name, str):
        sys.exit(f"REFUSED: Pod {ns}/{pod_name} has a non-string job-name label")
    if label_name and not job_owner:
        sys.exit(f"REFUSED: Pod {ns}/{pod_name} carries job-name label {label_name!r} but no Job ownerReference: "
                 f"ownership unknown, refusing to guess")
    if job_owner and label_name and job_owner != label_name:
        sys.exit(f"REFUSED: Pod {ns}/{pod_name} has conflicting ownership (ownerReference Job {job_owner!r} vs "
                 f"label {label_name!r})")
    if not job_owner:
        continue
    status = rigid_dict(pod.get("status"), f"Pod {ns}/{pod_name} status")
    phase = status.get("phase")
    if phase is not None and not isinstance(phase, str):
        sys.exit(f"REFUSED: Pod {ns}/{pod_name} has a non-string status.phase")
    if phase not in TERMINAL_POD_PHASES:
        nonterminal.setdefault((ns, job_owner), []).append(f"{pod_name} (phase {phase or 'absent'})")

bad, active, seen_keys = [], [], set()
for job in jobs:
    if not isinstance(job, dict):
        sys.exit("REFUSED: the Job listing contains a non-object item")
    meta = rigid_dict(job.get("metadata"), "a Job metadata")
    ns = rigid_str(meta.get("namespace"), "a Job metadata.namespace")
    name = rigid_str(meta.get("name"), "a Job metadata.name")
    seen_keys.add((ns, name))
    ref = f"{ns}/{name}"
    status = rigid_dict(job.get("status"), f"Job {ref} status")
    spec = rigid_dict(job.get("spec"), f"Job {ref} spec")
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
    for condition in conditions:
        if not isinstance(condition, dict) or not isinstance(condition.get("type"), str) \
                or not isinstance(condition.get("status"), str):
            bad.append(f"Job {ref} has a malformed condition entry")
            break
    else:
        terminal = any(c.get("type") in ("Complete", "Failed") and c.get("status") == "True" for c in conditions)
        suspend = spec.get("suspend")
        if suspend is not None and not isinstance(suspend, bool):
            bad.append(f"Job {ref} has a non-boolean spec.suspend ({suspend!r})")
            continue
        if terminal or suspend is True:
            continue                          # real terminal proof, or a suspended Job creates no Pods
        if count is None:
            bad.append(f"Job {ref} has no status.active, no Complete/Failed condition true and spec.suspend is not "
                       f"true: UNKNOWN, not assumed inactive")
        else:
            bad.append(f"Job {ref} has active=0 but no Complete/Failed condition true and spec.suspend is not true: "
                       f"active=0 alone proves nothing")
        continue
    continue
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
print(f"no Job can write: {len(jobs)} Job(s) checked, pod ownership via ownerReferences, phases inspected")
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
  # The scripts that RUN must exist and be NON-EMPTY: an empty install_hooks.py or reconcile.py would "succeed"
  # while installing/proving nothing.
  [ -s "$MODBUS_DIR/quality/install_hooks.py" ] || missing="$missing quality/install_hooks.py(empty-or-absent)"
  [ -s "$MODBUS_DIR/tests/phase3/reconcile.py" ] || missing="$missing tests/phase3/reconcile.py(empty-or-absent)"
  if [ -n "$missing" ]; then
    echo "REFUSED: modbus checkout at $MODBUS_DIR is incomplete (missing:$missing)." >&2
    echo "Set MODBUS_DIR to the real modbus_data_platform checkout (default: next to this repository) and rerun." >&2
    return 1
  fi
  echo "ok: modbus checkout at $MODBUS_DIR has ingest/, pipelines/, quality/install_hooks.py and tests/phase3/reconcile.py (non-empty)"
}

reconcile_new() {
  local new=$1 dsn_file="$TMP/ingest-dsn" rewritten
  ( name_ok "$new" ) || return 1   # defense in depth; subshell contains name_ok's exit for reusable callers
  if [ ! -d "$MODBUS_DIR/ingest" ]; then
    echo "REFUSED: no modbus ingest checkout at $MODBUS_DIR; reconciliation of $new is mandatory" >&2
    return 1
  fi
  if [ ! -s "$MODBUS_DIR/tests/phase3/reconcile.py" ]; then
    echo "REFUSED: $MODBUS_DIR/tests/phase3/reconcile.py is absent or empty; reconciliation of $new is mandatory" >&2
    return 1
  fi
  forward_pg data svc/postgres 5432 || { echo "REFUSED: cannot reach postgres for the reconciliation" >&2; return 1; }
  # The DSN transits a 0600 file, not a command substitution of kubectl output; the rewrite target must be
  # VALIDATED loopback (127.0.0.1:<the dynamic port>) — a rewritten DSN pointing anywhere else refuses.
  secret_to_file ingest ingest-db DATABASE_URL "$dsn_file"
  rewritten=$(python3 - "$dsn_file" "$FORWARDED_PORT" <<'PY'
import re, sys
path, port = sys.argv[1:3]
raw = open(path).read().strip()
if not raw:
    sys.exit("REFUSED: the ingest DATABASE_URL is empty")
# Replace ONLY the cluster-internal host:port with the loopback forward; anything else stays untouched.
rewritten, n = re.subn(r"(?<=@)postgres\.data\.svc\.cluster\.local:5432", f"127.0.0.1:{port}", raw)
if n != 1:
    sys.exit(f"REFUSED: the ingest DSN does not name postgres.data.svc.cluster.local:5432 exactly once (matches: {n})")
if not re.search(rf"@127\.0\.0\.1:{port}/", rewritten):
    sys.exit("REFUSED: the rewritten DSN does not point at the validated loopback forward")
print(rewritten)
PY
) || return 1
  if ! ( cd "$MODBUS_DIR/ingest" && INGEST_DSN="$rewritten" LAKEFS_REPOSITORY="$new" \
         uv run -q python "$MODBUS_DIR/tests/phase3/reconcile.py" ) > "$TMP/reconcile.out" 2>&1; then
    cat "$TMP/reconcile.out" >&2
    echo "REFUSED: reconciliation of $new failed; do not delete the old repository" >&2
    return 1
  fi
  # Evidence: accept only the legacy token line or the complete seven-line real success shape (NFC/LF).
  if ! python3 - "$TMP/reconcile.out" "$new" <<'PY'
import ast
import re
import sys
import unicodedata
path, repository = sys.argv[1:]
data = open(path, "rb").read()
if not data.endswith(b"\n"):
    raise SystemExit(1)
try:
    text = data.decode("utf-8")
except UnicodeDecodeError:
    raise SystemExit(1)
if "\r" in text or "\x00" in text or text != unicodedata.normalize("NFC", text):
    raise SystemExit(1)
lines = text[:-1].split("\n")
status = "RECONCILIAÇÃO OK"
expected = f"OK reconcile {repository}"
patterns = (
    r"spool : (?P<total>[0-9]+) amostras · exportadas (?P<exported>[0-9]+) · por atribuir (?P<unassigned>[0-9]+) · lotes (?P<states>.+)",
    r"lakeFS: (?P<files>[0-9]+) ficheiros · (?P<lines>[0-9]+) linhas · (?P<distinct>[0-9]+) event_id distintos · (?P<window>[0-9]+) na janela do spool",
    r"  em falta no lakeFS \(exportadas mas ausentes\): (?P<missing>[0-9]+)",
    r"  a mais no lakeFS, na janela do spool \(presentes sem estarem exportadas\): (?P<extra>[0-9]+)",
    r"  duplicados no lakeFS: (?P<duplicates>[0-9]+)",
)
matches = [re.fullmatch(pattern, line) for pattern, line in zip(patterns, lines[:5])]
real_form = len(lines) == 7 and all(matches) and lines[5:] == [status, expected]
if real_form:
    values = {
        key: int(value)
        for match in matches for key, value in match.groupdict().items() if key != "states"
    }
    states_text = matches[0].group("states")
    try:
        states = ast.literal_eval(states_text)
    except (ValueError, SyntaxError):
        real_form = False
    else:
        valid_states = (
            type(states) is dict and repr(states) == states_text
            and all(
                key in {"pending", "exported", "rejected", "quarantined"}
                and type(value) is int and value > 0
                for key, value in states.items()
            )
            and states.get("exported", 0) > 0
        )
        real_form = valid_states and (
            values["total"] >= values["exported"] + values["unassigned"]
            and values["exported"] > 0
            and values["files"] > 0
            and values["lines"] == values["distinct"]
            and values["distinct"] >= values["exported"]
            and values["window"] == values["exported"]
            and values["missing"] == 0
            and values["extra"] == 0
            and values["duplicates"] == 0
        )
if lines != [expected] and not real_form:
    raise SystemExit(1)
PY
  then
    cat "$TMP/reconcile.out" >&2
    echo "REFUSED: the reconciliation of $new printed no OK evidence naming $new; do not delete the old repository" >&2
    return 1
  fi
  cat "$TMP/reconcile.out"
}

# oracle_copy_checks <old-bucket>: ADR-021 §5.1/§5.2. Called PLAINLY (never left of ||): with errexit active
# inside, an OCI or Python failure aborts instead of continuing with an empty value. Every external result is
# validated explicitly (empty catalog, non-numeric days, OCI errors); bundle IDs are compared in UTC.
oracle_copy_checks() {
  local old_bucket="$1" sub="" ns latest full days size
  [ "$old_bucket" = lake ] || sub="$old_bucket/"
  if ! ns=$(oci os ns get --query data --raw-output 2>/dev/null) || [ -z "$ns" ]; then
    echo "REFUSED: cannot read the Object Storage namespace; the 2-day rule cannot be checked" >&2; return 1
  fi
  if ! latest=$(oci os object list -ns "$ns" -bn platform-lake-backup --prefix "catalog/$sub" --all \
      --query 'data[].name' --output json 2>/dev/null \
    | python3 -c 'import json,sys
p = sys.argv[1]
try:
    names = [x for x in json.load(sys.stdin) if isinstance(x, str) and "/" not in x[len(p):]]
except ValueError:
    sys.exit("REFUSED: the catalog listing is not valid JSON")
print(max(names) if names else "")' "catalog/$sub"); then
    echo "REFUSED: cannot list the catalog of the copy of $old_bucket" >&2; return 1
  fi
  if [ -z "$latest" ]; then
    echo "REFUSED: no catalog of the copy of $old_bucket: the 2-day rule cannot be checked" >&2; return 1
  fi
  if ! oci os object get -ns "$ns" -bn platform-lake-backup --name "$latest" --file "$TMP/cat.gz" >/dev/null 2>&1; then
    echo "REFUSED: cannot download catalog $latest" >&2; return 1
  fi
  if ! full=$(gunzip -c "$TMP/cat.gz" 2>/dev/null | python3 -c 'import sys
bundles = sorted(line.split("\t")[1] for line in sys.stdin if "\t" in line and "-full" in line.split("\t")[1])
print(bundles[-1][:8] if bundles else "")'); then
    echo "REFUSED: cannot parse catalog $latest" >&2; return 1
  fi
  if [ -z "$full" ]; then
    echo "REFUSED: no full bundle is referred by $latest; cannot apply the 2-day rule" >&2; return 1
  fi
  # UTC, not local time: the bundle ID is a UTC day stamp and the 2-day rule must not depend on the Mac's timezone.
  if ! days=$(python3 -c 'import datetime, sys
try:
    stamp = datetime.datetime.strptime(sys.argv[1], "%Y%m%d").replace(tzinfo=datetime.timezone.utc).date()
except ValueError:
    sys.exit("REFUSED: the full bundle ID is not a YYYYMMDD day stamp: " + sys.argv[1])
print((datetime.datetime.now(datetime.timezone.utc).date() - stamp).days)' "$full"); then
    return 1
  fi
  case "$days" in
    ''|*[!0-9-]*) echo "REFUSED: the bundle age is not numeric ($days)" >&2; return 1 ;;
  esac
  echo "  newest full bundle of $old_bucket: $full ($days day(s) ago, UTC; catalog $latest)"
  if ! size=$(oci os bucket get -ns "$ns" -bn platform-lake-backup --fields approximateSize \
      --query 'data."approximate-size"' --raw-output 2>/dev/null); then
    echo "REFUSED: cannot read the lake copy size" >&2; return 1
  fi
  case "$size" in
    ''|*[!0-9]*) echo "REFUSED: the lake copy size is not numeric ($size)" >&2; return 1 ;;
  esac
  python3 -c 'import sys; b = int(sys.argv[1]); print(f"  lake copy now: {b/1e9:.1f} GB; during the 9 days of the transition add one full copy of the new bucket (alarms at 12 GB for this bucket and 15 GB in all may fire: expected, see the runbook)")' "$size"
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
  return 0
}

# repo_get_field <repo> <field>: GET a repository validating HTTP status AND schema. 401/403/500 and
# partial-output+error never become proof: only a 200 with a valid JSON body and the requested field passes.
# Returns 4 for a proven 404 (absent), 2 for any other refusal.
repo_get_field() {
  local repo=$1 field=$2 code
  code=$(lakefs_curl -s -o "$TMP/repo-get.json" -w '%{http_code}' "$LAKEFS_ENDPOINT/api/v1/repositories/$repo") || {
    echo "REFUSED: GET repository $repo failed at the transport level" >&2; return 2; }
  case "$code" in
    200) ;;
    404) return 4 ;;
    *) echo "REFUSED: GET repository $repo returned HTTP $code; an authorization/verification GET must validate the status" >&2; return 2 ;;
  esac
  python3 - "$TMP/repo-get.json" "$field" <<'PY'
import json, sys
try:
    with open(sys.argv[1]) as fh:
        doc = json.load(fh)
except (OSError, ValueError):
    sys.exit("REFUSED: the repository GET returned malformed JSON (partial output is not proof)")
if not isinstance(doc, dict) or not isinstance(doc.get("storage_namespace"), str) or not doc["storage_namespace"]:
    sys.exit("REFUSED: the repository GET has no valid storage_namespace (schema validation failed)")
field = sys.argv[2]
value = doc.get(field)
if field == "default_branch" and value != "main":
    sys.exit(f"REFUSED: default_branch is {value!r}, expected 'main' (validated in the shell too)")
if not isinstance(value, str) or not value:
    sys.exit(f"REFUSED: the repository GET has no valid {field}")
print(value)
PY
}

# curl_delete_repo <repo>: DELETE a repository with PORTABLE error handling — no --fail-with-body (old curl
# lacks it): the status is captured explicitly and only 200/204 pass; the body is shown on refusal.
curl_delete_repo() {
  local repo=$1 code
  code=$(lakefs_curl -s -o "$TMP/delete-body" -w '%{http_code}' -X DELETE "$LAKEFS_ENDPOINT/api/v1/repositories/$repo") || {
    echo "REFUSED: DELETE $repo failed at the transport level" >&2; return 1; }
  case "$code" in
    200|204) return 0 ;;
    *) echo "REFUSED: DELETE $repo returned HTTP $code: $(head -c 300 "$TMP/delete-body" 2>/dev/null)" >&2; return 1 ;;
  esac
}

# inventory_namespaces: the namespaces the env's kustomization declares for lake-repository (same source as
# check_consumers, so the narrow sync and the consumer check can never drift apart).
inventory_namespaces() {
  python3 - "$ROOT" "$ENV" <<'PY'
import re, sys
root, env = sys.argv[1:3]
try:
    with open(f"{root}/envs/{env}/lake/kustomization.yaml") as fh:
        text = fh.read()
except OSError as e:
    sys.exit(f"REFUSED: cannot read envs/{env}/lake/kustomization.yaml: {e}")
wanted = sorted({m.group(1) for line in text.splitlines()
                 if "lake-repository" in line and "namespace:" in line
                 for m in [re.search(r"namespace:\s*([a-z0-9][a-z0-9-]*)", line)] if m})
if not wanted:
    sys.exit(f"REFUSED: envs/{env}/lake/kustomization.yaml declares no lake-repository namespace")
print(" ".join(wanted))
PY
}

# sync_lake_config_narrow <new> <new-bucket>: while Argo is paused, the lake.env ConfigMap must be applied
# WITHOUT a root sync. This applies ONLY the lake-repository ConfigMap of each inventory namespace, with the
# values from envs/<env>/lake/lake.env (which must already name <new>/<new-bucket>: the operator committed
# them). It never touches Argo root, other ConfigMaps or any other resource.
# M3: the values come from `git show HEAD:envs/$ENV/lake/lake.env` — the COMMITTED state, not the working
# tree. The working-tree file must be byte-identical to HEAD (a dirty tree refuses: uncommitted edits must
# never reach the cluster). Git failure refuses. Oracle additionally requires the promote ref to match HEAD
# (promote-oracle.sh); when that cannot be proven offline it refuses fail-closed with an honest message.
sync_lake_config_narrow() {
  local new=$1 bucket=$2 env_rel="envs/$ENV/lake/lake.env" ns file_repo file_bucket
  local git_dir="${ROTATION_GIT_DIR:-$ROOT}"   # M3: tests override the Git dir with a fixture repo
  # --- M3/F6: read the COMMITTED content from Git HEAD into a TEMP FILE, never the working tree ---
  # F6: command substitution $(...) strips trailing newlines and cannot prove byte-identity; writing
  # git show output to a file and using cmp(1) against the working tree IS byte-exact (trailing
  # newlines included). The values are then read from the HEAD file, not from a shell variable.
  local head_file="$TMP/head-lake.env"
  if ! git -C "$git_dir" show "HEAD:$env_rel" > "$head_file" 2>/dev/null; then
    echo "REFUSED: git show HEAD:$env_rel failed; cannot prove the committed lake.env (commit and push FIRST)" >&2
    return 1
  fi
  # --- M3/F6: the working tree must be BYTE-IDENTICAL to HEAD (cmp, not string comparison) ---
  if [ -f "$git_dir/$env_rel" ]; then
    if ! cmp -s "$head_file" "$git_dir/$env_rel"; then
      echo "REFUSED: $env_rel differs between the working tree and HEAD (byte comparison, trailing" >&2
      echo "newlines included); commit or revert the local edits before the narrow sync." >&2
      return 1
    fi
  else
    echo "REFUSED: $env_rel is absent from the working tree but exists in HEAD; restore it first" >&2
    return 1
  fi
  # --- Oracle: the promote ref must match HEAD. When it cannot be proven offline, refuse fail-closed
  # with an honest message rather than claiming a promotion that was never verified. ---
  if [ "$ENV" = oracle ]; then
    local promote_ref="" head_sha=""
    promote_ref=$(git -C "$git_dir" rev-parse refs/remotes/origin/promote-oracle 2>/dev/null || true)
    head_sha=$(git -C "$git_dir" rev-parse HEAD 2>/dev/null || true)
    if [ -z "$promote_ref" ] || [ -z "$head_sha" ]; then
      echo "REFUSED: oracle narrow sync requires the promote-oracle ref to be readable and equal to HEAD;" >&2
      echo "it cannot be proven offline. Run promote-oracle.sh first, then re-run resume." >&2
      return 1
    fi
    if [ "$promote_ref" != "$head_sha" ]; then
      echo "REFUSED: promote-oracle ref ($promote_ref) != HEAD ($head_sha); the promoted state is not" >&2
      echo "what this resume would apply. Run promote-oracle.sh first." >&2
      return 1
    fi
  fi
  file_repo=$(sed -n 's/^LAKEFS_REPOSITORY=//p' "$head_file")
  file_bucket=$(sed -n 's/^LAKE_BUCKET=//p' "$head_file")
  if [ "$file_repo" != "$new" ] || [ "$file_bucket" != "$bucket" ]; then
    echo "REFUSED: HEAD:$env_rel names LAKEFS_REPOSITORY=$file_repo LAKE_BUCKET=$file_bucket," >&2
    echo "not $new/$bucket. Edit lake.env, commit and push FIRST; the narrow sync applies only what Git declares." >&2
    return 1
  fi
  name_ok "$file_repo"; name_ok "$file_bucket"
  for ns in $(inventory_namespaces); do
    if ! kubectl -n "$ns" create configmap lake-repository \
        --from-literal=LAKEFS_REPOSITORY="$file_repo" --from-literal=LAKE_BUCKET="$file_bucket" \
        --dry-run=client -o yaml 2>/dev/null | kubectl apply -f - >/dev/null 2>&1; then
      echo "REFUSED: narrow sync of ConfigMap $ns/lake-repository failed" >&2; return 1
    fi
    echo "narrow sync: ConfigMap $ns/lake-repository -> LAKEFS_REPOSITORY=$file_repo LAKE_BUCKET=$file_bucket (lake-config ONLY; Argo stays paused, no root sync; values from HEAD:$env_rel)"
  done
}

# verify_writer_env <new>: EVERY writer pod must print LAKEFS_REPOSITORY=<new> (checked printenv, not a
# single pod). The pod delete and rollout below must NOT be masked by || true.
verify_writer_env() {
  local new=$1 pods pod value
  if ! pods=$(kubectl -n ingest get pods -l app=writer -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null); then
    echo "REFUSED: cannot list the writer pods" >&2; return 1
  fi
  [ -n "$pods" ] || { echo "REFUSED: no writer pod exists to verify" >&2; return 1; }
  for pod in $pods; do
    if ! value=$(kubectl -n ingest exec "pod/$pod" -- printenv LAKEFS_REPOSITORY 2>/dev/null); then
      echo "REFUSED: cannot read LAKEFS_REPOSITORY from writer pod $pod" >&2; return 1
    fi
    if [ "$value" != "$new" ]; then
      echo "REFUSED: writer pod $pod has LAKEFS_REPOSITORY=$value, expected $new" >&2; return 1
    fi
    echo "writer pod $pod: LAKEFS_REPOSITORY=$value (verified)"
  done
}

# bronze_commit_poll <new> <since-epoch>: wait for the first bronze commit without letting curl/Python failures
# abort the loop through set -e or leak a traceback. Only network errors and HTTP 5xx retry; 4xx and malformed
# schemas refuse immediately. Every 200 response is validated before any commit message is accepted as evidence.
bronze_commit_poll() {
  local new=$1 since=$2
  local attempts=${ROTATION_BRONZE_ATTEMPTS:-120} delay=${ROTATION_BRONZE_SLEEP:-10}
  local got="" code="" rc=0
  case "$attempts" in ''|0|*[!0-9]*) echo "REFUSED: invalid bronze poll attempts: $attempts" >&2; return 1 ;; esac
  case "$delay" in ''|*[!0-9]*) echo "REFUSED: invalid bronze poll delay: $delay" >&2; return 1 ;; esac
  for _ in $(seq 1 "$attempts"); do
    code=""
    if code=$(lakefs_curl -sS -o "$TMP/bronze-commits.json" -w '%{http_code}' \
        "$LAKEFS_ENDPOINT/api/v1/repositories/$new/refs/main/commits?amount=20"); then
      case "$code" in
        200)
          if got=$(python3 - "$TMP/bronze-commits.json" "$since" <<'PY'
import json, sys
path, since = sys.argv[1], int(sys.argv[2])
try:
    doc = json.load(open(path))
except (OSError, ValueError) as exc:
    sys.exit(f"REFUSED: bronze commits response is not valid JSON: {exc}")
if not isinstance(doc, dict) or not isinstance(doc.get("results"), list):
    sys.exit("REFUSED: bronze commits response has no results list")
matches = []
for commit in doc["results"]:
    created = commit.get("creation_date") if isinstance(commit, dict) else None
    if (not isinstance(commit, dict) or not isinstance(commit.get("message"), str)
            or not isinstance(created, int) or isinstance(created, bool)):
        sys.exit("REFUSED: bronze commits response contains a malformed commit")
    if commit["message"].startswith("bronze") and created >= since - 60:
        matches.append(commit["message"])
print(matches[0] if matches else "")
PY
          ); then
            if [ -n "$got" ]; then printf '%s\n' "$got"; return 0; fi
          else
            echo "REFUSED: invalid bronze commits schema for $new" >&2
            return 1
          fi
          ;;
        5??)
          echo "bronze poll: HTTP $code for $new; retrying" >&2
          ;;
        *)
          echo "REFUSED: bronze commits GET for $new returned HTTP $code" >&2
          return 1
          ;;
      esac
    else
      rc=$?
      echo "bronze poll: request for $new failed (rc=$rc); retrying" >&2
    fi
    sleep "$delay"
  done
  echo "REFUSED: no bronze commit in $new after $attempts attempts" >&2
  return 1
}

case "$CMD" in
  rotate)
    [ ${#POS[@]} -eq 3 ] || { echo "usage: $0 rotate <old> <new> <new-bucket> --env local|oracle [--apply] [--accept-full-overlap]" >&2; exit 1; }
    OLD="${POS[0]}"; NEW="${POS[1]}"; NEW_BUCKET="${POS[2]}"; name_ok "$OLD"; name_ok "$NEW"; name_ok "$NEW_BUCKET"
    [ "$OLD" != "$NEW" ] || { echo "REFUSED: old and new are the same repository ($OLD)" >&2; exit 1; }
    phase "checks"
    preflight_modbus     # BEFORE connect/pause/any mutation: a wrong MODBUS_DIR refuses here, not mid-rotation
    connect
    # default_branch=='main' validated in the SHELL too (the Python side checks it again before every write).
    repo_get_field "$OLD" default_branch >/dev/null || { rc=$?; [ "$rc" -eq 4 ] && { echo "REFUSED: $OLD does not exist" >&2; exit 1; }; exit "$rc"; }
    echo "ok: $OLD exists with default_branch=main (shell-validated)"
    if repo_get_field "$NEW" default_branch >/dev/null 2>&1; then
      new_ns=$(repo_get_field "$NEW" storage_namespace) || exit 1
      case "$new_ns" in
        "s3://$NEW_BUCKET"|"s3://$NEW_BUCKET/"*)
          echo "CONTINUING: $NEW already exists in $new_ns (an earlier --apply stopped); the steps are idempotent" ;;
        *) echo "REFUSED: $NEW already exists in $new_ns, not in s3://$NEW_BUCKET" >&2; exit 1 ;;
      esac
    else
      rc=$?
      [ "$rc" -eq 4 ] || exit "$rc"         # 4 = proven 404; anything else (401/403/500/malformed) refuses
      if bucket_exists "$NEW_BUCKET"; then
        echo "REFUSED: bucket $NEW_BUCKET exists but repository $NEW does not (possible interrupted first run)." >&2
        echo "Inspect the bucket. If it is empty, either remove it or run scripts/lakefs-repo.sh $NEW $NEW_BUCKET once, then rerun this command." >&2
        exit 1
      else
        rc=$?
        [ "$rc" -eq 1 ] || exit "$rc"       # 1 = proven absent; 2 = listing error, never treat as absent
      fi
      echo "ok: $OLD exists, $NEW and bucket $NEW_BUCKET do not"
    fi
    # Structured ALL-consumer inventory: every lake-repository ConfigMap must name OLD. Absent or mixed
    # refuses (a single cm_repo data read could miss a consumer still writing to the old repository).
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot read all lake-repository ConfigMaps" >&2; exit 1
    fi
    check_consumers "$ENV" "$OLD" "$TMP/consumers.json" || exit 1
    echo "ok: every consumer names $OLD (structured inventory)"
    py measure "$OLD" | tee "$TMP/measure.txt"
    need=$(sed -n 's/.*TO COPY.*objects, \([0-9,.]*\) MB/\1/p' "$TMP/measure.txt" | tr -d ,)
    free=$(kubectl -n data exec seaweedfs-0 -- df -Pk /data | awk 'NR==2 {print $4}')
    python3 -c 'import sys; need, free = float(sys.argv[1]) * 1e6, int(sys.argv[2]) * 1024
print(f"disk: the copy needs {need/1e9:.2f} GB, SeaweedFS has {free/1e9:.1f} GB free")
sys.exit(0 if free > 2 * need + 2e9 else "REFUSED: less than twice the copy + 2 GB free on the SeaweedFS volume")' "$need" "$free"
    old_ns=$(repo_get_field "$OLD" storage_namespace) || exit 1
    OLD_BUCKET=$(printf '%s' "$old_ns" | python3 -c 'import sys,urllib.parse; print(urllib.parse.urlparse(sys.stdin.read().strip()).netloc)')
    name_ok "$OLD_BUCKET"
    if [ "$ENV" = oracle ]; then
      echo "lake copy in Object Storage (a few read requests):"
      oracle_copy_checks "$OLD_BUCKET"   # PLAIN call: errexit stays active inside; no || masking
    else
      echo "local cluster: no Object Storage copy here, so the rule \"never within 2 days of a full bundle of the old"
      echo "bucket\" and the 12/15 GB alarms do not apply (on Oracle this script checks the newest catalog and refuses)"
    fi
    if [ "$APPLY" != true ]; then
      phase ""
      cat <<EOF

PLAN (dry run; nothing changed). With --apply:
  1. pause: baseline persisted FIRST (Argo auto-sync state, every write CronJob MAIN/PRE/ABSENT, writer/Airflow
     replicas), then Argo auto-sync off, ALL write CronJobs suspend=true, writer and ALL Airflow trigger paths
     (scheduler AND api-server) to 0 (the collector keeps the spool)
  2. scripts/lakefs-repo.sh $NEW $NEW_BUCKET: bucket, repository s3://$NEW_BUCKET, main protected, GC rules
  3. copy main of $OLD (above: TO COPY) into $NEW, inside SeaweedFS; + _archive/$OLD/ (commits of main, tags)
  4. hooks: $MODBUS_DIR/quality/install_hooks.py with LAKEFS_REPOSITORY=$NEW
  5. start-up release + LATEST_STABLE in $NEW
  6. $OLD read-only (branch protection "*", conditional PUT with If-Match + read-back), read_only_at recorded,
     delete_not_before = read_only_at + 30 days, proof in $NEW linked to the rotation_id
  then by hand: envs/$ENV/lake/lake.env = $NEW / $NEW_BUCKET, commit, push$([ "$ENV" = oracle ] && echo ", promote-oracle.sh"); then
  $0 resume $OLD $NEW --env $ENV --apply
EOF
      exit 0
    fi
    phase "1 pause (baseline first, then suspend)"
    capture_baseline "$OLD" "$NEW"
    pause_apply "$OLD" "$NEW"
    phase "2 new bucket and repository"
    "${LAKEFS_REPO_SCRIPT:-$ROOT/scripts/lakefs-repo.sh}" "$NEW" "$NEW_BUCKET"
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

DONE. The lake is PAUSED (writer and Airflow at 0, Argo CD auto-sync off, ALL write CronJobs suspend=true;
the baseline at \$LAKEFS_ROTATE_STATE_DIR keeps the MAIN/PRE classification for the resume). Now:
  1. envs/$ENV/lake/lake.env:  LAKEFS_REPOSITORY=$NEW  and  LAKE_BUCKET=$NEW_BUCKET
  2. commit + push$([ "$ENV" = oracle ] && echo "; ./scripts/promote-oracle.sh")
  3. $0 resume $OLD $NEW --env $ENV --apply
To go back instead (nothing was written in $NEW yet): $0 undo-read-only $OLD --env $ENV --apply, then
./scripts/restore-mode.sh off (Argo CD puts everything back from git, still on $OLD).
EOF
    ;;

  resume)
    [ ${#POS[@]} -eq 2 ] || { echo "usage: $0 resume <old> <new> --env local|oracle [--apply] [--keep-argo-paused]" >&2; exit 1; }
    OLD="${POS[0]}"; NEW="${POS[1]}"; name_ok "$OLD"; name_ok "$NEW"
    [ "$OLD" != "$NEW" ] || { echo "REFUSED: old and new are the same repository ($OLD)" >&2; exit 1; }
    connect
    py resume-check "$OLD" "$NEW"       # validates read_only_at/delete_not_before consistency too
    preflight_modbus     # before mark-resumed/unpause: resume needs the reconciliation checkout, refuse early
    # The pause baseline MUST exist and be valid: a resume without it refuses (never assumes a state).
    BASELINE=$(baseline_file "$OLD" "$NEW") || exit 1
    [ -f "$BASELINE" ] || { echo "REFUSED: no pause baseline for $OLD->$NEW at $BASELINE; run rotate --apply first (a missing baseline refuses, it is never assumed)" >&2; exit 1; }
    validate_baseline "$BASELINE" "$OLD" "$NEW" || exit 1
    if [ "$APPLY" != true ]; then echo "dry run: --apply to verify and selectively resume (baseline: $BASELINE)"; exit 0; fi
    # Before ANY mutation: prove the pause still holds. A late Git/Argo reset re-suspends and refuses.
    verify_pause_intact "$OLD" "$NEW"
    py mark-resumed "$OLD" "$NEW"       # repeats the destination check immediately before the checks
    phase "1 lake-config narrow sync (Argo stays paused)"
    # The ConfigMap must name NEW while Argo is paused: apply ONLY the lake-repository ConfigMap of each
    # inventory namespace from envs/<env>/lake/lake.env (which must already declare NEW). Never a root sync.
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot read all lake-repository ConfigMaps" >&2; exit 1
    fi
    if ! check_consumers "$ENV" "$NEW" "$TMP/consumers.json" >/dev/null 2>&1; then
      echo "consumers do not all name $NEW yet; applying the NARROW lake-config sync (no root sync)..."
      new_ns=$(repo_get_field "$NEW" storage_namespace) || exit 1
      new_bucket=$(printf '%s' "$new_ns" | python3 -c 'import sys,urllib.parse; print(urllib.parse.urlparse(sys.stdin.read().strip()).netloc)')
      name_ok "$new_bucket"
      sync_lake_config_narrow "$NEW" "$new_bucket"
      all_repo_consumers > "$TMP/consumers.json" || { echo "REFUSED: cannot re-read the ConfigMaps after the narrow sync" >&2; exit 1; }
    fi
    check_consumers "$ENV" "$NEW" "$TMP/consumers.json" || exit 1
    phase "2 writer on $NEW (Argo and CronJobs stay suspended)"
    writer_replicas=$(baseline_field "$BASELINE" "deploy:ingest/writer")
    [ -n "$writer_replicas" ] && [ "$writer_replicas" != "None" ] || writer_replicas=1
    kubectl -n ingest scale deployment writer --replicas="$writer_replicas" >/dev/null
    kubectl -n ingest rollout status deployment writer --timeout=300s >/dev/null
    # Pod delete WITHOUT || true: a failed delete must abort, not be masked. Pods read the ConfigMap at start.
    kubectl -n ingest delete pod -l app=writer --wait=false >/dev/null
    kubectl -n ingest rollout status deployment writer --timeout=300s >/dev/null
    verify_writer_env "$NEW"            # EVERY writer pod, checked printenv
    phase "3 first bronze commit in $NEW"
    since=$(date +%s)
    got=$(bronze_commit_poll "$NEW" "$since") || exit 1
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
      "${LAKEFS_RESTORE_TEST_SCRIPT:-$ROOT/scripts/lake-restore-test.sh}"
    else
      echo "local cluster: no dump, lake copy or restore drill here (Oracle only)"
    fi
    phase "6 selective resume (reassert + read-back, MAIN only, Argo last)"
    # ANY failure above aborted with set -e: Argo and ALL CronJobs are still suspended and the baseline is
    # kept for retry. Only now, after every check passed, does the selective restore happen.
    resume_finalize "$OLD" "$NEW"
    summary
    echo; echo "$OLD stays read-only until its delete_not_before (read_only_at + 30 days); then: $0 delete-old $OLD --env $ENV"
    ;;

  delete-old)
    # NOTE (design limit): every re-read below narrows the check-then-act race but does NOT replace an atomic
    # lock/CAS on the backend. lakeFS has no conditional DELETE; the revalidation immediately before each
    # DELETE is the strongest guard this script can offer, and the window between the last read and the
    # DELETE remains. Recorded in docs/runbook.md.
    if [ "$BUCKET_ONLY" = true ]; then
      [ ${#POS[@]} -eq 3 ] || { echo "usage: $0 delete-old <old> <new> <old-bucket> --bucket-only --env local|oracle [--apply]" >&2; exit 1; }
      OLD="${POS[0]}"; NEW="${POS[1]}"; OLD_BUCKET="${POS[2]}"
      name_ok "$OLD"; name_ok "$NEW"; name_ok "$OLD_BUCKET"
      [ "$OLD" != "$NEW" ] || { echo "REFUSED: old and new are the same repository ($OLD)" >&2; exit 1; }
      connect
      # Early check (dry-run aid, NOT the final authorization): OLD must be absent.
      if repo_get_field "$OLD" storage_namespace >/dev/null 2>&1; then
        echo "REFUSED: --bucket-only requires $OLD to be absent (it still exists)" >&2; exit 1
      else
        rc=$?; [ "$rc" -eq 4 ] || exit "$rc"
      fi
      # The retention proof comes from NEW (read_only_at + 30 days, linked to the rotation_id), NEVER from
      # rotation_started_at + 30 days. An old rotation without this proof refuses; there is no fallback.
      py check-retention "$OLD" "$NEW" false || exit 1
      py status "$NEW" > "$TMP/new.json" || exit 1
      python3 - "$TMP/new.json" "$OLD" "$NEW" "$OLD_BUCKET" > "$TMP/check.txt" <<'PY' || { cat "$TMP/check.txt"; exit 1; }
import json, sys
s = json.load(open(sys.argv[1])); old, new, bucket = sys.argv[2:5]
m = s.get("metadata", {}); bad = []
if s.get("repository") != new: bad.append(f"status is for {s.get('repository')}, not {new}")
if m.get("rotation_from") != old: bad.append(f"new repository has rotation_from={m.get('rotation_from')}, expected {old}")
if m.get("rotation_old_bucket") != bucket: bad.append("new repository does not prove the supplied old bucket")
print("BUCKET=" + bucket); print("NEW=" + new)
for message in bad: print("REFUSED: " + message)
sys.exit(1 if bad else 0)
PY
    else
      [ ${#POS[@]} -eq 1 ] || { echo "usage: $0 delete-old <old> --env local|oracle [--apply]" >&2; exit 1; }
      OLD="${POS[0]}"; name_ok "$OLD"
      connect
      # Early check (dry-run aid): OLD exists with default_branch=main, schema-validated.
      old_ns=$(repo_get_field "$OLD" storage_namespace) || { rc=$?; [ "$rc" -eq 4 ] && { echo "REFUSED: $OLD does not exist" >&2; exit 1; }; exit "$rc"; }
      repo_get_field "$OLD" default_branch >/dev/null || exit 1
      OLD_BUCKET=$(printf '%s' "$old_ns" | python3 -c 'import sys,urllib.parse; print(urllib.parse.urlparse(sys.stdin.read().strip()).netloc)')
      name_ok "$OLD_BUCKET"
      # NEW comes from OLD's own metadata (rotated_to), validated by check-retention below.
      lakefs_curl -s -o "$TMP/meta.json" -w '%{http_code}' "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD/metadata" > "$TMP/meta.code" || {
        echo "REFUSED: cannot read $OLD metadata" >&2; exit 1; }
      [ "$(cat "$TMP/meta.code")" = 200 ] || { echo "REFUSED: metadata GET of $OLD returned HTTP $(cat "$TMP/meta.code")" >&2; exit 1; }
      NEW=$(python3 -c 'import json,sys
m = json.load(open(sys.argv[1]))
v = m.get("rotated_to", "")
if not isinstance(v, str) or not v:
    sys.exit("REFUSED: no rotated_to metadata")
print(v)' "$TMP/meta.json") || exit 1
      name_ok "$NEW"
      [ "$OLD" != "$NEW" ] || { echo "REFUSED: $OLD records rotated_to=$NEW, the same repository" >&2; exit 1; }
      # Full retention proof with OLD present: shared rotation_id, read_only_at/DNB consistency, resume
      # markers, now >= DNB. rotation_started_at + 30 days is never consulted.
      py check-retention "$OLD" "$NEW" true || exit 1
      printf 'BUCKET=%s\nNEW=%s\n' "$OLD_BUCKET" "$NEW" > "$TMP/check.txt"
    fi
    # exactly one unambiguous BUCKET=/NEW= out of the verified checks, then the name allowlist on both
    OLD_BUCKET=$(verified_value "$TMP/check.txt" BUCKET) || exit 1
    NEW=$(verified_value "$TMP/check.txt" NEW) || exit 1
    name_ok "$OLD_BUCKET"; name_ok "$NEW"
    [ "$OLD" != "$NEW" ] || { echo "REFUSED: old and new are the same repository ($OLD)" >&2; exit 1; }
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot read all lake-repository ConfigMaps" >&2; exit 1
    fi
    check_consumers "$ENV" "$NEW" "$TMP/consumers.json" || exit 1
    echo "ok: $OLD rotated to $NEW (the current one), its 30 days are over; its bucket: $OLD_BUCKET"
    if [ "$BUCKET_ONLY" != true ]; then
      py resume-check "$OLD" "$NEW"       # proves both repositories share THIS rotation_id and resume marker
    fi
    # Bucket sharing, early check (dry-run aid): normal delete excludes ONLY OLD explicitly; --bucket-only
    # excludes NOBODY (OLD is absent; a recreated OLD or a late sharer must be detected).
    if [ "$BUCKET_ONLY" = true ]; then
      others=$(py bucket-others "$OLD" "$OLD_BUCKET" "") || { echo "REFUSED: cannot list the repositories of bucket $OLD_BUCKET" >&2; exit 1; }
    else
      others=$(py bucket-others "$OLD" "$OLD_BUCKET" "$OLD") || { echo "REFUSED: cannot list the repositories of bucket $OLD_BUCKET" >&2; exit 1; }
    fi
    [ -z "$others" ] || { echo "REFUSED: the bucket $OLD_BUCKET also holds: $others" >&2; exit 1; }
    # a month of releases in the new one
    py status "$NEW" > "$TMP/new.json"
    python3 - "$TMP/new.json" <<'PY' || exit 1
import json, sys
s = json.load(open(sys.argv[1]))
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
    # L6: an EOF on the confirmation read (stdin closed, no TTY) must refuse with an explicit message,
    # never fail silently under set -e or read an empty answer as "not confirmed".
    if ! read -r answer; then
      echo "REFUSED: cannot read the confirmation (EOF on stdin); nothing deleted" >&2; exit 1
    fi
    [ "$answer" = "$OLD" ] || { echo "not confirmed; nothing deleted"; exit 1; }
    # ==== REVALIDATION AFTER THE CONFIRMATION, IMMEDIATELY BEFORE EACH DELETE ====
    # The reads above authorized nothing: identity, default_branch, OLD presence/absence, metadata/proof/
    # rotation, resume markers, bucket sharing and consumers are ALL re-validated now. A mutable fake that
    # flips any of them between the early check and here must stop the delete.
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot re-read the lake-repository ConfigMaps immediately before the delete" >&2; exit 1
    fi
    check_consumers "$ENV" "$NEW" "$TMP/consumers.json" || exit 1
    if [ "$BUCKET_ONLY" = true ]; then
      # OLD must STILL be absent (a recreated OLD refuses), and the bucket listing excludes NOBODY.
      if repo_get_field "$OLD" storage_namespace >/dev/null 2>&1; then
        echo "REFUSED: $OLD exists again (recreated?); --bucket-only refuses" >&2; exit 1
      else
        rc=$?; [ "$rc" -eq 4 ] || exit "$rc"
      fi
      py check-retention "$OLD" "$NEW" false || exit 1
      others=$(py bucket-others "$OLD" "$OLD_BUCKET" "") || { echo "REFUSED: cannot re-list bucket $OLD_BUCKET before the delete" >&2; exit 1; }
      [ -z "$others" ] || { echo "REFUSED: bucket $OLD_BUCKET now also holds: $others" >&2; exit 1; }
    else
      # Identity + default_branch + proof re-validated immediately before the DELETE of OLD.
      repo_get_field "$OLD" default_branch >/dev/null || { rc=$?; [ "$rc" -eq 4 ] && { echo "REFUSED: $OLD disappeared before the delete" >&2; exit 1; }; exit "$rc"; }
      py check-retention "$OLD" "$NEW" true || exit 1
      py resume-check "$OLD" "$NEW" || exit 1
      # Bucket sharing re-checked, excluding ONLY OLD explicitly.
      others=$(py bucket-others "$OLD" "$OLD_BUCKET" "$OLD") || { echo "REFUSED: cannot re-list bucket $OLD_BUCKET before the delete" >&2; exit 1; }
      [ -z "$others" ] || { echo "REFUSED: bucket $OLD_BUCKET now also holds: $others" >&2; exit 1; }
      # Re-prove that main of $OLD is still exactly the commit the seed recorded (frozen for the 30 days).
      py source-head "$OLD" "$NEW"
      curl_delete_repo "$OLD"
      echo "lakeFS repository $OLD deleted"
      # After the DELETE: OLD must be 404, and the bucket listing for the bucket delete excludes NOBODY.
      if repo_get_field "$OLD" storage_namespace >/dev/null 2>&1; then
        echo "REFUSED: $OLD still exists after the DELETE" >&2; exit 1
      else
        rc=$?; [ "$rc" -eq 4 ] || exit "$rc"
      fi
      others=$(py bucket-others "$OLD" "$OLD_BUCKET" "") || { echo "REFUSED: cannot list bucket $OLD_BUCKET after the repository delete" >&2; exit 1; }
      [ -z "$others" ] || { echo "REFUSED: bucket $OLD_BUCKET still holds: $others (repository deleted but bucket not empty)" >&2; exit 1; }
    fi
    # ==== Item 12: FINAL revalidation immediately before the BUCKET delete ====
    # The repository DELETE (normal path) or the earlier checks (--bucket-only) happened above; consumers,
    # proof and OLD absence can have changed since. Re-read ALL of them NOW, at the bucket-delete boundary.
    # Re-reads still do not eliminate the backend race (no atomic lock/CAS in lakeFS/S3) — documented.
    if ! all_repo_consumers > "$TMP/consumers.json"; then
      echo "REFUSED: cannot re-read the lake-repository ConfigMaps immediately before the bucket delete" >&2; exit 1
    fi
    check_consumers "$ENV" "$NEW" "$TMP/consumers.json" || exit 1
    if [ "$BUCKET_ONLY" = true ]; then
      # OLD must STILL be absent; proof from NEW must STILL hold; bucket listing excludes NOBODY.
      if repo_get_field "$OLD" storage_namespace >/dev/null 2>&1; then
        echo "REFUSED: $OLD exists again before the bucket delete; --bucket-only refuses" >&2; exit 1
      else
        rc=$?; [ "$rc" -eq 4 ] || exit "$rc"
      fi
      py check-retention "$OLD" "$NEW" false || exit 1
    else
      # OLD was deleted above: it must STILL be 404, and the retention proof (NEW side) must STILL hold.
      if repo_get_field "$OLD" storage_namespace >/dev/null 2>&1; then
        echo "REFUSED: $OLD exists again after its DELETE; refusing the bucket delete" >&2; exit 1
      else
        rc=$?; [ "$rc" -eq 4 ] || exit "$rc"
      fi
      py check-retention "$OLD" "$NEW" false || exit 1
    fi
    others=$(py bucket-others "$OLD" "$OLD_BUCKET" "") || { echo "REFUSED: cannot re-list bucket $OLD_BUCKET at the delete boundary" >&2; exit 1; }
    [ -z "$others" ] || { echo "REFUSED: bucket $OLD_BUCKET holds: $others at the delete boundary" >&2; exit 1; }
    echo "final revalidation before bucket delete: consumers=NEW, OLD absent, proof holds, bucket empty"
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
