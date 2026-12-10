#!/usr/bin/env bash
# Yearly rotation of the project's lakeFS repository (modbus ADR-021): a new repository in its own SeaweedFS bucket,
# seeded with the state of the old main, while the old one stays 30 days read-only and is then deleted.
# Every command is a DRY RUN unless --apply: it measures, checks and prints what it would do.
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
#        Argo CD auto-sync back on (it brings the new ConfigMap and the replicas back), the writer restarted on the new
#        name, waits for its first bronze commit in <new>, spool <-> bronze reconciliation; on Oracle a dump, the
#        first (FULL) copy of the new bucket and the restore drill. --keep-argo-paused: only for the local drill, whose
#        changes are not in git (it scales the writer and scheduler back by hand)
#   ./scripts/lakefs-rotate.sh delete-old <old> [--apply]
#        only after its 30 days, if <new> passed the reconciliation, the restore drill and a month of releases; you
#        type the old name by hand. Deletes the lakeFS repository and then its bucket.
#   ./scripts/lakefs-rotate.sh status <repository>
#   ./scripts/lakefs-rotate.sh undo-read-only <old> [--apply]     back to its protection before the rotation (only
#        before resume, when nothing was written in the new one; and at the end of the local drill)
#
# Runbook: docs/runbook.md, "Yearly lakeFS repository rotation". The modbus checkout is $MODBUS_DIR (default: next to
# this repository). Keys are read from the cluster and passed in the environment only, never printed.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
MODBUS_DIR="${MODBUS_DIR:-$ROOT/../modbus_data_plataform}"
# shellcheck source=scripts/lib.sh
. "$ROOT/scripts/lib.sh"; show_target

CMD="${1:-}"; shift || true
APPLY=false; ACCEPT_FULL=false; KEEP_ARGO=false; POS=()
for a in "$@"; do
  case "$a" in
    --apply) APPLY=true ;; --accept-full-overlap) ACCEPT_FULL=true ;; --keep-argo-paused) KEEP_ARGO=true ;;
    --*) echo "unknown option $a" >&2; exit 1 ;; *) POS+=("$a") ;;
  esac
done
name_ok() { [[ "$1" =~ ^[a-z0-9][a-z0-9-]{2,62}$ ]] || { echo "not a valid repository/bucket name: $1" >&2; exit 1; }; }

# where we are: Oracle has the lake copy to Object Storage (backup/lake-sync); the local cluster has none
if kubectl -n backup get cronjob lake-sync >/dev/null 2>&1; then ENV=oracle; else ENV=local; fi
echo "environment: $ENV" >&2

TMP="$(mktemp -d)"; chmod 700 "$TMP"; PIDS=()
cleanup() { for p in "${PIDS[@]:-}"; do [ -n "$p" ] && { kill "$p" 2>/dev/null; wait "$p" 2>/dev/null; }; done; rm -rf "$TMP"; }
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
connect() {
  forward data svc/lakefs 18010 8000
  forward data pod/seaweedfs-0 18343 8333
  LAKEFS_ACCESS_KEY_ID="$(secret_value data lakefs-auth ADMIN_ACCESS_KEY_ID)"
  LAKEFS_SECRET_ACCESS_KEY="$(secret_value data lakefs-auth ADMIN_SECRET_ACCESS_KEY)"
  S3_ACCESS_KEY="$(secret_value data seaweedfs-auth S3_ACCESS_KEY)"
  S3_SECRET_KEY="$(secret_value data seaweedfs-auth S3_SECRET_KEY)"
  export LAKEFS_ENDPOINT=http://127.0.0.1:18010 S3_ENDPOINT=http://127.0.0.1:18343
  export LAKEFS_ACCESS_KEY_ID LAKEFS_SECRET_ACCESS_KEY S3_ACCESS_KEY S3_SECRET_KEY
}
py() { uv run -q --with boto3 python -I "$ROOT/scripts/lakefs_rotate.py" "$@"; }
api_code() { curl -s -o /dev/null -w '%{http_code}' -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" "$LAKEFS_ENDPOINT/api/v1$1"; }
bucket_exists() { kubectl -n data exec seaweedfs-0 -- sh -c 'echo s3.bucket.list | weed shell 2>/dev/null' | grep -qE "^\s*$1\s"; }
cm_repo() { kubectl -n "$1" get configmap lake-repository -o jsonpath='{.data.LAKEFS_REPOSITORY}' 2>/dev/null || true; }

# ---- pause / unpause (the same mechanism as restore-mode.sh, but only the writers of the lake stop; lakeFS stays up)
pause() {
  kubectl -n argocd patch application root --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  for s in $(kubectl -n argocd get applicationsets -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'); do
    kubectl -n argocd patch applicationset "$s" --type json \
      -p '[{"op":"remove","path":"/spec/template/spec/syncPolicy/automated"}]' >/dev/null 2>&1 || true
  done
  for a in $(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'); do
    kubectl -n argocd patch application "$a" --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}' >/dev/null
  done
  echo "Argo CD auto-sync paused"
  kubectl -n ingest scale deployment writer --replicas=0 >/dev/null
  kubectl -n airflow scale deployment airflow-scheduler --replicas=0 >/dev/null
  kubectl -n ingest wait --for=delete pod -l app=writer --timeout=180s >/dev/null 2>&1 || true
  echo "writer and Airflow scheduler at 0 (the collector keeps filling the spool); waiting for running Airflow tasks..."
  for _ in $(seq 1 90); do
    left=$(kubectl -n airflow get pods -l kubernetes_executor=True -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name} {end}' 2>/dev/null || true)
    left="${left// /}"; [ -z "$left" ] && break; sleep 10
  done
  [ -z "${left:-}" ] || { echo "Airflow tasks still running after 15 min: $left" >&2; exit 1; }
  echo "no Airflow task running: nothing writes to the lake"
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
}

oracle_copy_checks() {   # ADR-021 §5.1 and §5.2: the lake copy in Object Storage during the transition
  local old_bucket="$1" sub="" ns latest full days
  [ "$old_bucket" = lake ] || sub="$old_bucket/"
  ns=$(oci os ns get --query data --raw-output)
  latest=$(oci os object list -ns "$ns" -bn platform-lake-backup --prefix "catalog/$sub" --all --query 'data[].name' --output json \
    | python3 -c 'import json,sys; p=sys.argv[1]; n=[x for x in json.load(sys.stdin) if "/" not in x[len(p):]]; print(max(n) if n else "")' "catalog/$sub")
  [ -n "$latest" ] || { echo "  no catalog of the copy of $old_bucket: the 2-day rule cannot be checked" >&2; return 1; }
  oci os object get -ns "$ns" -bn platform-lake-backup --name "$latest" --file "$TMP/cat.gz" >/dev/null
  full=$(gunzip -c "$TMP/cat.gz" | cut -f2 | grep -- '-full' | sort | tail -1 | cut -c1-8)
  days=$(python3 -c 'import datetime,sys; print((datetime.date.today()-datetime.datetime.strptime(sys.argv[1],"%Y%m%d").date()).days)' "$full")
  echo "  newest full bundle of $old_bucket: $full ($days day(s) ago; catalog $latest)"
  oci os bucket get -ns "$ns" -bn platform-lake-backup --fields approximateSize --query 'data."approximate-size"' --raw-output \
    | python3 -c 'import sys; b=int(sys.stdin.read()); print(f"  lake copy now: {b/1e9:.1f} GB; during the 9 days of the transition add one full copy of the new bucket (alarms at 12 GB for this bucket and 15 GB in all may fire: expected, see the runbook)")'
  if [ "$days" -lt 2 ]; then
    if [ "$ACCEPT_FULL" = true ]; then
      echo "  WARNING: within 2 days of a full bundle of the old bucket; going on (--accept-full-overlap): prune the old"
      echo "  copy by hand once the new one has its full verified: ./scripts/lake-backup-prune.sh --copy $old_bucket --retired"
    else
      echo "REFUSED: never rotate within 2 days after a full bundle of the old bucket (ADR-021 §5.1): two fulls of the"
      echo "old + one of the new could pass 20 GB. Wait $(( 2 - days )) day(s), or --accept-full-overlap (§5.2.4)."
      return 1
    fi
  fi
}

case "$CMD" in
  rotate)
    [ ${#POS[@]} -eq 3 ] || { echo "usage: $0 rotate <old> <new> <new-bucket> [--apply] [--accept-full-overlap]" >&2; exit 1; }
    OLD="${POS[0]}"; NEW="${POS[1]}"; NEW_BUCKET="${POS[2]}"; name_ok "$OLD"; name_ok "$NEW"; name_ok "$NEW_BUCKET"
    [ "$OLD" != "$NEW" ] || { echo "old and new are the same" >&2; exit 1; }
    phase "checks"
    connect
    [ "$(api_code "/repositories/$OLD")" = 200 ] || { echo "REFUSED: $OLD does not exist" >&2; exit 1; }
    code=$(api_code "/repositories/$NEW")
    if [ "$code" = 404 ]; then
      if bucket_exists "$NEW_BUCKET"; then echo "REFUSED: bucket $NEW_BUCKET already exists" >&2; exit 1; fi
      echo "ok: $OLD exists, $NEW and bucket $NEW_BUCKET do not"
    elif [ "$code" = 200 ] && curl -s -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" "$LAKEFS_ENDPOINT/api/v1/repositories/$NEW" \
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
    OLD_BUCKET=$(curl -s -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD" \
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
  $0 resume $OLD $NEW --apply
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
  3. $0 resume $OLD $NEW --apply
To go back instead (nothing was written in $NEW yet): $0 undo-read-only $OLD --apply, then
./scripts/restore-mode.sh off (Argo CD puts everything back from git, still on $OLD).
EOF
    ;;

  resume)
    [ ${#POS[@]} -eq 2 ] || { echo "usage: $0 resume <old> <new> [--apply] [--keep-argo-paused]" >&2; exit 1; }
    OLD="${POS[0]}"; NEW="${POS[1]}"
    connect
    py status "$NEW"
    if [ "$APPLY" != true ]; then echo "dry run: --apply to unpause and verify"; exit 0; fi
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
      got=$(curl -s -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" "$LAKEFS_ENDPOINT/api/v1/repositories/$NEW/refs/main/commits?amount=20" \
        | python3 -c 'import json,sys; s=int(sys.argv[1]); r=[c for c in json.load(sys.stdin)["results"] if c["message"].startswith("bronze") and c["creation_date"]>=s-60]; print(r[0]["message"] if r else "")' "$since")
      [ -n "$got" ] && break; sleep 10
    done
    [ -n "$got" ] || { echo "no bronze commit in $NEW after 20 min" >&2; exit 1; }
    echo "bronze in $NEW: $got"
    phase "4 reconciliation spool <-> bronze"
    if [ -d "$MODBUS_DIR/ingest" ]; then
      forward data svc/postgres 15442 5432
      INGEST_DSN="$(secret_value ingest ingest-db DATABASE_URL | sed 's#postgres.data.svc.cluster.local:5432#127.0.0.1:15442#')"
      ( cd "$MODBUS_DIR/ingest" && INGEST_DSN="$INGEST_DSN" LAKEFS_REPOSITORY="$NEW" uv run -q python "$MODBUS_DIR/tests/phase3/reconcile.py" ) \
        || echo "RECONCILIATION FAILED: do not delete $OLD; see above" >&2
    else
      echo "no modbus checkout at $MODBUS_DIR: run tests/phase3/run.sh's reconciliation by hand with LAKEFS_REPOSITORY=$NEW"
    fi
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
    summary
    echo; echo "$OLD stays read-only until $(date -u -v+30d +%Y-%m-%d 2>/dev/null || date -u -d '+30 days' +%Y-%m-%d); then: $0 delete-old $OLD"
    ;;

  delete-old)
    [ ${#POS[@]} -eq 1 ] || { echo "usage: $0 delete-old <old> [--apply]" >&2; exit 1; }
    OLD="${POS[0]}"; name_ok "$OLD"
    connect
    curl -s -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD/metadata" > "$TMP/meta.json"
    curl -s -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD" > "$TMP/repo.json"
    CURRENT=$(cm_repo data)
    python3 - "$TMP/meta.json" "$TMP/repo.json" "$OLD" "$CURRENT" > "$TMP/check.txt" <<'PY' || { cat "$TMP/check.txt"; exit 1; }
import datetime, json, sys, urllib.parse
meta, repo, old, current = json.load(open(sys.argv[1])), json.load(open(sys.argv[2])), sys.argv[3], sys.argv[4]
bad = []
if "storage_namespace" not in repo: sys.exit(print(f"REFUSED: {old} does not exist"))
if meta.get("rotation_state") != "read-only": bad.append(f"{old} was never rotated (no rotation_state=read-only)")
new = meta.get("rotated_to", "")
if not current: bad.append("no ConfigMap data/lake-repository: cannot tell which repository is current")
elif current == old: bad.append(f"{old} is STILL the current repository in lake.env")
elif current != new: bad.append(f"lake.env names {current}, but {old} was rotated to {new}")
nb = meta.get("delete_not_before", "")
if not nb or datetime.datetime.now(datetime.timezone.utc) < datetime.datetime.fromisoformat(nb.replace("Z", "+00:00")):
    bad.append(f"its 30 days are not over (delete_not_before {nb or '?'})")
print("BUCKET=" + urllib.parse.urlparse(repo["storage_namespace"]).netloc); print("NEW=" + new)
for b in bad: print("REFUSED: " + b)
sys.exit(1 if bad else 0)
PY
    OLD_BUCKET=$(sed -n 's/^BUCKET=//p' "$TMP/check.txt"); NEW=$(sed -n 's/^NEW=//p' "$TMP/check.txt")
    echo "ok: $OLD rotated to $NEW (the current one), its 30 days are over; its bucket: $OLD_BUCKET"
    # nothing else may live in that bucket
    others=$(curl -s -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" "$LAKEFS_ENDPOINT/api/v1/repositories?amount=1000" \
      | python3 -c 'import json,sys,urllib.parse; o,b=sys.argv[1],sys.argv[2]; print(" ".join(r["id"] for r in json.load(sys.stdin)["results"] if r["id"]!=o and urllib.parse.urlparse(r["storage_namespace"]).netloc==b))' "$OLD" "$OLD_BUCKET")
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
    if [ -d "$MODBUS_DIR/ingest" ]; then
      forward data svc/postgres 15442 5432
      INGEST_DSN="$(secret_value ingest ingest-db DATABASE_URL | sed 's#postgres.data.svc.cluster.local:5432#127.0.0.1:15442#')"
      ( cd "$MODBUS_DIR/ingest" && INGEST_DSN="$INGEST_DSN" LAKEFS_REPOSITORY="$NEW" uv run -q python "$MODBUS_DIR/tests/phase3/reconcile.py" ) \
        || { echo "REFUSED: reconciliation of $NEW failed" >&2; exit 1; }
    fi
    if [ "$APPLY" != true ]; then echo "dry run: every condition holds; --apply to delete $OLD and the bucket $OLD_BUCKET"; exit 0; fi
    printf 'This deletes the lakeFS repository AND the bucket %s (no undo). Type the repository name: ' "$OLD_BUCKET"
    read -r answer
    [ "$answer" = "$OLD" ] || { echo "not confirmed; nothing deleted"; exit 1; }
    curl -sS --fail-with-body -u "$LAKEFS_ACCESS_KEY_ID:$LAKEFS_SECRET_ACCESS_KEY" -X DELETE "$LAKEFS_ENDPOINT/api/v1/repositories/$OLD" >/dev/null
    echo "lakeFS repository $OLD deleted"
    kubectl -n data exec seaweedfs-0 -- sh -c "echo 's3.bucket.delete -name $OLD_BUCKET' | weed shell" >/dev/null
    echo "bucket $OLD_BUCKET deleted. Then: ./scripts/seaweedfs-lake-reader.sh (only the current bucket) and --apply"
    ;;

  status)
    [ ${#POS[@]} -eq 1 ] || { echo "usage: $0 status <repository>" >&2; exit 1; }
    connect; py status "${POS[0]}"
    ;;

  undo-read-only)   # going back BEFORE resume (nothing written in the new one yet), and the end of the local drill
    [ ${#POS[@]} -eq 1 ] || { echo "usage: $0 undo-read-only <old> --apply" >&2; exit 1; }
    connect; py status "${POS[0]}"
    [ "$APPLY" = true ] || { echo "dry run: --apply puts back the protection it had before the rotation"; exit 0; }
    py writable "${POS[0]}"
    ;;

  *) sed -n '2,30p' "$0"; exit 1 ;;
esac
