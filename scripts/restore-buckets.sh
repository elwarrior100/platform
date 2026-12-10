#!/usr/bin/env bash
# Puts every <folder>/<bucket>/ back into the LOCAL cluster's SeaweedFS (modbus ADR-028): the other half of
# local-backup.sh, and how restore-from-oracle.sh loads the lake. Creates the buckets that are missing; never deletes.
#   ./scripts/restore-mode.sh on    (refused otherwise: lakeFS must not run while its objects arrive)
#   ./scripts/restore-buckets.sh <folder>        # e.g. <backup>/buckets
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
DIR="${1:?folder with one subfolder per bucket}"
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"; show_target
[ "$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')" = lima-industrial ] || { echo "local cluster only" >&2; exit 1; }
# the same fail-closed definition of "nothing writes" as restore-databases.sh (lakeFS, the writer, Airflow, ...)
"$(dirname "$0")/restore-mode.sh" check >/dev/null \
  || { echo "refused: restore mode is not fully on (reasons above); run ./scripts/restore-mode.sh on first" >&2; exit 1; }
BUCKETS=()
for d in "$DIR"/*/; do if [ -d "$d" ]; then BUCKETS+=("$d"); fi; done
[ ${#BUCKETS[@]} -gt 0 ] || { echo "no bucket folder in $DIR" >&2; exit 1; }
kubectl -n data port-forward svc/seaweedfs 18333:8333 >/dev/null 2>&1 & PF=$!
trap 'kill $PF 2>/dev/null || true' EXIT
trap 'exit 130' INT TERM
up=""
for _ in $(seq 1 20); do nc -z 127.0.0.1 18333 2>/dev/null && { up=1; break; }; sleep 1; done
[ -n "$up" ] || { echo "the port-forward to SeaweedFS did not come up" >&2; exit 1; }
S3_ACCESS_KEY="$(secret_value data seaweedfs-auth S3_ACCESS_KEY)"; S3_SECRET_KEY="$(secret_value data seaweedfs-auth S3_SECRET_KEY)"
export S3_ACCESS_KEY S3_SECRET_KEY S3_ENDPOINT=http://127.0.0.1:18333
for d in "${BUCKETS[@]}"; do
  uv run --quiet --with boto3 python "$(dirname "$0")/s3-folder.py" upload "$d" "$(basename "$d")"
done
