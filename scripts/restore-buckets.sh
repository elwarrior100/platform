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
r=$(kubectl -n data get deployment lakefs -o jsonpath='{.spec.replicas}')
[ "$r" = 0 ] || { echo "refused: run ./scripts/restore-mode.sh on first (lakeFS has $r replicas)" >&2; exit 1; }
kubectl -n data port-forward svc/seaweedfs 18333:8333 >/dev/null 2>&1 & PF=$!
trap 'kill $PF 2>/dev/null || true' EXIT
for _ in $(seq 1 20); do nc -z 127.0.0.1 18333 2>/dev/null && break; sleep 1; done
S3_ACCESS_KEY="$(secret_value data seaweedfs-auth S3_ACCESS_KEY)"; S3_SECRET_KEY="$(secret_value data seaweedfs-auth S3_SECRET_KEY)"
export S3_ACCESS_KEY S3_SECRET_KEY S3_ENDPOINT=http://127.0.0.1:18333
for d in "$DIR"/*/; do
  uv run --quiet --with boto3 python "$(dirname "$0")/s3-folder.py" upload "$d" "$(basename "$d")"
done
