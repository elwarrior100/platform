#!/usr/bin/env bash
# The MLflow UI on demand (modbus ADR-027, D3). The server is off by default (replicas 0); the CronJob
# mlflow/mlflow-window scales it back to 0 once the expiry written here has passed. The stores (Postgres, the
# SeaweedFS bucket) are always there: training does not need this.
#   ./scripts/mlflow.sh up [hours]   up for <hours> (default 2, at most 12); local: http://mlflow.localhost
#   ./scripts/mlflow.sh down         down now
#   ./scripts/mlflow.sh status       replicas, readiness and the expiry
# Default target: the local cluster.
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"; show_target
HOLD=platform/mlflow-up-until
k() { kubectl -n mlflow "$@"; }

case "${1:-status}" in
  up)
    HOURS="${2:-2}"
    case "$HOURS" in ''|*[!0-9]*) echo "hours must be a whole number" >&2; exit 2;; esac
    if [ "$HOURS" -lt 1 ] || [ "$HOURS" -gt 12 ]; then echo "hours: 1 to 12" >&2; exit 2; fi
    UNTIL="$(date -u -v+"${HOURS}"H +%Y-%m-%dT%H:%M:%S+00:00 2>/dev/null || date -u -d "+${HOURS} hours" +%Y-%m-%dT%H:%M:%S+00:00)"
    k annotate deployment mlflow --overwrite "$HOLD=$UNTIL" >/dev/null     # the expiry first
    k scale deployment mlflow --replicas=1 >/dev/null
    k rollout status deployment mlflow --timeout=300s
    echo "MLflow up until $UNTIL (then the CronJob brings it down within 5 minutes); local: http://mlflow.localhost"
    ;;
  down)
    k annotate deployment mlflow "$HOLD-" >/dev/null 2>&1 || true
    k scale deployment mlflow --replicas=0 >/dev/null
    echo "MLflow scaled to 0"
    ;;
  status)
    k get deployment mlflow -o jsonpath='mlflow  replicas={.spec.replicas} ready={.status.readyReplicas}{"\n"}'
    echo "mlflow.sh up until: $(k get deployment mlflow -o jsonpath="{.metadata.annotations.platform/mlflow-up-until}" | sed 's/^$/- (off)/')"
    ;;
  *) sed -n '2,8p' "$0"; exit 2 ;;
esac
