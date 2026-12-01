#!/usr/bin/env bash
# OpenMetadata outside its nightly window (modbus ADR-026, P2a). The CronJob openmetadata/openmetadata-window keeps
# OpenMetadata and OpenSearch down outside 02:50-03:25 UTC; this script is the only manual exception, and it expires on
# its own: it writes an expiry time on the Deployment, and the CronJob scales both down once that time has passed.
#   ./scripts/om.sh up [hours]   up for <hours> (default 2, at most 12): OpenSearch, wait Ready, then OpenMetadata
#   ./scripts/om.sh down         down now (removes the expiry; the window still brings them up at night)
#   ./scripts/om.sh status       replicas, readiness and the expiry
# Default target: the local cluster. Oracle: KUBECONFIG=~/.kube/oracle.yaml ./scripts/om.sh up
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"; show_target
NS=openmetadata
HOLD=platform/openmetadata-up-until
k() { kubectl -n "$NS" "$@"; }

status() {
  k get statefulset opensearch -o jsonpath='opensearch    replicas={.spec.replicas} ready={.status.readyReplicas}{"\n"}'
  k get deployment openmetadata -o jsonpath='openmetadata  replicas={.spec.replicas} ready={.status.readyReplicas}{"\n"}'
  echo "om.sh up until: $(k get deployment openmetadata -o jsonpath="{.metadata.annotations.platform/openmetadata-up-until}" | sed 's/^$/- (window only, 02:50-03:25 UTC)/')"
}

case "${1:-status}" in
  up)
    HOURS="${2:-2}"
    case "$HOURS" in ''|*[!0-9]*) echo "hours must be a whole number" >&2; exit 2;; esac
    if [ "$HOURS" -lt 1 ] || [ "$HOURS" -gt 12 ]; then echo "hours: 1 to 12" >&2; exit 2; fi
    UNTIL="$(date -u -v+"${HOURS}"H +%Y-%m-%dT%H:%M:%S+00:00 2>/dev/null || date -u -d "+${HOURS} hours" +%Y-%m-%dT%H:%M:%S+00:00)"
    # the expiry first: if this script is interrupted, the CronJob still knows when to bring them down
    k annotate deployment openmetadata --overwrite "$HOLD=$UNTIL" >/dev/null
    k scale statefulset opensearch --replicas=1 >/dev/null
    k rollout status statefulset opensearch --timeout=300s
    k scale deployment openmetadata --replicas=1 >/dev/null
    k rollout status deployment openmetadata --timeout=600s
    echo "OpenMetadata up until $UNTIL (then the window CronJob brings it down within 5 minutes)"
    ;;
  down)
    k annotate deployment openmetadata "$HOLD-" >/dev/null 2>&1 || true
    k scale deployment openmetadata --replicas=0 >/dev/null
    k scale statefulset opensearch --replicas=0 >/dev/null
    echo "OpenMetadata and OpenSearch scaled to 0"
    ;;
  status) status ;;
  *) sed -n '2,8p' "$0"; exit 2 ;;
esac
