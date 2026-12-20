#!/usr/bin/env bash
# despesas users and tokens, from a short-lived pod with the OWNER's database URL (the despesas image, restricted, non-root, no
# service account token). The pod is deleted at the end. A token is printed ONCE, to your terminal: copy it into a password manager.
# Usage: KUBECONFIG=~/.kube/oracle.yaml ./scripts/despesas-user.sh create <id> "Display Name"
#        KUBECONFIG=~/.kube/oracle.yaml ./scripts/despesas-user.sh token  <id> [label]
#        KUBECONFIG=~/.kube/oracle.yaml ./scripts/despesas-user.sh list
# <id>: lower-case letters, digits, _ and - (it goes into paths and object keys).
set -euo pipefail
: "${KUBECONFIG:?set KUBECONFIG to the cluster (Oracle: ~/.kube/oracle.yaml)}"
ACTION="${1:?create|token|list}"; ID="${2:-}"; NAME="${3:-}"
case "$ACTION" in create|token|list) ;; *) echo "action: create|token|list" >&2; exit 1;; esac
IMAGE="$(kubectl -n despesas get deploy despesas-api -o jsonpath='{.spec.template.spec.containers[0].image}')"
POD="despesas-cli-$$"
trap 'kubectl -n despesas delete pod "$POD" --wait=false >/dev/null 2>&1 || true' EXIT
python3 - "$POD" "$IMAGE" "$ACTION" "$ID" "$NAME" <<'PY' | kubectl -n despesas create -f - >/dev/null
import json, sys
pod, image, *args = sys.argv[1:]
print(json.dumps({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": pod}, "spec": {
    "restartPolicy": "Never", "automountServiceAccountToken": False, "imagePullSecrets": [{"name": "despesas-ghcr"}],
    "securityContext": {"runAsNonRoot": True, "seccompProfile": {"type": "RuntimeDefault"}},
    "containers": [{"name": "cli", "image": image, "imagePullPolicy": "IfNotPresent",
                    "command": ["despesas", "user"] + [a for a in args if a],
                    "env": [{"name": "DESPESAS_CONFIG_DIR", "value": "/config"}, {"name": "TMPDIR", "value": "/tmp"},
                            {"name": "DESPESAS_DB_URL", "valueFrom": {"secretKeyRef": {"name": "despesas", "key": "owner-db-url"}}}],
                    "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
                    "volumeMounts": [{"name": "config", "mountPath": "/config", "readOnly": True}, {"name": "tmp", "mountPath": "/tmp"}]}],
    "volumes": [{"name": "config", "secret": {"secretName": "despesas-config"}}, {"name": "tmp", "emptyDir": {}}]}}))
PY
kubectl -n despesas wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$POD" --timeout=180s >/dev/null
kubectl -n despesas logs "$POD"
