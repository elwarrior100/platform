#!/usr/bin/env bash
# despesas users and tokens, from a short-lived pod with the OWNER's database URL (the despesas image, restricted, non-root, no
# service account token). The pod is deleted at the end. A token is printed ONCE, to your terminal: copy it into a password manager.
# Usage: KUBECONFIG=~/.kube/oracle.yaml ./scripts/despesas-user.sh create <id> "Display Name"
#        KUBECONFIG=~/.kube/oracle.yaml ./scripts/despesas-user.sh token  <id> [label]
#        KUBECONFIG=~/.kube/oracle.yaml ./scripts/despesas-user.sh list
#        KUBECONFIG=~/.kube/oracle.yaml ./scripts/despesas-user.sh delete <id> <id>    (IRREVERSIBLE: the user, their rows and their stored PDFs; repeat the id)
# <id>: lower-case letters, digits, _ and - (it goes into paths and object keys).
set -euo pipefail
: "${KUBECONFIG:?set KUBECONFIG to the cluster (Oracle: ~/.kube/oracle.yaml)}"
ACTION="${1:?create|token|list|delete}"; ID="${2:-}"; NAME="${3:-}"
case "$ACTION" in create|token|list|delete) ;; *) echo "action: create|token|list|delete" >&2; exit 1;; esac
IMAGE="$(kubectl -n despesas get deploy despesas-api -o jsonpath='{.spec.template.spec.containers[0].image}')"
POD="despesas-cli-$$"
trap 'kubectl -n despesas delete pod "$POD" --wait=false >/dev/null 2>&1 || true' EXIT
python3 - "$POD" "$IMAGE" "$ACTION" "$ID" "$NAME" <<'PY' | kubectl -n despesas create -f - >/dev/null
import json, sys
pod, image, *args = sys.argv[1:]
print(json.dumps({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": pod, "labels": {"app": "despesas-api"}}, "spec": {
    "restartPolicy": "Never", "automountServiceAccountToken": False, "imagePullSecrets": [{"name": "despesas-ghcr"}],
    "securityContext": {"runAsNonRoot": True, "seccompProfile": {"type": "RuntimeDefault"}},
    "containers": [{"name": "cli", "image": image, "imagePullPolicy": "IfNotPresent",
                    "command": ["despesas", "user"] + [a for a in args if a],
                    "env": [{"name": "DESPESAS_CONFIG_DIR", "value": "/config"}, {"name": "TMPDIR", "value": "/tmp"},
                            {"name": "DESPESAS_DB_URL", "valueFrom": {"secretKeyRef": {"name": "despesas", "key": "owner-db-url"}}}]
                           + [{"name": n, "valueFrom": {"secretKeyRef": {"name": "despesas", "key": k, "optional": True}}} for n, k in (       # `delete` also removes the user's stored PDFs
                               ("DESPESAS_STORAGE_URL", "storage-url"), ("AWS_ACCESS_KEY_ID", "aws-access-key-id"), ("AWS_SECRET_ACCESS_KEY", "aws-secret-access-key"),
                               ("AWS_ENDPOINT_URL", "aws-endpoint-url"), ("AWS_REGION", "aws-region"))],
                    "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
                    "volumeMounts": [{"name": "config", "mountPath": "/config", "readOnly": True}, {"name": "tmp", "mountPath": "/tmp"}]}],
    "volumes": [{"name": "config", "secret": {"secretName": "despesas-config"}}, {"name": "tmp", "emptyDir": {}}]}}))
PY
for _ in $(seq 1 90); do
  phase="$(kubectl -n despesas get pod "$POD" -o jsonpath='{.status.phase}')"
  case "$phase" in Succeeded|Failed) break;; esac
  sleep 2
done
kubectl -n despesas logs "$POD" 2>&1 || true
[ "$phase" = Succeeded ] || { echo "the pod ended as ${phase:-unknown}" >&2; kubectl -n despesas describe pod "$POD" 2>&1 | grep -iE "reason|message|error" | head -5 >&2; exit 1; }
