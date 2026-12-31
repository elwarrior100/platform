#!/usr/bin/env bash
# MLflow's stores (modbus ADR-027, D3), in two halves like scripts/seaweedfs-lake-reader.sh. Idempotent; nothing is
# printed, no value is passed as an argument.
#   ./scripts/mlflow-bootstrap.sh            the vault (once, shared by both clusters):
#     1. vault secret mlflow-mlflow {DB_PASSWORD, S3_ACCESS_KEY, S3_SECRET_KEY}, generated once;
#     2. identity "mlflow" (actions Read:mlflow, Write:mlflow, List:mlflow: the bucket mlflow and nothing else) added
#        to the vault secret data-seaweedfs-s3-config (s3.json, shared by both clusters); a new version is written only
#        when the identity is missing or its key changed.
#   KUBECONFIG=... ./scripts/mlflow-bootstrap.sh --apply      then, per cluster:
#     3. the bucket mlflow in SeaweedFS; refresh the ExternalSecrets; restart SeaweedFS (it reads s3.json at start-up);
#     4. the role and database mlflow in Postgres (owner mlflow), closed to PUBLIC.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NAME=mlflow-mlflow; S3CFG=data-seaweedfs-s3-config

if [ "${1:-}" != "--apply" ]; then
  tf() { terraform -chdir="$ROOT/terraform/oracle" output -raw "$1"; }
  VAULT="$(tf vault_ocid)"; KEY="$(tf master_key_ocid)"; COMPARTMENT="$(tf secrets_compartment_ocid)"
  TMP="$(mktemp -d)"; chmod 700 "$TMP"; trap 'rm -rf "$TMP"' EXIT
  secret_id() { oci vault secret list --compartment-id "$COMPARTMENT" --vault-id "$VAULT" --name "$1" \
    --lifecycle-state ACTIVE --query 'data[0].id' --raw-output 2>/dev/null || true; }
  bundle() { oci secrets secret-bundle get-secret-bundle-by-name --vault-id "$VAULT" --secret-name "$1" \
    --query 'data."secret-bundle-content".content' --raw-output; }

  # 1. the keys, generated once
  if [ -z "$(secret_id "$NAME")" ]; then
    python3 - "$COMPARTMENT" "$VAULT" "$KEY" "$NAME" "$TMP/new.json" <<'PY'
import base64, json, secrets, string, sys
comp, vault, key, name, out = sys.argv[1:]
alnum = string.ascii_letters + string.digits
cred = {"DB_PASSWORD": "".join(secrets.choice(alnum) for _ in range(28)),
        "S3_ACCESS_KEY": "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(20)),
        "S3_SECRET_KEY": "".join(secrets.choice(alnum) for _ in range(40))}
json.dump({"compartmentId": comp, "vaultId": vault, "keyId": key, "secretName": name,
           "secretContentContent": base64.b64encode(json.dumps(cred).encode()).decode(),
           "description": "MLflow: database password and SeaweedFS key of the bucket mlflow (scripts/mlflow-bootstrap.sh)"},
          open(out, "w"))
PY
    chmod 600 "$TMP/new.json"; oci vault secret create-base64 --from-json "file://$TMP/new.json" >/dev/null
    echo "vault: created $NAME"
    for _ in $(seq 1 30); do bundle "$NAME" >/dev/null 2>&1 && break; sleep 3; done
  else
    echo "vault: $NAME already exists"
  fi

  # 2. the identity in s3.json
  bundle "$NAME" > "$TMP/mlflow.b64"; bundle "$S3CFG" > "$TMP/s3cfg.b64"; chmod 600 "$TMP"/*.b64
  python3 - "$TMP/mlflow.b64" "$TMP/s3cfg.b64" "$(secret_id "$S3CFG")" "$TMP/update.json" <<'PY'
import base64, json, sys
cred_f, cfg_f, sid, out = sys.argv[1:]
c = json.loads(base64.b64decode(open(cred_f).read()))
outer = json.loads(base64.b64decode(open(cfg_f).read()))      # {"s3.json": "<json text>"}
cfg = json.loads(outer["s3.json"])
want = {"name": "mlflow", "actions": ["Read:mlflow", "Write:mlflow", "List:mlflow"],
        "credentials": [{"accessKey": c["S3_ACCESS_KEY"], "secretKey": c["S3_SECRET_KEY"]}]}
if [i for i in cfg["identities"] if i.get("name") == "mlflow"] == [want]:
    print("s3.json: mlflow already present"); sys.exit(0)
cfg["identities"] = [i for i in cfg["identities"] if i.get("name") != "mlflow"] + [want]
outer["s3.json"] = json.dumps(cfg, indent=2)
json.dump({"secretId": sid, "secretContentContent": base64.b64encode(json.dumps(outer, separators=(",", ":")).encode()).decode()},
          open(out, "w"))
print("s3.json: mlflow added")
PY
  if [ -f "$TMP/update.json" ]; then
    chmod 600 "$TMP/update.json"; oci vault secret update-base64 --from-json "file://$TMP/update.json" >/dev/null
    echo "vault: new version of $S3CFG"
  fi
  echo "next, per cluster: KUBECONFIG=... $0 --apply"
  exit 0
fi

# --apply: on the cluster in KUBECONFIG
: "${KUBECONFIG:?set KUBECONFIG}"
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"; show_target

# 3. bucket, secrets, SeaweedFS
if kubectl -n data exec seaweedfs-0 -- sh -c 'echo s3.bucket.list | weed shell 2>/dev/null' | grep -qE "^\s*mlflow\s"; then
  echo "bucket mlflow already exists"
else
  kubectl -n data exec seaweedfs-0 -- sh -c "echo 's3.bucket.create -name mlflow' | weed shell" >/dev/null
  echo "bucket mlflow created"
fi
now=$(date +%s)
kubectl -n data annotate externalsecret seaweedfs-s3-config force-sync="$now" --overwrite >/dev/null
kubectl -n mlflow annotate externalsecret mlflow force-sync="$now" --overwrite >/dev/null
for _ in $(seq 1 30); do
  kubectl -n data get secret seaweedfs-s3-config -o jsonpath='{.data.s3\.json}' | base64 -d | grep -q '"mlflow"' && break; sleep 2
done
kubectl -n data get secret seaweedfs-s3-config -o jsonpath='{.data.s3\.json}' | base64 -d | grep -q '"mlflow"' \
  || { echo "seaweedfs-s3-config has no mlflow identity yet" >&2; exit 1; }
# delete the pod rather than `rollout restart`: that would add an annotation Argo CD sees as drift and reverts
kubectl -n data delete pod seaweedfs-0 --wait=true >/dev/null
kubectl -n data wait pod seaweedfs-0 --for=condition=Ready --timeout=180s >/dev/null
echo "SeaweedFS restarted with the mlflow identity"

# 4. Postgres
wait_secret mlflow mlflow
secret_value mlflow mlflow DB_PASSWORD | ensure_pg_role mlflow mlflow
# psql -c needs no stdin: explicit EOF stops `kubectl exec -i` waiting on an operator TTY.
kubectl -n data exec -i postgres-0 -- psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres \
  -c 'REVOKE CONNECT, TEMPORARY ON DATABASE mlflow FROM PUBLIC' </dev/null >/dev/null
echo "database and role mlflow ready (closed to PUBLIC)"
