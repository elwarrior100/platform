#!/usr/bin/env bash
# The stores of the despesas project (despesas repository, docs/deploy.md), in two halves like scripts/mlflow-bootstrap.sh.
# Idempotent; nothing is printed, no value is passed as an argument.
#   ./scripts/despesas-bootstrap.sh            the vault (once, shared by both clusters):
#     1. vault secret despesas-despesas {app-db-url, owner-db-url, storage-url, aws-*}, generated once. The two database
#        passwords and the S3 key are random; the URLs point at the platform Postgres and SeaweedFS.
#     1b. vault secret airflow-despesas-tasks: the subset of it the DAG task pods need (never the owner's URL)
#     2. identity "despesas" (actions Read:despesas, Write:despesas, List:despesas: the bucket despesas and nothing else)
#        added to the vault secret data-seaweedfs-s3-config (s3.json); a new version only if missing or the key changed.
#     NOT created here, by hand: despesas-despesas-config (merchants.yaml, ... from your private config/) and
#     airflow-despesas-git (the Airflow connection JSON with the read-only deploy key). See platform/k8s/secrets/despesas-tasks.yaml.
#   KUBECONFIG=... ./scripts/despesas-bootstrap.sh --apply      then, per cluster:
#     3. the bucket despesas in SeaweedFS; refresh the ExternalSecrets; restart SeaweedFS (it reads s3.json at start-up);
#     4. the database despesas and its roles (scripts/bootstrap-postgres-despesas.sh).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NAME=despesas-despesas; S3CFG=data-seaweedfs-s3-config

if [ "${1:-}" != "--apply" ]; then
  tf() { terraform -chdir="$ROOT/terraform/oracle" output -raw "$1"; }
  VAULT="$(tf vault_ocid)"; KEY="$(tf master_key_ocid)"; COMPARTMENT="$(tf secrets_compartment_ocid)"
  TMP="$(mktemp -d)"; chmod 700 "$TMP"; trap 'rm -rf "$TMP"' EXIT
  secret_id() { oci vault secret list --compartment-id "$COMPARTMENT" --vault-id "$VAULT" --name "$1" \
    --lifecycle-state ACTIVE --query 'data[0].id' --raw-output 2>/dev/null || true; }
  bundle() { oci secrets secret-bundle get-secret-bundle-by-name --vault-id "$VAULT" --secret-name "$1" \
    --query 'data."secret-bundle-content".content' --raw-output; }

  # 1. the keys, generated once (alphanumeric: they go inside URLs)
  if [ -z "$(secret_id "$NAME")" ]; then
    python3 - "$COMPARTMENT" "$VAULT" "$KEY" "$NAME" "$TMP/new.json" <<'PY'
import base64, json, secrets, string, sys
comp, vault, key, name, out = sys.argv[1:]
alnum = string.ascii_letters + string.digits
def pw(n): return "".join(secrets.choice(alnum) for _ in range(n))
host = "postgres.data.svc.cluster.local:5432/despesas"
cred = {"owner-db-url": f"postgresql+psycopg://despesas_owner:{pw(28)}@{host}",
        "app-db-url": f"postgresql+psycopg://despesas_app:{pw(28)}@{host}",
        "storage-url": "s3://despesas/prod",
        "aws-access-key-id": "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(20)),
        "aws-secret-access-key": pw(40),
        "aws-endpoint-url": "http://seaweedfs.data.svc.cluster.local:8333",
        "aws-region": "us-east-1"}
json.dump({"compartmentId": comp, "vaultId": vault, "keyId": key, "secretName": name,
           "secretContentContent": base64.b64encode(json.dumps(cred).encode()).decode(),
           "description": "despesas: database passwords and the SeaweedFS key of the bucket despesas (scripts/despesas-bootstrap.sh)"},
          open(out, "w"))
PY
    chmod 600 "$TMP/new.json"; oci vault secret create-base64 --from-json "file://$TMP/new.json" >/dev/null
    echo "vault: created $NAME"
    for _ in $(seq 1 30); do bundle "$NAME" >/dev/null 2>&1 && break; sleep 3; done
  else
    echo "vault: $NAME already exists"
  fi

  # 1b. the task pods' own copy (the airflow namespace may only read vault secrets named airflow-...): the application role and the
  # storage key ONLY, never the owner's URL. Written again when it differs, so it follows despesas-despesas.
  TASKS=airflow-despesas-tasks
  bundle "$NAME" > "$TMP/despesas0.b64"; chmod 600 "$TMP/despesas0.b64"
  bundle "$TASKS" > "$TMP/tasks0.b64" 2>/dev/null || : > "$TMP/tasks0.b64"; chmod 600 "$TMP/tasks0.b64"
  python3 - "$TMP/despesas0.b64" "$TMP/tasks0.b64" "$COMPARTMENT" "$VAULT" "$KEY" "$TASKS" "$(secret_id "$TASKS")" "$TMP/tasks-body.json" "$TMP/tasks-mode" <<'PY'
import base64, json, sys
src_f, cur_f, comp, vault, key, name, sid, out, mode = sys.argv[1:]
src = json.loads(base64.b64decode(open(src_f).read()))
want = {k: src[k] for k in ("app-db-url", "storage-url", "aws-access-key-id", "aws-secret-access-key", "aws-endpoint-url", "aws-region")}
cur = open(cur_f).read().strip()
cur_json = json.loads(base64.b64decode(cur)) if cur else {}
if "twelve-data-key" in cur_json:      # quote API key (ADR-017): PRESERVED from the tasks secret itself — it is
    want["twelve-data-key"] = cur_json["twelve-data-key"]   # written only there (despesas-twelve-data-key.sh); never dropped here
if cur and cur_json == want:
    print(f"vault: {name} already up to date"); sys.exit(0)
content = base64.b64encode(json.dumps(want).encode()).decode()
body = ({"secretId": sid, "secretContentContent": content} if sid else
        {"compartmentId": comp, "vaultId": vault, "keyId": key, "secretName": name, "secretContentContent": content,
         "description": "despesas: what the DAG task pods need (scripts/despesas-bootstrap.sh)"})
json.dump(body, open(out, "w")); open(mode, "w").write("update-base64" if sid else "create-base64")
print(f"vault: {'new version of' if sid else 'created'} {name}")
PY
  if [ -f "$TMP/tasks-body.json" ]; then
    chmod 600 "$TMP/tasks-body.json"; oci vault secret "$(cat "$TMP/tasks-mode")" --from-json "file://$TMP/tasks-body.json" >/dev/null
  fi

  # 2. the identity in s3.json
  bundle "$NAME" > "$TMP/despesas.b64"; bundle "$S3CFG" > "$TMP/s3cfg.b64"; chmod 600 "$TMP"/*.b64
  python3 - "$TMP/despesas.b64" "$TMP/s3cfg.b64" "$(secret_id "$S3CFG")" "$TMP/update.json" <<'PY'
import base64, json, sys
cred_f, cfg_f, sid, out = sys.argv[1:]
c = json.loads(base64.b64decode(open(cred_f).read()))
outer = json.loads(base64.b64decode(open(cfg_f).read()))      # {"s3.json": "<json text>"}
cfg = json.loads(outer["s3.json"])
want = {"name": "despesas", "actions": ["Read:despesas", "Write:despesas", "List:despesas"],
        "credentials": [{"accessKey": c["aws-access-key-id"], "secretKey": c["aws-secret-access-key"]}]}
if [i for i in cfg["identities"] if i.get("name") == "despesas"] == [want]:
    print("s3.json: despesas already present"); sys.exit(0)
cfg["identities"] = [i for i in cfg["identities"] if i.get("name") != "despesas"] + [want]
outer["s3.json"] = json.dumps(cfg, indent=2)
json.dump({"secretId": sid, "secretContentContent": base64.b64encode(json.dumps(outer, separators=(",", ":")).encode()).decode()},
          open(out, "w"))
print("s3.json: despesas added")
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
if kubectl -n data exec seaweedfs-0 -- sh -c 'echo s3.bucket.list | weed shell 2>/dev/null' | grep -qE "^\s*despesas\s"; then
  echo "bucket despesas already exists"
else
  kubectl -n data exec seaweedfs-0 -- sh -c "echo 's3.bucket.create -name despesas' | weed shell" >/dev/null
  echo "bucket despesas created"
fi
now=$(date +%s)
kubectl -n data annotate externalsecret seaweedfs-s3-config force-sync="$now" --overwrite >/dev/null
for _ in $(seq 1 30); do
  kubectl -n data get secret seaweedfs-s3-config -o jsonpath='{.data.s3\.json}' | base64 -d | grep -q '"despesas"' && break; sleep 2
done
kubectl -n data get secret seaweedfs-s3-config -o jsonpath='{.data.s3\.json}' | base64 -d | grep -q '"despesas"' \
  || { echo "seaweedfs-s3-config has no despesas identity yet" >&2; exit 1; }
# delete the pod rather than `rollout restart`: that would add an annotation Argo CD sees as drift and reverts
kubectl -n data delete pod seaweedfs-0 --wait=true >/dev/null
kubectl -n data wait pod seaweedfs-0 --for=condition=Ready --timeout=180s >/dev/null
echo "SeaweedFS restarted with the despesas identity"

# 4. Postgres: the database and the roles; closed to PUBLIC like the others
"$(dirname "$0")/bootstrap-postgres-despesas.sh"
# psql -c needs no stdin: explicit EOF stops `kubectl exec -i` waiting on an operator TTY.
kubectl -n data exec -i postgres-0 -- psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres \
  -c 'REVOKE CONNECT, TEMPORARY ON DATABASE despesas FROM PUBLIC' \
  -c 'GRANT CONNECT ON DATABASE despesas TO despesas_owner, despesas_app' </dev/null >/dev/null
echo "database despesas ready (closed to PUBLIC)"
