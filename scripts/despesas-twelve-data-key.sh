#!/usr/bin/env bash
# Adds the Twelve Data key (quote refreshes, ADR-017) to the vault secret that feeds the DAG task pods:
#   airflow-despesas-tasks  -> k8s Secret despesas-tasks (airflow namespace) -> the DAG task pods
#                              (dags/despesas_task_pod.py reads it, optional=True)
# Since 2026-12-27 the web exposes NO refresh endpoint, so the API pod never calls the provider and
# does NOT get the key (least privilege). This script also REMOVES any leftover copy of the key from
# despesas-despesas (the despesas-namespace secret), where an earlier version of this script wrote it.
# Idempotent: a new version is written only when the key differs. The key comes from the environment
# (TWELVE_DATA_KEY) or an interactive prompt: never an argument, never printed (repo convention).
# The ExternalSecrets extract the whole JSON, so no manifest change is needed for the key to flow;
# they refresh within the hour (refreshInterval: 1h). The API pod only sees the new env on its next
# restart, and only after the platform commit that adds the env to api.yaml is promoted.
# Usage: ./scripts/despesas-twelve-data-key.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [ -z "${TWELVE_DATA_KEY:-}" ]; then
  read -rs -p "Twelve Data API key: " TWELVE_DATA_KEY; echo
fi
[ -n "$TWELVE_DATA_KEY" ] || { echo "refused: empty key" >&2; exit 1; }
export TWELVE_DATA_KEY
tf() { terraform -chdir="$ROOT/terraform/oracle" output -raw "$1"; }
VAULT="$(tf vault_ocid)"; COMPARTMENT="$(tf secrets_compartment_ocid)"
TMP="$(mktemp -d)"; chmod 700 "$TMP"; trap 'rm -rf "$TMP"' EXIT
for NAME in airflow-despesas-tasks despesas-despesas; do
  SID="$(oci vault secret list --compartment-id "$COMPARTMENT" --vault-id "$VAULT" --name "$NAME" \
         --lifecycle-state ACTIVE --query 'data[0].id' --raw-output 2>/dev/null || true)"
  [ -n "$SID" ] || { echo "vault: $NAME not found (run scripts/despesas-bootstrap.sh --apply first)" >&2; exit 1; }
  oci secrets secret-bundle get-secret-bundle-by-name --vault-id "$VAULT" --secret-name "$NAME" \
    --query 'data."secret-bundle-content".content' --raw-output > "$TMP/cur.b64"
  chmod 600 "$TMP/cur.b64"; rm -f "$TMP/body.json"
  SID="$SID" python3 - "$NAME" "$TMP/cur.b64" "$TMP/body.json" <<'PY'
import base64, json, os, sys
name, cur_f, out = sys.argv[1:]
cur = json.loads(base64.b64decode(open(cur_f).read()))
if name == "despesas-despesas":
    # least privilege: the API namespace must NOT hold the key (no web refresh endpoint since 2026-12-27)
    if "twelve-data-key" not in cur:
        print(f"vault: {name} has no key copy (ok)")
        sys.exit(0)
    del cur["twelve-data-key"]
    json.dump({"secretId": os.environ["SID"],
               "secretContentContent": base64.b64encode(json.dumps(cur).encode()).decode()},
              open(out, "w"))
    print(f"vault: removed the leftover key copy from {name}")
    sys.exit(0)
if cur.get("twelve-data-key") == os.environ["TWELVE_DATA_KEY"]:
    print(f"vault: {name} already up to date")
    sys.exit(0)
cur["twelve-data-key"] = os.environ["TWELVE_DATA_KEY"]
json.dump({"secretId": os.environ["SID"],
           "secretContentContent": base64.b64encode(json.dumps(cur).encode()).decode()},
          open(out, "w"))
print(f"vault: new version of {name}")
PY
  if [ -f "$TMP/body.json" ]; then
    chmod 600 "$TMP/body.json"
    oci vault secret update-base64 --from-json "file://$TMP/body.json" >/dev/null
  fi
done
echo "done. The ExternalSecrets sync within the hour; the next wealth_quotes run (21:30 UTC) picks the key up."
