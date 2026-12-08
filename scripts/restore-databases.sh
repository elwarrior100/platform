#!/usr/bin/env bash
# Restores the Postgres databases from one backup run (modbus ADR-028), in the order that works on a NEW or an
# existing cluster. The dump set (what pg-backup writes: globals.sql + <db>.dump) must already be in a local folder;
# downloading it depends on where it comes from (Oracle's instance principal, or a read-only key: ADR-028 §6).
#   ./scripts/restore-mode.sh on                                   # nothing writes meanwhile (refused otherwise)
#   ./scripts/restore-databases.sh <folder> [db ...]               # default: every <db>.dump in the folder
#   SKIP="superset openmetadata" ./scripts/restore-databases.sh <folder>   # e.g. restoring Oracle's data locally:
#                                    those two keep keys of their own environment (SUPERSET_SECRET_KEY, the bot)
#   ./scripts/restore-mode.sh off
# Order (the runbook's old one failed, ADR-028 review): roles from globals.sql, skipping the ones that exist (the
# `postgres` superuser always does; on a cluster already bootstrapped, all of them) → each database with
# `DROP DATABASE … WITH (FORCE)` and `pg_restore --create` (the bootstrap scripts and lakeFS create some databases
# before any restore, so they must go first) → the bootstrap scripts again: they set THIS environment's passwords on the roles
# (globals.sql carries the source's) and recreate the TimescaleDB extension and the `live` schema, which the dumps
# exclude. Nothing is printed from the dumps.
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
DIR="${1:?folder with globals.sql and <db>.dump}"; shift || true
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"; show_target
[ -f "$DIR/globals.sql" ] || { echo "no globals.sql in $DIR" >&2; exit 1; }

# refuse unless restore mode is on: a writer or lakeFS writing during a restore leaves the two halves disagreeing
for w in ingest/writer data/lakefs; do
  r=$(kubectl -n "${w%/*}" get deployment "${w#*/}" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)
  [ "${r:-0}" = 0 ] || { echo "refused: $w has $r replicas; run ./scripts/restore-mode.sh on first" >&2; exit 1; }
done

if [ $# -gt 0 ]; then DBS="$*"; else DBS=$(cd "$DIR" && ls ./*.dump | sed 's#^\./##; s#\.dump$##'); fi
for s in ${SKIP:-}; do DBS=$(echo "$DBS" | tr ' ' '\n' | grep -vx "$s" || true); done
echo "databases to restore: $(echo $DBS)"

WORK="/tmp/restore-$(date +%s)"
# 1. roles, prepared here (no shell quoting games in the pod): CREATE ROLE only for those that do not exist yet, and
#    never a line about `postgres` (the superuser the cluster already has)
LOCAL="$(mktemp -d)"; chmod 700 "$LOCAL"; trap 'rm -rf "$LOCAL"' EXIT
python3 - "$DIR/globals.sql" "$LOCAL/globals.sql" <<'PY'
import re, sys
out = []
for line in open(sys.argv[1]):
    if re.match(r"(CREATE|ALTER) ROLE postgres[ ;]", line):
        continue
    m = re.match(r"CREATE ROLE ([A-Za-z0-9_]+);", line)
    # plain SQL, not psql's \gexec: recent pg_dumpall files start with \restrict, which forbids backslash commands
    out.append(f"DO $do$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{m[1]}') THEN "
               f"CREATE ROLE {m[1]}; END IF; END $do$;\n" if m else line)
open(sys.argv[2], "w").write("".join(out))
PY
for d in $DBS; do ln -s "$(cd "$DIR" && pwd)/$d.dump" "$LOCAL/$d.dump"; done
(cd "$LOCAL" && COPYFILE_DISABLE=1 tar -chf - globals.sql $(for d in $DBS; do echo "$d.dump"; done)) \
  | kubectl -n data exec -i postgres-0 -- sh -c "mkdir -p $WORK && tar -C $WORK -xf -"
kubectl -n data exec postgres-0 -- psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres -f "$WORK/globals.sql" >/dev/null
echo "roles: done"

# 2. each database: drop it (WITH FORCE: Grafana or Airflow's web server may reconnect between a terminate and a plain
#    DROP), then recreate it from the dump (--create)
for db in $DBS; do
  kubectl -n data exec postgres-0 -- sh -ec "
    psql -q -v ON_ERROR_STOP=1 -U postgres -d postgres -c 'DROP DATABASE IF EXISTS \"$db\" WITH (FORCE)'
    pg_restore -U postgres --create --exit-on-error -d postgres $WORK/$db.dump
    echo \"$db: \$(psql -U postgres -d $db -At -c \"SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema')\") tables restored\""
done
kubectl -n data exec postgres-0 -- rm -rf -- "$WORK"

# 3. this environment's passwords on the roles, the TimescaleDB extension and the live schema
"$(dirname "$0")/bootstrap-postgres-ingest.sh"
"$(dirname "$0")/bootstrap-postgres-serving.sh"
echo "databases restored; next: the lake objects, then ./scripts/restore-mode.sh off"
