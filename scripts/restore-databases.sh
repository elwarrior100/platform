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

# refuse unless restore mode is completely on: anything writing during a restore leaves the two halves disagreeing.
# restore-mode.sh check is the one definition of "nothing writes" (every writer it stops, Argo CD paused, no Airflow
# task pod left), and it fails closed: a kubectl error is a refusal, never a pass.
"$(dirname "$0")/restore-mode.sh" check >/dev/null \
  || { echo "refused: restore mode is not fully on (reasons above); run ./scripts/restore-mode.sh on first" >&2; exit 1; }

if [ $# -gt 0 ]; then DBS="$*"; else DBS=$(cd "$DIR" && find . -maxdepth 1 -name '*.dump' | sed 's#^\./##; s#\.dump$##' | sort); fi
for s in ${SKIP:-}; do DBS=$(echo "$DBS" | tr ' ' '\n' | grep -vx "$s" || true); done
DBS=$(echo "$DBS" | tr ' ' '\n' | grep -v '^$' || true)
[ -n "$DBS" ] || { echo "no database to restore (no <db>.dump in $DIR?)" >&2; exit 1; }
# the names end up inside shell and SQL in the pod: plain identifiers only, and each must have its dump
for d in $DBS; do
  [[ "$d" =~ ^[A-Za-z0-9_]+$ ]] || { echo "refused: '$d' is not a plain database name" >&2; exit 1; }
  [ -f "$DIR/$d.dump" ] || { echo "no $d.dump in $DIR" >&2; exit 1; }
done
echo "databases to restore: $(echo "$DBS" | tr '\n' ' ')"

WORK="/tmp/restore-$(date +%s)"
# Clean-up on ANY exit (error, Ctrl-C or success): the local staging folder, and the copy in the pod's /tmp, which
# holds globals.sql (every role's password hash) and the dumps. If the pod copy cannot be deleted, say so loudly.
LOCAL="$(mktemp -d)"; chmod 700 "$LOCAL"
cleanup() {
  rm -rf "$LOCAL"
  if ! kubectl -n data exec postgres-0 -- rm -rf -- "$WORK" >/dev/null 2>&1; then
    echo "WARNING: could not delete $WORK in postgres-0 (password hashes and dumps); do it by hand:" >&2
    echo "  kubectl -n data exec postgres-0 -- rm -rf -- $WORK" >&2
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM          # so that Ctrl-C (or a kill) also runs the EXIT clean-up
# 1. roles, prepared here (no shell quoting games in the pod): CREATE ROLE only for those that do not exist yet, and
#    never a line about `postgres` (the superuser the cluster already has)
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
FILES=(globals.sql)
for d in $DBS; do ln -s "$(cd "$DIR" && pwd)/$d.dump" "$LOCAL/$d.dump"; FILES+=("$d.dump"); done
(cd "$LOCAL" && COPYFILE_DISABLE=1 tar -chf - "${FILES[@]}") \
  | kubectl -n data exec -i postgres-0 -- sh -c "umask 077 && mkdir -p $WORK && tar -C $WORK -xf -"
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
cleanup; trap - EXIT              # the dumps leave the pod now, not after the bootstrap scripts

# 3. this environment's passwords on the roles, the TimescaleDB extension and the live schema
"$(dirname "$0")/bootstrap-postgres-ingest.sh"
"$(dirname "$0")/bootstrap-postgres-serving.sh"
echo "databases restored; next: the lake objects, then ./scripts/restore-mode.sh off"
