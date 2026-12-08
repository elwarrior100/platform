#!/usr/bin/env bash
# A full backup of the LOCAL cluster into a folder on the Mac (modbus ADR-028): every Postgres database (the format of
# the nightly Oracle backup: globals.sql + <db>.dump) and every SeaweedFS bucket (the lake, the ML histories, MLflow's
# artifacts). The local cluster has no backups of its own; this is what lets it be destroyed and put back exactly.
#   ./scripts/restore-mode.sh on && ./scripts/local-backup.sh <folder> && ./scripts/restore-mode.sh off
# Layout: <folder>/db/{globals.sql,<db>.dump}, <folder>/buckets/<bucket>/<key>. Restore with restore-databases.sh
# <folder>/db and restore-buckets.sh <folder>/buckets. The folder holds password hashes (globals.sql): chmod 700.
# Refused unless restore mode is on (databases and buckets must be from the same moment) and on any cluster but local.
set -euo pipefail
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
DIR="${1:?folder for the backup}"
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"; show_target
[ "$(kubectl get nodes -o jsonpath='{.items[0].metadata.name}')" = lima-industrial ] || { echo "local cluster only" >&2; exit 1; }
r=$(kubectl -n ingest get deployment writer -o jsonpath='{.spec.replicas}')
[ "$r" = 0 ] || { echo "refused: run ./scripts/restore-mode.sh on first (the writer has $r replicas)" >&2; exit 1; }
mkdir -p "$DIR/db" "$DIR/buckets"; chmod 700 "$DIR"

# 1. databases, as pg-backup does on Oracle (the live hypertable left out; the collector rebuilds it)
kubectl -n data exec postgres-0 -- sh -ec '
  W=/tmp/local-backup; rm -rf $W; mkdir -p $W
  pg_dumpall -U postgres --globals-only > $W/globals.sql
  for db in $(psql -U postgres -At -c "select datname from pg_database where not datistemplate and datname <> '"'"'postgres'"'"'"); do
    pg_dump -U postgres -Fc --exclude-extension=timescaledb -N live -N "_timescaledb*" -N "timescaledb_*" -f $W/$db.dump $db
  done
  cd $W && tar -cf - . && rm -rf $W' | tar -C "$DIR/db" -xf -
echo "databases: $(cd "$DIR/db" && ls ./*.dump | wc -l | tr -d ' ') dumps"

# 2. buckets, through a port-forward to SeaweedFS's S3 with its admin key (from the local Secret, only in env)
kubectl -n data port-forward svc/seaweedfs 18333:8333 >/dev/null 2>&1 & PF=$!
trap 'kill $PF 2>/dev/null || true' EXIT
for _ in $(seq 1 20); do nc -z 127.0.0.1 18333 2>/dev/null && break; sleep 1; done
S3_ACCESS_KEY="$(secret_value data seaweedfs-auth S3_ACCESS_KEY)"; S3_SECRET_KEY="$(secret_value data seaweedfs-auth S3_SECRET_KEY)"
export S3_ACCESS_KEY S3_SECRET_KEY S3_ENDPOINT=http://127.0.0.1:18333
# every bucket even if one has unreadable objects (an unclean VM stop can leave a few: see project memory), and the
# list of those at the end; the exit code says whether the backup is complete
bad=""
for b in $(kubectl -n data exec seaweedfs-0 -- sh -c 'echo s3.bucket.list | weed shell 2>/dev/null' | awk '{print $1}'); do
  uv run --quiet --with boto3 python "$(dirname "$0")/s3-folder.py" download "$b" "$DIR/buckets/$b" || bad="$bad $b"
done
du -sh "$DIR"
[ -z "$bad" ] || { echo "INCOMPLETE: unreadable objects in:$bad (listed above)" >&2; exit 1; }
