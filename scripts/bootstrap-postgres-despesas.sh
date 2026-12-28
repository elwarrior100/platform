#!/usr/bin/env bash
# Makes sure the "despesas" database and its two roles exist in the platform PostgreSQL, with the passwords from the vault.
# Same pattern as bootstrap-postgres-ingest.sh. Idempotent; nothing is printed.
#   despesas_owner  owns the database and the tables; only `despesas migrate` and `despesas user ...` use it (ignores RLS)
#   despesas_app    the API and the DAG: NOT the owner, NOT BYPASSRLS, so the row-level security of the despesas repository
#                   (ADR-009) protects each user's rows. `despesas migrate` grants it exactly what it may touch.
# The nightly backup needs no role of its own: envs/oracle/backup/pg-backup.yaml dumps every database as the superuser.
# The Secret despesas/despesas comes from the External Secrets Operator (vault secret despesas-despesas).
set -euo pipefail
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
show_target

wait_secret despesas despesas
secret_value despesas despesas owner-db-url | url_password | ensure_pg_role despesas_owner despesas

secret_value despesas despesas app-db-url | url_password | {
  IFS= read -r pw || true
  printf '%s\n' "$pw"
  cat <<'SQL'
SELECT format('CREATE ROLE despesas_app LOGIN NOBYPASSRLS NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD %L', :'pw') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'despesas_app') \gexec
SELECT format('ALTER ROLE despesas_app LOGIN PASSWORD %L', :'pw') \gexec
ALTER ROLE despesas_app CONNECTION LIMIT 10;
ALTER ROLE despesas_app SET statement_timeout = '30s';
GRANT CONNECT ON DATABASE despesas TO despesas_app;
SQL
} | kubectl -n data exec -i postgres-0 -- sh -c 'read PW; psql -v ON_ERROR_STOP=1 -q -U postgres -d despesas -v pw="$PW" -f -'
echo "database despesas ready (roles despesas_owner and despesas_app)"
