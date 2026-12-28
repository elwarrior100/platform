#!/usr/bin/env bash
# Makes sure the BI database "serving" and its owner role "serving" exist (modbus ADR-022, S1), with the password from
# the vault. The gold_daily task "serve" fills it (one copy of each gold release, views that follow LATEST_STABLE).
# The Secret airflow/serving-db comes from the External Secrets Operator. Idempotent; nothing is printed.
#
# Quality dashboard (modbus ADR-023): also the schemas "gold" (views of the stable release) and "quality" (G2/G3
# results and the measured latency), owned by serving, and the read-only role grafana_serving, with the same rules as
# grafana_live: only USAGE/SELECT on those two schemas (never on "serving", where the copies live), statement_timeout
# 10s, at most 5 connections. And every database is closed to PUBLIC: a role connects only to its own database, plus
# the explicit grants below (before, any role could connect to any database; the review of ADR-023 found it).
set -euo pipefail
# shellcheck source=scripts/lib.sh
. "$(dirname "$0")/lib.sh"
export KUBECONFIG="${KUBECONFIG:-$HOME/.lima/industrial/copied-from-guest/kubeconfig.yaml}"
show_target

wait_secret airflow serving-db
secret_value airflow serving-db SERVING_DATABASE_URL | url_password | ensure_pg_role serving serving

wait_secret monitoring grafana-serving
secret_value monitoring grafana-serving GRAFANA_SERVING_PASSWORD | {
  IFS= read -r pw || true
  printf '%s\n' "$pw"
  cat <<'SQL'
SELECT format('CREATE ROLE grafana_serving LOGIN PASSWORD %L', :'pw') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_serving') \gexec
SELECT format('ALTER ROLE grafana_serving LOGIN PASSWORD %L', :'pw') \gexec
ALTER ROLE grafana_serving SET statement_timeout = '10s';
ALTER ROLE grafana_serving CONNECTION LIMIT 5;
-- every database closed to PUBLIC (the owner keeps its rights); the readers get CONNECT by name
SELECT format('REVOKE CONNECT, TEMPORARY ON DATABASE %I FROM PUBLIC', datname) FROM pg_database
 WHERE datname IN ('airflow', 'ingest', 'lakefs', 'openmetadata', 'postgres', 'serving', 'superset') \gexec
GRANT CONNECT ON DATABASE serving TO grafana_serving;
SELECT 'GRANT CONNECT ON DATABASE ingest TO grafana_live'
 WHERE EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_live') AND EXISTS (SELECT FROM pg_database WHERE datname = 'ingest') \gexec
\connect serving
CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION serving;
CREATE SCHEMA IF NOT EXISTS quality AUTHORIZATION serving;
-- modbus ADR-027 step 8: the hourly ML predictions (ml.predictions, written by the ml_hourly DAG as serving)
CREATE SCHEMA IF NOT EXISTS ml AUTHORIZATION serving;
-- each run of tests/phase7/run.sh (modbus) adds a row here through `kubectl exec ... psql -U postgres`; Grafana only reads
CREATE TABLE IF NOT EXISTS quality.latency_runs (
    measured_at TIMESTAMPTZ NOT NULL DEFAULT now(), env TEXT NOT NULL, via TEXT NOT NULL, runs INTEGER NOT NULL,
    median_s DOUBLE PRECISION, p95_s DOUBLE PRECISION, max_s DOUBLE PRECISION, screen_p95_s DOUBLE PRECISION);
ALTER TABLE quality.latency_runs OWNER TO serving;
-- modbus ADR-030: one row per daily audit of the lakeFS main (lake_housekeeping.audit_main, silver/audit.py), written
-- BEFORE the task fails; envs/oracle/ops/pipeline-freshness.yaml reads the newest (alarms lake_audit_*)
CREATE TABLE IF NOT EXISTS quality.lake_audit (
    audited_at TIMESTAMPTZ NOT NULL DEFAULT now(), since_hours DOUBLE PRECISION NOT NULL, commits INTEGER NOT NULL,
    findings INTEGER NOT NULL, hooks_reinstalled INTEGER NOT NULL, detail JSONB NOT NULL);
ALTER TABLE quality.lake_audit OWNER TO serving;
GRANT USAGE ON SCHEMA gold, quality TO grafana_serving;
GRANT SELECT ON ALL TABLES IN SCHEMA gold, quality TO grafana_serving;
ALTER DEFAULT PRIVILEGES FOR ROLE serving IN SCHEMA gold, quality GRANT SELECT ON TABLES TO grafana_serving;
SQL
} | kubectl -n data exec -i postgres-0 -- sh -c 'read PW; psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres -v pw="$PW" -f -'
echo "database and user serving ready (with the schemas gold and quality and the grafana_serving reader)"

# Superset (modbus ADR-026, S3), only where it is installed (the Secret superset/superset exists): its metadata database
# "superset" (owner role superset) and the reader superset_reader, which sees ONLY the gold views and the ML predictions
# (schema ml, modbus ADR-027 step 8) (never "serving",
# where the release copies live, nor "quality"): statement_timeout 30s (a dashboard query, not a report), at most 3
# connections. The database superset is closed to PUBLIC like the others.
if kubectl -n superset get secret superset >/dev/null 2>&1; then
  secret_value superset superset DATABASE_PASSWORD | ensure_pg_role superset superset
  secret_value superset superset READER_PASSWORD | {
    IFS= read -r pw || true
    printf '%s\n' "$pw"
    cat <<'SQL'
SELECT format('CREATE ROLE superset_reader LOGIN PASSWORD %L', :'pw') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'superset_reader') \gexec
SELECT format('ALTER ROLE superset_reader LOGIN PASSWORD %L', :'pw') \gexec
ALTER ROLE superset_reader SET statement_timeout = '30s';
ALTER ROLE superset_reader CONNECTION LIMIT 3;
REVOKE CONNECT, TEMPORARY ON DATABASE superset FROM PUBLIC;
GRANT CONNECT ON DATABASE serving TO superset_reader;
\connect serving
GRANT USAGE ON SCHEMA gold, ml TO superset_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold, ml TO superset_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE serving IN SCHEMA gold, ml GRANT SELECT ON TABLES TO superset_reader;
SQL
  } | kubectl -n data exec -i postgres-0 -- sh -c 'read PW; psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres -v pw="$PW" -f -'
  echo "database superset and the reader superset_reader (schemas gold and ml only) ready"
fi

# industrial-ui (modbus ADR-029, Phase 10): the reader ui_reader, only where the Secret dashboard/ui-reader exists. It sees
# the gold views and the ML predictions in serving (never "serving" nor "quality"), and live.readings in ingest (the live
# stream): nothing else. statement_timeout 10s (one screen, not a report), at most 4 connections (the API keeps one
# pool per database and one shared live query for every browser).
if kubectl -n dashboard get secret ui-reader >/dev/null 2>&1; then
  secret_value dashboard ui-reader UI_READER_PASSWORD | {
    IFS= read -r pw || true
    printf '%s\n' "$pw"
    cat <<'SQL'
SELECT format('CREATE ROLE ui_reader LOGIN PASSWORD %L', :'pw') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ui_reader') \gexec
SELECT format('ALTER ROLE ui_reader LOGIN PASSWORD %L', :'pw') \gexec
ALTER ROLE ui_reader SET statement_timeout = '10s';
ALTER ROLE ui_reader CONNECTION LIMIT 4;
GRANT CONNECT ON DATABASE serving TO ui_reader;
GRANT CONNECT ON DATABASE ingest TO ui_reader;
\connect serving
GRANT USAGE ON SCHEMA gold, ml TO ui_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold, ml TO ui_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE serving IN SCHEMA gold, ml GRANT SELECT ON TABLES TO ui_reader;
\connect ingest
GRANT USAGE ON SCHEMA live TO ui_reader;
GRANT SELECT ON live.readings TO ui_reader;
SQL
  } | kubectl -n data exec -i postgres-0 -- sh -c 'read PW; psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres -v pw="$PW" -f -'
  echo "reader ui_reader ready (gold and ml in serving, live.readings in ingest)"
fi

# ops_monitor (2026-12-09, envs/oracle/ops/pipeline-freshness.yaml): read-only, the schema ml only (it reads the age of
# ml.predictions). Only where the Secret ops/ops-monitor exists (the Oracle: the ops namespace has no local copy);
# scripts/bootstrap-postgres-ingest.sh creates the role with the same password.
if kubectl -n ops get secret ops-monitor >/dev/null 2>&1; then
  secret_value ops ops-monitor OPS_MONITOR_PASSWORD | {
    IFS= read -r pw || true
    printf '%s\n' "$pw"
    cat <<'SQL'
SELECT format('CREATE ROLE ops_monitor LOGIN PASSWORD %L', :'pw') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ops_monitor') \gexec
SELECT format('ALTER ROLE ops_monitor LOGIN PASSWORD %L', :'pw') \gexec
ALTER ROLE ops_monitor SET statement_timeout = '10s';
ALTER ROLE ops_monitor CONNECTION LIMIT 2;
GRANT CONNECT ON DATABASE serving TO ops_monitor;
\connect serving
GRANT USAGE ON SCHEMA ml TO ops_monitor;
GRANT SELECT ON ALL TABLES IN SCHEMA ml TO ops_monitor;
GRANT USAGE ON SCHEMA quality TO ops_monitor;
GRANT SELECT ON quality.lake_audit TO ops_monitor;   -- the lakeFS audit row only (modbus ADR-030)
ALTER DEFAULT PRIVILEGES FOR ROLE serving IN SCHEMA ml GRANT SELECT ON TABLES TO ops_monitor;
SQL
  } | kubectl -n data exec -i postgres-0 -- sh -c 'read PW; psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres -v pw="$PW" -f -'
  echo "role ops_monitor ready in serving (schema ml, and quality.lake_audit)"
fi
