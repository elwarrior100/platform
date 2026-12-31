#!/usr/bin/env bash
# Restores the Postgres databases from one backup run (modbus ADR-028) on an EXISTING cluster only; the automated
# empty-cluster rebuild is blocked until a paused bootstrap exists and is drilled. Roles are expected to pre-exist:
# any missing role must be explicitly bootstrapped with THIS environment's credentials and LOGIN before apps resume.
# The dump set (what pg-backup writes: globals.sql + <db>.dump) must already be in a local folder; downloading it
# depends on where it comes from (Oracle's instance principal, or a read-only key: ADR-028 §6).
#   ./scripts/restore-mode.sh on                                   # nothing writes meanwhile (refused otherwise)
#   ./scripts/restore-databases.sh <folder> [db ...]               # default: every <db>.dump in the folder
#   SKIP="superset openmetadata" ./scripts/restore-databases.sh <folder>   # e.g. restoring Oracle's data locally:
#                                    those two keep keys of their own environment (SUPERSET_SECRET_KEY, the bot)
#   ./scripts/restore-mode.sh off
# Order (the runbook's old one failed, ADR-028 review): roles from globals.sql through the statement-based filter
# of step 1 — only locally generated CREATE ROLE blocks for validated plain names are emitted; every other source
# statement (ALTER/SET/SELECT/GRANT/DO and every psql meta-command) is dropped, so source SQL never reaches psql.
# Existing roles are never touched by the filter → each database with
# `DROP DATABASE … WITH (FORCE)` and `pg_restore --create` (the bootstrap scripts and lakeFS create some databases
# before any restore, so they must go first) → the bootstrap scripts again (ingest, serving, despesas, plus the
# ensure_pg_role calls of install-airflow.sh/install-openmetadata.sh and, when MLflow is enabled, its Postgres-only step): they set
# THIS environment's passwords and LOGIN on the roles (a role the filter created bare stays NOLOGIN until its bootstrap runs; a role no bootstrap
# covers stays NOLOGIN and needs an explicit bootstrap) and recreate the TimescaleDB extension and the `live`
# schema, which the dumps exclude. Nothing is printed from the dumps.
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

# MLflow is local-only until ADR-027 step 9. Detect whether it is enabled BEFORE any restore mutation: either the
# Argo CD Application (including a paused bootstrap) or the Deployment makes the Postgres step mandatory. Only when
# BOTH are absent do we skip it explicitly; an API error or unexpected answer refuses, never silently skips a required
# role/password repair. This avoids creating a new Oracle vault grant merely to satisfy an unconditional wait.
MLFLOW_ENABLED=false
if ! mlflow_app=$(kubectl -n argocd get application mlflow --ignore-not-found -o jsonpath='{.metadata.name}'); then
  echo "refused: cannot read the mlflow Application to decide whether its Postgres bootstrap is required" >&2; exit 1
fi
if ! mlflow_deployment=$(kubectl -n mlflow get deployment mlflow --ignore-not-found -o jsonpath='{.metadata.name}'); then
  echo "refused: cannot read the mlflow Deployment to decide whether its Postgres bootstrap is required" >&2; exit 1
fi
case "$mlflow_app" in ''|mlflow) ;; *) echo "refused: unexpected mlflow Application response: $mlflow_app" >&2; exit 1 ;; esac
case "$mlflow_deployment" in ''|mlflow) ;; *) echo "refused: unexpected mlflow Deployment response: $mlflow_deployment" >&2; exit 1 ;; esac
if [ -n "$mlflow_app" ] || [ -n "$mlflow_deployment" ]; then MLFLOW_ENABLED=true; fi
# Preflight the required Secret before staging files, creating roles or dropping any database. A late wait would
# turn a missing vault/ExternalSecret into a partially completed restore; this read-only wait fails closed instead.
if [ "$MLFLOW_ENABLED" = true ]; then
  wait_secret mlflow mlflow
fi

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
# 1. roles, prepared here (no shell quoting games in the pod). The filtered file contains ONLY locally
#    generated `DO ... CREATE ROLE ...` statements for validated plain names — NOTHING from globals.sql is
#    passed through. The input is split into whole SQL statements (honoring quotes, dollar-quotes and NESTED
#    comments, so comment/string content can never look like a statement), and a statement is kept only when
#    its code — comments replaced by whitespace, exactly like Postgres tokenizes — is a bare top-level
#    `CREATE ROLE <plain name>` (no attributes, no inline PASSWORD, not postgres, any case). Everything else
#    is DROPPED, without exceptions: every ALTER ROLE/USER (they carry the SOURCE environment's passwords and
#    could retarget roles that exist here), CREATE ROLE with attributes or quoted names, SET, SELECT, GRANT,
#    DO blocks, comments and ALL psql meta-commands (\!, \gexec, \restrict, \unrestrict, ...). So
#    `ALTER/**/ROLE`, dollar-quote tricks and `\!` never reach psql, and the output needs no meta-command
#    either. In doubt, drop. Source GRANT/SET are NOT restored (documented pendência: on an existing cluster
#    they pre-exist; a membership that must be restored needs an explicit GRANT after the restore).
#    Step 3 reapplies this environment's passwords and LOGIN via the bootstraps.
python3 - "$DIR/globals.sql" "$LOCAL/globals.sql" <<'PY'
import re, sys

src, dst = sys.argv[1], sys.argv[2]

def split_statements(text):
    """Split SQL into statements (without the terminating ';'). Honors single/double quotes, dollar quotes and
    line/NESTED block comments; a psql backslash command on its own line (no pending SQL code) is one
    statement. Used only to find top-level CREATE ROLE statements reliably — everything else is dropped."""
    stmts, buf, has_code = [], [], False
    i, n = 0, len(text)
    while i < n:
        if text.startswith('--', i):
            j = text.find('\n', i)
            buf.append(text[i:n if j < 0 else j]); i = n if j < 0 else j; continue
        if text.startswith('/*', i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith('/*', j): depth += 1; j += 2
                elif text.startswith('*/', j): depth -= 1; j += 2
                else: j += 1
            buf.append(text[i:j]); i = j; continue
        c = text[i]
        if c in "'\"":
            j = i + 1
            while j < n:
                if text[j] == c:
                    if j + 1 < n and text[j + 1] == c: j += 2; continue
                    j += 1; break
                j += 1
            buf.append(text[i:j]); has_code = True; i = j; continue
        if c == '$':
            m = re.match(r'\$[A-Za-z0-9_]*\$', text[i:])
            if m:
                tag = m.group(0); j = text.find(tag, i + len(tag))
                buf.append(text[i:n if j < 0 else j + len(tag)]); has_code = True
                i = n if j < 0 else j + len(tag); continue
        if c == ';':
            s = ''.join(buf).strip()
            if s: stmts.append(s)
            buf, has_code = [], False; i += 1; continue
        if c == '\\' and not has_code and not text[text.rfind('\n', 0, i) + 1:i].strip():
            j = text.find('\n', i)
            s = ''.join(buf).strip()
            if s: stmts.append(s)
            buf, has_code = [], False
            stmts.append(text[i:n if j < 0 else j].strip()); i = n if j < 0 else j; continue
        buf.append(c)
        if not c.isspace(): has_code = True
        i += 1
    s = ''.join(buf).strip()
    if s: stmts.append(s)
    return stmts

def code_of(stmt):
    """The statement with comments replaced by whitespace — Postgres treats comments as whitespace — honoring
    quotes, dollar quotes and NESTED block comments, so classification sees the same tokens Postgres executes
    and comment/string content can never look like a statement."""
    out, i, n = [], 0, len(stmt)
    while i < n:
        if stmt.startswith('--', i):
            j = stmt.find('\n', i)
            out.append(' '); i = n if j < 0 else j; continue
        if stmt.startswith('/*', i):
            depth, j = 1, i + 2
            while j < n and depth:
                if stmt.startswith('/*', j): depth += 1; j += 2
                elif stmt.startswith('*/', j): depth -= 1; j += 2
                else: j += 1
            out.append(' '); i = j; continue
        c = stmt[i]
        if c in "'\"":
            j = i + 1
            while j < n:
                if stmt[j] == c:
                    if j + 1 < n and stmt[j + 1] == c: j += 2; continue
                    j += 1; break
                j += 1
            out.append(stmt[i:j]); i = j; continue
        if c == '$':
            m = re.match(r'\$[A-Za-z0-9_]*\$', stmt[i:])
            if m:
                tag = m.group(0); j = stmt.find(tag, i + len(tag))
                out.append(stmt[i:n if j < 0 else j + len(tag)]); i = n if j < 0 else j + len(tag); continue
        out.append(c); i += 1
    return ''.join(out)

HEAD = re.compile(r'(?is)^\s*CREATE\s+ROLE\b')
IDENT = re.compile(r'(?is)^\s*([A-Za-z_][A-Za-z0-9_$]*)')
PLAIN = re.compile(r'[A-Za-z_][A-Za-z0-9_]*\Z')

created, dropped = [], 0
for stmt in split_statements(open(src).read()):
    code = code_of(stmt)
    m = HEAD.match(code)
    if not m:
        dropped += 1      # ALTER ROLE, SET, SELECT, GRANT, DO, strings, meta-commands, comments: dropped
        continue
    rest = code[m.end():]
    name = IDENT.match(rest)
    if not name or not PLAIN.match(name.group(1)):
        dropped += 1; continue                       # quoted/unusual/unparseable name: doubt -> drop
    role = name.group(1).lower()                     # unquoted identifiers fold to lowercase, like postgres
    if role == 'postgres' or rest[name.end():].strip():
        dropped += 1; continue                       # never postgres; bare CREATE ROLE name; only
    created.append(role)

with open(dst, 'w') as fh:
    for role in created:
        fh.write("DO $do$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '%s') THEN "
                 "CREATE ROLE %s; END IF; END $do$;\n" % (role, role))
sys.stderr.write("globals.sql filter: kept %d bare CREATE ROLE statement(s) as generated DO blocks; dropped "
                 "%d statement(s) — everything else, incl. all ALTER ROLE/USER, meta-commands, GRANT/SET, DO "
                 "blocks and comments; step 3 reapplies this environment's passwords and LOGIN\n"
                 % (len(created), dropped))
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

# 3. this environment's passwords on the roles, the TimescaleDB extension and the live schema. Step 1 dropped
#    every source ALTER ROLE, and these bootstraps reapply THIS environment's passwords AND login: ensure_pg_role
#    and the bootstrap ALTER ROLEs say LOGIN PASSWORD, so a role the filter created bare (NOLOGIN) becomes
#    usable again with THIS environment's credentials. Roles NOT covered by any bootstrap stay NOLOGIN (the
#    filter creates missing roles with bare CREATE ROLE) and need an explicit bootstrap before apps resume.
#    install-airflow.sh / install-openmetadata.sh are NOT edited;
#    their ensure_pg_role calls are reproduced here verbatim (same Secret, same key, same role and database).
"$(dirname "$0")/bootstrap-postgres-ingest.sh"
"$(dirname "$0")/bootstrap-postgres-serving.sh"
"$(dirname "$0")/bootstrap-postgres-despesas.sh"
wait_secret airflow airflow-metadata
secret_value airflow airflow-metadata connection | url_password | ensure_pg_role airflow airflow
wait_secret openmetadata openmetadata-db
secret_value openmetadata openmetadata-db password | ensure_pg_role openmetadata openmetadata
# Reproduce ONLY step 4 (Postgres) of mlflow-bootstrap.sh when MLflow is enabled in THIS environment. Do NOT call
# --apply here: it would also create/annotate buckets and ExternalSecrets and restart SeaweedFS, outside a database
# restore and needing separate authorization. If both Application and Deployment are absent, MLflow is not enabled
# (currently Oracle) and there is no role/secret to repair; the skip is explicit, not a missing-secret success.
# The required Secret was already waited for before any restore mutation.
if [ "$MLFLOW_ENABLED" = true ]; then
  secret_value mlflow mlflow DB_PASSWORD | ensure_pg_role mlflow mlflow
  # psql -c needs no stdin: explicit EOF stops `kubectl exec -i` waiting on an operator TTY.
  kubectl -n data exec -i postgres-0 -- psql -v ON_ERROR_STOP=1 -q -U postgres -d postgres \
    -c 'REVOKE CONNECT, TEMPORARY ON DATABASE mlflow FROM PUBLIC' </dev/null >/dev/null
else
  echo "mlflow Application and Deployment are absent; skipping the MLflow Postgres bootstrap in this environment"
fi
echo "databases restored; next: the lake objects, then ./scripts/restore-mode.sh off"
