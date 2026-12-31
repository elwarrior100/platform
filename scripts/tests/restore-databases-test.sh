#!/usr/bin/env bash
# Behavioral tests for restore-databases.sh: the globals.sql filter emits ONLY locally generated
# DO ... CREATE ROLE ... blocks (no source SQL, no meta-command, no password hash may reach psql) and the
# step-3 bootstraps reapply THIS environment's passwords and LOGIN. The real
# script runs from a sandbox whose $(dirname "$0") siblings are fakes (lib.sh is copied byte-identical, cmp-checked),
# against a fake kubectl that captures everything sent to the pod (tar stream, psql -f input, ensure_pg_role stdin).
# No cluster, no cloud, no real restore.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
FIXTURES="$ROOT/scripts/tests/fixtures/restore-databases"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
SB="$TMP/sandbox"
mkdir -p "$SB" "$TMP/bin" "$TMP/dump" "$TMP/pod"

# the script under test and the real lib.sh, byte-identical, so their $(dirname "$0") siblings resolve to the fakes
cp "$ROOT/scripts/restore-databases.sh" "$ROOT/scripts/lib.sh" "$SB/"
cmp "$ROOT/scripts/restore-databases.sh" "$SB/restore-databases.sh" || { echo "sandbox copy differs" >&2; exit 1; }
cmp "$ROOT/scripts/lib.sh" "$SB/lib.sh" || { echo "sandbox lib.sh differs" >&2; exit 1; }

export FAKE_LOG="$TMP/kubectl.log"
export FAKE_POD="$TMP/pod"
: > "$FAKE_LOG"

# fake restore-mode.sh: `check` passes (or fails on demand with FAKE_CHECK_FAIL=1)
cat > "$SB/restore-mode.sh" <<'SH'
#!/bin/sh
echo "restore-mode.sh $*" >> "$FAKE_LOG"
[ "${FAKE_CHECK_FAIL:-}" = 1 ] && exit 1
exit 0
SH

# fake bootstrap scripts: log the call, change nothing
for b in ingest serving despesas; do
  cat > "$SB/bootstrap-postgres-$b.sh" <<SH
#!/bin/sh
echo "BOOTSTRAP bootstrap-postgres-$b.sh" >> "\$FAKE_LOG"
SH
done
chmod +x "$SB/restore-mode.sh" "$SB"/bootstrap-postgres-*.sh

# fake kubectl: captures the tar stream into FAKE_POD, logs every argv, dumps the psql -f input and the
# ensure_pg_role stdin into the log. Secrets return THIS environment's (destination) passwords.
cat > "$TMP/bin/kubectl" <<'PY'
#!/usr/bin/env python3
import base64, io, os, sys, tarfile

args = sys.argv[1:]
log = os.environ["FAKE_LOG"]

def logline(s):
    with open(log, "a") as fh:
        fh.write(s + "\n")

logline("kubectl " + " ".join(args))

SECRETS = {
    ("airflow", "airflow-metadata", "connection"):
        "postgresql://airflow:DEPLOY-airflow-pw@postgres.data:5432/airflow",
    ("openmetadata", "openmetadata-db", "password"): "DEPLOY-om-pw",
    ("mlflow", "mlflow", "DB_PASSWORD"): "DEPLOY-mlflow-pw",
}

if args[:2] == ["get", "nodes"]:
    print("fake-node")
    raise SystemExit(0)

if "get" in args and ("application" in args or "deployment" in args):
    i = args.index("get")
    resource = args[i + 1]
    name = args[i + 2] if i + 2 < len(args) else ""
    if name != "mlflow":
        raise SystemExit(1)
    mode = os.environ.get("FAKE_MLFLOW", "app")
    if mode == "error":
        raise SystemExit(1)
    if mode == "both" or (mode == "app" and resource == "application") \
            or (mode == "deployment" and resource == "deployment"):
        print("mlflow")
    raise SystemExit(0)

if "get" in args and "secret" in args:
    i = args.index("get")
    ns = args[args.index("-n") + 1] if "-n" in args else ""
    name = args[i + 2] if i + 2 < len(args) else ""
    if (ns, name) == ("mlflow", "mlflow") and os.environ.get("FAKE_MLFLOW_SECRET") == "missing":
        raise SystemExit(1)
    key = ""
    for a in args:
        if a.startswith("jsonpath={.data."):
            key = a[len("jsonpath={.data."):-1]
    if key:
        sys.stdout.write(base64.b64encode(SECRETS.get((ns, name, key), "").encode()).decode())
    raise SystemExit(0)

if "exec" in args:
    # Regression guard for the MLflow REVOKE: never let a test hang reading an inherited operator TTY.
    # Piped stdin (tar/ensure_pg_role) and explicit </dev/null are both non-TTY and remain valid.
    if "-i" in args and os.isatty(0):
        print("TEST REFUSAL: kubectl exec -i inherited a TTY; pipe stdin or use </dev/null", file=sys.stderr)
        raise SystemExit(1)
    stdin = sys.stdin.buffer.read() if "-i" in args else b""
    if stdin:
        tf = None
        try:
            tf = tarfile.open(fileobj=io.BytesIO(stdin))
        except tarfile.TarError:
            tf = None
        if tf is not None:
            # the staging tar stream: extract it like the pod would
            dest = os.environ["FAKE_POD"]
            with tf:
                try:
                    tf.extractall(dest, filter="data")
                except TypeError:
                    tf.extractall(dest)
            logline("TAR-into-pod: " + ", ".join(sorted(os.listdir(dest))))
        else:
            # ensure_pg_role stdin: first line is the password, then the SQL
            with open(log, "a") as fh:
                fh.write("STDIN-BEGIN\n")
                fh.write(stdin.decode())
                fh.write("STDIN-END\n")
    if "psql" in args and "-f" in args:
        # psql -f <work>/globals.sql: log the exact input psql would read in the pod
        base = os.path.basename(args[args.index("-f") + 1])
        with open(os.path.join(os.environ["FAKE_POD"], base)) as fh:
            content = fh.read()
        with open(log, "a") as fh:
            fh.write("PSQL-INPUT-BEGIN %s\n%sPSQL-INPUT-END %s\n" % (base, content, base))
    raise SystemExit(0)

logline("UNHANDLED kubectl " + " ".join(args))
raise SystemExit(1)
PY
chmod +x "$TMP/bin/kubectl"

# Keep wait_secret retries fast in behavioral refusal tests; the real helper still performs all 36 probes.
cat > "$TMP/bin/sleep" <<'SH'
#!/bin/sh
exit 0
SH
chmod +x "$TMP/bin/sleep"

# dump folder: the fixture globals.sql + one dummy dump per database
cp "$FIXTURES/globals.sql" "$TMP/dump/globals.sql"
printf 'dummy dump\n' > "$TMP/dump/ingest.dump"
printf 'dummy dump\n' > "$TMP/dump/serving.dump"

run_restore() { # [args...]: run the sandboxed script with the fake kubectl; captures OUTPUT/RC
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" KUBECONFIG="$TMP/config" FAKE_LOG="$FAKE_LOG" FAKE_POD="$FAKE_POD" \
    FAKE_CHECK_FAIL="${FAKE_CHECK_FAIL:-}" FAKE_MLFLOW="${FAKE_MLFLOW:-app}" \
    FAKE_MLFLOW_SECRET="${FAKE_MLFLOW_SECRET:-}" SKIP="${SKIP:-}" \
    "$SB/restore-databases.sh" "$@" 2>&1)
  RC=$?
  set -e
}

assert_rc() { [ "$RC" -eq "$1" ] || { echo "expected rc=$1, got $RC: $OUTPUT" >&2; exit 1; }; }
assert_output() { grep -F "$1" <<< "$OUTPUT" >/dev/null || { echo "missing '$1' in: $OUTPUT" >&2; exit 1; }; }
assert_log() { grep -F "$1" "$FAKE_LOG" >/dev/null || { echo "missing '$1' in kubectl log" >&2; exit 1; }; }
assert_no_log() { if grep -F "$1" "$FAKE_LOG" >/dev/null; then echo "unexpected '$1' in kubectl log" >&2; exit 1; fi; }

# psql_input: the exact globals.sql content that reached psql in the pod (between the PSQL-INPUT markers)
psql_input() { awk '/^PSQL-INPUT-BEGIN/{f=1; next} /^PSQL-INPUT-END/{f=0} f' "$FAKE_LOG"; }

# ---------------------------------------------------------------- main run: filter + bootstraps
: > "$FAKE_LOG"
run_restore "$TMP/dump"
assert_rc 0
assert_output "databases restored"
assert_log "restore-mode.sh check"

IN=$(psql_input)
[ -n "$IN" ] || { echo "no psql input captured" >&2; exit 1; }

# 1. the psql input contains ONLY locally generated DO ... CREATE ROLE ... blocks — nothing from globals.sql
#    is passed through (no SET/SELECT/GRANT/DO/comments, no meta-commands)
DO_PATTERN='^DO \$do\$ BEGIN IF NOT EXISTS \(SELECT FROM pg_roles WHERE rolname = .[A-Za-z_0-9]+.\) THEN CREATE ROLE [A-Za-z_0-9]+; END IF; END \$do\$;$'
total=$(grep -c . <<< "$IN")
do_lines=$(grep -cE "$DO_PATTERN" <<< "$IN")
[ "$total" = "$do_lines" ] || {
  echo "non-generated SQL reached psql ($total lines, $do_lines DO blocks):" >&2
  grep -vE "$DO_PATTERN" <<< "$IN" | grep . >&2; exit 1; }
[ "$do_lines" = 5 ] || { echo "expected 5 generated DO blocks, got $do_lines" >&2; exit 1; }
# 2. no meta-command of any kind reaches psql (no backslash anywhere: \!, \gexec, \restrict, \unrestrict)
if grep -F '\' <<< "$IN" >/dev/null; then
  echo "a meta-command reached psql:" >&2; grep -F '\' <<< "$IN" >&2; exit 1
fi
# 3. no ALTER ROLE/USER of any spelling reaches psql (incl. ALTER/**/ROLE, inside DO, any case)
if grep -iE 'alter[[:space:]/]*(role|user)' <<< "$IN" >/dev/null; then
  echo "an ALTER ROLE/USER reached psql:" >&2; grep -iE 'alter' <<< "$IN" >&2; exit 1
fi
# 4. no source password hash reaches psql at all
if grep -i 'md5' <<< "$IN" >/dev/null; then
  echo "a source password hash reached psql:" >&2; grep -i 'md5' <<< "$IN" >&2; exit 1
fi
# 5. no statement about the postgres role reaches psql
if grep -iE '\bpostgres\b' <<< "$IN" >/dev/null; then
  echo "a postgres role statement reached psql:" >&2; grep -iE '\bpostgres\b' <<< "$IN" >&2; exit 1
fi
# 6. none of the attack variants produced a role: strings, comments (incl. nested), quoted/weird names
if grep -iE 'sneaky|Weird|evil' <<< "$IN" >/dev/null; then
  echo "an attack variant produced output:" >&2; grep -iE 'sneaky|Weird|evil' <<< "$IN" >&2; exit 1
fi
# 7. the bare top-level CREATE ROLEs became generated DO blocks (incl. the one after a nested comment)
for r in airflow ingest serving brand_new_role real_after_comment; do
  grep -F "IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '$r') THEN CREATE ROLE $r;" <<< "$IN" >/dev/null || {
    echo "$r CREATE ROLE not emitted as a generated DO block" >&2; exit 1; }
done
# 8. source GRANT/SET/SELECT/comments are dropped too (documented pendência — nothing original passes through)
if grep -iE '^(GRANT|SET|SELECT|--|/\*)' <<< "$IN" >/dev/null; then
  echo "original SQL (GRANT/SET/SELECT/comment) reached psql:" >&2
  grep -iE '^(GRANT|SET|SELECT|--|/\*)' <<< "$IN" >&2; exit 1
fi

# 7. both databases were dropped and restored
assert_log 'DROP DATABASE IF EXISTS "ingest" WITH (FORCE)'
assert_log 'DROP DATABASE IF EXISTS "serving" WITH (FORCE)'
assert_log 'pg_restore -U postgres --create --exit-on-error -d postgres'

# 8. all applicable bootstraps ran, AFTER the restores, and reapply THIS environment's passwords
assert_log "BOOTSTRAP bootstrap-postgres-ingest.sh"
assert_log "BOOTSTRAP bootstrap-postgres-serving.sh"
assert_log "BOOTSTRAP bootstrap-postgres-despesas.sh"
drop_line=$(grep -nF 'DROP DATABASE IF EXISTS "serving"' "$FAKE_LOG" | head -1 | cut -d: -f1)
ing_line=$(grep -nF "BOOTSTRAP bootstrap-postgres-ingest.sh" "$FAKE_LOG" | head -1 | cut -d: -f1)
[ -n "$drop_line" ] && [ -n "$ing_line" ] && [ "$ing_line" -gt "$drop_line" ] || {
  echo "bootstraps did not run after the database restores" >&2; exit 1; }

# 9. the ensure_pg_role calls of Airflow/OpenMetadata and the Postgres-only MLflow step ran with DESTINATION passwords
assert_log "get secret airflow-metadata"
assert_log "get secret openmetadata-db"
assert_log "get secret mlflow"
assert_log "ALTER ROLE airflow LOGIN PASSWORD"
assert_log "ALTER ROLE openmetadata LOGIN PASSWORD"
assert_log "ALTER ROLE mlflow LOGIN PASSWORD"
assert_log "REVOKE CONNECT, TEMPORARY ON DATABASE mlflow FROM PUBLIC"
firsts=$(awk '/^STDIN-BEGIN/{getline; print}' "$FAKE_LOG" | sort | tr '\n' ' ')
[ "$firsts" = "DEPLOY-airflow-pw DEPLOY-mlflow-pw DEPLOY-om-pw " ] || {
  echo "ensure_pg_role did not receive the destination passwords, got: $firsts" >&2; exit 1; }

# The MLflow Secret wait is a preflight: it must precede staging, role SQL and every DROP, not sit in step 3.
mlflow_wait_line=$(grep -nE '^kubectl -n mlflow get secret mlflow$' "$FAKE_LOG" | head -1 | cut -d: -f1)
tar_line=$(grep -nF 'TAR-into-pod:' "$FAKE_LOG" | head -1 | cut -d: -f1)
first_drop_line=$(grep -nF 'DROP DATABASE' "$FAKE_LOG" | head -1 | cut -d: -f1)
[ -n "$mlflow_wait_line" ] && [ -n "$tar_line" ] && [ -n "$first_drop_line" ] \
  && [ "$mlflow_wait_line" -lt "$tar_line" ] && [ "$mlflow_wait_line" -lt "$first_drop_line" ] || {
  echo "MLflow Secret wait did not happen before all restore mutations" >&2; exit 1; }

# ---------------------------------------------------------------- MLflow is conditional on THIS environment
: > "$FAKE_LOG"
FAKE_MLFLOW=absent FAKE_MLFLOW_SECRET=missing run_restore "$TMP/dump"
assert_rc 0
assert_output "skipping the MLflow Postgres bootstrap"
assert_no_log "get secret mlflow"
assert_no_log "ALTER ROLE mlflow"
assert_no_log "REVOKE CONNECT, TEMPORARY ON DATABASE mlflow"
unset FAKE_MLFLOW FAKE_MLFLOW_SECRET

: > "$FAKE_LOG"
FAKE_MLFLOW=deployment run_restore "$TMP/dump"
assert_rc 0
assert_log "get secret mlflow"
assert_log "ALTER ROLE mlflow LOGIN PASSWORD"
unset FAKE_MLFLOW

: > "$FAKE_LOG"
FAKE_MLFLOW=app FAKE_MLFLOW_SECRET=missing run_restore "$TMP/dump"
assert_rc 1
assert_output "Secret mlflow/mlflow not found"
assert_no_log "TAR-into-pod:"
assert_no_log "PSQL-INPUT-BEGIN"
assert_no_log "DROP DATABASE"
assert_no_log "BOOTSTRAP"
unset FAKE_MLFLOW_SECRET

: > "$FAKE_LOG"
FAKE_MLFLOW=error run_restore "$TMP/dump"
assert_rc 1
assert_output "cannot read the mlflow"
assert_no_log "TAR-into-pod:"
assert_no_log "PSQL-INPUT-BEGIN"
assert_no_log "DROP DATABASE"
unset FAKE_MLFLOW

# ---------------------------------------------------------------- SKIP keeps working
: > "$FAKE_LOG"
SKIP="serving" run_restore "$TMP/dump"
assert_rc 0
assert_log 'DROP DATABASE IF EXISTS "ingest" WITH (FORCE)'
assert_no_log 'DROP DATABASE IF EXISTS "serving"'
assert_log "BOOTSTRAP bootstrap-postgres-despesas.sh"   # bootstraps still reapply every environment's passwords
unset SKIP

# ---------------------------------------------------------------- refusals (unchanged behavior)
: > "$FAKE_LOG"
FAKE_CHECK_FAIL=1 run_restore "$TMP/dump"
assert_rc 1
assert_output "refused: restore mode is not fully on"
unset FAKE_CHECK_FAIL

: > "$FAKE_LOG"
run_restore "$TMP/dump" 'ingest;drop'
assert_rc 1
assert_output "not a plain database name"

: > "$FAKE_LOG"
run_restore "$TMP/dump" nope
assert_rc 1
assert_output "no nope.dump"

echo "restore-databases tests: OK"
