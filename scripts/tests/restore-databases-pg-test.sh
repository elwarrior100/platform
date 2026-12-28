#!/usr/bin/env bash
# REAL PostgreSQL test for the restore role pipeline — no cluster, no kubectl, no cloud: a real temporary
# PostgreSQL (initdb + pg_ctl) is started locally and the REAL code runs against it:
#   - the globals.sql filter, extracted from restore-databases.sh, applied to a real database;
#   - ensure_pg_role from the real lib.sh (via a kubectl shim that maps `exec postgres-0` to local psql);
#   - the real bootstrap-postgres-despesas.sh (inline ALTER ROLE ... LOGIN PASSWORD block), with vault
#     secrets served by the shim.
# Proves: the filter drops every source ALTER ROLE/password/meta-command/GRANT (an existing role keeps THIS
# environment's password; source-password logins fail; created roles are bare NOLOGIN; no membership is
# granted); ensure_pg_role and the bootstrap re-apply LOGIN + THIS environment's password (rolcanlogin=true,
# destination-password login works over scram, source-password login fails); a role no bootstrap covers stays
# NOLOGIN (documented: it needs an explicit bootstrap). Skips cleanly when no PostgreSQL binaries exist.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
FIXTURES="$ROOT/scripts/tests/fixtures/restore-databases"
# short path: unix socket paths are length-limited
TMP=$(mktemp -d /tmp/restore-pg-test.XXXXXX)
PGDATA="$TMP/pgdata"; PGSOCK="$TMP/sock"; mkdir -p "$PGSOCK"
PWNED=/tmp/pwned-by-restore-pg-test
rm -f "$PWNED"

PGBIN=""
for d in "$(dirname "$(command -v initdb 2>/dev/null || true)")" \
         /opt/homebrew/opt/postgresql@17/bin /opt/homebrew/opt/postgresql@16/bin \
         /opt/homebrew/opt/postgresql@15/bin /usr/local/opt/postgresql@15/bin /usr/lib/postgresql/*/bin; do
  if [ -n "$d" ] && [ -x "$d/initdb" ] && [ -x "$d/pg_ctl" ] && [ -x "$d/psql" ]; then PGBIN="$d"; break; fi
done
if [ -z "$PGBIN" ]; then
  echo "restore-databases-pg tests: SKIP (no initdb/pg_ctl/psql found)"
  rm -rf "$TMP"
  exit 0
fi
export PATH="$PGBIN:$PATH"

PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
export PGPORT="$PORT" PGSOCK="$PGSOCK"

cleanup() {
  pg_ctl -D "$PGDATA" -m immediate stop >/dev/null 2>&1 || true
  rm -rf "$TMP"; rm -f "$PWNED"
}
trap cleanup EXIT

initdb -D "$PGDATA" -U postgres -E UTF8 --auth-local=trust --auth-host=scram-sha-256 >/dev/null
# admin over the unix socket (trust); role logins over TCP are scram-sha-256
cat > "$PGDATA/pg_hba.conf" <<EOF
local all all trust
host all all 127.0.0.1/32 scram-sha-256
host all all ::1/128 scram-sha-256
EOF
pg_ctl -D "$PGDATA" -l "$TMP/pg.log" -o "-p $PORT -k $PGSOCK -c listen_addresses=127.0.0.1" -w start >/dev/null

admin() { psql -h "$PGSOCK" -p "$PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 -qAt "$@"; }
login_works() { # <role> <password>: real TCP scram login attempt
  PGCONNECT_TIMEOUT=5 PGPASSWORD="$2" psql -h 127.0.0.1 -p "$PORT" -U "$1" -d postgres -qAt -c 'SELECT 1' \
    >/dev/null 2>&1
}
rolcanlogin() { admin -c "SELECT rolcanlogin FROM pg_roles WHERE rolname='$1'"; }
fail() { echo "FAIL: $*" >&2; exit 1; }

# 1. destination state: role ingest pre-exists with THIS environment's password (existing-cluster scenario)
admin -c "CREATE ROLE ingest LOGIN PASSWORD 'dest-ingest-pw'"

# 2. run the REAL filter (extracted from restore-databases.sh) and apply its output to the real database
awk '/<<.PY.$/{f=1;next} f&&/^PY$/{exit} f' "$ROOT/scripts/restore-databases.sh" > "$TMP/filter.py"
grep -q "def split_statements" "$TMP/filter.py" || fail "could not extract the filter from restore-databases.sh"
python3 "$TMP/filter.py" "$FIXTURES/globals-pg.sql" "$TMP/filtered.sql"
grep -F '\' "$TMP/filtered.sql" >/dev/null && fail "a meta-command survived the filter"
grep -vE '^DO \$do\$ BEGIN IF NOT EXISTS ' "$TMP/filtered.sql" | grep . && fail "non-DO SQL in filtered output"
admin -f "$TMP/filtered.sql"
[ ! -e "$PWNED" ] || fail "the \\! meta-command executed!"

# 3. after the filter: the existing role kept THIS environment's password; source passwords do NOT work;
#    filter-created roles are bare NOLOGIN; the source GRANT was not applied
login_works ingest dest-ingest-pw || fail "ingest lost its destination password"
if login_works ingest source-ingest-pw; then fail "ingest still accepts the SOURCE password"; fi
[ "$(rolcanlogin brand_new_role)" = "f" ] || fail "brand_new_role should be NOLOGIN after the filter"
[ "$(rolcanlogin despesas_app)" = "f" ] || fail "despesas_app should be NOLOGIN after the filter"
[ "$(admin -c "SELECT count(*) FROM pg_auth_members m JOIN pg_roles r ON r.oid=m.roleid WHERE r.rolname='airflow'")" = "0" ] \
  || fail "the source GRANT was applied (filter must drop it)"

# 4. kubectl shim -> the REAL local psql (unix socket, trust), so the real lib.sh/bootstrap run against this PG
mkdir -p "$TMP/bin"
cat > "$TMP/bin/kubectl" <<'PY'
#!/usr/bin/env python3
"""kubectl shim for the real-PG test: `exec ... sh -c 'read PW; psql ... -f -'` runs a local psql against the
test PostgreSQL; `get secret` answers from SHIM_SECRETS (JSON "ns/name/key" -> value); `get nodes` is faked."""
import base64, json, os, re, subprocess, sys
args = sys.argv[1:]
port, sock = os.environ["PGPORT"], os.environ["PGSOCK"]
secrets = json.loads(os.environ.get("SHIM_SECRETS", "{}"))
if "get" in args and "nodes" in args:
    print("fake-node"); sys.exit(0)
if "get" in args and "secret" in args:
    i = args.index("get")
    ns = args[args.index("-n") + 1] if "-n" in args else ""
    name = args[i + 2] if i + 2 < len(args) else ""
    key = ""
    for a in args:
        m = re.match(r"jsonpath=\{\.data\.(.+)\}$", a)
        if m: key = m.group(1)
    if not key:
        sys.exit(0)                      # wait_secret probe
    val = secrets.get("%s/%s/%s" % (ns, name, key))
    if val is None:
        print("shim: unknown secret %s/%s/%s" % (ns, name, key), file=sys.stderr); sys.exit(1)
    sys.stdout.write(base64.b64encode(val.encode()).decode()); sys.exit(0)
if "exec" in args:
    cmd = args[-1]
    m = re.search(r"-d ([A-Za-z0-9_]+)", cmd)
    db = m.group(1) if m else "postgres"
    data = sys.stdin.buffer.read()
    pw = None
    if "read PW" in cmd:
        first, _, data = data.partition(b"\n")
        pw = first.decode()
    psql = ["psql", "-h", sock, "-p", port, "-U", "postgres", "-d", db, "-v", "ON_ERROR_STOP=1", "-q"]
    if pw is not None:
        psql += ["-v", "pw=" + pw]
    psql += ["-f", "-"]
    sys.exit(subprocess.run(psql, input=data).returncode)
print("shim: unhandled kubectl " + " ".join(args), file=sys.stderr)
sys.exit(1)
PY
chmod +x "$TMP/bin/kubectl"
export PATH="$TMP/bin:$PATH"

# 5. ensure_pg_role (real lib.sh) re-applies LOGIN + THIS environment's password on filter-created NOLOGIN roles
. "$ROOT/scripts/lib.sh"
for r in serving airflow openmetadata mlflow superset; do
  printf '%s' "dest-$r-pw" | ensure_pg_role "$r" "$r"
  [ "$(rolcanlogin "$r")" = "t" ] || fail "$r should be LOGIN after ensure_pg_role"
  login_works "$r" "dest-$r-pw" || fail "$r cannot log in with the destination password"
  if login_works "$r" "source-$r-pw"; then fail "$r still accepts the SOURCE password"; fi
done
printf '%s' "dest-ingest-pw" | ensure_pg_role ingest ingest
login_works ingest dest-ingest-pw || fail "ingest lost its destination password after ensure_pg_role"

# 6. the REAL bootstrap-postgres-despesas.sh (inline ALTER ROLE ... LOGIN PASSWORD block) on filter-created
#    NOLOGIN roles, with vault secrets served by the shim
export SHIM_SECRETS='{"despesas/despesas/owner-db-url": "postgres://despesas_owner:dest-owner-pw@db:5432/despesas", "despesas/despesas/app-db-url": "postgres://despesas_app:dest-app-pw@db:5432/despesas"}'
if ! OUT=$("$ROOT/scripts/bootstrap-postgres-despesas.sh" 2>&1); then
  echo "$OUT" >&2; fail "bootstrap-postgres-despesas.sh failed against the real PostgreSQL"
fi
for r in despesas_owner despesas_app; do
  [ "$(rolcanlogin "$r")" = "t" ] || fail "$r should be LOGIN after the bootstrap"
done
login_works despesas_owner dest-owner-pw || fail "despesas_owner destination login failed"
login_works despesas_app dest-app-pw || fail "despesas_app destination login failed"
if login_works despesas_app source-app-pw; then fail "despesas_app still accepts the SOURCE password"; fi
if login_works despesas_owner source-owner-pw; then fail "despesas_owner still accepts the SOURCE password"; fi

# 7. a role no bootstrap covers stays NOLOGIN (documented: it needs an explicit bootstrap)
[ "$(rolcanlogin brand_new_role)" = "f" ] || fail "brand_new_role should still be NOLOGIN (uncovered role)"

# 8. static: no ALTER ROLE ... PASSWORD without LOGIN remains in the editable role code (the ingest/serving
#    inline blocks need TimescaleDB/schemas, so they are verified here and by pattern in step 6)
if grep -nE "ALTER ROLE [A-Za-z_$]+ PASSWORD" "$ROOT/scripts/lib.sh" \
     "$ROOT/scripts/bootstrap-postgres-ingest.sh" "$ROOT/scripts/bootstrap-postgres-serving.sh" \
     "$ROOT/scripts/bootstrap-postgres-despesas.sh"; then
  fail "an ALTER ROLE ... PASSWORD without LOGIN remains"
fi

echo "restore-databases-pg tests: OK (real PostgreSQL $(admin -c 'SHOW server_version'))"
