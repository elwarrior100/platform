#!/usr/bin/env bash
# Offline regression test for platform/k8s/postgres/postgres.yaml's 10-lakefs.sh initdb script.
# A fake psql proves that a missing password fails before psql and that a present password reaches stdin.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin"

awk '
  /^  10-lakefs.sh: \|$/ { copy=1; next }
  copy && /^---$/ { exit }
  copy { sub(/^    /, ""); print }
' "$ROOT/platform/k8s/postgres/postgres.yaml" > "$TMP/10-lakefs.sh"
grep -q '^set -eu$' "$TMP/10-lakefs.sh" || {
  echo "postgres initdb must use set -eu" >&2
  exit 1
}

cat > "$TMP/bin/psql" <<'EOF'
#!/bin/sh
printf 'called\n' >> "$PSQL_LOG"
cat > "$PSQL_STDIN"
EOF
chmod +x "$TMP/bin/psql"

set +e
env -i PATH="$TMP/bin:/usr/bin:/bin" POSTGRES_USER=postgres \
  PSQL_LOG="$TMP/psql.log" PSQL_STDIN="$TMP/psql.stdin" \
  sh "$TMP/10-lakefs.sh" > "$TMP/missing.out" 2>&1
rc=$?
set -e
[ "$rc" -ne 0 ] || { echo "missing LAKEFS_DB_PASSWORD unexpectedly succeeded" >&2; exit 1; }
[ ! -e "$TMP/psql.log" ] || { echo "psql was called with a missing password" >&2; exit 1; }
grep -q 'LAKEFS_DB_PASSWORD' "$TMP/missing.out" || {
  echo "missing-password error does not name the variable" >&2
  exit 1
}

env -i PATH="$TMP/bin:/usr/bin:/bin" POSTGRES_USER=postgres LAKEFS_DB_PASSWORD=test-password \
  PSQL_LOG="$TMP/psql.log" PSQL_STDIN="$TMP/psql.stdin" \
  sh "$TMP/10-lakefs.sh" > "$TMP/present.out" 2>&1
grep -q '^called$' "$TMP/psql.log"
grep -q "CREATE ROLE lakefs LOGIN PASSWORD 'test-password';" "$TMP/psql.stdin"
grep -q 'CREATE DATABASE lakefs OWNER lakefs;' "$TMP/psql.stdin"

echo 'postgres initdb tests: OK'
