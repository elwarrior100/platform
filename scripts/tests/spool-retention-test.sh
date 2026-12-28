#!/usr/bin/env bash
# Spool-retention contract tests for projects/modbus/k8s/ingest/spool-retention.yaml. Three layers, no cluster:
#   1. static greps: the quarantine parity strings must be exactly as reviewed;
#   2. behavioral (always): the retention POLICY is extracted from the manifest SQL (states, intervals, the
#      keep-newest GROUP BY) and evaluated against fixture rows in python3 (stdlib only) — a manifest edit that
#      changes the policy changes the outcomes and fails here;
#   3. behavioral (when a local PostgreSQL server is found): the manifest SQL is executed VERBATIM against a
#      throwaway socket-only local instance (never the platform database) with the same fixtures and the surviving
#      rows are asserted. Without server binaries this layer prints an explicit SKIP — it does not pretend.
# Limitation, explicit: layer 3 needs local initdb/pg_ctl/postgres binaries; layer 2 evaluates the extracted
# policy, it does not execute SQL. Neither touches a cluster, the platform database or the cloud.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
FILE="${SPOOL_RETENTION_FILE:-$ROOT/projects/modbus/k8s/ingest/spool-retention.yaml}"

# ---- layer 1: static contract (quarantined batches follow the same 30-day retention as rejected) ----
[ "$(grep -c "b.state IN ('rejected', 'quarantined')" "$FILE")" -eq 1 ] || {
  echo "events cleanup must include quarantined" >&2; exit 1; }
grep -F "WHERE b.state IN ('exported', 'rejected', 'quarantined')" "$FILE" >/dev/null
if grep -F "b.state = 'rejected'" "$FILE" >/dev/null; then
  echo "a rejected-only filter must not remain (quarantined would lose its 30-day retention)" >&2; exit 1
fi

# ---- the manifest SQL, verbatim (between the psql heredoc markers) ----
SQL=$(awk '/<<.SQL./ {flag=1; next} flag && /^[[:space:]]*SQL[[:space:]]*$/ {flag=0} flag' "$FILE")
[ -n "$SQL" ] || { echo "could not extract the SQL heredoc from $FILE" >&2; exit 1; }

# Fixture outcomes, shared by layers 2 and 3 (seq / batch_id):
#   deleted events : 1 (exported 10d, superseded in its sensor group), 3 (quarantined 40d),
#                    7 (rejected 40d), 10 (rejected 40d), 12 (exported 10d, superseded)
#   kept events    : 2,4,6,8,9,11,13 (newest of their sensor group) and 5 (pending batch, 100d old: never touched)
#   deleted batches: G (exported, lost its last event), J (exported, empty)
#   kept batches    : A,B,D,E,F,H (still have events), C,I (pending: never deleted, even empty)
EXPECTED_DELETED_EVENTS="1,3,7,10,12"
EXPECTED_SURVIVING_EVENTS="2,4,5,6,8,9,11,13"
EXPECTED_DELETED_BATCHES="G,J"
EXPECTED_SURVIVING_BATCHES="A,B,C,D,E,F,H,I"

# ---- layer 2: python evaluation of the policy extracted from the manifest SQL ----
python3 - "$SQL" "$EXPECTED_DELETED_EVENTS" "$EXPECTED_DELETED_BATCHES" <<'PY'
import re
import sys

sql, expected_deleted_events, expected_deleted_batches = sys.argv[1], sys.argv[2], sys.argv[3]

def states_of(statement):
    single = re.search(r"b\.state = '([a-z]+)'", statement)
    if single:
        return {single.group(1)}
    listed = re.search(r"b\.state IN \(([^)]*)\)", statement)
    assert listed, f"no state filter found in: {statement}"
    return {s.strip().strip("'") for s in listed.group(1).split(",")}

def days_of(statement):
    match = re.search(r"interval '(\d+) days'", statement)
    assert match, f"no retention interval found in: {statement}"
    return int(match.group(1))

keep_match = re.search(r"CREATE TEMP TABLE keep AS SELECT max\(seq\).*?GROUP BY ([a-zA-Z0-9_, ]+)", sql, re.S)
assert keep_match, "the keep-newest temp table is missing"
keep_columns = [c.strip() for c in keep_match.group(1).split(",")]
assert keep_columns == ["source", "opcua_node_id"], f"unexpected keep-newest grouping: {keep_columns}"

event_deletes = re.findall(r"DELETE FROM events.*?;", sql, re.S)
assert len(event_deletes) == 2, f"expected 2 event DELETEs, found {len(event_deletes)}"
policy = [(states_of(s), days_of(s)) for s in event_deletes]
batch_delete = re.search(r"DELETE FROM batches.*?;", sql, re.S)
assert batch_delete, "the batches DELETE is missing"
batch_states = states_of(batch_delete.group(0))
assert "days" not in batch_delete.group(0), "the batches DELETE must not be age-based"

# Same fixtures as layer 3: (seq, batch, source, node, age_in_days)
BATCHES = {"A": "exported", "B": "quarantined", "C": "pending", "D": "rejected", "E": "exported",
           "F": "rejected", "G": "exported", "H": "exported", "I": "pending", "J": "exported"}
EVENTS = [
    (1, "A", "S1", "N1", 10), (2, "A", "S1", "N1", 3),
    (3, "B", "S2", "N2", 40), (4, "B", "S2", "N2", 5),
    (5, "C", "S4", "N4", 100), (6, "C", "S4", "N4", 100),
    (7, "D", "S5", "N5", 40), (8, "D", "S5", "N5", 40),
    (9, "E", "S6", "N6", 10),
    (10, "F", "S7", "N7", 40), (11, "F", "S7", "N7", 40),
    (12, "G", "S8", "N8", 10), (13, "H", "S8", "N8", 1),
]

keep_seq = {}
for seq, _, source, node, _ in EVENTS:
    key = (source, node)
    keep_seq[key] = max(keep_seq.get(key, 0), seq)
protected = set(keep_seq.values())

deleted = set()
for seq, batch, _, _, age in EVENTS:
    if seq in protected:
        continue                                    # e.seq NOT IN (SELECT seq FROM keep)
    state = BATCHES[batch]
    for states, days in policy:
        if state in states and age > days:          # e.ingest_ts < now - interval
            deleted.add(seq)
            break

surviving = [e for e in EVENTS if e[0] not in deleted]
deleted_batches = {b for b, state in BATCHES.items()
                   if state in batch_states and not any(e[1] == b for e in surviving)}

got_events = ",".join(str(s) for s in sorted(deleted))
got_batches = ",".join(sorted(deleted_batches))
assert got_events == expected_deleted_events, f"policy evaluation deleted events {got_events}, expected {expected_deleted_events}"
assert got_batches == expected_deleted_batches, f"policy evaluation deleted batches {got_batches}, expected {expected_deleted_batches}"
print(f"layer 2 (python policy evaluation): OK — deleted events {got_events}, batches {got_batches}")
PY

# ---- layer 3: execute the manifest SQL verbatim on a throwaway local PostgreSQL (socket-only) ----
PGBIN=""
for d in /opt/homebrew/opt/postgresql@*/bin /usr/lib/postgresql/*/bin /usr/pgsql-*/bin \
         "$(dirname "$(command -v postgres 2>/dev/null || echo /nonexistent/postgres)")"; do
  if [ -x "$d/initdb" ] && [ -x "$d/pg_ctl" ] && [ -x "$d/postgres" ]; then PGBIN=$d; break; fi
done

if [ -z "$PGBIN" ]; then
  echo "SKIP layer 3: no local PostgreSQL server binaries (initdb/pg_ctl/postgres) found — the manifest SQL was"
  echo "  NOT executed against a real database. Layer 2 still ran. Install postgresql locally to enable this layer."
else
  PGTMP=$(mktemp -d)
  PGPORT=$((54000 + $$ % 1000))
  "$PGBIN/initdb" -D "$PGTMP/data" -U postgres --auth=trust --no-locale -E UTF8 >/dev/null
  "$PGBIN/pg_ctl" -D "$PGTMP/data" -o "-k $PGTMP -c listen_addresses='' -p $PGPORT" -w -l "$PGTMP/log" start >/dev/null
  psql -h "$PGTMP" -p "$PGPORT" -U postgres -d postgres -v ON_ERROR_STOP=1 -q <<'FIXTURES'
CREATE TABLE batches (batch_id text PRIMARY KEY, state text NOT NULL);
CREATE TABLE events (seq bigint PRIMARY KEY, batch_id text NOT NULL REFERENCES batches(batch_id),
                     source text NOT NULL, opcua_node_id text NOT NULL, ingest_ts bigint NOT NULL);
INSERT INTO batches VALUES ('A','exported'),('B','quarantined'),('C','pending'),('D','rejected'),('E','exported'),
                            ('F','rejected'),('G','exported'),('H','exported'),('I','pending'),('J','exported');
INSERT INTO events SELECT seq, batch, source, node,
       (extract(epoch from now() - make_interval(days => age)) * 1000000)::bigint
FROM (VALUES (1,'A','S1','N1',10), (2,'A','S1','N1',3), (3,'B','S2','N2',40), (4,'B','S2','N2',5),
             (5,'C','S4','N4',100), (6,'C','S4','N4',100), (7,'D','S5','N5',40), (8,'D','S5','N5',40),
             (9,'E','S6','N6',10), (10,'F','S7','N7',40), (11,'F','S7','N7',40), (12,'G','S8','N8',10),
             (13,'H','S8','N8',1))
     AS v(seq, batch, source, node, age);
FIXTURES
  printf '%s\n' "$SQL" > "$PGTMP/manifest.sql"
  psql -h "$PGTMP" -p "$PGPORT" -U postgres -d postgres -v ON_ERROR_STOP=1 -q -f "$PGTMP/manifest.sql" >/dev/null
  SURVIVING_EVENTS=$(psql -h "$PGTMP" -p "$PGPORT" -U postgres -d postgres -t -A \
    -c "SELECT string_agg(seq::text, ',' ORDER BY seq) FROM events")
  SURVIVING_BATCHES=$(psql -h "$PGTMP" -p "$PGPORT" -U postgres -d postgres -t -A \
    -c "SELECT string_agg(batch_id, ',' ORDER BY batch_id) FROM batches")
  "$PGBIN/pg_ctl" -D "$PGTMP/data" -w stop >/dev/null
  rm -rf "$PGTMP"
  [ "$SURVIVING_EVENTS" = "$EXPECTED_SURVIVING_EVENTS" ] || {
    echo "manifest SQL left events [$SURVIVING_EVENTS], expected [$EXPECTED_SURVIVING_EVENTS]" >&2; exit 1; }
  [ "$SURVIVING_BATCHES" = "$EXPECTED_SURVIVING_BATCHES" ] || {
    echo "manifest SQL left batches [$SURVIVING_BATCHES], expected [$EXPECTED_SURVIVING_BATCHES]" >&2; exit 1; }
  echo "layer 3 (manifest SQL on throwaway local PostgreSQL): OK — surviving events [$SURVIVING_EVENTS], batches [$SURVIVING_BATCHES]"
fi

echo "spool-retention quarantine test: OK"
