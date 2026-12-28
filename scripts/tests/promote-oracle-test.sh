#!/usr/bin/env bash
# Offline tests for scripts/promote-oracle.sh: fake git and curl, no network, no real repository, no GitHub API.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
mkdir -p "$TMP/bin"
export FAKE_LOG="$TMP/calls.log"
SHA="0123456789abcdef0123456789abcdef01234567"
export FAKE_SHA="$SHA"

cat > "$TMP/bin/git" <<'SH'
#!/bin/sh
echo "git $*" >> "$FAKE_LOG"
case " $* " in
  *" fetch "*) exit 0 ;;
  *" rev-parse "*)
    case " $* " in
      *" --short "*) echo "$FAKE_SHA" | cut -c1-12 ;;
      *) echo "${FAKE_GIT_SHA:-$FAKE_SHA}" ;;
    esac
    exit 0 ;;
  *" merge-base "*) exit "${FAKE_MERGE_BASE_RC:-0}" ;;
  *" log "*) echo "abc1234 a commit"; exit 0 ;;
  *" push "*) exit 0 ;;
esac
exit 0
SH

cat > "$TMP/bin/curl" <<'PY'
#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write("curl " + " ".join(args) + "\n")
url = args[-1]
scenario = os.environ.get("FAKE_SCENARIO", "green")
sha = os.environ["FAKE_SHA"]

def run(rid, number, event, status, conclusion, created, head=None):
    return {"id": rid, "run_number": number, "event": event, "status": status, "conclusion": conclusion,
            "head_sha": head or sha, "created_at": created}

if "/workflows/validate.yml/runs" in url:
    if "head_sha=" + sha not in url:
        print("the runs query must be for the exact sha", file=sys.stderr); raise SystemExit(2)
    runs = {
        "green": [run(101, 5, "push", "completed", "success", "2026-01-05T10:00:00Z")],
        "schedule-only": [run(101, 5, "schedule", "completed", "success", "2026-01-05T10:00:00Z")],
        "older-green-latest-red": [run(102, 6, "push", "completed", "failure", "2026-01-06T10:00:00Z"),
                                   run(101, 5, "push", "completed", "success", "2026-01-05T10:00:00Z")],
        "running": [run(102, 6, "push", "in_progress", None, "2026-01-06T10:00:00Z"),
                    run(101, 5, "push", "completed", "success", "2026-01-05T10:00:00Z")],
        "no-validate-job": [run(101, 5, "push", "completed", "success", "2026-01-05T10:00:00Z")],
        "validate-job-red": [run(101, 5, "push", "completed", "success", "2026-01-05T10:00:00Z")],
        "newer-schedule": [run(103, 7, "schedule", "completed", "success", "2026-01-07T10:00:00Z"),
                           run(101, 5, "push", "completed", "success", "2026-01-05T10:00:00Z")],
        "wrong-sha": [run(101, 5, "push", "completed", "success", "2026-01-05T10:00:00Z", head="f" * 40)],
        "invalid-json": None,
    }[scenario]
    print("this is not json" if runs is None else json.dumps({"workflow_runs": runs}))
    raise SystemExit(0)
if "/runs/" in url and "/jobs" in url:
    jobs = {
        "no-validate-job": [{"name": "oci-ranges", "conclusion": "success"}],
        "validate-job-red": [{"name": "validate", "conclusion": "failure"}],
    }.get(scenario, [{"name": "validate", "conclusion": "success"}])
    print(json.dumps({"jobs": jobs}))
    raise SystemExit(0)
print(f"unexpected curl URL: {url}", file=sys.stderr)
raise SystemExit(2)
PY
chmod +x "$TMP/bin/git" "$TMP/bin/curl"

run_promote() {   # run_promote <scenario> [EXTRA_ENV=val ...]
  local scenario=$1; shift
  : > "$FAKE_LOG"
  set +e
  OUTPUT=$(PATH="$TMP/bin:$PATH" FAKE_LOG="$FAKE_LOG" FAKE_SCENARIO="$scenario" FAKE_SHA="$SHA" \
    env "$@" "$ROOT/scripts/promote-oracle.sh" 2>&1)
  RC=$?
  set -e
}
assert_rc() {
  [ "$RC" -eq "$1" ] || { echo "expected rc=$1, got $RC: $OUTPUT" >&2; exit 1; }
}
assert_output() {
  grep -F -- "$1" <<< "$OUTPUT" >/dev/null || { echo "missing '$1' in: $OUTPUT" >&2; exit 1; }
}
assert_pushed() {
  grep -F -- "git push origin $SHA:refs/heads/oracle" "$FAKE_LOG" >/dev/null \
    || { echo "expected a push of $SHA to oracle" >&2; exit 1; }
}
assert_not_pushed() {
  ! grep -F -- "git push" "$FAKE_LOG" >/dev/null || { echo "unexpected push in: $(cat "$FAKE_LOG")" >&2; exit 1; }
}

# green: latest push run completed success with a successful validate job -> promote
run_promote green; assert_rc 0
assert_output "CI green"
assert_pushed
grep -F -- "head_sha=$SHA" "$FAKE_LOG" >/dev/null || { echo "CI was not queried for the exact SHA" >&2; exit 1; }

# a schedule run (even green) never validates a commit: no push run -> refuse
run_promote schedule-only; assert_rc 1
assert_output "no push run"
assert_not_pushed

# an older green must not hide a newer red
run_promote older-green-latest-red; assert_rc 1
assert_output "an older green run does not count"
assert_not_pushed

# the latest push run still in progress -> refuse (wait)
run_promote running; assert_rc 1
assert_output "still in_progress"
assert_not_pushed

# run green but no validate job (a schedule-shaped run) -> refuse
run_promote no-validate-job; assert_rc 1
assert_output "no validate job"
assert_not_pushed

# run green but the validate job itself not successful -> refuse
run_promote validate-job-red; assert_rc 1
assert_output "validate job"
assert_not_pushed

# a NEWER schedule run next to a green push run is irrelevant: the push run is the relevant one -> promote
run_promote newer-schedule; assert_rc 0
assert_pushed

# a push run for a different head_sha does not count
run_promote wrong-sha; assert_rc 1
assert_output "no push run"
assert_not_pushed

# invalid JSON from the API -> refuse, never promote
run_promote invalid-json; assert_rc 1
assert_output "invalid JSON"
assert_not_pushed

# the ref must resolve to ONE exact 40-hex commit SHA
run_promote green FAKE_GIT_SHA=not-a-sha; assert_rc 1
assert_output "did not resolve to one exact commit SHA"
assert_not_pushed

echo "promote-oracle tests: OK"
