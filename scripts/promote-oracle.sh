#!/usr/bin/env bash
# Promotes a tested commit to the Oracle cluster: fast-forwards the "oracle" branch to it (default: main).
# Argo CD on Oracle follows that branch (envs/oracle/apps). Refuses anything that is not a fast-forward on main
# with exact-SHA CI proof; Git ancestry alone does NOT prove local deployment or application health.
# Usage: ./scripts/promote-oracle.sh [commit]
set -euo pipefail
cd "$(dirname "$0")/.."
REF="${1:-main}"
git fetch -q origin
# a branch name resolves on origin; a commit SHA resolves as itself (--verify: no output when it does not resolve)
SHA="$(git rev-parse -q --verify "origin/$REF^{commit}" || git rev-parse --verify "$REF^{commit}")"
# the promotion and the CI proof must be for ONE exact commit, never a moving ref
[[ "$SHA" =~ ^[0-9a-f]{40}$ ]] || { echo "refused: '$REF' did not resolve to one exact commit SHA" >&2; exit 1; }
git merge-base --is-ancestor origin/oracle "$SHA" || { echo "refused: $SHA is not ahead of oracle (not a fast-forward)" >&2; exit 1; }
# Require Git ancestry on origin/main. This is not evidence that the local cluster deployed the SHA or is healthy.
git merge-base --is-ancestor "$SHA" origin/main || { echo "refused: $SHA is not on origin/main" >&2; exit 1; }
# Only commits whose CI (validate.yml) passed on the EXACT sha, on a PUSH event (a schedule run never runs the
# validate job), in the MOST RECENT push run (an older green must not hide a newer red or a run still in
# progress), with the validate job itself successful. Public repository: the GitHub API needs no token.
# Break glass (CI itself broken, fix urgent): PROMOTE_SKIP_CI=1.
if [ "${PROMOTE_SKIP_CI:-0}" = 1 ]; then
  echo "WARNING: PROMOTE_SKIP_CI=1, promoting without a green CI" >&2
else
  API="https://api.github.com/repos/elwarrior100/platform/actions"
  RUNS=$(curl -fsS "$API/workflows/validate.yml/runs?head_sha=$SHA&per_page=100") \
    || { echo "refused: could not read the validate.yml runs of $SHA from GitHub" >&2; exit 1; }
  RUN_ID=$(printf '%s' "$RUNS" | python3 -c '
import json, sys
sha = sys.argv[1]
try:
    runs = json.load(sys.stdin).get("workflow_runs") or []
except ValueError:
    sys.exit("refused: GitHub returned invalid JSON for the validate.yml runs of " + sha[:12])
push = [r for r in runs if r.get("event") == "push" and r.get("head_sha") == sha]
if not push:
    sys.exit("refused: no push run of validate.yml for " + sha[:12]
             + " (a schedule or dispatch run does not validate a commit)")
latest = max(push, key=lambda r: (r.get("run_number") or 0, r.get("created_at") or ""))
if latest.get("status") != "completed":
    sys.exit("refused: the latest push run of validate.yml for " + sha[:12] + " is still "
             + str(latest.get("status")) + " (wait for it)")
if latest.get("conclusion") != "success":
    sys.exit("refused: the latest push run of validate.yml for " + sha[:12] + " concluded "
             + repr(latest.get("conclusion")) + ", not success (an older green run does not count)")
print(latest["id"])
' "$SHA") || exit 1
  JOBS=$(curl -fsS "$API/runs/$RUN_ID/jobs?per_page=100") \
    || { echo "refused: could not read the jobs of validate.yml run $RUN_ID from GitHub" >&2; exit 1; }
  printf '%s' "$JOBS" | python3 -c '
import json, sys
sha = sys.argv[1]
try:
    jobs = json.load(sys.stdin).get("jobs") or []
except ValueError:
    sys.exit("refused: GitHub returned invalid JSON for the jobs of the validate.yml run")
validate = [j for j in jobs if j.get("name") == "validate"]
if not validate:
    sys.exit("refused: the latest push run for " + sha[:12]
             + " has no validate job (only a push/pull_request run has one; a schedule run only has oci-ranges)")
for job in validate:
    if job.get("conclusion") != "success":
        sys.exit("refused: the validate job of the latest push run for " + sha[:12] + " concluded "
                 + repr(job.get("conclusion")) + ", not success")
print("CI green for " + sha[:12] + " (latest push run, validate job successful)")
' "$SHA" || exit 1
fi
echo "oracle: $(git rev-parse --short origin/oracle) -> $(git rev-parse --short "$SHA")"
git log --oneline "origin/oracle..$SHA"
git push origin "$SHA:refs/heads/oracle"
