#!/usr/bin/env bash
# CI (validate): the project's lakeFS repository name and its bucket are written in ONE place per environment,
# envs/<env>/lake/lake.env (modbus ADR-021). Anything else must read them (ConfigMap lake-repository, env
# LAKEFS_REPOSITORY / LAKE_BUCKET). A yearly rotation changes lake.env only; a name written by hand somewhere else would
# keep pointing at the old repository after the rotation, silently. This fails the build when that happens.
# Looked for: every value that a lake.env has ever had the shape of — "industrial-lake", "industrial-lake-<suffix>",
# and the bucket, as "s3://<bucket>" or "lake:<bucket>" (rclone) or Bucket="<bucket>" (boto3).
# Not looked in: lake.env itself, Markdown and HTML (documentation), and this script.
set -euo pipefail
cd "$(dirname "$0")/.."
buckets=$(sed -n 's/^LAKE_BUCKET=//p' envs/*/lake/lake.env | sort -u)
pattern='industrial-lake(-[a-z0-9]+)?([^a-z0-9-]|$)'
for b in $buckets; do pattern="$pattern|s3://$b([^a-z0-9-]|$)|lake:$b([^a-z0-9-]|$)|Bucket=\"$b\""; done
hits=$(git ls-files -z -co --exclude-standard | grep -zv -E '(^|/)lake\.env$|\.(md|html)$|^scripts/check-lake-name\.sh$|^docs/' \
  | xargs -0 grep -I -n -E "$pattern" 2>/dev/null || true)
if [ -n "$hits" ]; then
  echo "::error::lakeFS repository or bucket written by hand (use the ConfigMap lake-repository / envs/<env>/lake/lake.env):"
  echo "$hits"
  exit 1
fi
echo "lake name: only in $(ls envs/*/lake/lake.env | tr '\n' ' ')(buckets: $(echo "$buckets" | tr '\n' ' '))"
