#!/usr/bin/env bash
# Exceptional manual INSPECTION of lake-copy prune candidates (Object Storage deletes bundles/catalogs after 9 days
# on its own, ADR-016; bucket platform-lake-backup). DRY RUN ONLY: --apply is REFUSED (see below).
# Why --apply is refused (confused deputy): the candidates are selected from object names, catalogs and timeCreated
# inside platform-lake-backup — a prefix the VM can WRITE (ADR-013 lets the VM create and read there but never
# delete; writing is exactly what makes the names untrustworthy). A forged catalog or object name would make the
# person's OCI identity delete whatever the VM-writable prefix claims, and timeCreated alone does not prove where
# an object came from. Until candidates carry authenticated provenance from OUTSIDE the VM-writable prefix (a signed
# catalog or an attestation anchored outside the bucket), this script will not delete; the OCI lifecycle rules
# (terraform/oracle/backups.tf) remain responsible for expiration.
# The copy is in bundles (ADR-016): bundles/<time>-full[-NNN].tar.gz weekly, <time>-incr[-NNN].tar.gz nightly (NNN: part),
# and catalog/<time>.txt.gz. What a prune would candidate:
#   - bundles and catalogs older than the SECOND newest full bundle that a catalog refers to (the last two monthly
#     cycles stay; a restore needs the newest full and what came after it), and never a bundle the newest catalog uses
#   - the legacy object-by-object copy (anything outside bundles/ and catalog/), once a full bundle is at least 7 days
#     old AND the same --new-copy/--repository/--drill-job proof has passed; age alone is not proof of a good drill
# Every deletion would be one Object Storage request (50,000 a month are free): it prints how many a run would use
# and refuses more than --max at once. With --apply refused there is nothing to confirm and no delete loop.
# One copy per lake bucket (modbus ADR-021): the bucket "lake" at the top (bundles/<time>-..., catalog/<time>...), any
# other in bundles/<bucket>/ and catalog/<bucket>/. --copy says which one this run looks at (default: lake).
# --retired: that bucket is no longer copied. It requires an explicit --copy and proof of the NEW destination:
#   --new-copy <bucket> --repository <new-repository> --drill-job <kept-ops-job>
#   --context <kube-context> --cluster-uid <uid> --job-uid <uid> --owner-uid <uid>
# The proof checks a complete full + all referenced bundles in the newest catalog and a successful drill of that
# repository started after that catalog, bound to the explicit cluster (kube-system namespace UID on --context) and
# to the exact Job (its UID and its ownerReference UID) — never to whatever KUBECONFIG happens to point at.
# Usage: ./scripts/lake-backup-prune.sh [--max N] [--copy <bucket>]
#        ./scripts/lake-backup-prune.sh --retired --copy <old> --new-copy <new> --repository <repo> --drill-job <job> \
#          --context <ctx> --cluster-uid <uid> --job-uid <uid> --owner-uid <uid>
set -euo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
APPLY=false; MAX=20000; COPY=lake; COPY_EXPLICIT=false; RETIRED=false
NEW_COPY=""; REPOSITORY=""; DRILL_JOB=""
PROOF_CONTEXT=""; PROOF_CLUSTER_UID=""; PROOF_JOB_UID=""; PROOF_OWNER_UID=""
while [ $# -gt 0 ]; do
  case "$1" in
    --apply) APPLY=true ;; --max) MAX="${2:?number}"; shift ;;
    --copy) COPY="${2:?bucket}"; COPY_EXPLICIT=true; shift ;;
    --new-copy) NEW_COPY="${2:?bucket}"; shift ;; --repository) REPOSITORY="${2:?repository}"; shift ;;
    --drill-job) DRILL_JOB="${2:?job}"; shift ;;
    --context) PROOF_CONTEXT="${2:?kube-context}"; shift ;;
    --cluster-uid) PROOF_CLUSTER_UID="${2:?uid}"; shift ;;
    --job-uid) PROOF_JOB_UID="${2:?uid}"; shift ;;
    --owner-uid) PROOF_OWNER_UID="${2:?uid}"; shift ;;
    --retired) RETIRED=true ;; *) echo "unknown option $1" >&2; exit 1 ;;
  esac
  shift
done
if [ "$APPLY" = true ]; then
  echo "REFUSED: --apply is disabled (confused deputy). Candidates are chosen from object names, catalogs and" >&2
  echo "timeCreated inside platform-lake-backup, a prefix the VM can WRITE (ADR-013: the VM may create/read but" >&2
  echo "never delete). A forged catalog or name would make your OCI identity delete what the VM-writable prefix" >&2
  echo "claims, and timeCreated alone proves no provenance. Until candidates carry authenticated provenance from" >&2
  echo "OUTSIDE the VM-writable prefix, deletion stays with the OCI lifecycle rules (terraform/oracle/backups.tf)," >&2
  echo "which expire bundles/catalogs after 9 days on their own. Dry run (without --apply) still lists candidates." >&2
  exit 2
fi
if [ "$RETIRED" = true ]; then
  [ "$COPY_EXPLICIT" = true ] || { echo "REFUSED: --retired requires an explicit --copy <old-bucket>" >&2; exit 2; }
  [ -n "$NEW_COPY" ] && [ -n "$REPOSITORY" ] && [ -n "$DRILL_JOB" ] || {
    echo "REFUSED: --retired requires --new-copy, --repository and --drill-job" >&2; exit 2; }
  [ "$NEW_COPY" != "$COPY" ] || { echo "REFUSED: new and retired copies must be different" >&2; exit 2; }
  [ -n "$PROOF_CONTEXT" ] && [ -n "$PROOF_CLUSTER_UID" ] && [ -n "$PROOF_JOB_UID" ] && [ -n "$PROOF_OWNER_UID" ] || {
    echo "REFUSED: --retired requires the proof bound to an explicit cluster and Job:" >&2
    echo "  --context <kube-context> --cluster-uid <uid> --job-uid <uid> --owner-uid <uid>" >&2
    echo "  (cluster-uid: kubectl --context <ctx> get namespace kube-system -o jsonpath='{.metadata.uid}';" >&2
    echo "   job-uid/owner-uid: kubectl --context <ctx> -n ops get job <job> -o jsonpath='{.metadata.uid} {.metadata.ownerReferences[0].uid}')" >&2
    exit 2; }
fi
BUCKET=platform-lake-backup
TMP="$(mktemp -d)"; chmod 700 "$TMP"; trap 'rm -rf "$TMP"' EXIT
NS=$(oci os ns get --query data --raw-output)
echo "listing $BUCKET (about one request per 1000 objects)..."
oci os object list -ns "$NS" -bn "$BUCKET" --all --fields name,timeCreated,size \
  --query 'data[].[name,"time-created",size]' --output json > "$TMP/all.json"
# Candidates and catalogs are transported in line-based files. Refuse ambiguous names before any get/delete:
# leading/trailing whitespace or control characters could otherwise change the key read back from those files.
python3 - "$TMP/all.json" <<'PY'
import json, sys
objects = json.load(open(sys.argv[1]))
unsafe = [row[0] for row in objects if not isinstance(row[0], str) or not row[0]
          or row[0] != row[0].strip()
          or any(ord(c) < 32 or ord(c) == 127 or c in "\x85\u2028\u2029" for c in row[0])]
if unsafe:
    print(f"REFUSED: {len(unsafe)} object names are unsafe for line-based prune (first: {unsafe[0]!r})",
          file=sys.stderr)
    sys.exit(2)
PY
# the catalogs say which bundles are really in use (one request each, a few dozen a month)
mkdir -p "$TMP/catalog"
# only the catalogs of the copy this run looks at (--copy), saved under their file name
python3 -c 'import json,sys; c=sys.argv[2]; d="catalog/" if c=="lake" else f"catalog/{c}/"
[print(n) for n, *_ in json.load(open(sys.argv[1])) if n.startswith(d) and "/" not in n[len(d):]]' "$TMP/all.json" "$COPY" \
  | while read -r c; do oci os object get -ns "$NS" -bn "$BUCKET" --name "$c" --file "$TMP/catalog/${c##*/}" >/dev/null; done
LEGACY_PRESENT=$(python3 -c 'import json,sys
objects = json.load(open(sys.argv[1]))
legacy = any(n.split("/")[0] not in ("bundles", "catalog") for n, *_ in objects)
# Only the normal lake copy cleans legacy objects; an unrelated legacy key must not block --copy other.
print("yes" if sys.argv[2] == "lake" and sys.argv[3] != "true" and legacy else "no")' \
  "$TMP/all.json" "$COPY" "$RETIRED")
PROOF_REQUIRED=false
[ "$RETIRED" = true ] && PROOF_REQUIRED=true
if [ "$LEGACY_PRESENT" = yes ]; then
  PROOF_REQUIRED=true
  [ -n "$NEW_COPY" ] && [ -n "$REPOSITORY" ] && [ -n "$DRILL_JOB" ] || {
    echo "REFUSED: legacy objects need proof too; supply --new-copy, --repository and --drill-job" >&2; exit 2; }
  if [ "$RETIRED" != true ] && [ "$NEW_COPY" != "$COPY" ]; then
    echo "REFUSED: legacy cleanup proof must be for the same copy being cleaned (--new-copy $COPY)" >&2; exit 2
  fi
fi
if [ "$PROOF_REQUIRED" = true ]; then
  [ -n "$PROOF_CONTEXT" ] && [ -n "$PROOF_CLUSTER_UID" ] && [ -n "$PROOF_JOB_UID" ] && [ -n "$PROOF_OWNER_UID" ] || {
    echo "REFUSED: the prune proof must be bound to an explicit cluster and Job; supply --context, --cluster-uid," >&2
    echo "  --job-uid and --owner-uid (see the usage header)" >&2; exit 2; }
  mkdir -p "$TMP/proof-catalog"
  python3 -c 'import json,sys; c=sys.argv[2]; d="catalog/" if c=="lake" else f"catalog/{c}/"
[print(n) for n, *_ in json.load(open(sys.argv[1])) if n.startswith(d) and "/" not in n[len(d):]]' "$TMP/all.json" "$NEW_COPY" \
    | while read -r c; do oci os object get -ns "$NS" -bn "$BUCKET" --name "$c" --file "$TMP/proof-catalog/${c##*/}" >/dev/null; done
  python3 "$SCRIPT_DIR/lake_prune_proof.py" "$TMP/all.json" "$TMP/proof-catalog" "$NEW_COPY" "$REPOSITORY" "$DRILL_JOB" \
    --context "$PROOF_CONTEXT" --cluster-uid "$PROOF_CLUSTER_UID" --job-uid "$PROOF_JOB_UID" --owner-uid "$PROOF_OWNER_UID"
fi
python3 - "$TMP/all.json" "$TMP/candidates.txt" "$MAX" "$TMP/catalog" "$COPY" "$RETIRED" <<'PY'
import datetime, gzip, json, os, sys
objs = json.load(open(sys.argv[1])); out, cap, catdir = sys.argv[2], int(sys.argv[3]), sys.argv[4]
copy, retired = sys.argv[5], sys.argv[6] == "true"
def copy_of(n):          # which bucket's copy an object belongs to (None: the legacy object-by-object copy)
    p = n.split("/")
    if p[0] not in ("bundles", "catalog"): return None
    return "lake" if len(p) == 2 else p[1]
sub = "" if copy == "lake" else copy + "/"
objs = [o for o in objs if copy_of(o[0]) in (copy, None)]
# For --retired, lake_prune_proof.py has already proved the NEW copy and its drill before candidates are built.
catalogs = sorted(os.listdir(catdir))
refs = {c: {"bundles/" + sub + l.split("\t")[1] for l in gzip.open(os.path.join(catdir, c), "rt").read().splitlines() if "\t" in l}
        for c in catalogs}
in_use = refs[catalogs[-1]] if catalogs else set()          # what a restore today needs: never deleted
referenced = set().union(*refs.values()) if refs else set()
now = datetime.datetime.now(datetime.timezone.utc)
def cycle_when(stamp):
    return datetime.datetime.strptime(stamp, "%Y%m%dT%H%M%S").replace(tzinfo=datetime.timezone.utc)
# only a full that some catalog refers to counts as a cycle (a full whose catalog upload failed does not)
# R8 (2026-12-23): group multi-part fulls by their timestamp stamp — fulls[-2] on individual objects could
# pick the second PART of the newest full (same stamp) instead of the previous CYCLE, pruning the newest full.
fulls_by_stamp = {}
for n, t, s in objs:
    if n.startswith("bundles/") and "-full" in n and n in referenced:
        st = n.split("/")[-1][:15]          # 20261201T030000 — same for all parts of one full
        fulls_by_stamp.setdefault(st, (n, cycle_when(st)))
fulls = sorted(fulls_by_stamp.values(), key=lambda x: x[1])   # one entry per full CYCLE, oldest first
stamp = lambda n: n.split("/")[-1][:15]                    # 20261201T030000
cand, reasons = [], {}
if retired:                                                # the whole copy of a bucket that is no longer copied
    cand = [(n, s) for n, t, s in objs if copy_of(n) == copy]
    reasons = {n: f"copy of the retired bucket {copy}" for n, _ in cand}
elif len(fulls) >= 2:                                        # keep from the second newest full onwards
    keep_from = stamp(fulls[-2][0])
    for n, t, s in objs:
        if (n.startswith("bundles/") or n.startswith("catalog/")) and stamp(n) < keep_from and n not in in_use:
            cand.append((n, s)); reasons[n] = "older than the previous full cycle"
legacy = [] if retired or copy != "lake" else [(n, s) for n, t, s in objs if not n.startswith(("bundles/", "catalog/"))]
if legacy:
    if fulls and (now - fulls[-1][1]).days >= 7:
        cand += legacy; reasons.update({n: "legacy object-by-object copy" for n, _ in legacy})
    else:
        print(f"legacy object-by-object copy: {len(legacy)} objects kept until a full bundle is 7 days old")
size = sum(s for _, s in cand) / 1e6
print(f"bucket: {len(objs)} objects, {sum(s for *_, s in objs) / 1e6:.0f} MB | full bundles in a catalog: {len(fulls)} | "
      f"bundles the newest catalog needs: {len(in_use)}")
print(f"candidates: {len(cand)} objects, {size:.0f} MB -> about {len(cand)} delete requests (50,000 free a month)")
if len(cand) > 1500:
    print("  note: over 1,500 in a day trips the objectstorage_requests_high alarm: expected for this run, not a fault")
for r in sorted(set(reasons.values())):
    print(f"  {sum(1 for v in reasons.values() if v == r)}: {r}")
if len(cand) > cap:
    print(f"REFUSED: more than --max {cap} deletions in one run (raise --max, ideally early in a month)"); sys.exit(2)
open(out, "w").write("".join(n + "\n" for n, _ in cand))
PY
N=$(wc -l < "$TMP/candidates.txt" | tr -d ' ')
[ "$N" -gt 0 ] || { echo "nothing to prune"; exit 0; }
head -3 "$TMP/candidates.txt" | sed 's/^/  e.g. /'
echo "dry run: $N objects would be candidates, but --apply is REFUSED (see the header: no authenticated provenance"
echo "outside the VM-writable prefix yet). The OCI lifecycle rules expire them on their own (9 days, ADR-016)."
