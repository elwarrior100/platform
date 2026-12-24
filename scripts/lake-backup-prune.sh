#!/usr/bin/env bash
# EXCEPTIONAL manual prune of the lake copy (Object Storage deletes bundles/catalogs after 9 days on its own, ADR-016) (Object Storage bucket platform-lake-backup), run BY A PERSON from the Mac with their
# own OCI identity: the VM may create and read there but never delete (ADR-013), and that stays so.
# The copy is in bundles (ADR-016): bundles/<time>-full[-NNN].tar.gz weekly, <time>-incr[-NNN].tar.gz nightly (NNN: part),
# and catalog/<time>.txt.gz. What can go:
#   - bundles and catalogs older than the SECOND newest full bundle that a catalog refers to (the last two monthly
#     cycles stay; a restore needs the newest full and what came after it), and never a bundle the newest catalog uses
#   - the legacy object-by-object copy (anything outside bundles/ and catalog/), once a full bundle is at least 7 days
#     old, i.e. the daily drill has restored from bundles for a week
# Every deletion is one Object Storage request (50,000 a month are free): it prints how many it would use, refuses more
# than --max at once, and is best run early in a month. Dry run by default; --apply asks you to type the count.
# With --apply, any delete error aborts immediately; a final listing (about one extra request per 1,000 objects) must
# prove that no candidate remains, otherwise the script exits non-zero.
# One copy per lake bucket (modbus ADR-021): the bucket "lake" at the top (bundles/<time>-..., catalog/<time>...), any
# other in bundles/<bucket>/ and catalog/<bucket>/. --copy says which one this run looks at (default: lake).
# --retired: that bucket is no longer copied (after a repository rotation, once the NEW copy has a full bundle in a
# catalog and the restore drill passed on it): ALL its bundles and catalogs go. Otherwise Object Storage deletes them
# itself 9 days after the rotation; this is only for when the transition must free space sooner (ADR-021 §5.2, 4).
# Usage: ./scripts/lake-backup-prune.sh [--apply] [--max N] [--copy <bucket>] [--retired]      (default N = 20000)
set -euo pipefail
APPLY=false; MAX=20000; COPY=lake; RETIRED=false
while [ $# -gt 0 ]; do
  case "$1" in
    --apply) APPLY=true ;; --max) MAX="${2:?number}"; shift ;; --copy) COPY="${2:?bucket}"; shift ;;
    --retired) RETIRED=true ;; *) echo "unknown option $1" >&2; exit 1 ;;
  esac
  shift
done
BUCKET=platform-lake-backup
TMP="$(mktemp -d)"; chmod 700 "$TMP"; trap 'rm -rf "$TMP"' EXIT
NS=$(oci os ns get --query data --raw-output)
echo "listing $BUCKET (about one request per 1000 objects)..."
oci os object list -ns "$NS" -bn "$BUCKET" --all --fields name,timeCreated,size \
  --query 'data[].[name,"time-created",size]' --output json > "$TMP/all.json"
# the catalogs say which bundles are really in use (one request each, a few dozen a month)
mkdir -p "$TMP/catalog"
# only the catalogs of the copy this run looks at (--copy), saved under their file name
python3 -c 'import json,sys; c=sys.argv[2]; d="catalog/" if c=="lake" else f"catalog/{c}/"
[print(n) for n, *_ in json.load(open(sys.argv[1])) if n.startswith(d) and "/" not in n[len(d):]]' "$TMP/all.json" "$COPY" \
  | while read -r c; do oci os object get -ns "$NS" -bn "$BUCKET" --name "$c" --file "$TMP/catalog/${c##*/}" >/dev/null; done
python3 - "$TMP/all.json" "$TMP/candidates.txt" "$MAX" "$TMP/catalog" "$COPY" "$RETIRED" <<'PY'
import datetime, gzip, json, os, sys
objs = json.load(open(sys.argv[1])); out, cap, catdir = sys.argv[2], int(sys.argv[3]), sys.argv[4]
copy, retired = sys.argv[5], sys.argv[6] == "true"
def copy_of(n):          # which bucket's copy an object belongs to (None: the legacy object-by-object copy)
    p = n.split("/")
    if p[0] not in ("bundles", "catalog"): return None
    return "lake" if len(p) == 2 else p[1]
everything = objs
sub = "" if copy == "lake" else copy + "/"
objs = [o for o in objs if copy_of(o[0]) in (copy, None)]
if retired:
    others = [o for o in everything if copy_of(o[0]) not in (copy, None) and o[0].startswith("catalog/")]
    if not others:
        print(f"REFUSED: --retired {copy}, but no other bucket has a catalog yet (the new copy must exist first)"); sys.exit(2)
catalogs = sorted(os.listdir(catdir))
refs = {c: {"bundles/" + sub + l.split("\t")[1] for l in gzip.open(os.path.join(catdir, c), "rt").read().splitlines() if "\t" in l}
        for c in catalogs}
in_use = refs[catalogs[-1]] if catalogs else set()          # what a restore today needs: never deleted
referenced = set().union(*refs.values()) if refs else set()
now = datetime.datetime.now(datetime.timezone.utc)
when = lambda t: datetime.datetime.fromisoformat(t.replace("Z", "+00:00"))
# only a full that some catalog refers to counts as a cycle (a full whose catalog upload failed does not)
# R8 (2026-12-23): group multi-part fulls by their timestamp stamp — fulls[-2] on individual objects could
# pick the second PART of the newest full (same stamp) instead of the previous CYCLE, pruning the newest full.
fulls_by_stamp = {}
for n, t, s in objs:
    if n.startswith("bundles/") and "-full" in n and n in referenced:
        st = n.split("/")[-1][:15]          # 20261201T030000 — same for all parts of one full
        fulls_by_stamp.setdefault(st, (n, when(t)))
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
[ "$APPLY" = true ] || { echo "dry run: run again with --apply to delete these $N objects"; exit 0; }
printf 'Delete %s objects from %s? Type the number to confirm: ' "$N" "$BUCKET"; read -r answer
[ "$answer" = "$N" ] || { echo "not confirmed; nothing deleted"; exit 1; }
deleted=0
while read -r name; do
  if ! oci os object delete -ns "$NS" -bn "$BUCKET" --object-name "$name" --force >/dev/null; then
    echo "ERROR: delete failed for $name; prune aborted after $deleted of $N objects" >&2
    exit 1
  fi
  deleted=$((deleted + 1))
done < "$TMP/candidates.txt"
[ "$deleted" -eq "$N" ] || { echo "ERROR: deleted $deleted of $N objects" >&2; exit 1; }

# A successful delete response is not enough: list again and prove that none of the candidates is still present.
oci os object list -ns "$NS" -bn "$BUCKET" --all --fields name --query 'data[].name' --output json > "$TMP/remaining.json"
python3 - "$TMP/candidates.txt" "$TMP/remaining.json" <<'PY'
import json, sys
candidates = {line.strip() for line in open(sys.argv[1]) if line.strip()}
remaining = set(json.load(open(sys.argv[2])))
left = sorted(candidates & remaining)
if left:
    print(f"ERROR: {len(left)} deleted candidates are still present", file=sys.stderr)
    for name in left[:10]:
        print(f"  {name}", file=sys.stderr)
    sys.exit(1)
print(f"verified: none of the {len(candidates)} candidates remains")
PY
echo "deleted $deleted of $N objects; final listing verified"
