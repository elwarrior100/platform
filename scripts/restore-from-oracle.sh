#!/usr/bin/env bash
# Downloads Oracle's newest backup into a folder on the Mac, in the layout restore-databases.sh and restore-buckets.sh
# read (modbus ADR-028, option C: the local cluster rebuilt from scratch with production's data):
#   <folder>/db/{globals.sql,<db>.dump}   the newest COMPLETE dump run (platform-backups, `_COMPLETE` written last)
#   <folder>/buckets/lake/<key>           the lake objects: the first catalog of platform-lake-backup written AFTER that
#                                         dump, and the bundles it lists, unpacked (ADR-016)
# Reads with the eso-reader key (~/.oci/eso-reader/config), which may read the two backup buckets only while the
# TEMPORARY policy exists (terraform/oracle/restore-drill.tf: restore_drill_enabled=true; set it back to false after).
# Refuses a dump older than 24 h (lifecycle rules delete them at 7 days; an old one means backups are not running):
# MAX_AGE_H=<hours> to accept older. Touches no cluster. The folder holds production data and password hashes:
# chmod 700, delete it after the drill.
#   ./scripts/restore-from-oracle.sh <folder>
set -euo pipefail
DIR="${1:?folder for the downloaded backup}"
# the current lake bucket (modbus ADR-021): its bundles and catalogs live under <bucket>/ unless it is the first one, "lake"
LAKE_BUCKET=$(sed -n 's/^LAKE_BUCKET=//p' "$(dirname "$0")/../envs/oracle/lake/lake.env"); if [ "$LAKE_BUCKET" = lake ]; then SUB=""; else SUB="$LAKE_BUCKET/"; fi
export OCI_CLI_CONFIG_FILE="${OCI_CLI_CONFIG_FILE:-$HOME/.oci/eso-reader/config}"
export OCI_CLI_SUPPRESS_FILE_PERMISSIONS_WARNING=True SUPPRESS_LABEL_WARNING=True
mkdir -p "$DIR/db" "$DIR/buckets/$LAKE_BUCKET" "$DIR/.bundles"; chmod 700 "$DIR"

# Values from the bucket are DATA: they reach Python through argv, never pasted into its code, and the run name must
# have the exact shape pg-backup writes (it is also used in paths below).
RUN=$(oci os object list -bn platform-backups --all --query 'data[].name' --output json \
  | python3 -c 'import json,sys; r=sorted(n.rsplit("/",1)[0] for n in json.load(sys.stdin) if n.endswith("/_COMPLETE")); print(r[-1] if r else "")')
[[ "$RUN" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}/[0-9]{6}$ ]] || { echo "no complete dump run with the expected name (got '$RUN')" >&2; exit 1; }
AGE_H=$(python3 -c 'import datetime as d,sys; t=d.datetime.strptime(sys.argv[1],"%Y-%m-%d/%H%M%S").replace(tzinfo=d.timezone.utc); print(int((d.datetime.now(d.timezone.utc)-t).total_seconds()//3600))' "$RUN")
echo "newest complete dump: $RUN (${AGE_H} h old)"
[ "$AGE_H" -le "${MAX_AGE_H:-24}" ] || { echo "refused: older than ${MAX_AGE_H:-24} h (are the backups running?)" >&2; exit 1; }
oci os object bulk-download -bn platform-backups --prefix "$RUN/" --download-dir "$DIR/.dl" --overwrite >/dev/null
mv "$DIR/.dl/$RUN"/* "$DIR/db/"; rm -rf "$DIR/.dl" "$DIR/db/_COMPLETE"
echo "databases: $(cd "$DIR/db" && ls ./*.dump | sed 's#^\./##; s#\.dump$##' | tr '\n' ' ')"

# the first lake catalog written after the dump (a lake copy is consistent with the lakeFS database it follows)
STAMP=$(echo "$RUN" | tr -d '/-')                       # 20261208023120
CAT=$(oci os object list -bn platform-lake-backup --prefix "catalog/$SUB" --all --query 'data[].name' --output json \
  | python3 -c 'import json,sys; p=sys.argv[2]; c=sorted(n for n in json.load(sys.stdin) if "/" not in n[len(p):] and n[len(p):][:15].replace("T","") > sys.argv[1][:14]); print(c[0] if c else "")' "$STAMP" "catalog/$SUB")
[ -n "$CAT" ] || { echo "no lake catalog after the dump $RUN" >&2; exit 1; }
oci os object get -bn platform-lake-backup --name "$CAT" --file "$DIR/.bundles/catalog.gz" >/dev/null
gunzip -c "$DIR/.bundles/catalog.gz" | cut -f2 | sort -u > "$DIR/.bundles/list"
echo "lake: $CAT, $(gunzip -c "$DIR/.bundles/catalog.gz" | wc -l | tr -d ' ') objects in $(wc -l < "$DIR/.bundles/list" | tr -d ' ') bundle(s)"
while read -r b; do
  oci os object get -bn platform-lake-backup --name "bundles/$SUB$b" --file "$DIR/.bundles/b.tgz" >/dev/null
  tar -xzf "$DIR/.bundles/b.tgz" -C "$DIR/buckets/$LAKE_BUCKET"; rm -f "$DIR/.bundles/b.tgz"
done < "$DIR/.bundles/list"
got=$(find "$DIR/buckets/$LAKE_BUCKET" -type f | wc -l | tr -d ' ')
want=$(gunzip -c "$DIR/.bundles/catalog.gz" | wc -l | tr -d ' ')
echo "lake objects unpacked: $got (catalog: $want)"
[ "$got" -ge "$want" ] || { echo "fewer objects than the catalog lists" >&2; exit 1; }
du -sh "$DIR"
