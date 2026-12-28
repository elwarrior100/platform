"""Prove the new copy and restore drill required before `lake-backup-prune.sh --retired`.

Inputs are the Object Storage listing, downloaded catalogs of the NEW copy, and a kept Kubernetes Job.
No object is modified. The caller still needs its normal explicit deletion confirmation.

The proof is bound to an EXPLICIT target, never to whatever KUBECONFIG happens to point at:
  --context <kube-context>   every kubectl call carries --context; the ambient KUBECONFIG current-context is ignored
  --cluster-uid <uid>        must equal the kube-system namespace UID on that context (identifies the cluster)
  --job-uid <uid>            must equal the drill Job's metadata.uid (the exact Job object, not just its name)
  --owner-uid <uid>          the Job must have an ownerReference with this UID (e.g. the ops CronJob that created
                             it); an ownerless or foreign Job is refused
"""
import argparse
import datetime as dt
import gzip
import json
from pathlib import Path
import re
import subprocess
import sys
import urllib.parse

UTC = dt.timezone.utc
STAMP = re.compile(r"^(\d{8}T\d{6})(?:\.txt\.gz)?$")
NAME = re.compile(r"^[a-z0-9][a-z0-9.-]{2,62}$")
CONTEXT = ""


def fail(message: str):
    raise SystemExit(f"REFUSED: {message}")


def kubectl(*args: str) -> str:
    """One kubectl call on the EXPLICIT context; the ambient current-context is never used."""
    try:
        return subprocess.check_output(["kubectl", "--context", CONTEXT, *args], text=True)
    except subprocess.CalledProcessError:
        fail(f"kubectl --context {CONTEXT} {' '.join(args)} failed")


def parse_time(value: str, label: str) -> dt.datetime:
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        fail(f"{label} has invalid timestamp {value!r}")
    if parsed.tzinfo is None:
        fail(f"{label} has naive timestamp {value!r}")
    return parsed.astimezone(UTC)


def catalog_time(path: Path) -> dt.datetime:
    match = STAMP.match(path.name)
    if not match:
        fail(f"catalog name has no UTC timestamp: {path.name}")
    return dt.datetime.strptime(match.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=UTC)


def job_log(job: str, container: str) -> str:
    return kubectl("-n", "ops", "logs", f"job/{job}", "-c", container)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("listing", help="Object Storage listing JSON (name, timeCreated, size rows)")
    parser.add_argument("catalog_dir", help="directory with the downloaded catalogs of the NEW copy")
    parser.add_argument("new_copy")
    parser.add_argument("repository")
    parser.add_argument("drill_job")
    parser.add_argument("--context", required=True, help="explicit kube-context of the target cluster")
    parser.add_argument("--cluster-uid", required=True, help="expected kube-system namespace UID of that cluster")
    parser.add_argument("--job-uid", required=True, help="expected metadata.uid of the drill Job")
    parser.add_argument("--owner-uid", required=True, help="expected ownerReference.uid of the drill Job")
    args = parser.parse_args()
    global CONTEXT
    CONTEXT = args.context
    listing, catalog_dir = args.listing, args.catalog_dir
    new_copy, repository, drill_job = args.new_copy, args.repository, args.drill_job
    if not NAME.match(new_copy) or not NAME.match(repository) or not NAME.match(drill_job):
        fail("new-copy, repository and drill-job must be simple lowercase Kubernetes/bucket names")

    # 1. Bind to the cluster: the context must be the cluster we mean, not whatever KUBECONFIG defaults to.
    cluster_uid = kubectl("get", "namespace", "kube-system", "-o", "jsonpath={.metadata.uid}").strip()
    if cluster_uid != args.cluster_uid:
        fail(f"context {CONTEXT} is cluster {cluster_uid or '(no UID)'}, not the expected {args.cluster_uid}: "
             f"refusing to prove against the wrong cluster")

    # 2. Bind to the exact Job and its owner: same name on another cluster, a recreated Job, or an ownerless
    #    hand-applied Job must not pass.
    try:
        job = json.loads(kubectl("-n", "ops", "get", "job", drill_job, "-o", "json"))
    except json.JSONDecodeError:
        fail(f"cannot read restore drill Job {drill_job} on context {CONTEXT}")
    job_uid = job.get("metadata", {}).get("uid", "")
    if job_uid != args.job_uid:
        fail(f"restore drill Job {drill_job} has UID {job_uid or '(none)'}, expected {args.job_uid}: "
             f"a different or recreated Job is not proof")
    owners = job.get("metadata", {}).get("ownerReferences") or []
    owner = next((o for o in owners if o.get("uid") == args.owner_uid), None)
    if owner is None:
        seen = ", ".join(f"{o.get('kind', '?')}/{o.get('name', '?')}={o.get('uid', '?')}" for o in owners) or "none"
        fail(f"restore drill Job {drill_job} has no ownerReference with UID {args.owner_uid} "
             f"(ownerless or foreign Job; owners found: {seen})")

    rows = json.load(open(listing))
    objects = {row[0]: row for row in rows}
    catalogs = sorted(Path(catalog_dir).glob("*.txt.gz"))
    if not catalogs:
        fail(f"new copy {new_copy} has no catalog")
    latest = catalogs[-1]
    catalog_time(latest)                       # the drill selects catalogs by this sortable name
    with gzip.open(latest, "rt") as stream:
        catalog_rows = [line.rstrip("\n").split("\t") for line in stream if "\t" in line]
    bundles = [row[1] for row in catalog_rows if len(row) >= 2 and row[1]]
    if not bundles:
        fail(f"new catalog {latest.name} is empty")
    prefix = "bundles/" if new_copy == "lake" else f"bundles/{new_copy}/"
    expected = {prefix + bundle for bundle in bundles}
    missing = sorted(expected - objects.keys())
    if missing:
        fail(f"new catalog {latest.name} references {len(missing)} missing bundles (first: {missing[0]})")
    fulls = sorted(name for name in expected if "-full" in Path(name).name)
    if not fulls:
        fail(f"new catalog {latest.name} has no complete full-bundle cycle")

    # The filename is the start of the backup, not proof of when the catalog became visible.
    # Use the Object Storage creation time and require a strictly later Job.
    catalog_prefix = "catalog/" if new_copy == "lake" else f"catalog/{new_copy}/"
    catalog_key = catalog_prefix + latest.name
    catalog_row = objects.get(catalog_key)
    if catalog_row is None or len(catalog_row) < 2:
        fail(f"new catalog {catalog_key} is absent from the Object Storage listing")
    proved_at = parse_time(catalog_row[1], f"catalog {catalog_key}")

    if job.get("status", {}).get("succeeded") != 1:
        fail(f"restore drill Job {drill_job} has not succeeded")
    created_text = job.get("metadata", {}).get("creationTimestamp", "")
    created = parse_time(created_text, f"restore drill {drill_job}")
    if created <= proved_at:
        fail(f"restore drill {drill_job} started at {created_text}, before new catalog {latest.name} "
             f"was uploaded at {catalog_row[1]} (or at the same instant)")

    restore_log = job_log(drill_job, "restore-objects")
    check_log = job_log(drill_job, "check")
    used_catalog = f"catalog {catalog_prefix.removeprefix('catalog/')}{latest.name}:"
    if not any(line.startswith(used_catalog) for line in restore_log.splitlines()):
        fail(f"restore drill {drill_job} did not use new catalog {catalog_key}")

    storage_lines = re.findall(rf"^{re.escape(repository)}: storage_namespace (\S+)$", check_log, re.MULTILINE)
    if len(storage_lines) != 1:
        fail(f"restore drill {drill_job} has no unique storage_namespace evidence for {repository}")
    storage = urllib.parse.urlparse(storage_lines[0])
    if storage.scheme != "s3" or storage.netloc != new_copy:
        fail(f"restore drill {drill_job} proved {repository} on {storage_lines[0]}, expected bucket {new_copy}")
    if not re.search(rf"^{re.escape(repository)}: main .*: OK$", check_log, re.MULTILINE):
        fail(f"restore drill {drill_job} has no successful main check for repository {repository}")
    if "LAKE RESTORE TEST OK" not in check_log:
        fail(f"restore drill {drill_job} did not finish with LAKE RESTORE TEST OK")
    print(f"proof OK: {new_copy}/{latest.name} uploaded {catalog_row[1]} has {len(fulls)} full bundle(s), "
          f"{len(expected)} referenced bundles present; drill {drill_job} (uid {job_uid}, owner "
          f"{owner.get('kind', '?')}/{owner.get('name', '?')}) on cluster {cluster_uid} used that catalog and "
          f"{repository} on {storage_lines[0]} at {created_text}")


if __name__ == "__main__":
    main()
