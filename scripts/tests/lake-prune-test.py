#!/usr/bin/env python3
"""Offline regression tests for lake_prune_proof.py and lake-backup-prune.sh safety gates."""
import gzip
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]
PROOF = ROOT / "scripts/lake_prune_proof.py"
PRUNE = ROOT / "scripts/lake-backup-prune.sh"

CLUSTER_UID = "cluster-uid-123"
JOB_UID = "job-uid-123"
OWNER_UID = "owner-uid-123"
BINDING = ["--context", "fake-ctx", "--cluster-uid", CLUSTER_UID, "--job-uid", JOB_UID, "--owner-uid", OWNER_UID]


def write_catalog(path: Path, bundles):
    with gzip.open(path, "wt") as stream:
        for index, bundle in enumerate(bundles):
            stream.write(f"key/{index}\t{bundle}\n")


def main():
    with tempfile.TemporaryDirectory() as temporary:
        tmp = Path(temporary)
        bin_dir = tmp / "bin"
        bin_dir.mkdir()
        kubectl = bin_dir / "kubectl"
        kubectl.write_text("""#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
if args[:1] == ["--context"]:
    args = args[2:]                      # the proof always passes an explicit context; the fake ignores it
if "get" in args and "namespace" in args:
    print(os.environ.get("FAKE_CLUSTER_UID", "cluster-uid-123"))
elif "get" in args and "job" in args:
    job = {"metadata": {"creationTimestamp": os.environ.get("FAKE_CREATED", "2026-01-03T00:00:00Z"),
                        "uid": os.environ.get("FAKE_JOB_UID", "job-uid-123")},
           "status": {"succeeded": int(os.environ.get("FAKE_SUCCEEDED", "1"))}}
    owner = os.environ.get("FAKE_OWNER_UID", "owner-uid-123")
    if owner:
        job["metadata"]["ownerReferences"] = [{"kind": "CronJob", "name": "lake-restore-drill",
                                               "uid": owner, "controller": True}]
    print(json.dumps(job))
elif "logs" in args:
    repo = os.environ.get("FAKE_REPO", "new-repo")
    result = os.environ.get("FAKE_RESULT", "OK")
    if "restore-objects" in args:
        catalog = os.environ.get("FAKE_CATALOG", "new/20260102T030000.txt.gz")
        print(f"catalog {catalog}: 3 bundle(s)")
    else:
        storage = os.environ.get("FAKE_STORAGE", "s3://new")
        print(f"{repo}: storage_namespace {storage}")
        print(f"{repo}: main abc (123), 3 objects: 3 MD5 equal, 0 wrong or missing: {result}")
        print("LAKE RESTORE TEST " + result)
else:
    raise SystemExit(2)
""")
        kubectl.chmod(0o755)
        oci = bin_dir / "oci"
        oci.write_text("""#!/usr/bin/env python3
import json, os, sys
with open(os.environ["FAKE_OCI_LOG"], "a") as log:
    log.write(" ".join(sys.argv[1:]) + "\\n")
args = sys.argv[1:]
if args[:2] == ["os", "ns"]:
    print("fake-ns")
elif "list" in args:
    print(json.dumps(json.load(open(os.environ["FAKE_OBJECTS"]))))
elif "get" in args:
    raise SystemExit(1)
elif "delete" in args:
    raise SystemExit(99)
""")
        oci.chmod(0o755)
        env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", FAKE_OCI_LOG=str(tmp / "oci.log"))

        full1 = "20260101T030000-full-001.tar.gz"
        full2 = "20260101T030000-full-002.tar.gz"
        incr = "20260102T030000-incr-001.tar.gz"
        bundles = [full1, full2, incr]
        objects = [[f"bundles/new/{bundle}", "2026-01-02T03:00:00Z", 1] for bundle in bundles]
        objects += [["catalog/new/20260102T030000.txt.gz", "2026-01-02T03:00:00Z", 1]]
        listing = tmp / "all.json"
        listing.write_text(json.dumps(objects))
        catalogs = tmp / "catalogs"
        catalogs.mkdir()
        catalog = catalogs / "20260102T030000.txt.gz"
        write_catalog(catalog, bundles)
        base_cmd = (["python3", str(PROOF), str(listing), str(catalogs), "new", "new-repo",
                     "lake-drill-20260103-000000"] + BINDING)

        def run_proof(env=None, cmd=None):
            return subprocess.run(cmd or base_cmd, text=True, capture_output=True, env=dict(env or env_base))

        env_base = dict(env)
        result = run_proof()
        assert result.returncode == 0, result.stderr
        assert "proof OK" in result.stdout

        # The proof is bound to the explicit cluster: a Job read on another cluster is refused.
        result = run_proof(dict(env_base, FAKE_CLUSTER_UID="another-cluster-uid"))
        assert result.returncode != 0 and "wrong cluster" in result.stderr, result.stderr
        # ... and to the exact Job object (UID), not merely its name.
        result = run_proof(dict(env_base, FAKE_JOB_UID="recreated-job-uid"))
        assert result.returncode != 0 and "recreated" in result.stderr, result.stderr
        # ... and to its owner: an ownerless hand-applied Job, or a foreign owner, is refused.
        result = run_proof(dict(env_base, FAKE_OWNER_UID=""))
        assert result.returncode != 0 and "no ownerReference" in result.stderr, result.stderr
        result = run_proof(dict(env_base, FAKE_OWNER_UID="foreign-owner-uid"))
        assert result.returncode != 0 and "no ownerReference" in result.stderr, result.stderr
        # The binding options are required, not inherited from the ambient KUBECONFIG.
        result = run_proof(cmd=[c for c in base_cmd if c not in ("--cluster-uid", CLUSTER_UID)])
        assert result.returncode == 2, result.stderr

        # A catalog without a referenced full is not enough.
        write_catalog(catalog, [incr])
        result = run_proof()
        assert result.returncode != 0 and "no complete full-bundle cycle" in result.stderr
        write_catalog(catalog, bundles)

        # Every part referenced by the catalog must exist.
        listing.write_text(json.dumps(objects[:-2]))  # removes the incremental bundle (and the catalog list entry)
        result = run_proof()
        assert result.returncode != 0 and "missing bundles" in result.stderr
        listing.write_text(json.dumps(objects))

        # The drill must be later than the catalog and must prove the requested repository.
        result = run_proof(dict(env_base, FAKE_CREATED="2026-01-01T00:00:00Z"))
        assert result.returncode != 0 and "before new catalog" in result.stderr
        result = run_proof(dict(env_base, FAKE_REPO="other-repo"))
        assert result.returncode != 0 and "storage_namespace evidence" in result.stderr
        result = run_proof(dict(env_base, FAKE_RESULT="FAIL"))
        assert result.returncode != 0 and "no successful main check" in result.stderr
        result = run_proof(dict(env_base, FAKE_SUCCEEDED="0"))
        assert result.returncode != 0 and "has not succeeded" in result.stderr

        # The catalog filename is its start time; proof uses the actual Object Storage upload time.
        delayed = [list(row) for row in objects]
        next(row for row in delayed if row[0].startswith("catalog/"))[1] = "2026-01-02T04:00:00Z"
        listing.write_text(json.dumps(delayed))
        result = run_proof(dict(env_base, FAKE_CREATED="2026-01-02T03:30:00Z"))
        assert result.returncode != 0 and "before new catalog" in result.stderr
        result = run_proof(dict(env_base, FAKE_CREATED="2026-01-02T04:00:00Z"))
        assert result.returncode != 0 and "before new catalog" in result.stderr  # equality is not strictly later
        listing.write_text(json.dumps(objects))

        # The Job must prove the same catalog, repository and bucket, not merely any successful drill.
        result = run_proof(dict(env_base, FAKE_CATALOG="other/20260102T030000.txt.gz"))
        assert result.returncode != 0 and "did not use new catalog" in result.stderr
        result = run_proof(dict(env_base, FAKE_STORAGE="s3://other"))
        assert result.returncode != 0 and "expected bucket new" in result.stderr

        # Parser safety gates run before any OCI call.
        oci_log = tmp / "oci.log"
        oci_log.write_text("")
        result = subprocess.run([str(PRUNE), "--retired"], text=True, capture_output=True, env=env)
        assert result.returncode == 2 and "explicit --copy" in result.stderr
        assert oci_log.read_text() == ""
        result = subprocess.run([str(PRUNE), "--retired", "--copy", "old"], text=True, capture_output=True, env=env)
        assert result.returncode == 2 and "--new-copy" in result.stderr
        assert oci_log.read_text() == ""
        # --retired also requires the proof bound to an explicit cluster and Job, still before any OCI call.
        result = subprocess.run([str(PRUNE), "--retired", "--copy", "old", "--new-copy", "new",
                                 "--repository", "new-repo", "--drill-job", "lake-drill-20260103-000000"],
                                text=True, capture_output=True, env=env)
        assert result.returncode == 2 and "--cluster-uid" in result.stderr, result.stderr
        assert oci_log.read_text() == ""

        # --apply is REFUSED outright (confused deputy: the VM can write the prefix the candidates come from):
        # no OCI call is made and there is no confirmation prompt to bypass.
        result = subprocess.run([str(PRUNE), "--apply"], text=True, capture_output=True, env=env, input="2\n")
        assert result.returncode == 2 and "REFUSED" in result.stderr and "confused deputy" in result.stderr, result.stderr
        assert oci_log.read_text() == ""

        # Legacy objects also require proof; no delete is attempted without it.
        fake_objects = tmp / "legacy.json"
        fake_objects.write_text(json.dumps([["legacy/object", "2026-01-01T00:00:00Z", 1]]))
        result = subprocess.run([str(PRUNE)], text=True, capture_output=True,
                                env=dict(env, FAKE_OBJECTS=str(fake_objects)))
        assert result.returncode == 2 and "legacy objects need proof" in result.stderr
        result = subprocess.run([str(PRUNE), "--new-copy", "other", "--repository", "new-repo",
                                 "--drill-job", "lake-drill-20260103-000000"],
                                text=True, capture_output=True, env=dict(env, FAKE_OBJECTS=str(fake_objects)))
        assert result.returncode == 2 and "same copy" in result.stderr
        assert "delete" not in oci_log.read_text()
        # Legacy proof also demands the cluster/Job binding before any catalog download or proof run.
        result = subprocess.run([str(PRUNE), "--new-copy", "lake", "--repository", "new-repo",
                                 "--drill-job", "lake-drill-20260103-000000"],
                                text=True, capture_output=True, env=dict(env, FAKE_OBJECTS=str(fake_objects)))
        assert result.returncode == 2 and "--owner-uid" in result.stderr, result.stderr
        assert "delete" not in oci_log.read_text()

        # Unrelated legacy keys do not require proof for a different, non-legacy copy.
        result = subprocess.run([str(PRUNE), "--copy", "other"], text=True, capture_output=True,
                                env=dict(env, FAKE_OBJECTS=str(fake_objects)))
        assert result.returncode == 0 and "nothing to prune" in result.stdout, result.stderr

        # Line-based candidate handling must refuse ambiguous keys before any confirmation or deletion.
        for index, unsafe_name in enumerate((" x", "bad\nname", "bad\u2028name")):
            unsafe = tmp / f"unsafe-{index}.json"
            unsafe.write_text(json.dumps([[unsafe_name, "2026-01-01T00:00:00Z", 1],
                                          ["x", "2026-01-01T00:00:00Z", 1]]))
            oci_log.write_text("")
            result = subprocess.run([str(PRUNE)], text=True, capture_output=True,
                                    env=dict(env, FAKE_OBJECTS=str(unsafe)))
            assert result.returncode == 2 and "unsafe for line-based prune" in result.stderr, result.stderr
            assert "delete" not in oci_log.read_text()

        drill = (ROOT / "envs/oracle/ops/lake-restore-drill.yaml").read_text()
        assert 'print(f"{repo}: storage_namespace' in drill  # real drill emits the evidence checked above
        assert "listed_repos.extend" in drill and "next_offset" in drill  # repository listing is paginated

    print("lake prune/proof tests: OK")


if __name__ == "__main__":
    main()
