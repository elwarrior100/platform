"""Copies one S3 bucket to a folder, or a folder to a bucket (modbus ADR-028: backing up and restoring the local
cluster's SeaweedFS). Object key = path relative to the folder. Credentials from the environment, never arguments:
S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY.

    uv run --with boto3 python scripts/s3-folder.py download <bucket> <folder>
    uv run --with boto3 python scripts/s3-folder.py upload   <folder> <bucket>     (creates the bucket if missing)

Prints how many objects and bytes it moved, and checks the count at the end (a copy that lost objects fails).
"""
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
from botocore.config import Config


def client():
    return boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                        aws_secret_access_key=os.environ["S3_SECRET_KEY"], region_name="us-east-1",
                        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5},
                                      max_pool_connections=16))


def keys(s3, bucket: str) -> dict[str, int]:
    out = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for o in page.get("Contents", []):
            out[o["Key"]] = o["Size"]
    return out


def download(bucket: str, folder: Path) -> None:
    s3 = client()
    objs = keys(s3, bucket)

    failed = []

    def one(key: str) -> None:
        dest = folder / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            s3.download_file(bucket, key, str(dest))
        except Exception as error:            # an unreadable object: note it, go on, fail at the end with the list
            failed.append((key, str(error)[:120]))

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(one, objs))
    got = sum(1 for p in folder.rglob("*") if p.is_file())
    print(f"{bucket}: {len(objs)} objects, {sum(objs.values())} bytes -> {folder} ({got} files)")
    if failed:
        for key, why in sorted(failed)[:20]:
            print(f"  UNREADABLE {bucket}/{key}: {why}")
        sys.exit(f"{bucket}: {len(failed)} of {len(objs)} objects could not be read")


def upload(folder: Path, bucket: str) -> None:
    s3 = client()
    if bucket not in {b["Name"] for b in s3.list_buckets()["Buckets"]}:
        s3.create_bucket(Bucket=bucket)
    files = [p for p in folder.rglob("*") if p.is_file()]

    def one(p: Path) -> None:
        s3.upload_file(str(p), bucket, p.relative_to(folder).as_posix())

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(one, files))
    there = keys(s3, bucket)
    missing = {p.relative_to(folder).as_posix() for p in files} - set(there)
    print(f"{bucket}: {len(files)} files uploaded, {len(there)} objects in the bucket")
    if missing:
        sys.exit(f"{bucket}: {len(missing)} files did not arrive, e.g. {sorted(missing)[:3]}")


if __name__ == "__main__":
    cmd, a, b = sys.argv[1:4]
    if cmd == "download":
        download(a, Path(b))
    elif cmd == "upload":
        upload(Path(a), b)
    else:
        sys.exit(__doc__)
