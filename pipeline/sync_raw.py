#!/usr/bin/env python3
"""Keep data/raw in step with raw/ in the R2 bucket, so a build can run anywhere.

  python sync_raw.py pull     download raw months that are missing or different here
  python sync_raw.py push     upload raw months that are missing or different in R2

Files are compared by MD5 (R2's ETag for single part uploads), so only changed months move.
"""
import argparse
import hashlib
from pathlib import Path

import r2

HERE = Path(__file__).resolve().parent
RAW = HERE / "data" / "raw"
PREFIX = "raw/"


def remote_index(s3):
    out = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=r2.bucket(), Prefix=PREFIX):
        for o in page.get("Contents", []):
            out[o["Key"]] = o["ETag"].strip('"')
    return out


def md5_file(p):
    return hashlib.md5(p.read_bytes()).hexdigest()


def pull(s3):
    remote = remote_index(s3)
    got = same = 0
    for key, etag in sorted(remote.items()):
        local = RAW / key[len(PREFIX):]
        if local.exists() and md5_file(local) == etag:
            same += 1
            continue
        local.parent.mkdir(parents=True, exist_ok=True)
        tmp = local.with_suffix(".tmp")
        tmp.write_bytes(s3.get_object(Bucket=r2.bucket(), Key=key)["Body"].read())
        tmp.replace(local)
        got += 1
    print(f"pull: {got} downloaded, {same} already current")


def push(s3):
    remote = remote_index(s3)
    sent = same = 0
    for local in sorted(RAW.glob("*/*.parquet")):
        key = PREFIX + local.relative_to(RAW).as_posix()
        data = local.read_bytes()
        if remote.get(key) == hashlib.md5(data).hexdigest():
            same += 1
            continue
        r2.put(s3, key, data, "application/octet-stream", "no-store")
        sent += 1
        print(f"  uploaded {key}")
    print(f"push: {sent} uploaded, {same} already current")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("action", choices=["pull", "push"])
    a = ap.parse_args()
    s3 = r2.client()
    pull(s3) if a.action == "pull" else push(s3)


if __name__ == "__main__":
    main()
