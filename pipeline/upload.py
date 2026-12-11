#!/usr/bin/env python3
"""Upload data/publish to the R2 bucket, skipping files that haven't changed.

Parquet files go first and manifest.json goes last, so the site never sees a manifest
that points at files that aren't there yet.

Examples
  python upload.py
  python upload.py --dry-run
  python upload.py --force
"""
import argparse
from datetime import datetime, timezone
from pathlib import Path

import r2

HERE = Path(__file__).resolve().parent
JSON_ORDER = ["factors.json", "respondents.json", "quality.json", "boundaries.json", "boundaries_report.json", "manifest.json"]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default=str(HERE / "data" / "publish"))
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="upload even if unchanged")
    a = ap.parse_args()

    root = Path(a.dir)
    this_year = datetime.now(timezone.utc).year
    plan = sorted(root.glob("*/*.parquet"))
    plan += [root / n for n in JSON_ORDER if (root / n).exists()]

    s3 = r2.client()
    sent = skipped = 0
    for path in plan:
        key = path.relative_to(root).as_posix()
        data = path.read_bytes()
        if not a.force and r2.remote_etag(s3, key) == r2.md5(data):
            skipped += 1
            continue
        if path.suffix == ".parquet":
            ctype = "application/octet-stream"
            cache = "public, max-age=3600" if path.stem == str(this_year) else "public, max-age=86400"
        else:
            ctype, cache = "application/json", "public, max-age=300"
        print(f"{'would upload' if a.dry_run else 'uploading'} {key}  {len(data) / 1e6:.1f} MB")
        if not a.dry_run:
            r2.put(s3, key, data, ctype, cache)
        sent += 1
    print(f"\n{sent} uploaded, {skipped} unchanged, bucket {r2.bucket()}")


if __name__ == "__main__":
    main()
