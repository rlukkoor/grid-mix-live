#!/bin/bash
# Full refresh: pull new and revised months, check, rebuild, upload, then republish recent.json.
# Run this every week or so. The hourly GitHub Action covers the hours in between.
set -euo pipefail
cd "$(dirname "$0")"
source .venv/bin/activate

python backfill.py
python checks.py --strict
python build_parquet.py
python upload.py
python recent.py
