#!/bin/bash
# Full refresh, the same steps as the weekly GitHub Action (.github/workflows/weekly.yml).
# You don't need to run this; it's here for when you want a rebuild right now.
set -euo pipefail
cd "$(dirname "$0")"
source .venv/bin/activate

python sync_raw.py pull
python backfill.py
python sync_raw.py push
python checks.py --strict
python build_parquet.py
python boundaries.py
python upload.py
python recent.py
