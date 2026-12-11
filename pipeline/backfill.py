#!/usr/bin/env python3
"""Pull hourly EIA-930 grid data from the EIA API v2 into monthly raw Parquet files.

Datasets
  fuel    electricity/rto/fuel-type-data   net generation by fuel type, per balancing authority
  region  electricity/rto/region-data      demand (D), demand forecast (DF), net generation (NG),
                                           total interchange (TI), per balancing authority
  interchange  electricity/rto/interchange-data   metered flow between each pair of neighboring
                                           BAs; positive means fromba sends power to toba

Output
  data/raw/<dataset>/YYYY-MM.parquet        full runs (all balancing authorities)
  data/sample/<dataset>/YYYY-MM.parquet     test runs limited with --respondent

The key is read from EIA_API_KEY, either in the environment or in pipeline/.env.

Examples
  python backfill.py --list-fuels
  python backfill.py --dataset all --start 2024-06 --end 2024-06 --respondent CISO
  python backfill.py              # everything from 2019, skipping months already saved
"""
import argparse
import calendar
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

API = "https://api.eia.gov/v2/electricity/rto"
PAGE = 5000  # EIA's per request row limit
DATASETS = {
    "fuel": {"route": "fuel-type-data", "keys": ["respondent", "fueltype"]},
    "region": {"route": "region-data", "keys": ["respondent", "type"]},
    "interchange": {"route": "interchange-data", "keys": ["fromba", "toba"]},
}
HERE = Path(__file__).resolve().parent
DATA = HERE / "data"


def load_env():
    """Read pipeline/.env into the environment without overriding real variables."""
    env = HERE / ".env"
    if env.exists():
        for line in env.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def load_key():
    load_env()
    key = os.environ.get("EIA_API_KEY")
    if not key:
        sys.exit("EIA_API_KEY not set. Put EIA_API_KEY=yourkey in pipeline/.env")
    return key


def get(session, url, params, key, tries=6):
    """GET with retries on throttling and server errors. Never prints the key."""
    err = ""
    for i in range(tries):
        try:
            r = session.get(url, params=params, timeout=90)
        except requests.RequestException as e:
            err = str(e).replace(key, "***")
        else:
            if r.status_code == 200:
                body = r.json()
                if "response" in body:
                    return body["response"]
                err = json.dumps(body)[:300].replace(key, "***")
            elif r.status_code in (429, 500, 502, 503, 504):
                err = f"HTTP {r.status_code}"
            else:
                sys.exit(f"HTTP {r.status_code}: {r.text[:300].replace(key, '***')}")
        wait = min(120, 2 ** (i + 1))
        print(f"    retry in {wait}s ({err})", file=sys.stderr)
        time.sleep(wait)
    sys.exit("Giving up after repeated errors.")


def params_for(ds, start, end, offset, respondents, key):
    p = [
        ("api_key", key),
        ("frequency", "hourly"),  # UTC hours
        ("data[0]", "value"),
        ("start", start),
        ("end", end),
        ("offset", offset),
        ("length", PAGE),
    ]
    # A fully deterministic sort keeps offset paging stable.
    for i, col in enumerate(["period"] + DATASETS[ds]["keys"]):
        p += [(f"sort[{i}][column]", col), (f"sort[{i}][direction]", "asc")]
    facet = DATASETS[ds]["keys"][0]   # respondent, or fromba for interchange
    for r in respondents or []:
        p.append((f"facets[{facet}][]", r))
    return p


def months(start, end):
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    while (y, m) <= (ey, em):
        yield y, m
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def fetch_month(session, ds, y, m, respondents, key):
    last = calendar.monthrange(y, m)[1]
    return fetch_range(session, ds, f"{y:04d}-{m:02d}-01T00", f"{y:04d}-{m:02d}-{last:02d}T23",
                       respondents, key)


def fetch_range(session, ds, start, end, respondents, key):
    """All rows for one dataset between two UTC hours (YYYY-MM-DDTHH, inclusive)."""
    url = f"{API}/{DATASETS[ds]['route']}/data/"
    rows, offset, total = [], 0, 0
    while True:
        resp = get(session, url, params_for(ds, start, end, offset, respondents, key), key)
        batch = resp.get("data", []) or []
        total = int(resp.get("total", 0) or 0)
        rows += batch
        offset += len(batch)
        if not batch or offset >= total:
            break
        time.sleep(0.25)
    if total and len(rows) != total:
        print(f"    warning: got {len(rows)} rows, API reported {total}", file=sys.stderr)
    df = pd.DataFrame(rows)
    if not df.empty:
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
    return df


def list_fuels(session, key):
    resp = get(session, f"{API}/fuel-type-data/facet/fueltype/", [("api_key", key)], key)
    facets = resp.get("facets")
    if not facets:
        print(json.dumps(resp, indent=2))
        return
    for f in sorted(facets, key=lambda f: f.get("id", "")):
        print(f"{f.get('id', ''):6} {f.get('name', '')}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset", choices=list(DATASETS) + ["all"], default="all")
    ap.add_argument("--start", default="2019-01", help="YYYY-MM (the API's hourly data begins January 2019)")
    ap.add_argument("--end", default=None, help="YYYY-MM, defaults to the current month")
    ap.add_argument("--respondent", nargs="*", help="limit to these balancing authorities (writes to data/sample)")
    ap.add_argument("--force", action="store_true", help="refetch months that already exist")
    ap.add_argument("--list-fuels", action="store_true", help="print the fuel type codes EIA currently uses")
    a = ap.parse_args()

    key = load_key()
    session = requests.Session()
    if a.list_fuels:
        list_fuels(session, key)
        return

    now = datetime.now(timezone.utc)
    end = a.end or f"{now.year:04d}-{now.month:02d}"
    # EIA revises recent hours, so the current and previous month are always refetched.
    py, pm = (now.year - 1, 12) if now.month == 1 else (now.year, now.month - 1)
    fresh_from = (py, pm)

    root = DATA / ("sample" if a.respondent else "raw")
    datasets = list(DATASETS) if a.dataset == "all" else [a.dataset]
    for ds in datasets:
        outdir = root / ds
        outdir.mkdir(parents=True, exist_ok=True)
        for y, m in months(a.start, end):
            out = outdir / f"{y:04d}-{m:02d}.parquet"
            if out.exists() and not a.force and (y, m) < fresh_from:
                continue
            t0 = time.time()
            print(f"{ds} {y:04d}-{m:02d} ...", end=" ", flush=True)
            df = fetch_month(session, ds, y, m, a.respondent, key)
            if df.empty:
                print("no data")
                continue
            tmp = out.with_suffix(".tmp")
            df.to_parquet(tmp, index=False)
            tmp.replace(out)
            print(f"{len(df):,} rows, {df[DATASETS[ds]['keys'][0]].nunique()} BAs, {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
