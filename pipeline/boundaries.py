#!/usr/bin/env python3
"""Which counties each balancing authority serves, for the map.

Source: PUDL (Catalyst Cooperative, CC-BY 4.0), built from EIA Form 861. EIA-861 lists every
utility's service territory by county and the balancing authority it belongs to. PUDL rolls that
up into counties per balancing authority, and its BA table gives the same short codes EIA-930
uses (CISO, PJM, ERCO ...), so no name matching is needed. The page merges each BA's counties
into one shape using US Census county outlines (us-atlas).

Writes into data/publish/ (run after build_parquet.py, before upload.py):
  boundaries.json         {"source", "counties": {code: [county FIPS, ...]}}
  boundaries_report.json  what matched, from which year, and what didn't

Each BA uses its most recent year in PUDL. Shapes are approximate: a county served by utilities
in two BAs belongs to both, and BAs with no retail customers (most generation only BAs) have
no service territory at all. If PUDL can't be reached, the copies already on R2 are kept.

Examples
  python boundaries.py
  python boundaries.py --pudl some/local/folder     (holding the two Parquet files)
"""
import argparse
import csv
import io
import json
import sys
from pathlib import Path

import pandas as pd
import requests

HERE = Path(__file__).resolve().parent
PUBLISH = HERE / "data" / "publish"
PUDL = ["https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/nightly/",
        "https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/stable/"]
TABLES = {"ba": "core_eia861__yearly_balancing_authority.parquet",
          "territory": "out_eia861__yearly_balancing_authority_service_territory.parquet"}


def load(name, local):
    if local:
        return pd.read_parquet(Path(local) / TABLES[name])
    err = None
    for base in PUDL:
        try:
            r = requests.get(base + TABLES[name], timeout=180)
            r.raise_for_status()
            return pd.read_parquet(io.BytesIO(r.content))
        except Exception as e:   # try the next release channel
            err = e
    raise err


def load_overrides():
    """ba_boundaries.csv: code,pudl_ba_id. An ID pins the match; '-' means no shape."""
    p = HERE / "ba_boundaries.csv"
    if not p.exists():
        return {}
    with open(p) as f:
        return {r["code"].strip(): r["pudl_ba_id"].strip() for r in csv.DictReader(f) if r.get("code")}


def keep_existing(reason):
    print(f"Boundaries: {reason}. Keeping the copies already on R2.")
    try:
        import r2
        s3 = r2.client()
        for name in ("boundaries.json", "boundaries_report.json"):
            (PUBLISH / name).write_bytes(s3.get_object(Bucket=r2.bucket(), Key=name)["Body"].read())
        print("  kept boundaries.json and boundaries_report.json")
    except (Exception, SystemExit) as e:  # first run, or no credentials
        print(f"  no existing copy available ({e.__class__.__name__}); the map will be hidden")


def main():
    global PUBLISH
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pudl", help="read the two PUDL Parquet files from this folder instead of the web")
    ap.add_argument("--publish", help="the build's output folder (default data/publish)")
    a = ap.parse_args()
    if a.publish:
        PUBLISH = Path(a.publish)

    resp_path = PUBLISH / "respondents.json"
    if not resp_path.exists():
        sys.exit("Run build_parquet.py first (needs data/publish/respondents.json).")
    bas = [r for r in json.loads(resp_path.read_text()) if r["kind"] == "ba"]

    try:
        ba = load("ba", a.pudl)
        terr = load("territory", a.pudl)
    except Exception as e:
        keep_existing(f"couldn't load PUDL ({e.__class__.__name__}: {str(e)[:160]})")
        return

    # BA ID -> code, using each ID's most recent code
    ba = ba.dropna(subset=["balancing_authority_code_eia"]).sort_values("report_date")
    code_of = ba.groupby("balancing_authority_id_eia")["balancing_authority_code_eia"].last()
    name_of = ba.groupby("balancing_authority_id_eia")["balancing_authority_name_eia"].last()

    # counties per BA ID, from that BA's most recent year
    terr = terr.dropna(subset=["county_id_fips", "balancing_authority_id_eia"])
    terr = terr[terr["county_id_fips"].astype(str).str.len() == 5]
    latest = terr.groupby("balancing_authority_id_eia")["report_date"].transform("max")
    terr = terr[terr["report_date"] == latest]
    counties = terr.groupby("balancing_authority_id_eia")["county_id_fips"].apply(lambda s: sorted(set(map(str, s))))
    year = terr.groupby("balancing_authority_id_eia")["report_date"].max()

    ids_for = {}
    for i, c in code_of.items():
        ids_for.setdefault(str(c).strip().upper(), []).append(i)

    overrides = load_overrides()
    out, report = {}, {"source": "PUDL out_eia861__yearly_balancing_authority_service_territory (EIA-861)",
                       "matched": [], "unmatched_bas": []}
    for b in bas:
        code = b["code"]
        ov = overrides.get(code)
        if ov == "-":
            report["unmatched_bas"].append({"code": code, "name": b["name"], "active": b["active"],
                                            "note": "blocked in ba_boundaries.csv"})
            continue
        cand = [int(ov)] if ov else ids_for.get(code.upper(), [])
        cand = [i for i in cand if i in counties.index]
        if not cand:
            note = "no service territory in EIA-861 (usually a generation only BA)" if code.upper() in ids_for \
                else "code not found in EIA-861"
            report["unmatched_bas"].append({"code": code, "name": b["name"], "active": b["active"], "note": note})
            continue
        i = max(cand, key=lambda x: year[x])           # if a code has several IDs, use the newest
        out[code] = counties[i]
        report["matched"].append({"code": code, "eia_name": b["name"], "pudl_ba_id": int(i),
                                  "pudl_name": name_of.get(i), "year": int(pd.Timestamp(year[i]).year),
                                  "counties": len(counties[i]), "how": "ba_boundaries.csv" if ov else "code"})

    (PUBLISH / "boundaries.json").write_text(json.dumps(
        {"source": report["source"], "counties": out}, separators=(",", ":")))
    (PUBLISH / "boundaries_report.json").write_text(json.dumps(report, indent=1))

    active = [u for u in report["unmatched_bas"] if u["active"]]
    print(f"Boundaries: {len(out)} of {len(bas)} BAs have a shape "
          f"({(PUBLISH / 'boundaries.json').stat().st_size / 1e3:.0f} KB)")
    for u in active:
        print(f"  no shape {u['code']:6} {u['name']}  ({u['note']})")


if __name__ == "__main__":
    main()
