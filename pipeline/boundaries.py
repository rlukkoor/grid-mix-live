#!/usr/bin/env python3
"""Balancing authority shapes for the map, matched to EIA-930 codes.

Source: HIFLD Control Areas (US DHS / Oak Ridge National Laboratory, public domain), from the
NASA Center for Climate Simulation mirror of HIFLD Open. HIFLD names each area but doesn't
carry EIA-930 codes, so names are matched to data/publish/respondents.json automatically, with
ba_boundaries.csv to pin or block any match by hand.

Writes into data/publish/ (run after build_parquet.py, before upload.py):
  boundaries.json         GeoJSON, one feature per matched BA: code, name, label point, largest first
  boundaries_report.json  every match with its score, plus what didn't match

If the source can't be reached, the copies already on R2 are kept.
HIFLD shapes are approximate: control areas overlap in places and leave gaps in others.

Examples
  python boundaries.py
  python boundaries.py --source some_local_file.geojson
"""
import argparse
import csv
import difflib
import json
import re
import sys
from pathlib import Path

import requests
from shapely.geometry import mapping, shape
from shapely.ops import unary_union

HERE = Path(__file__).resolve().parent
PUBLISH = HERE / "data" / "publish"
URL = "https://maps.nccs.nasa.gov/mapping/rest/services/hifld_open/energy/FeatureServer/23/query"
SIMPLIFY = 0.01      # degrees, about 1 km
MIN_SCORE = 0.62
DROP = {"INC", "LLC", "L", "C", "CO", "CORP", "CORPORATION", "COMPANY", "THE", "OF", "LP", "LTD",
        "BALANCING", "AUTHORITY", "AREA", "TRANS", "SERVICES", "SERVICE", "AND"}


def fetch_hifld():
    feats, offset = [], 0
    while True:
        r = requests.get(URL, params={
            "where": "1=1", "outFields": "id,name,state", "outSR": 4326, "f": "geojson",
            "maxAllowableOffset": SIMPLIFY / 2, "geometryPrecision": 4,
            "resultOffset": offset, "resultRecordCount": 100, "orderByFields": "objectid",
        }, timeout=120)
        r.raise_for_status()
        page = r.json().get("features", [])
        feats += page
        if len(page) < 100:
            return feats
        offset += len(page)


def norm(s):
    s = (s or "").upper().replace("&", " AND ")
    return [t for t in re.sub(r"[^A-Z0-9 ]", " ", s).split() if t not in DROP]


def score(a, b):
    ta, tb = norm(a), norm(b)
    if not ta or not tb:
        return 0.0
    jac = len(set(ta) & set(tb)) / len(set(ta) | set(tb))
    seq = difflib.SequenceMatcher(None, " ".join(ta), " ".join(tb)).ratio()
    return round(0.5 * jac + 0.5 * seq, 3)


def load_overrides():
    p = HERE / "ba_boundaries.csv"
    if not p.exists():
        return {}
    with open(p) as f:
        return {r["code"].strip(): r["hifld_name"].strip() for r in csv.DictReader(f) if r.get("code")}


def keep_existing(reason):
    """Source unreachable: copy the current R2 versions into publish/ so upload keeps them."""
    print(f"Boundaries: {reason}. Keeping the copies already on R2.")
    try:
        import r2
        s3 = r2.client()
        for name in ("boundaries.json", "boundaries_report.json"):
            data = s3.get_object(Bucket=r2.bucket(), Key=name)["Body"].read()
            (PUBLISH / name).write_bytes(data)
        print("  kept boundaries.json and boundaries_report.json")
    except (Exception, SystemExit) as e:  # first run, or no credentials
        print(f"  no existing copy available ({e.__class__.__name__}); the map will be hidden")


def main():
    global PUBLISH
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", help="read HIFLD features from a local GeoJSON file instead of the web")
    ap.add_argument("--publish", help="the build's output folder (default data/publish)")
    a = ap.parse_args()
    if a.publish:
        PUBLISH = Path(a.publish)

    resp_path = PUBLISH / "respondents.json"
    if not resp_path.exists():
        sys.exit("Run build_parquet.py first (needs data/publish/respondents.json).")
    bas = [r for r in json.loads(resp_path.read_text()) if r["kind"] == "ba"]

    try:
        feats = json.loads(Path(a.source).read_text())["features"] if a.source else fetch_hifld()
    except Exception as e:
        keep_existing(f"couldn't load HIFLD ({e.__class__.__name__}: {str(e)[:120]})")
        return
    if not feats:
        keep_existing("HIFLD returned no features")
        return

    # merge features that share a name (some areas come in several pieces)
    by_name = {}
    for f in feats:
        nm = (f.get("properties") or {}).get("name") or (f.get("properties") or {}).get("NAME")
        if not nm or not f.get("geometry"):
            continue
        by_name.setdefault(nm.strip(), []).append(shape(f["geometry"]))
    names = list(by_name)
    upper = {n.upper(): n for n in names}

    overrides = load_overrides()
    match = {}   # code -> (hifld name, score, how)
    used = set()
    for code, hn in overrides.items():
        if hn in ("", "-"):
            match[code] = (None, None, "blocked by ba_boundaries.csv")
        elif hn.upper() in upper:
            match[code] = (upper[hn.upper()], 1.0, "ba_boundaries.csv")
            used.add(upper[hn.upper()])
        else:
            print(f"  warning: ba_boundaries.csv names '{hn}' for {code}, but HIFLD has no such area")

    cands = sorted(((score(b["name"], n), b["code"], n) for b in bas if b["code"] not in match
                    for n in names if n not in used), reverse=True)
    for s, code, n in cands:
        if s < MIN_SCORE:
            break
        if code in match or n in used:
            continue
        match[code] = (n, s, "auto")
        used.add(n)

    features, report = [], {"matched": [], "unmatched_bas": [], "unused_hifld": sorted(set(names) - used)}
    for b in bas:
        hn, s, how = match.get(b["code"], (None, None, None))
        if not hn:
            best = max(((score(b["name"], n), n) for n in names), default=(0, None))
            report["unmatched_bas"].append({"code": b["code"], "name": b["name"], "active": b["active"],
                                            "closest": best[1], "closest_score": best[0], "note": how})
            continue
        geom = unary_union(by_name[hn]).simplify(SIMPLIFY, preserve_topology=True)
        if geom.is_empty:
            continue
        pt = geom.representative_point()
        gj = json.loads(json.dumps(mapping(geom)), parse_float=lambda x: round(float(x), 3))
        features.append({"type": "Feature", "geometry": gj, "properties": {
            "code": b["code"], "hifld_name": hn, "lon": round(pt.x, 3), "lat": round(pt.y, 3),
            "area": round(geom.area, 4)}})
        report["matched"].append({"code": b["code"], "eia_name": b["name"], "hifld_name": hn,
                                  "score": s, "how": how})
    features.sort(key=lambda f: -f["properties"]["area"])

    (PUBLISH / "boundaries.json").write_text(json.dumps({"type": "FeatureCollection", "features": features},
                                                        separators=(",", ":")))
    (PUBLISH / "boundaries_report.json").write_text(json.dumps(report, indent=1))

    print(f"Boundaries: {len(report['matched'])} of {len(bas)} BAs matched "
          f"({(PUBLISH / 'boundaries.json').stat().st_size / 1e3:.0f} KB)")
    for m in sorted(report["matched"], key=lambda m: m["score"] or 0)[:12]:
        print(f"  {m['code']:6} {m['score']}  {m['eia_name']}  ->  {m['hifld_name']}")
    for u in report["unmatched_bas"]:
        print(f"  unmatched {u['code']:6} {u['name']}  (closest: {u['closest']}, {u['closest_score']})")


if __name__ == "__main__":
    main()
