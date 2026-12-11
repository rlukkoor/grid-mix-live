#!/usr/bin/env python3
"""Fetch the hours newer than the last build and publish them as recent.json on R2.

Runs every hour in GitHub Actions (see .github/workflows/recent.yml) and also at the end
of refresh.sh. The window starts 24 hours before the manifest's latest hour (EIA revises
recent data) and at least 48 hours back, capped at 31 days. The site prefers these values
over the Parquet history wherever the two overlap.

recent.json (gzipped) looks like:
  { "generated_at", "start": first hour, "hours": count,
    "respondents": { "CISO": {
        "fuel": {"SUN": [...], "NG": [...]},           one value per hour, null if missing
        "demand", "demand_forecast", "net_generation", "interchange": [...],
        "demand_flagged": [hour indexes],
        "gen_mwh", "storage_mwh", "co2e_tonnes", "intensity_g_per_kwh",
        "fossil_share", "nuclear_share", "renewable_share", "other_share": [...],
        "mix_mismatch": [hour indexes] } } }

The summary fields follow exactly the same rules as build_parquet.py.
"""
import csv
import gzip
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

import backfill as b
import r2
from flows import REGIONS, pair_flows, trace

HERE = Path(__file__).resolve().parent
MAX_DAYS = 31
FMT = "%Y-%m-%dT%H"


def load_factors():
    with open(HERE / "emission_factors.csv") as f:
        return {r["fueltype"]: r for r in csv.DictReader(f)}


def num(v, digits=1):
    if v is None:
        return None
    return int(v) if float(v).is_integer() else round(float(v), digits)


def main():
    key = b.load_key()
    s3 = r2.client()
    manifest = r2.get_json(s3, "manifest.json")
    medians = {r["code"]: r.get("demand_median") for r in r2.get_json(s3, "respondents.json")}
    factors = load_factors()

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0, tzinfo=None)
    latest = datetime.strptime(manifest["latest_hour"], "%Y-%m-%dT%H:00Z")
    start = min(latest - timedelta(hours=24), now - timedelta(hours=48))
    start = max(start, now - timedelta(days=MAX_DAYS))
    print(f"Fetching {start:%Y-%m-%d %H}:00 to {now:%Y-%m-%d %H}:00 UTC")

    session = requests.Session()
    fuel = b.fetch_range(session, "fuel", start.strftime(FMT), now.strftime(FMT), None, key)
    region = b.fetch_range(session, "region", start.strftime(FMT), now.strftime(FMT), None, key)
    ix = b.fetch_range(session, "interchange", start.strftime(FMT), now.strftime(FMT), None, key)
    if fuel.empty:
        raise SystemExit("EIA returned no fuel rows for the window, leaving recent.json as is")
    fuel = fuel.dropna(subset=["value"]).drop_duplicates(["respondent", "fueltype", "period"])
    region = region.dropna(subset=["value"]).drop_duplicates(["respondent", "type", "period"])

    def idx(period):
        return int((datetime.strptime(period, FMT) - start).total_seconds() // 3600)

    n = max(idx(p) for p in fuel["period"]) + 1
    out = {}

    def entry(code):
        return out.setdefault(code, {"fuel": {}})

    for r in fuel.itertuples(index=False):
        series = entry(r.respondent)["fuel"].setdefault(r.fueltype, [None] * n)
        i = idx(r.period)
        if i < n:
            series[i] = float(r.value)

    names = {"D": "demand", "DF": "demand_forecast", "NG": "net_generation", "TI": "interchange"}
    for r in region.itertuples(index=False):
        if r.type not in names:
            continue
        i = idx(r.period)
        if i < n:
            entry(r.respondent).setdefault(names[r.type], [None] * n)[i] = float(r.value)

    for code, e in out.items():
        for field in names.values():
            e.setdefault(field, [None] * n)
        # Demand cleaning, same rule as the build
        med, flagged = medians.get(code), []
        if med:
            for i, d in enumerate(e["demand"]):
                if d is not None and (d <= 0 or d > 3 * med):
                    e["demand"][i] = None
                    flagged.append(i)
        e["demand_flagged"] = flagged

        summary = {k: [None] * n for k in ("gen_mwh", "storage_mwh", "co2e_tonnes",
                                           "intensity_g_per_kwh", "fossil_share", "nuclear_share",
                                           "renewable_share", "other_share")}
        mismatch = []
        for i in range(n):
            vals = {ft: s[i] for ft, s in e["fuel"].items() if s[i] is not None}
            if not vals:
                continue
            gen = storage = co2 = 0.0
            cats = {"fossil": 0.0, "nuclear": 0.0, "renewable": 0.0, "other": 0.0}
            for ft, v in vals.items():
                f = factors.get(ft)
                is_gen = f is None or f["is_generation"] == "1"
                if not is_gen:
                    storage += v
                    continue
                pos = max(v, 0.0)
                gen += pos
                co2 += pos * (float(f["g_co2e_per_kwh"]) if f else 700.0) / 1000
                cat = f["category"] if f and f["category"] in cats else "other"
                cats[cat] += pos
            summary["gen_mwh"][i] = num(gen)
            summary["storage_mwh"][i] = num(storage)
            summary["co2e_tonnes"][i] = num(co2)
            if gen > 0:
                summary["intensity_g_per_kwh"][i] = round(1000 * co2 / gen, 1)
                for c, v in cats.items():
                    summary[f"{c}_share"][i] = round(v / gen, 4)
            ng = e["net_generation"][i]
            if ng and ng > 0 and abs(sum(vals.values()) - ng) / ng > 0.05:
                mismatch.append(i)
        e.update(summary)
        e["mix_mismatch"] = mismatch
        e["fuel"] = {ft: [num(v) for v in s] for ft, s in e["fuel"].items()}
        for field in names.values():
            e[field] = [num(v) for v in e[field]]

    # Flows between grids and consumed intensity (interchange arrives about two days late)
    flows_doc = None
    if not ix.empty:
        ixd = pd.DataFrame({"ts": pd.to_datetime(ix["period"], format=FMT), "fromba": ix["fromba"],
                            "toba": ix["toba"], "mwh": pd.to_numeric(ix["value"], errors="coerce")})
        ixd = ixd[(ixd["ts"] >= start) & (ixd["ts"] < start + timedelta(hours=n))]
        fl = pair_flows(ixd)
        rows = []
        for code, e in out.items():
            if code in REGIONS:
                continue
            for i in range(n):
                if e["gen_mwh"][i] is not None:
                    rows.append((code, start + timedelta(hours=i), e["gen_mwh"][i], e["intensity_g_per_kwh"][i]))
        h = pd.DataFrame(rows, columns=["respondent", "ts", "gen_mwh", "intensity"])
        us = out.get("US48", {}).get("intensity_g_per_kwh") or [None] * n
        fb = pd.Series([v if v is not None else float("nan") for v in us],
                       index=[start + timedelta(hours=i) for i in range(n)], dtype=float)
        tr = trace(h, fl, fb)
        for code, e in out.items():
            if code not in REGIONS:
                e["consumed_g_per_kwh"], e["import_mwh"], e["export_mwh"] = [None] * n, [None] * n, [None] * n
        for r in tr.itertuples(index=False):
            e = out.get(r.respondent)
            if e is None:
                continue
            i = int((r.ts - start).total_seconds() // 3600)
            if 0 <= i < n:
                e["consumed_g_per_kwh"][i] = None if r.consumed_g_per_kwh != r.consumed_g_per_kwh else round(r.consumed_g_per_kwh, 1)
                e["import_mwh"][i], e["export_mwh"][i] = num(r.import_mwh), num(r.export_mwh)
        pairs = {}
        for r in fl.itertuples(index=False):
            a, bb = sorted((r.from_ba, r.to_ba))
            sign = 1 if r.from_ba == a else -1
            i = int((r.ts - start).total_seconds() // 3600)
            pairs.setdefault((a, bb), [None] * n)[i] = num(sign * r.mwh)
        flows_doc = {"pairs": [list(k) for k in pairs], "mwh": list(pairs.values())}

    doc = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "start": start.strftime("%Y-%m-%dT%H:00Z"),
        "hours": n,
        "respondents": out,
        "flows": flows_doc,   # per pair [a, b]: hourly MWh, positive when power goes from a to b
    }
    body = gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), mtime=0)
    r2.put(s3, "recent.json", body, "application/json", "public, max-age=300", encoding="gzip")
    last = start + timedelta(hours=n - 1)
    print(f"recent.json: {len(out)} respondents, {n} hours through {last:%Y-%m-%d %H}:00 UTC, "
          f"{len(body) / 1e3:.0f} KB gzipped")


if __name__ == "__main__":
    main()
