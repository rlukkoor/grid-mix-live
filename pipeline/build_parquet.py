#!/usr/bin/env python3
"""Turn the raw monthly EIA-930 pulls into the files the site reads from R2.

Output in data/publish/ (this whole folder is what gets uploaded):
  fuel/YYYY.parquet      respondent, ts_utc, fueltype, mwh
  region/YYYY.parquet    respondent, ts_utc, demand, demand_forecast, net_generation,
                         interchange, demand_flagged
  hourly/YYYY.parquet    respondent, ts_utc, gen_mwh, storage_mwh, co2e_tonnes,
                         intensity_g_per_kwh, fossil_share, nuclear_share, renewable_share,
                         other_share, mix_mismatch, consumed_g_per_kwh, import_mwh, export_mwh
  flows/YYYY.parquet     ts_utc, from_ba, to_ba, mwh: net power between each pair of neighbors
  respondents.json       code, name, kind (ba or region), first and last hour, active, fuels
  factors.json           emission_factors.csv as JSON
  quality.json           copy of data/quality/report.json
  manifest.json          every file above with its size, plus the latest hour

Every file is sorted by respondent then hour, with small row groups, so DuckDB WASM
can fetch just one BA's rows with HTTP range requests.

Cleaning rules (raw values stay in data/raw):
  duplicates     dropped, keeping one row per key
  null values    dropped
  negatives      kept in fuel/ (it is net generation); clipped to zero for shares and intensity
  storage        excluded from shares and intensity, reported as storage_mwh
  demand         set to null and flagged when zero, negative, or over 3x the BA median
  mismatches     hours where the fuel total and reported net generation differ by over 5%
                 get mix_mismatch = true
  interchange    the two sides of each tie line are averaged; consumed intensity is traced
                 through the network each hour (see flows.py)

Examples
  python build_parquet.py
  python build_parquet.py --raw data/sample
"""
import argparse
import hashlib
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from flows import pair_flows, trace

HERE = Path(__file__).resolve().parent
ROW_GROUP = 50_000
# EIA-930 regional aggregates, reported alongside the balancing authorities.
REGIONS = {"US48", "CAL", "CAR", "CENT", "FLA", "MIDA", "MIDW", "NE", "NY", "NW",
           "SE", "SW", "TEN", "TEX"}


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", default=str(HERE / "data" / "raw"))
    ap.add_argument("--out", default=str(HERE / "data" / "publish"))
    a = ap.parse_args()

    raw = Path(a.raw).resolve()
    out = Path(a.out).resolve()
    for d in ("fuel", "region"):
        if not any((raw / d).glob("*.parquet")):
            sys.exit(f"No Parquet files in {raw / d}. Run backfill.py first.")
    if out.exists():
        shutil.rmtree(out)
    for d in ("fuel", "region", "hourly", "flows"):
        (out / d).mkdir(parents=True)

    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = true")
    regions = ", ".join(f"'{r}'" for r in sorted(REGIONS))

    print("Loading raw files ...")
    con.execute(f"""
        CREATE TABLE factors AS
        SELECT * FROM read_csv('{HERE / "emission_factors.csv"}', header = true)""")
    con.execute(f"""
        CREATE TABLE fuel_raw AS
        SELECT respondent, "respondent-name" AS name, fueltype,
               strptime(period, '%Y-%m-%dT%H') AS ts_utc,
               TRY_CAST(value AS DOUBLE) AS mwh
        FROM read_parquet('{raw}/fuel/*.parquet', union_by_name = true)""")
    con.execute(f"""
        CREATE TABLE region_raw AS
        SELECT respondent, "respondent-name" AS name, type,
               strptime(period, '%Y-%m-%dT%H') AS ts_utc,
               TRY_CAST(value AS DOUBLE) AS mwh
        FROM read_parquet('{raw}/region/*.parquet', union_by_name = true)""")

    print("Cleaning ...")
    con.execute("""
        CREATE TABLE fuel AS
        SELECT respondent, ts_utc, fueltype, mwh
        FROM fuel_raw WHERE mwh IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY respondent, fueltype, ts_utc) = 1""")
    con.execute("""
        CREATE TABLE region AS
        WITH r AS (
            SELECT * FROM region_raw WHERE mwh IS NOT NULL
            QUALIFY row_number() OVER (PARTITION BY respondent, type, ts_utc) = 1),
        wide AS (
            SELECT respondent, ts_utc,
                   max(mwh) FILTER (WHERE type = 'D')  AS demand,
                   max(mwh) FILTER (WHERE type = 'DF') AS demand_forecast,
                   max(mwh) FILTER (WHERE type = 'NG') AS net_generation,
                   max(mwh) FILTER (WHERE type = 'TI') AS interchange
            FROM r GROUP BY respondent, ts_utc),
        med AS (SELECT respondent, median(demand) AS med FROM wide
                WHERE demand > 0 GROUP BY respondent)
        SELECT w.respondent, w.ts_utc,
               CASE WHEN w.demand <= 0 OR w.demand > 3 * m.med THEN NULL ELSE w.demand END AS demand,
               w.demand_forecast, w.net_generation, w.interchange,
               coalesce(w.demand <= 0 OR w.demand > 3 * m.med, false) AS demand_flagged
        FROM wide w LEFT JOIN med m USING (respondent)""")

    print("Computing hourly mix and intensity ...")
    con.execute("""
        CREATE TABLE hourly AS
        WITH f AS (
            SELECT f.respondent, f.ts_utc, f.mwh,
                   coalesce(x.category, 'other') AS category,
                   coalesce(x.is_generation, 1) = 1 AS is_gen,
                   coalesce(x.g_co2e_per_kwh, 700) AS g
            FROM fuel f LEFT JOIN factors x USING (fueltype)),
        h AS (
            SELECT respondent, ts_utc,
                   sum(mwh) AS fuel_sum,
                   sum(greatest(mwh, 0)) FILTER (WHERE is_gen) AS gen_mwh,
                   sum(mwh) FILTER (WHERE NOT is_gen) AS storage_mwh,
                   sum(greatest(mwh, 0) * g) FILTER (WHERE is_gen) / 1000 AS co2e_tonnes,
                   sum(greatest(mwh, 0)) FILTER (WHERE category = 'fossil') AS fossil,
                   sum(greatest(mwh, 0)) FILTER (WHERE category = 'nuclear') AS nuclear,
                   sum(greatest(mwh, 0)) FILTER (WHERE category = 'renewable') AS renewable,
                   sum(greatest(mwh, 0)) FILTER (WHERE category = 'other') AS other
            FROM f GROUP BY respondent, ts_utc)
        SELECT h.respondent, h.ts_utc,
               CAST(h.gen_mwh AS FLOAT) AS gen_mwh,
               CAST(coalesce(h.storage_mwh, 0) AS FLOAT) AS storage_mwh,
               CAST(h.co2e_tonnes AS FLOAT) AS co2e_tonnes,
               CAST(1000 * h.co2e_tonnes / nullif(h.gen_mwh, 0) AS FLOAT) AS intensity_g_per_kwh,
               CAST(coalesce(h.fossil, 0)    / nullif(h.gen_mwh, 0) AS FLOAT) AS fossil_share,
               CAST(coalesce(h.nuclear, 0)   / nullif(h.gen_mwh, 0) AS FLOAT) AS nuclear_share,
               CAST(coalesce(h.renewable, 0) / nullif(h.gen_mwh, 0) AS FLOAT) AS renewable_share,
               CAST(coalesce(h.other, 0)     / nullif(h.gen_mwh, 0) AS FLOAT) AS other_share,
               coalesce(r.net_generation > 0
                        AND abs(h.fuel_sum - r.net_generation) / r.net_generation > 0.05,
                        false) AS mix_mismatch
        FROM h LEFT JOIN region r USING (respondent, ts_utc)""")

    flows_latest = None
    if any((raw / "interchange").glob("*.parquet")):
        print("Tracing power flows between grids ...")
        ix = con.execute(f"""
            SELECT strptime(period, '%Y-%m-%dT%H') AS ts, fromba, toba, TRY_CAST(value AS DOUBLE) AS mwh
            FROM read_parquet('{raw}/interchange/*.parquet', union_by_name = true)""").df()
        flows = pair_flows(ix)
        del ix
        h = con.execute(f"""
            SELECT respondent, ts_utc AS ts, gen_mwh::DOUBLE AS gen_mwh, intensity_g_per_kwh::DOUBLE AS intensity
            FROM hourly WHERE respondent NOT IN ({regions})""").df()
        us = con.execute("SELECT ts_utc AS ts, intensity_g_per_kwh::DOUBLE AS g FROM hourly WHERE respondent = 'US48'").df()
        tr = trace(h, flows, us.set_index("ts")["g"])
        print(f"  {len(flows):,} pair flows, {tr['consumed_g_per_kwh'].notna().sum():,} grid hours traced")
        con.register("flows_df", flows)
        con.register("trace_df", tr)
        con.execute("CREATE TABLE flows AS SELECT ts::TIMESTAMP AS ts_utc, from_ba, to_ba, CAST(mwh AS FLOAT) AS mwh FROM flows_df")
        flows_latest = con.execute("SELECT max(ts_utc) FROM flows").fetchone()[0]
        trace_sql = "LEFT JOIN trace_df t ON t.respondent = h.respondent AND t.ts::TIMESTAMP = h.ts_utc"
        cols = "CAST(t.consumed_g_per_kwh AS FLOAT), CAST(t.import_mwh AS FLOAT), CAST(t.export_mwh AS FLOAT)"
    else:
        con.execute("CREATE TABLE flows (ts_utc TIMESTAMP, from_ba VARCHAR, to_ba VARCHAR, mwh FLOAT)")
        trace_sql, cols = "", "CAST(NULL AS FLOAT), CAST(NULL AS FLOAT), CAST(NULL AS FLOAT)"
    c = cols.split(", ")
    con.execute(f"""
        CREATE OR REPLACE TABLE hourly AS
        SELECT h.*, {c[0]} AS consumed_g_per_kwh, {c[1]} AS import_mwh, {c[2]} AS export_mwh
        FROM hourly h {trace_sql}""")

    years = [r[0] for r in con.execute(
        "SELECT DISTINCT year(ts_utc) FROM fuel UNION SELECT DISTINCT year(ts_utc) FROM region ORDER BY 1"
    ).fetchall()]
    selects = {
        "fuel": "SELECT respondent, ts_utc, fueltype, CAST(mwh AS FLOAT) AS mwh FROM fuel",
        "region": """SELECT respondent, ts_utc,
                            CAST(demand AS FLOAT) AS demand,
                            CAST(demand_forecast AS FLOAT) AS demand_forecast,
                            CAST(net_generation AS FLOAT) AS net_generation,
                            CAST(interchange AS FLOAT) AS interchange,
                            demand_flagged FROM region""",
        "hourly": "SELECT * FROM hourly",
        "flows": "SELECT ts_utc, from_ba, to_ba, mwh FROM flows",
    }
    order = {"fuel": "respondent, ts_utc, fueltype", "region": "respondent, ts_utc",
             "hourly": "respondent, ts_utc", "flows": "ts_utc, from_ba, to_ba"}
    files = {}
    for name, sel in selects.items():
        files[name] = []
        for y in years:
            path = out / name / f"{y}.parquet"
            n = con.execute(f"SELECT count(*) FROM ({sel}) WHERE year(ts_utc) = {y}").fetchone()[0]
            if not n:
                continue
            con.execute(f"""
                COPY (SELECT * FROM ({sel}) WHERE year(ts_utc) = {y} ORDER BY {order[name]})
                TO '{path}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP})""")
            files[name].append({"path": f"{name}/{y}.parquet", "year": y, "rows": n,
                                "bytes": path.stat().st_size,
                                # the page adds this to the URL, so a rebuilt file is never mixed with a cached copy
                                "md5": hashlib.md5(path.read_bytes()).hexdigest()})
            print(f"  {name}/{y}.parquet  {n:,} rows  {path.stat().st_size / 1e6:.1f} MB")

    print("Writing metadata ...")
    latest = con.execute("SELECT max(ts_utc) FROM fuel").fetchone()[0]
    resp = con.execute(f"""
        WITH names AS (
            SELECT respondent, arg_max(name, ts_utc) AS name FROM fuel_raw GROUP BY respondent
            UNION ALL
            SELECT respondent, arg_max(name, ts_utc) FROM region_raw
            WHERE respondent NOT IN (SELECT respondent FROM fuel_raw) GROUP BY respondent),
        span AS (
            SELECT respondent, min(ts_utc) AS first, max(ts_utc) AS last FROM (
                SELECT respondent, ts_utc FROM fuel UNION ALL SELECT respondent, ts_utc FROM region)
            GROUP BY respondent),
        fuels AS (SELECT respondent, list(DISTINCT fueltype ORDER BY fueltype) AS fuels
                  FROM fuel GROUP BY respondent),
        med AS (SELECT respondent, median(mwh) AS demand_median FROM region_raw
                WHERE type = 'D' AND mwh > 0 GROUP BY respondent)
        SELECT n.respondent, n.name,
               CASE WHEN n.respondent IN ({regions}) THEN 'region' ELSE 'ba' END AS kind,
               strftime(s.first, '%Y-%m-%dT%H:00Z'), strftime(s.last, '%Y-%m-%dT%H:00Z'),
               date_diff('hour', s.last, TIMESTAMP '{latest}') <= 48 AS active,
               coalesce(f.fuels, []), m.demand_median
        FROM names n JOIN span s USING (respondent) LEFT JOIN fuels f USING (respondent)
        LEFT JOIN med m USING (respondent)
        ORDER BY kind DESC, n.respondent""").fetchall()
    respondents = [{"code": r[0], "name": r[1], "kind": r[2], "first_hour": r[3],
                    "last_hour": r[4], "active": r[5], "fuels": r[6],
                    "demand_median": r[7]} for r in resp]
    (out / "respondents.json").write_text(json.dumps(respondents, indent=1))

    factors = [dict(zip([d[0] for d in con.description], row))
               for row in con.execute("SELECT * FROM factors").fetchall()]
    (out / "factors.json").write_text(json.dumps(factors, indent=1))

    quality = HERE / "data" / "quality" / "report.json"
    if quality.exists():
        shutil.copy(quality, out / "quality.json")
    else:
        print("  note: no quality report yet, run checks.py to include one")

    manifest = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "latest_hour": latest.strftime("%Y-%m-%dT%H:00Z"),
        "flows_latest_hour": flows_latest.strftime("%Y-%m-%dT%H:00Z") if flows_latest else None,
        "years": years,
        "files": files,
        "respondents": len(respondents),
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1))

    total = sum(p.stat().st_size for p in out.rglob("*") if p.is_file())
    bas = sum(r["kind"] == "ba" for r in respondents)
    print(f"\nDone: {bas} BAs, {len(respondents) - bas} regions, latest hour {manifest['latest_hour']}")
    print(f"{out}  {total / 1e6:.1f} MB total")


if __name__ == "__main__":
    main()
