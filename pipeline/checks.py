#!/usr/bin/env python3
"""Data quality checks for the raw EIA-930 pulls.

Reads data/raw (or --raw data/sample) and writes data/quality/report.json, which the
site's data quality page will read. Prints a summary to the terminal.

Severity
  fail  the data is wrong in a way the build must not ship (duplicates, unmapped fuel codes)
  warn  a known EIA-930 quirk worth showing users (gaps, negatives, mismatches, spikes)
  info  context (coverage, freshness)

Examples
  python checks.py
  python checks.py --raw data/sample
  python checks.py --strict      # exit 1 on any fail, for use before a deploy
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
TOP = 15  # offenders listed per check


def q(con, sql):
    cur = con.execute(sql)
    cols = [d[0] for d in cur.description]
    out = []
    for row in cur.fetchall():
        rec = {}
        for c, v in zip(cols, row):
            if isinstance(v, datetime):
                v = v.strftime("%Y-%m-%dT%H:00Z")
            elif isinstance(v, float):
                v = round(v, 3)
            rec[c] = v
        out.append(rec)
    return out


def setup(con, raw):
    fuel, region = raw / "fuel", raw / "region"
    for name, d in (("fuel", fuel), ("region", region)):
        if not any(d.glob("*.parquet")):
            sys.exit(f"No Parquet files in {d}. Run backfill.py first.")
    con.execute(f"""
        CREATE VIEW fuel AS
        SELECT respondent, fueltype,
               strptime(period, '%Y-%m-%dT%H') AS ts,
               TRY_CAST(value AS DOUBLE) AS mwh
        FROM read_parquet('{fuel}/*.parquet', union_by_name = true)""")
    con.execute(f"""
        CREATE VIEW region AS
        SELECT respondent, type,
               strptime(period, '%Y-%m-%dT%H') AS ts,
               TRY_CAST(value AS DOUBLE) AS mwh
        FROM read_parquet('{region}/*.parquet', union_by_name = true)""")
    ix = raw / "interchange"
    has_ix = any(ix.glob("*.parquet"))
    if has_ix:
        con.execute(f"""
            CREATE VIEW ix AS
            SELECT fromba, toba, strptime(period, '%Y-%m-%dT%H') AS ts, TRY_CAST(value AS DOUBLE) AS mwh
            FROM read_parquet('{ix}/*.parquet', union_by_name = true)""")
    con.execute(f"""
        CREATE VIEW factors AS
        SELECT * FROM read_csv('{HERE / "emission_factors.csv"}', header = true)""")
    return has_ix


def check(name, severity, count, summary, rows=None):
    return {"check": name, "severity": severity if count else "pass",
            "count": count, "summary": summary, "examples": rows or []}


def run(con, has_ix=False):
    results = []

    # Coverage (info)
    cov = q(con, """
        SELECT min(ts) AS first_hour, max(ts) AS last_hour,
               count(DISTINCT respondent) AS balancing_authorities, count(*) AS rows
        FROM fuel""")[0]
    results.append({"check": "coverage", "severity": "info", "count": 0,
                    "summary": f"{cov['rows']:,} fuel rows, {cov['balancing_authorities']} BAs, "
                               f"{cov['first_hour']} to {cov['last_hour']}",
                    "examples": [cov]})

    # Duplicates (fail)
    for view, key in (("fuel", "fueltype"), ("region", "type")):
        rows = q(con, f"""
            SELECT respondent, {key}, ts, count(*) AS copies
            FROM {view} GROUP BY ALL HAVING count(*) > 1
            ORDER BY copies DESC, ts LIMIT {TOP}""")
        n = q(con, f"""SELECT count(*) AS n FROM (
            SELECT 1 FROM {view} GROUP BY respondent, {key}, ts HAVING count(*) > 1)""")[0]["n"]
        results.append(check(f"duplicate_{view}_rows", "fail", n,
                             f"{n:,} {view} keys appear more than once", rows))

    # Unmapped fuel codes (fail)
    rows = q(con, """
        SELECT f.fueltype, count(*) AS rows, count(DISTINCT respondent) AS bas
        FROM fuel f ANTI JOIN factors x ON f.fueltype = x.fueltype
        GROUP BY ALL ORDER BY rows DESC""")
    results.append(check("unmapped_fuel_codes", "fail", len(rows),
                         "fuel codes missing from emission_factors.csv: "
                         + (", ".join(r["fueltype"] for r in rows) or "none"), rows))

    # Missing hours (warn): gaps in each BA's hourly series
    rows = q(con, f"""
        WITH hours AS (SELECT DISTINCT respondent, ts FROM fuel),
        g AS (
            SELECT respondent, ts,
                   date_diff('hour', lag(ts) OVER (PARTITION BY respondent ORDER BY ts), ts) - 1 AS missing
            FROM hours)
        SELECT respondent, sum(missing) AS missing_hours, count(*) AS gaps,
               max(missing) AS longest_gap_hours, arg_max(ts, missing) AS longest_gap_ends
        FROM g WHERE missing > 0
        GROUP BY respondent ORDER BY missing_hours DESC""")
    total = sum(r["missing_hours"] for r in rows)
    results.append(check("missing_hours", "warn", len(rows),
                         f"{len(rows)} BAs have gaps, {total:,} missing hours in all", rows[:TOP]))

    # Null values (warn)
    rows = q(con, """
        SELECT 'fuel' AS dataset, count(*) AS nulls FROM fuel WHERE mwh IS NULL
        UNION ALL
        SELECT 'region', count(*) FROM region WHERE mwh IS NULL""")
    n = sum(r["nulls"] for r in rows)
    results.append(check("null_values", "warn", n, f"{n:,} rows with no value", rows))

    # Negative generation outside storage (warn)
    rows = q(con, """
        SELECT f.fueltype, count(*) AS negative_hours, min(mwh) AS most_negative_mwh,
               count(*) FILTER (WHERE mwh < -50) AS below_minus_50
        FROM fuel f LEFT JOIN factors x USING (fueltype)
        WHERE mwh < 0 AND coalesce(x.is_generation, 1) = 1
        GROUP BY ALL ORDER BY negative_hours DESC""")
    n = sum(r["negative_hours"] for r in rows)
    results.append(check("negative_generation", "warn", n,
                         f"{n:,} negative hours for non storage fuels (small negatives are "
                         "usually station load at night)", rows))

    # Fuel sum vs reported net generation (warn)
    rows = q(con, f"""
        WITH s AS (SELECT respondent, ts, sum(mwh) AS fuel_sum FROM fuel GROUP BY ALL),
        ng AS (SELECT respondent, ts, mwh AS ng FROM region WHERE type = 'NG'),
        j AS (SELECT respondent, abs(fuel_sum - ng) / ng AS rel
              FROM s JOIN ng USING (respondent, ts) WHERE ng > 0)
        SELECT respondent, count(*) FILTER (WHERE rel > 0.05) AS hours_off_by_5pct,
               count(*) AS hours_compared,
               100.0 * count(*) FILTER (WHERE rel > 0.05) / count(*) AS pct_off,
               max(rel) * 100 AS worst_pct
        FROM j GROUP BY respondent HAVING hours_off_by_5pct > 0
        ORDER BY pct_off DESC""")
    n = sum(r["hours_off_by_5pct"] for r in rows)
    results.append(check("fuel_sum_vs_net_generation", "warn", n,
                         f"{n:,} hours where the fuel mix total differs from reported net "
                         f"generation by more than 5% ({len(rows)} BAs)", rows[:TOP]))

    # Demand anomalies (warn): zero, negative, or more than 3x the BA's median
    rows = q(con, """
        WITH d AS (SELECT respondent, ts, mwh FROM region WHERE type = 'D' AND mwh IS NOT NULL),
        med AS (SELECT respondent, median(mwh) AS med FROM d GROUP BY respondent)
        SELECT respondent, any_value(med.med) AS median_mwh,
               count(*) FILTER (WHERE mwh <= 0) AS zero_or_negative,
               count(*) FILTER (WHERE mwh > 3 * med.med) AS spikes,
               max(mwh) AS max_mwh
        FROM d JOIN med USING (respondent)
        GROUP BY respondent
        HAVING zero_or_negative + spikes > 0
        ORDER BY zero_or_negative + spikes DESC""")
    n = sum(r["zero_or_negative"] + r["spikes"] for r in rows)
    results.append(check("demand_anomalies", "warn", n,
                         f"{n:,} demand hours that are zero, negative, or over 3x the BA median",
                         rows[:TOP]))

    # Freshness (info): BAs that stopped reporting well before the latest hour
    rows = q(con, """
        WITH last AS (SELECT respondent, max(ts) AS last_hour FROM fuel GROUP BY respondent),
        top AS (SELECT max(last_hour) AS latest FROM last)
        SELECT respondent, last_hour, date_diff('hour', last_hour, latest) AS hours_behind
        FROM last, top WHERE date_diff('hour', last_hour, latest) > 48
        ORDER BY hours_behind DESC""")
    results.append({"check": "stale_balancing_authorities", "severity": "info", "count": len(rows),
                    "summary": f"{len(rows)} BAs more than 48 hours behind the latest hour "
                               "(often retired or merged BAs)", "examples": rows[:TOP]})
    if has_ix:
        results += interchange_checks(con)
    return results


def interchange_checks(con):
    results = []
    rows = q(con, f"""
        SELECT fromba, toba, ts, count(*) AS copies FROM ix GROUP BY ALL HAVING count(*) > 1
        ORDER BY copies DESC, ts LIMIT {TOP}""")
    n = q(con, """SELECT count(*) AS n FROM (SELECT 1 FROM ix GROUP BY fromba, toba, ts HAVING count(*) > 1)""")[0]["n"]
    results.append(check("duplicate_interchange_rows", "fail", n, f"{n:,} interchange keys appear more than once", rows))

    # Both sides of a tie line should report the same flow with opposite signs
    rows = q(con, f"""
        WITH a AS (SELECT fromba, toba, ts, mwh FROM ix WHERE mwh IS NOT NULL),
        j AS (SELECT a.fromba, a.toba, a.ts, a.mwh AS ab, b.mwh AS ba
              FROM a JOIN a b ON a.fromba = b.toba AND a.toba = b.fromba AND a.ts = b.ts
              WHERE a.fromba < a.toba)
        SELECT fromba, toba, count(*) AS hours_both_reported,
               count(*) FILTER (WHERE abs(ab + ba) > greatest(50, 0.1 * greatest(abs(ab), abs(ba)))) AS hours_disagree,
               median(abs(ab + ba)) AS median_gap_mwh
        FROM j GROUP BY 1, 2 HAVING hours_disagree > 0 ORDER BY hours_disagree DESC""")
    n = sum(r["hours_disagree"] for r in rows)
    results.append(check("interchange_pair_disagreement", "warn", n,
                         f"{n:,} hours where the two sides of a tie line report different flows "
                         f"({len(rows)} pairs); the build averages the two", rows[:TOP]))

    # Each BA's flows with its neighbors should add up to its reported total interchange
    rows = q(con, f"""
        WITH s AS (SELECT fromba AS respondent, ts, sum(mwh) AS pairs FROM ix GROUP BY 1, 2),
        ti AS (SELECT respondent, ts, mwh AS ti FROM region WHERE type = 'TI' AND mwh IS NOT NULL)
        SELECT respondent, count(*) AS hours_compared,
               count(*) FILTER (WHERE abs(pairs - ti) > greatest(100, 0.05 * abs(ti))) AS hours_off,
               median(abs(pairs - ti)) AS median_gap_mwh
        FROM s JOIN ti USING (respondent, ts) GROUP BY 1 HAVING hours_off > 0 ORDER BY hours_off DESC""")
    n = sum(r["hours_off"] for r in rows)
    results.append(check("interchange_vs_total", "warn", n,
                         f"{n:,} hours where a BA's flows with each neighbor don't add up to its "
                         f"reported total interchange ({len(rows)} BAs)", rows[:TOP]))

    # Neighbors with no generation data: Canadian and Mexican grids, and BAs that don't report fuels
    rows = q(con, """
        WITH codes AS (SELECT DISTINCT toba AS code FROM ix UNION SELECT DISTINCT fromba FROM ix)
        SELECT code FROM codes WHERE code NOT IN (SELECT DISTINCT respondent FROM fuel)
          AND code NOT IN ('US48', 'CAL', 'CAR', 'CENT', 'FLA', 'MIDA', 'MIDW', 'NE', 'NY', 'NW', 'SE', 'SW', 'TEN', 'TEX')
        ORDER BY 1""")
    results.append({"check": "interchange_without_generation", "severity": "info", "count": len(rows),
                    "summary": f"{len(rows)} grids trade power but report no generation by fuel: "
                               + (", ".join(r["code"] for r in rows) or "none")
                               + ". Power from them is assigned the US average intensity for that hour, as EIA does.",
                    "examples": rows})
    return results


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", default=str(HERE / "data" / "raw"), help="folder holding fuel/ and region/")
    ap.add_argument("--out", default=str(HERE / "data" / "quality" / "report.json"))
    ap.add_argument("--strict", action="store_true", help="exit 1 if any check fails")
    a = ap.parse_args()

    raw = Path(a.raw)
    if not raw.is_absolute():
        raw = (Path.cwd() / raw).resolve()
    con = duckdb.connect()
    has_ix = setup(con, raw)
    results = run(con, has_ix)

    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "checks": results,
    }, indent=2, default=str))

    marks = {"pass": "ok  ", "info": "info", "warn": "WARN", "fail": "FAIL"}
    for r in results:
        print(f"[{marks[r['severity']]}] {r['check']}: {r['summary']}")
    print(f"\nReport written to {out}")
    if a.strict and any(r["severity"] == "fail" for r in results):
        sys.exit(1)


if __name__ == "__main__":
    main()
