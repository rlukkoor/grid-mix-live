# Grid Mix Live

[![Recent hours](https://github.com/rlukkoor/grid-mix-live/actions/workflows/recent.yml/badge.svg)](https://github.com/rlukkoor/grid-mix-live/actions/workflows/recent.yml)
[![Weekly build](https://github.com/rlukkoor/grid-mix-live/actions/workflows/weekly.yml/badge.svg)](https://github.com/rlukkoor/grid-mix-live/actions/workflows/weekly.yml)

Where America's electricity comes from, hour by hour. Every balancing authority on the US grid, what it burned or harnessed each hour since 2019, and how much carbon that put in the air, from the U.S. Energy Information Administration's hourly grid data.

**Live site:** https://grid-mix-live.pages.dev

## What it does

* Hourly generation by fuel (coal, gas, nuclear, hydro, wind, solar, storage and more) for 69 balancing authorities and 14 regions, from January 2019 to the latest hour EIA has published.
* Carbon intensity for every hour, in grams of CO2e per kWh, from lifecycle emission factors.
* Power flowing between neighboring grids every hour, and consumption based carbon intensity: what each grid's customers actually use once imports are traced back to where they were made.
* A map of balancing authorities colored by either intensity, low carbon share or net imports, with arrows for the flows between them, playable hour by hour over the last week.
* Demand and the day ahead demand forecast.
* A public data quality page: every gap, spike and mismatch the checks found, shown openly and never hidden.
* Refreshes every hour. EIA publishes with about a day's delay, so "live" means the newest hours EIA has released.

## How it works

![Architecture](docs/architecture.svg)

Two pipelines feed one bucket, and the browser does the rest:

1. **History.** Every Monday a GitHub Action (`weekly.yml`) downloads the raw monthly files from R2, and `backfill.py` refetches the last two months from the EIA API (EIA revises recent data) and adds any new month. `checks.py` tests it, and `build_parquet.py` cleans it, precomputes each hour's carbon intensity and fuel shares, traces power between grids (`flows.py`), and writes one file per year. `boundaries.py` adds the map shapes. `upload.py` sends only the files that changed to R2, with `manifest.json` last so the site never sees a half finished upload.
2. **Recent hours.** A GitHub Action runs `recent.py` every hour. It fetches everything newer than the last build, applies the same cleaning, carbon math and flow tracing, and publishes a small gzipped `recent.json`.
3. **In the browser.** DuckDB WASM reads the yearly Parquet files straight from R2 with HTTP range requests. Every file is sorted by balancing authority and then hour, in small row groups, so looking at one grid downloads only that grid's rows. `recent.json` fills in the newest hours and wins wherever the two overlap.

There is no server. The site is one static `index.html`, the data is files on R2, and both pipelines run on GitHub Actions, so nothing needs to be run by hand. A small Cloudflare Worker (`cron/`) starts them on time, hourly and on Mondays, because GitHub's built in schedules never fired for this repo. The page shows when the data was last checked and warns if the hourly job falls behind.

## Data quality

EIA-930 is self reported by each grid operator, and it has quirks. The pipeline keeps raw values, flags the problems, and leaves gaps as gaps. From the first full build (January 2019 to December 2026, 28.3 million fuel rows):

| Check | Result | How it's handled |
|---|---|---|
| Duplicate rows | none | dropped if they ever appear |
| Fuel codes without an emission factor | none | the build stops (`checks.py --strict`) |
| Missing hours | 16,781 across 54 BAs | left as gaps, never filled in |
| Negative generation outside storage | 773,443 hours | kept as net generation; counted as zero for shares and intensity (mostly solar plants drawing power at night) |
| Fuel total vs reported net generation off by over 5% | 76,210 hours across 62 BAs | flagged as `mix_mismatch` |
| Demand zero, negative or over 3x the BA's median | 10,663 hours | set to null and flagged as `demand_flagged` |
| BAs that stopped reporting | 11 | history kept, marked inactive (retired or merged) |

### Carbon intensity

Intensity is generation weighted, using IPCC AR5 lifecycle medians in [`emission_factors.csv`](pipeline/emission_factors.csv): coal 820, gas 490, oil 650, solar 48, geothermal 38, hydro 24, nuclear 12 and wind 11 g CO2e/kWh. Oil and "other" aren't in the IPCC table and use stated assumptions. Storage (batteries, pumped hydro) moves energy around without making it, so it's left out of intensity and shares and reported on its own. That's the intensity of what each BA generates.

### Tracing imports

EIA-930 reports the metered flow between every pair of neighboring BAs each hour. The two sides of a tie line don't always agree, so the build averages them. Then, hour by hour, it solves for the intensity of what each BA consumes: its own generation mixed with its imports, where each import carries the consumed intensity of the BA it came from. That traces power through any number of grids back to where it was generated, one small linear system per hour (see [`flows.py`](pipeline/flows.py)).

Canadian and Mexican grids report no generation to EIA, so their power is given the US average intensity for that hour, which is how EIA treats imports. For mostly hydro Quebec and Manitoba that overstates the emissions. Flows are published about two days after the fact, a day later than generation.

### Map shapes

Each balancing authority is drawn as the counties its utilities serve. EIA Form 861 lists every utility's service territory by county and the BA it belongs to; [PUDL](https://catalyst.coop/pudl/) (Catalyst Cooperative) rolls that up into counties per BA, keyed by the same codes EIA-930 uses. `boundaries.py` publishes each BA's county list, and the page merges those counties into one outline using US Census county shapes (us-atlas). The shapes are approximate, since a county served by utilities in two BAs belongs to both, and BAs that only own power plants have no service territory to draw. Any code can be pinned to a PUDL BA ID, or blocked, in [`ba_boundaries.csv`](pipeline/ba_boundaries.csv).

## Repo layout

```
app/index.html                 the whole front end, one file, no build step
docs/architecture.svg          the diagram above
pipeline/backfill.py           EIA API -> data/raw, one Parquet file per month
pipeline/checks.py             data quality report -> data/quality/report.json
pipeline/build_parquet.py      data/raw -> data/publish (yearly Parquet + JSON)
pipeline/upload.py             data/publish -> R2, changed files only
pipeline/recent.py             newest hours -> recent.json on R2
pipeline/flows.py              pair flows and consumption based intensity
pipeline/boundaries.py         counties each BA serves (EIA-861 via PUDL) -> boundaries.json
pipeline/ba_boundaries.csv     manual code to PUDL BA ID matches, if ever needed
pipeline/sync_raw.py           keeps data/raw in step with raw/ on R2
pipeline/refresh.sh            the weekly build, run by hand
pipeline/emission_factors.csv  fuel codes, categories and CO2e factors
pipeline/r2.py                 R2 helpers (S3 API)
.github/workflows/recent.yml   hourly: recent.py
.github/workflows/weekly.yml   Mondays: sync, fetch, check, build, upload
cron/                          Cloudflare Worker that starts both workflows on schedule
```

Data is never committed. It's rebuilt by the pipeline and lives in the `gridmix` R2 bucket.

## Run it yourself

You need a free EIA API key from https://www.eia.gov/opendata and an R2 bucket with an API token.

```bash
cd pipeline
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cat > .env <<'EOF'
EIA_API_KEY=...
R2_ACCOUNT_ID=...
R2_ACCESS_KEY_ID=...
R2_SECRET_ACCESS_KEY=...
EOF

python backfill.py --start 2024-06 --end 2024-06 --respondent CISO   # quick test
python checks.py --raw data/sample

python backfill.py         # full history, a few hours, resumable
python sync_raw.py push    # copy the raw months to R2 for the weekly Action
./refresh.sh               # check, build, upload, recent
```

For the scheduled builds, add the same four values as repository secrets (`gh secret set -f pipeline/.env`).

To preview the site, set `DATA_URL` near the top of `app/index.html` to the bucket's public URL, then:

```bash
cd app && python3 -m http.server 8000     # http://localhost:8000
```

Adding `?data=<url>` to the page address points it at a different bucket without editing the file.

## Roadmap

1. **Pipeline** (done): backfill, checks, yearly Parquet, R2, hourly and weekly refresh
2. **Front end** (done): overview, fuel mix, carbon intensity with a year heatmap, compare, data quality page
3. **Flows** (done): interchange between grids, consumption based intensity that follows imports
4. **Map** (done): balancing authority shapes colored by intensity, low carbon share or net imports, with flow arrows
5. **Next**: marginal emissions (which plants respond when demand rises), and longer map playback

## Data and credits

* U.S. Energy Information Administration, Hourly Electric Grid Monitor (Form EIA-930), through the EIA Open Data API v2. EIA data is in the public domain.
* Lifecycle emission factors: IPCC AR5 Working Group III, Annex III (Schlömer et al. 2014), median values.
* Balancing authority service territories: EIA Form 861, compiled by PUDL, the Public Utility Data Liberation project (Catalyst Cooperative), CC-BY 4.0.
* County and state outlines: us-atlas (US Census Bureau cartographic boundaries).
