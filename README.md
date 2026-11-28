# OrbitWatch

[![CI](https://github.com/smymuna/orbitwatch/actions/workflows/ci.yml/badge.svg)](https://github.com/smymuna/orbitwatch/actions/workflows/ci.yml)
[![Collect](https://github.com/smymuna/orbitwatch/actions/workflows/collect.yml/badge.svg)](https://github.com/smymuna/orbitwatch/actions/workflows/collect.yml)
[![Site](https://github.com/smymuna/orbitwatch/actions/workflows/site.yml/badge.svg)](https://smymuna.github.io/orbitwatch/)
![Python](https://img.shields.io/badge/python-3.12-blue)
![Dagster](https://img.shields.io/badge/orchestration-Dagster-4f43dd)
![dbt](https://img.shields.io/badge/transform-dbt-ff694b)
![DuckDB](https://img.shields.io/badge/warehouse-DuckDB-fff000)

**A space traffic data pipeline.** Several times a day it snapshots the orbit of every tracked
satellite, rocket body and major debris cloud, keeps the full history, and models it into a warehouse
that answers questions like: *which satellites manoeuvred this week, what came back down,
who owns what is up there, and which objects will pass dangerously close in the next 24
hours?*

**Live: [smymuna.github.io/orbitwatch](https://smymuna.github.io/orbitwatch/)**: the newest
snapshot on a globe you can search and click, with the warehouse's close approaches,
re-entries, manoeuvres, launches and owners. Rebuilt after every collection.

**First full run on GitHub Actions (7 October 2026):**

| | |
|---|---|
| Objects ever catalogued / still in orbit | **70,882 / 35,214** (20,195 satellites, 12,534 debris, 2,430 rocket bodies) |
| Biggest owners in orbit | US 18,532 (mostly Starlink), CIS 6,667, PRC 6,169 |
| Launches | 2025 was a record with **315 launches**; 3,169 of 4,492 payloads were Starlink |
| Re-entries | 25 objects came back down in the past week; 22 more have a perigee under 250 km (mostly old Starlinks being deorbited) |
| Close approaches | **19,301 objects** screened: 43,492 pairs predicted within 5 km in the next 24 h, closest **19 m** (Yaogan-35 01A × Starlink-34312, at 11.8 km/s). Verified by independent 1-second propagation. |

## Why this is a data engineering problem

The data source only gives **the present**. CelesTrak publishes the current orbit of
every object and the current catalogue, but no history. So the pipeline has to:

- **Build its own history**: keep every snapshot, immutable, and derive everything else
  from it ([ADR 0001](docs/adr/0001-build-our-own-history.md)).
- **Respect a strict source:** CelesTrak refreshes every 2 hours and answers repeat
  downloads with HTTP 403 "data has not updated". That is *nothing new*, not an error, and
  hammering it gets your IP blocked.
- **Track change over time:** a type 2 slowly changing dimension built from snapshots
  ([ADR 0002](docs/adr/0002-scd2-from-snapshots-not-dbt-snapshot.md)).
- **Do real computation:** propagate ~20,000 orbits with SGP4 and screen 200 million
  possible pairs efficiently ([ADR 0003](docs/adr/0003-close-approach-screening.md)).

## Architecture

```mermaid
flowchart LR
    CT[(CelesTrak<br/>GP groups + SATCAT)] -->|every 6 h, polite| I[Ingest assets<br/>Python]
    I --> R[(raw/<br/>exact bytes, gzip)]
    I --> B[(bronze/<br/>typed Parquet,<br/>by snapshot date)]
    B --> S[dbt incremental models<br/>new snapshots only]
    S --> M[dbt marts<br/>SCD2 history, orbit changes,<br/>re-entries, population, launches]
    S --> C[Close-approach screening<br/>SGP4 + KD-tree, Python]
    C --> M2[mart_close_approaches]
    M --> W[(DuckDB warehouse)]
    M2 --> W
    B -.->|each run| GR[(GitHub Releases<br/>history archive)]
    W -.->|orbitwatch-export| WEB[Website<br/>GitHub Pages]
```

Orchestrated by **Dagster** as software-defined assets. The dbt models are Dagster assets
too (via `dagster-dbt`), and the Python screening asset sits *between* dbt models, so
Dagster runs dbt in two parts around it. dbt tests appear as Dagster asset checks.

| Layer | Contents |
|---|---|
| `raw/` | Every download exactly as received, gzipped. Replayable. |
| `bronze/` | Typed Parquet per download, Hive-partitioned by `snapshot_date` |
| `staging` | `stg_satcat_latest` (newest catalogue row per object), `stg_satcat_changes` (tracked attributes, only when they change) |
| `marts` | `dim_object`, `dim_object_history` (SCD2), `fct_element_sets`, `fct_orbit_changes`, `fct_reentries`, `mart_reentry_watch`, `mart_orbit_population`, `mart_launches_by_year`, `mart_owners_in_orbit`, `mart_close_approaches` |

## Example questions

```sql
-- Which satellites raised or lowered their orbit this week?
select object_name, change_type, round(delta_semi_major_axis_km, 2) as km, epoch
from fct_orbit_changes where epoch >= now() - interval 7 day order by epoch desc;

-- Closest predicted approaches in the next 24 hours
select object_a, object_b, round(miss_km, 3) as km, round(relative_speed_kms, 1) as kms, tca
from mart_close_approaches order by miss_km limit 10;

-- When did an object's status change? (type 2 history)
select version, ops_status_code, decay_date, valid_from, valid_to
from dim_object_history where norad_cat_id = 25544 order by version;
```

## Running it

**With Docker** (Dagster UI on http://localhost:3000):

```bash
docker compose up --build
```

Then click **Materialize all**, or turn on the 6-hourly schedule under *Automation*.

**Locally** (Python 3.12+):

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
dagster dev -m orbitwatch.definitions                   # UI on :3000
# or headless:
dagster job execute -m orbitwatch.definitions -j refresh
duckdb data/warehouse.duckdb                            # explore the marts
```

To start from the published archive instead of an empty history, download `bronze-*.tar.gz`
files from the [data releases](https://github.com/smymuna/orbitwatch/releases) and extract
them into `data/`.

## The website

[`site/index.html`](site/index.html) is a single static page. After each collection the
**Site** workflow downloads the newest warehouse from the releases, runs
`orbitwatch-export` ([export.py](src/orbitwatch/export.py)) to write two small JSON files,
and deploys to GitHub Pages:

- `orbits.json`: the latest element set of every object (about 2 MB). The browser
  propagates all ~19,000 orbits with SGP4 in a Web Worker, so positions are live, not
  pre-rendered.
- `stats.json`: the marts the page shows (close approaches, re-entries, manoeuvres,
  launches, owners).

Try it locally after a pipeline run:

```bash
orbitwatch-export --out site/data && python -m http.server -d site 8000
```

## Data quality

- **Ingestion:** the client checks every payload really is JSON or the expected CSV
  (CelesTrak answers unknown groups with HTTP 200 and a text message); typed parsing
  fails loudly on malformed records instead of loading them.
- **dbt tests:** unique element sets, value ranges (eccentricity, inclination, mean
  motion), accepted values, perigee below apogee, history versions contiguous.
- **Asset checks:** the catalogue looks complete (≥ 60,000 objects); the active-satellite
  count did not drop by more than 10% between snapshots (a truncated download, not
  satellites vanishing).

## Engineering

- **Tests:** 42 tests, 93% coverage. Parsers run on real captured CelesTrak payloads,
  including its "not updated" and "invalid group" replies. Screening is checked against a
  brute-force propagation (agreement within 50 m) and real debris data. An **offline
  end-to-end test** runs Dagster + dbt + DuckDB over two simulated days and asserts that
  an injected ISS reboost is detected as a +2 km orbit raise, and that a re-entry creates a
  new history version. A published warehouse is reopened under its release file name to
  prove every table and view still answers, and the website export is checked against it.
- **Static checks:** `ruff`, `mypy --strict`, `dagster definitions validate`.
- **CI:** lint, types, tests, Docker build with a UI smoke test.
- **Collect workflow:** a GitHub Actions run, scheduled every 6 hours, continues from the last published
  warehouse and adds only new snapshots (incremental dbt models, [ADR
  0004](docs/adr/0004-incremental-warehouse.md)), so all history is kept and runs stay fast.
  CelesTrak is retried twice, 10 minutes apart, if unreachable; a failed data test is not
  retried. A failed run still saves its snapshots, because CelesTrak keeps no history; the
  (compacted) warehouse is added only when the whole pipeline passes. Run it with
  `full_refresh` to rebuild everything from the raw snapshots.
  GitHub runs scheduled workflows on a best-effort basis and skips slots when busy; in
  practice it runs about twice a day (around 08:00 and 21:00 UTC).
- **Site workflow:** rebuilds and deploys the website after every successful collection.
- **Keep-alive workflow:** monthly, re-enables the scheduled workflows through the API so
  GitHub's 60-day inactivity rule never stops the collection.

## Limitations

- **History starts on 7 October 2026 (UTC),** the first snapshot. Orbit-change detection needs
  element sets from different days, so it fills in as the archive grows.
- **Close approaches are screening candidates,** not collision probabilities: SGP4 with GP
  elements is accurate to about 1 km at epoch and degrades by a few km per day, with no
  covariance information. A predicted 19 m pass means "within the uncertainty", not "they
  will touch". The volume is plausible: SpaceX reports ~275 collision-avoidance manoeuvres a
  day at much tighter thresholds, and the distribution of miss distances matches what random
  crossings within 5 km predict.
- **Manoeuvre detection is a heuristic:** drag only lowers orbits, so a raise above
  0.5 km between element sets is treated as a burn. Thresholds are dbt variables.
- **Coverage:** active satellites, rocket bodies (by name: "R/B", about 2,200 of the ~2,400
  in orbit, since November 2026) and four major debris clouds, not every tracked fragment.
  CelesTrak has no single download for the whole catalogue and asks clients to fetch only
  the sets they need, so about 9,800 general debris pieces are counted but not screened.
- **Day-level history:** catalogue changes and the daily population series are recorded
  once a UTC day is complete, so today's changes appear tomorrow (the current catalogue and
  re-entries are up to date within the day).
- **Single-file warehouse:** DuckDB is ideal at this size (tens of millions of rows). A
  shared deployment would move bronze to object storage and the warehouse to a server.

## Data and licence

Orbital data and the satellite catalogue from [CelesTrak](https://celestrak.org)
(Dr T.S. Kelso), derived from US Space Force tracking data. Please follow CelesTrak's
usage guidance: download each group at most once per update (every 2 hours).

Code: MIT, see [LICENSE](LICENSE).
