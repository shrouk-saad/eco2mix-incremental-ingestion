# Incremental, idempotent ingestion of French electricity data

[![tests and scheduled ingestion](https://github.com/saadshrouk1998-star/eco2mix-incremental-ingestion/actions/workflows/ingest.yml/badge.svg)](https://github.com/saadshrouk1998-star/eco2mix-incremental-ingestion/actions/workflows/ingest.yml)

## The problem

RTE publishes France's electricity consumption, generation mix and CO₂ intensity every quarter of
an hour through a public API (éCO2mix). Loading it once is easy. Loading it **every few hours,
forever, without duplicates, without missing late values and without reloading everything** is the
actual data engineering job. Real-time data has two traps:

1. Future quarter-hours already exist with **forecasts only**; the actual consumption arrives later.
2. Recent values can be **revised** after publication.

## How it works

```mermaid
flowchart LR
    W[(watermark:<br/>last quarter-hour with<br/>actual consumption)] --> S[window start =<br/>watermark − 24 h lookback]
    S --> A[ODRÉ Explore API v2.1<br/>export endpoint<br/>retries + backoff]
    A --> U{upsert on date_heure<br/>compare record hash}
    U -->|new key| I[insert]
    U -->|hash changed| P[update, keep first_loaded_at]
    U -->|identical| N[skip]
    I & P & N --> T[(eco2mix_quarter_hour)]
    U --> R[(ingestion_runs<br/>audit trail)]
```

- **Watermark on actual data, not on the latest row:** forecast-only rows do not move it, so they
  are re-read and filled in by later runs.
- **Lookback window (24 h by default):** each run re-reads the day before the watermark to catch revisions.
- **Idempotent upsert:** primary key on the timestamp, `INSERT ... ON CONFLICT DO UPDATE` only when a
  SHA-256 hash of the measures changed, all in one transaction. Re-running a load changes nothing.
- **Audit trail:** every run is logged in `ingestion_runs` (window, fetched, inserted, updated,
  unchanged, status), including failed runs, which leave the data untouched.
- **Resilience:** transient errors (network, HTTP 429, 5xx) are retried with exponential backoff;
  client errors fail fast. A duplicated key in a payload is collapsed, never double-loaded.
- **Orchestration:** a GitHub Actions schedule runs the load every 6 hours. The DuckDB file is carried
  from one run to the next through the Actions cache, so each scheduled run is a true incremental load.
  A `Makefile` gives the same commands locally.

Stack: Python (requests), DuckDB, pytest, GitHub Actions.

## Run it in 3 commands

```bash
pip install -r requirements.txt
python -m ingest            # first run = full load, then incremental
python -m pytest -q         # offline tests with a fake API
```

Other commands: `python -m ingest --full-refresh`, `make runs` (audit trail).

## Key numbers (measured on 18 December 2026)

| Run | Window | Fetched | Inserted | Updated | Unchanged | Time |
|---|---|---:|---:|---:|---:|---:|
| 1 (initial load) | whole API window | 4,704 | **4,704** | 0 | 0 | 6.5 s |
| 2 (re-run) | 24 h before watermark | 237 | **0** | **0** | 237 | 1.1 s |
| 3 (re-run) | 24 h before watermark | 237 | **0** | **0** | 237 | 1.2 s |

- The API exposes a rolling window of **4,704 quarter-hours** (31 October to 19 December 2026 at the
  time of the run, including forecasts); 4,564 of them already had an actual consumption value.
- Re-runs fetch only **5% of the volume** (237 of 4,704 rows) and are idempotent: 0 inserts, 0 updates.
- **9 pytest tests**, all passing, run offline in about 1 second: full load, idempotent re-run,
  watermark and lookback window, forecast rows not moving the watermark, late values updating rows
  without duplicates (and keeping `first_loaded_at`), duplicate keys in a payload, failed run audited
  with no data change, retry on transient errors, fail-fast on client errors.

## Data source and licence

- Data: [éCO2mix national real-time data](https://odre.opendatasoft.com/explore/dataset/eco2mix-national-tr/),
  RTE, published on ODRÉ (Open Data Réseaux Énergies) under the Licence Ouverte v2.0 (Etalab).
  Fetched at run time, not stored in this repository.
- Code: MIT licence.

## Author

Shrouk Saad, Data Engineer / Analytics Engineer (SQL, dbt, Snowflake, Python, Power BI).
[LinkedIn](https://www.linkedin.com/in/s-shrouk/)
