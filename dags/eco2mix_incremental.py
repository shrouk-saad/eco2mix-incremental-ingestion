"""
### eco2mix incremental ingestion

Every 6 hours: incremental load of RTE eCO2mix real-time data into DuckDB
(watermark, 24 h lookback, idempotent upsert), then data quality checks, then a
run report. A failed quality check fails the run, so a bad load never passes silently.

- `max_active_runs=1`: two runs never write to the same DuckDB file at once.
- Retries with exponential backoff on the load task, on top of the HTTP retries
  already done by the API client.
- `catchup=False`: the load is driven by its own watermark, not by the logical
  date, so missed schedules are caught up by the next run anyway.
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR))  # the `ingest` package lives next to this folder

DB_PATH = os.environ.get("ECO2MIX_DB", str(PROJECT_DIR / "data" / "eco2mix.duckdb"))

log = logging.getLogger(__name__)


@dag(
    dag_id="eco2mix_incremental",
    schedule="17 */6 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
    },
    tags=["ingestion", "duckdb", "data-quality"],
    doc_md=__doc__,
)
def eco2mix_incremental():
    @task(execution_timeout=timedelta(minutes=10))
    def load() -> dict:
        from ingest import pipeline

        Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
        stats = pipeline.run(DB_PATH)
        # XCom values must be JSON-serialisable
        return {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in stats.items()}

    @task(retries=0)  # a failed check is a data problem, retrying would not fix it
    def quality_checks(stats: dict) -> list[dict]:
        from ingest import quality

        checks = quality.assert_quality(DB_PATH)
        return [{"name": c.name, "passed": c.passed, "detail": c.detail} for c in checks]

    @task(retries=0)
    def report(stats: dict, checks: list[dict]) -> None:
        log.info(
            "run %s: fetched %s, inserted %s, updated %s, unchanged %s, watermark %s, %s/%s checks passed",
            stats["run_id"],
            stats["fetched"],
            stats["inserted"],
            stats["updated"],
            stats["unchanged"],
            stats["new_watermark"],
            sum(c["passed"] for c in checks),
            len(checks),
        )

    stats = load()
    report(stats, quality_checks(stats))


eco2mix_incremental()
