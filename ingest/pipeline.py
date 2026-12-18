"""One incremental run: watermark -> fetch window -> upsert -> audit."""
from __future__ import annotations

import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Callable

from ingest import api, store

log = logging.getLogger(__name__)

# Real-time values can be revised for a while after publication, so each run
# re-reads a safety window before the watermark. Re-reading is harmless because
# the upsert is idempotent (identical records are skipped).
DEFAULT_LOOKBACK = timedelta(hours=24)

Fetcher = Callable[[datetime | None], list[dict]]


def run(db_path: str, fetch: Fetcher = api.fetch_since, lookback: timedelta = DEFAULT_LOOKBACK,
        full_refresh: bool = False) -> dict:
    con = store.connect(db_path)
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    run_id = store.start_run(con, started)
    wm = None if full_refresh else store.watermark(con)
    window_start = None if wm is None else wm - lookback
    try:
        records = fetch(window_start)
        stats = store.upsert(con, records, run_id, started)
        status = "success"
    except Exception:
        store.finish_run(con, run_id, datetime.now(timezone.utc), window_start, {}, "failed")
        con.close()
        raise
    stats["seconds"] = round(time.perf_counter() - t0, 2)
    store.finish_run(con, run_id, datetime.now(timezone.utc), window_start, stats, status)
    stats.update(run_id=run_id, window_start=window_start,
                 rows_in_table=con.execute("select count(*) from eco2mix_quarter_hour").fetchone()[0],
                 new_watermark=store.watermark(con))
    con.close()
    log.info("run %s: %s", run_id, stats)
    return stats
