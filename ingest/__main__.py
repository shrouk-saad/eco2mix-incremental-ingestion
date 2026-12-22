"""CLI: python -m ingest [--db data/eco2mix.duckdb] [--full-refresh] [--lookback-hours 24]"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import timedelta
from pathlib import Path

from ingest import pipeline

parser = argparse.ArgumentParser(prog="python -m ingest")
parser.add_argument("--db", default="data/eco2mix.duckdb")
parser.add_argument(
    "--full-refresh", action="store_true", help="ignore the watermark and reload everything"
)
parser.add_argument("--lookback-hours", type=int, default=24)
args = parser.parse_args()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
Path(args.db).parent.mkdir(parents=True, exist_ok=True)
stats = pipeline.run(
    args.db, lookback=timedelta(hours=args.lookback_hours), full_refresh=args.full_refresh
)
print(json.dumps(stats, default=str, indent=2))

summary = os.environ.get("GITHUB_STEP_SUMMARY")
if summary:  # nice table in the GitHub Actions run page
    with open(summary, "a", encoding="utf-8") as fh:
        fh.write("| metric | value |\n|---|---|\n")
        fh.write("".join(f"| {k} | {v} |\n" for k, v in stats.items()))
