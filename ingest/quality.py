"""Data quality checks run after every load (by the Airflow DAG or `python -m ingest.quality`).

Each check returns a row (name, passed, detail). A failed check fails the
Airflow task, so a bad load is visible and alerts instead of passing silently.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import duckdb

log = logging.getLogger(__name__)

# Plausibility bounds for France (MW and gCO2/kWh). The national consumption record
# is about 102 GW; the CO2 intensity of French power rarely leaves 10-150 g/kWh.
CONSUMPTION_MW = (20_000, 120_000)
CO2_G_PER_KWH = (0, 200)
# RTE publishes actual values with a lag of about one hour; the DAG runs every 6 hours.
MAX_LAG = timedelta(hours=6)


class DataQualityError(RuntimeError):
    pass


@dataclass
class Check:
    name: str
    passed: bool
    detail: str


def run_checks(db_path: str, now: datetime | None = None) -> list[Check]:
    now = now or datetime.now(UTC)
    con = duckdb.connect(db_path, read_only=True)
    con.execute("set TimeZone = 'UTC'")
    q = lambda sql, *p: con.execute(sql, list(p)).fetchone()  # noqa: E731
    checks: list[Check] = []

    (rows,) = q("select count(*) from eco2mix_quarter_hour")
    checks.append(Check("table_not_empty", rows > 0, f"{rows} rows"))

    (dupes,) = q("select count(*) - count(distinct date_heure) from eco2mix_quarter_hour")
    checks.append(Check("unique_quarter_hours", dupes == 0, f"{dupes} duplicated timestamps"))

    (misaligned,) = q("""select count(*) from eco2mix_quarter_hour
                         where extract(minute from date_heure) % 15 <> 0 or extract(second from date_heure) <> 0""")
    checks.append(
        Check("aligned_on_quarter_hours", misaligned == 0, f"{misaligned} misaligned timestamps")
    )

    first, watermark = (
        q("""select min(date_heure), max(date_heure) filter (where consommation is not null)
                            from eco2mix_quarter_hour""")
    )
    if watermark is None:
        checks.append(Check("no_gap_until_watermark", False, "no actual consumption loaded"))
        checks.append(Check("fresh_data", False, "no actual consumption loaded"))
    else:
        expected = int((watermark - first).total_seconds() // 900) + 1
        (actual,) = q(
            "select count(consommation) from eco2mix_quarter_hour where date_heure <= ?", watermark
        )
        checks.append(
            Check(
                "no_gap_until_watermark",
                actual == expected,
                f"{actual} of {expected} quarter-hours have an actual consumption",
            )
        )
        lag = now - watermark
        checks.append(
            Check(
                "fresh_data",
                lag <= MAX_LAG,
                f"latest actual value {watermark:%Y-%m-%d %H:%M} UTC, {lag.total_seconds() / 3600:.1f} h old",
            )
        )

    lo, hi = CONSUMPTION_MW
    (bad,) = q(
        "select count(*) from eco2mix_quarter_hour where consommation not between ? and ?", lo, hi
    )
    checks.append(Check("consumption_in_range", bad == 0, f"{bad} values outside {lo:,}-{hi:,} MW"))

    lo, hi = CO2_G_PER_KWH
    (bad,) = q(
        "select count(*) from eco2mix_quarter_hour where taux_co2 not between ? and ?", lo, hi
    )
    checks.append(
        Check("co2_intensity_in_range", bad == 0, f"{bad} values outside {lo}-{hi} g/kWh")
    )

    last = q("select run_id, status from ingestion_runs order by run_id desc limit 1")
    checks.append(
        Check(
            "last_run_succeeded",
            last is not None and last[1] == "success",
            "no run logged" if last is None else f"run {last[0]}: {last[1]}",
        )
    )
    con.close()
    return checks


def assert_quality(db_path: str, now: datetime | None = None) -> list[Check]:
    """Run every check, log them, and raise if any failed."""
    checks = run_checks(db_path, now)
    for c in checks:
        log.info("%s %s: %s", "PASS" if c.passed else "FAIL", c.name, c.detail)
    failed = [c.name for c in checks if not c.passed]
    if failed:
        raise DataQualityError(f"{len(failed)} check(s) failed: {', '.join(failed)}")
    return checks


if __name__ == "__main__":
    import sys

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        assert_quality(sys.argv[1] if len(sys.argv) > 1 else "data/eco2mix.duckdb")
    except DataQualityError as exc:
        log.error("%s", exc)
        sys.exit(1)
