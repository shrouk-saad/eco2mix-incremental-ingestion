"""Data quality checks, offline: data is loaded through the real pipeline with a fake API."""
from __future__ import annotations

from datetime import timedelta

import pytest

from ingest import pipeline, quality
from tests.test_ingestion import T0, FakeApi, db, rec  # noqa: F401 (db is a fixture)

# "now" for the freshness check: one hour after the last actual value of a 96-row day
NOW = T0 + timedelta(minutes=15 * 95, hours=1)


def load(db, records):
    pipeline.run(db, fetch=FakeApi(records))


def failed(db, now=NOW):
    return {c.name for c in quality.run_checks(db, now) if not c.passed}


def test_clean_load_passes_every_check(db):
    load(db, [rec(i) for i in range(96)] + [rec(96 + i, consommation=None) for i in range(8)])
    checks = quality.assert_quality(db, NOW)
    assert len(checks) == 8 and all(c.passed for c in checks)


def test_gap_in_actual_values_is_detected(db):
    load(db, [rec(i) for i in range(96) if i != 40])
    assert failed(db) == {"no_gap_until_watermark"}


def test_implausible_values_are_detected(db):
    load(db, [rec(i) for i in range(95)] + [rec(95, consommation=500, taux_co2=900)])
    assert failed(db) == {"consumption_in_range", "co2_intensity_in_range"}


def test_stale_data_is_detected(db):
    load(db, [rec(i) for i in range(96)])
    assert failed(db, now=NOW + timedelta(hours=12)) == {"fresh_data"}


def test_failed_last_run_is_detected(db):
    load(db, [rec(i) for i in range(96)])

    def broken(_since):
        raise ConnectionError("API down")

    with pytest.raises(ConnectionError):
        pipeline.run(db, fetch=broken)
    assert failed(db) == {"last_run_succeeded"}
    with pytest.raises(quality.DataQualityError, match="last_run_succeeded"):
        quality.assert_quality(db, NOW)
