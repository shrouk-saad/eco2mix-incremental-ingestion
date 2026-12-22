"""Tests run offline: the API is replaced by an in-memory fake."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import duckdb
import pytest
import requests

from ingest import api, pipeline

T0 = datetime(2026, 12, 1, tzinfo=UTC)


def rec(i: int, consommation: int | None = 50_000, **kw) -> dict:
    r = {f: None for f in api.FIELDS}
    r.update(
        date_heure=(T0 + timedelta(minutes=15 * i)).isoformat(),
        consommation=consommation,
        nucleaire=40_000,
        taux_co2=30,
    )
    r.update(kw)
    return r


class FakeApi:
    """Serves the records whose timestamp is >= since, like the real endpoint."""

    def __init__(self, records):
        self.records = records
        self.calls: list[datetime | None] = []

    def __call__(self, since):
        self.calls.append(since)
        return [
            r
            for r in self.records
            if since is None or datetime.fromisoformat(r["date_heure"]) >= since
        ]


def table(db):
    con = duckdb.connect(db)
    con.execute("set TimeZone = 'UTC'")
    return con


def test_first_run_loads_everything(db):
    fake = FakeApi([rec(i) for i in range(10)])
    stats = pipeline.run(db, fetch=fake)
    assert fake.calls == [None]
    assert (stats["inserted"], stats["updated"], stats["unchanged"]) == (10, 0, 0)
    assert stats["rows_in_table"] == 10


def test_rerun_is_idempotent(db):
    fake = FakeApi([rec(i) for i in range(10)])
    pipeline.run(db, fetch=fake)
    stats = pipeline.run(db, fetch=fake)
    assert (stats["inserted"], stats["updated"]) == (0, 0)
    assert stats["rows_in_table"] == 10


def test_incremental_window_uses_watermark_minus_lookback(db):
    fake = FakeApi([rec(i) for i in range(10)])
    pipeline.run(db, fetch=fake)
    pipeline.run(db, fetch=fake, lookback=timedelta(hours=1))
    watermark = T0 + timedelta(minutes=15 * 9)
    assert fake.calls[-1] == watermark - timedelta(hours=1)


def test_watermark_ignores_forecast_only_rows(db):
    # rows 8 and 9 are in the future: only forecasts, no actual consumption yet
    fake = FakeApi(
        [rec(i) for i in range(8)] + [rec(i, consommation=None, prevision_j=1) for i in (8, 9)]
    )
    stats = pipeline.run(db, fetch=fake)
    assert stats["new_watermark"] == T0 + timedelta(minutes=15 * 7)


def test_late_values_update_rows_without_duplicates(db):
    records = [rec(i) for i in range(8)] + [rec(i, consommation=None) for i in (8, 9)]
    fake = FakeApi(records)
    pipeline.run(db, fetch=fake)
    first_loaded = (
        table(db)
        .execute(
            "select first_loaded_at from eco2mix_quarter_hour order by date_heure desc limit 1"
        )
        .fetchone()[0]
    )

    fake.records = [rec(i) for i in range(8)] + [
        rec(8, consommation=51_000),
        rec(9, consommation=52_000),
        rec(10),
    ]
    stats = pipeline.run(db, fetch=fake)
    assert (stats["inserted"], stats["updated"]) == (1, 2)
    con = table(db)
    assert con.execute(
        "select count(*), count(distinct date_heure) from eco2mix_quarter_hour"
    ).fetchone() == (11, 11)
    row = con.execute(
        "select consommation, first_loaded_at, last_run_id from eco2mix_quarter_hour "
        "where date_heure = ?",
        [T0 + timedelta(minutes=15 * 9)],
    ).fetchone()
    assert row[0] == 52_000 and row[1] == first_loaded and row[2] == 2


def test_duplicate_keys_in_payload_are_collapsed(db):
    fake = FakeApi([rec(0, consommation=1), rec(0, consommation=2), rec(1)])
    stats = pipeline.run(db, fetch=fake)
    assert stats["duplicates_in_payload"] == 1
    assert stats["rows_in_table"] == 2


def test_failed_fetch_is_audited_and_changes_nothing(db):
    pipeline.run(db, fetch=FakeApi([rec(0)]))

    def broken(_since):
        raise api.ApiError("HTTP 503")

    with pytest.raises(api.ApiError):
        pipeline.run(db, fetch=broken)
    con = table(db)
    assert con.execute("select count(*) from eco2mix_quarter_hour").fetchone()[0] == 1
    assert con.execute("select status from ingestion_runs order by run_id").fetchall() == [
        ("success",),
        ("failed",),
    ]


class FakeResponse:
    def __init__(self, status, payload=None):
        self.status_code, self._payload, self.text = status, payload, str(payload)

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, *_a, **_kw):
        self.calls += 1
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def test_api_retries_transient_errors():
    session = FakeSession(
        [requests.ConnectionError("boom"), FakeResponse(503), FakeResponse(200, [rec(0)])]
    )
    assert len(api.fetch_since(None, session=session, backoff_seconds=0)) == 1
    assert session.calls == 3


def test_api_fails_fast_on_client_errors():
    session = FakeSession([FakeResponse(400, {"error": "bad query"})])
    with pytest.raises(api.ApiError):
        api.fetch_since(None, session=session, backoff_seconds=0)
    assert session.calls == 1
