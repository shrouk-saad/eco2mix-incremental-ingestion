"""DuckDB storage: one table keyed by timestamp, plus an audit table of runs."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime

import duckdb

from ingest.api import FIELDS

MEASURES = [f for f in FIELDS if f != "date_heure"]

DDL = f"""
create table if not exists eco2mix_quarter_hour (
    date_heure   timestamptz primary key,
    {", ".join(f"{m} integer" for m in MEASURES)},
    record_hash  varchar not null,
    first_loaded_at timestamptz not null,
    last_updated_at timestamptz not null,
    last_run_id  integer not null
);
create sequence if not exists run_id_seq;
create table if not exists ingestion_runs (
    run_id        integer primary key,
    started_at    timestamptz not null,
    finished_at   timestamptz,
    window_start  timestamptz,
    fetched       integer,
    inserted      integer,
    updated       integer,
    unchanged     integer,
    status        varchar not null
);
"""


def connect(path: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(path)
    con.execute("set TimeZone = 'UTC'")  # store and report every timestamp in UTC
    con.execute(DDL)
    return con


def record_hash(record: dict) -> str:
    """Hash of the measures only, so a re-delivered identical record is a no-op."""
    payload = json.dumps({m: record.get(m) for m in MEASURES}, sort_keys=True)
    return hashlib.sha256(payload.encode()).hexdigest()


def watermark(con: duckdb.DuckDBPyConnection) -> datetime | None:
    """Latest quarter-hour whose actual consumption is known.

    Rows after it only hold forecasts and will be filled in by later runs.
    """
    return con.execute(
        "select max(date_heure) from eco2mix_quarter_hour where consommation is not null"
    ).fetchone()[0]


def start_run(con: duckdb.DuckDBPyConnection, started_at: datetime) -> int:
    run_id = con.execute("select nextval('run_id_seq')").fetchone()[0]
    con.execute(
        "insert into ingestion_runs (run_id, started_at, status) values (?, ?, 'running')",
        [run_id, started_at],
    )
    return run_id


def finish_run(
    con, run_id: int, finished_at: datetime, window_start, stats: dict, status: str
) -> None:
    con.execute(
        """update ingestion_runs set finished_at = ?, window_start = ?, fetched = ?, inserted = ?,
           updated = ?, unchanged = ?, status = ? where run_id = ?""",
        [
            finished_at,
            window_start,
            stats.get("fetched"),
            stats.get("inserted"),
            stats.get("updated"),
            stats.get("unchanged"),
            status,
            run_id,
        ],
    )


def upsert(con: duckdb.DuckDBPyConnection, records: list[dict], run_id: int, now: datetime) -> dict:
    """Insert new keys, update changed ones, skip identical ones. One transaction."""
    if not records:
        return {"fetched": 0, "inserted": 0, "updated": 0, "unchanged": 0}
    rows = [[r["date_heure"]] + [r.get(m) for m in MEASURES] + [record_hash(r)] for r in records]
    cols = ["date_heure"] + MEASURES + ["record_hash"]
    con.execute("begin")
    try:
        con.execute(
            f"create or replace temp table incoming ({', '.join(c + (' timestamptz' if c == 'date_heure' else ' varchar' if c == 'record_hash' else ' integer') for c in cols)})"
        )
        con.executemany(f"insert into incoming values ({', '.join('?' * len(cols))})", rows)
        # the API should never return a key twice; if it does, keep the last occurrence
        dupes = con.execute(
            "select count(*) - count(distinct date_heure) from incoming"
        ).fetchone()[0]
        if dupes:
            con.execute(
                "create or replace temp table incoming as select * from incoming "
                "qualify row_number() over (partition by date_heure order by rowid desc) = 1"
            )
        inserted, updated = con.execute("""
            select count(*) filter (where t.date_heure is null),
                   count(*) filter (where t.date_heure is not null and t.record_hash <> i.record_hash)
            from incoming i left join eco2mix_quarter_hour t using (date_heure)
        """).fetchone()
        set_clause = ", ".join(f"{m} = excluded.{m}" for m in MEASURES)
        con.execute(
            f"""
            insert into eco2mix_quarter_hour
            select *, ?::timestamptz, ?::timestamptz, ?::integer from incoming
            on conflict (date_heure) do update set {set_clause}, record_hash = excluded.record_hash,
                last_updated_at = excluded.last_updated_at, last_run_id = excluded.last_run_id
            where eco2mix_quarter_hour.record_hash <> excluded.record_hash
        """,
            [now, now, run_id],
        )
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
    total = len(rows) - dupes
    return {
        "fetched": len(records),
        "inserted": inserted,
        "updated": updated,
        "unchanged": total - inserted - updated,
        "duplicates_in_payload": dupes,
    }
