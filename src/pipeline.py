"""Async Postgres ingest + background job queue (asyncpg)."""
from __future__ import annotations

import asyncio
import json
import random
from datetime import datetime, timedelta, timezone
from typing import Iterable

import asyncpg

BASE_TS = datetime(2026, 1, 1, tzinfo=timezone.utc)


def make_rows(start_id: int, n: int, seed: int = 1) -> list[tuple]:
    """Deterministic synthetic rows: (id, source_id, ts, score, payload_json)."""
    rng = random.Random(seed + start_id)
    rows = []
    for i in range(start_id, start_id + n):
        rows.append((
            i,
            rng.randrange(1, 5001),
            BASE_TS + timedelta(seconds=rng.randrange(0, 90 * 86400)),
            rng.random(),
            json.dumps({"k": rng.randrange(100), "tag": f"t{rng.randrange(50)}"}),
        ))
    return rows


async def insert_rowwise(pool: asyncpg.Pool, rows: Iterable[tuple]) -> None:
    """Baseline: one INSERT round-trip per row."""
    async with pool.acquire() as con:
        for r in rows:
            await con.execute(
                "INSERT INTO events VALUES ($1,$2,$3,$4,$5::jsonb)", *r)


async def insert_executemany(pool: asyncpg.Pool, rows: list[tuple]) -> None:
    async with pool.acquire() as con:
        await con.executemany(
            "INSERT INTO events VALUES ($1,$2,$3,$4,$5::jsonb)", rows)


async def insert_copy(pool: asyncpg.Pool, rows: list[tuple]) -> None:
    async with pool.acquire() as con:
        await _copy_jsonb(con, rows)


async def _copy_jsonb(con: asyncpg.Connection, rows: list[tuple]) -> None:
    # COPY uses the binary protocol; jsonb binary = 1 version byte + UTF-8 text.
    await con.set_type_codec(
        "jsonb", encoder=lambda s: b"\x01" + s.encode(),
        decoder=lambda b: json.loads(b[1:]), schema="pg_catalog",
        format="binary")
    await con.copy_records_to_table(
        "events", records=rows,
        columns=["id", "source_id", "ts", "score", "payload"])


async def ingest_concurrent(pool: asyncpg.Pool, total: int, batch: int = 50_000,
                            concurrency: int = 4) -> None:
    """Generate and COPY `total` rows in batches with bounded concurrency."""
    sem = asyncio.Semaphore(concurrency)

    async def one(start: int, n: int) -> None:
        async with sem:
            rows = await asyncio.to_thread(make_rows, start, n)
            await insert_copy(pool, rows)

    tasks = [one(s, min(batch, total - s)) for s in range(0, total, batch)]
    await asyncio.gather(*tasks)


# ---- job queue: FOR UPDATE SKIP LOCKED -------------------------------------

async def enqueue(pool: asyncpg.Pool, n: int) -> None:
    async with pool.acquire() as con:
        await con.execute(
            "INSERT INTO jobs (payload) SELECT jsonb_build_object('n', g) "
            "FROM generate_series(1, $1) g", n)


async def claim_one(con: asyncpg.Connection):
    return await con.fetchrow(
        """
        UPDATE jobs SET status='running', locked_at=now()
        WHERE id = (
            SELECT id FROM jobs WHERE status='pending'
            ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1)
        RETURNING id, payload
        """)


async def worker(pool: asyncpg.Pool, work_seconds: float, done: list[int]) -> None:
    while True:
        async with pool.acquire() as con:
            job = await claim_one(con)
            if job is None:
                return
        await asyncio.sleep(work_seconds)          # simulated I/O-bound work
        async with pool.acquire() as con:
            await con.execute(
                "UPDATE jobs SET status='done', done_at=now() WHERE id=$1", job["id"])
        done.append(job["id"])


async def run_workers(pool: asyncpg.Pool, n_workers: int,
                      work_seconds: float = 0.01) -> list[int]:
    done: list[int] = []
    await asyncio.gather(*(worker(pool, work_seconds, done) for _ in range(n_workers)))
    return done
