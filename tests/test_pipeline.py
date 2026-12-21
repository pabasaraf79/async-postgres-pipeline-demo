import os

import asyncpg
import pytest
import pytest_asyncio

from src import pipeline as p

DSN = os.environ.get("DEMO_DSN", "postgresql://localhost/postgres")
SCHEMA = open(os.path.join(os.path.dirname(__file__), "..", "schema.sql")).read()


@pytest_asyncio.fixture
async def pool():
    pool = await asyncpg.create_pool(DSN, min_size=2, max_size=8)
    async with pool.acquire() as con:
        await con.execute(SCHEMA)
    yield pool
    await pool.close()


def test_make_rows_is_deterministic():
    assert p.make_rows(0, 50) == p.make_rows(0, 50)
    assert len({r[0] for r in p.make_rows(10, 50)}) == 50


@pytest.mark.asyncio
@pytest.mark.parametrize("fn", [p.insert_rowwise, p.insert_executemany, p.insert_copy])
async def test_all_ingest_strategies_load_same_rows(pool, fn):
    await fn(pool, p.make_rows(0, 300))
    async with pool.acquire() as con:
        assert await con.fetchval("SELECT count(*) FROM events") == 300
        assert await con.fetchval("SELECT count(DISTINCT id) FROM events") == 300


@pytest.mark.asyncio
async def test_concurrent_ingest_has_no_gaps_or_dupes(pool):
    await p.ingest_concurrent(pool, 2500, batch=500, concurrency=3)
    async with pool.acquire() as con:
        assert await con.fetchval("SELECT count(*) FROM events") == 2500
        assert await con.fetchval("SELECT max(id) FROM events") == 2499


@pytest.mark.asyncio
async def test_duplicate_primary_key_is_rejected(pool):
    await p.insert_copy(pool, p.make_rows(0, 10))
    with pytest.raises(asyncpg.UniqueViolationError):
        await p.insert_copy(pool, p.make_rows(5, 10))


@pytest.mark.asyncio
async def test_each_job_processed_exactly_once_with_many_workers(pool):
    await p.enqueue(pool, 120)
    done = await p.run_workers(pool, 12, work_seconds=0.001)
    assert sorted(done) == list(range(1, 121))      # no job lost or double-run
    async with pool.acquire() as con:
        assert await con.fetchval("SELECT count(*) FROM jobs WHERE status<>'done'") == 0
