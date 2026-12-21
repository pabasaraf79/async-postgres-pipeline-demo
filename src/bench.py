"""Benchmarks. Writes results/results.json and results/results.md.

Usage: python -m src.bench --dsn postgresql://... [--rows 2000000]
"""
from __future__ import annotations

import argparse
import asyncio
import json
import platform
import time
from pathlib import Path

import asyncpg

from . import pipeline as p

ROOT = Path(__file__).resolve().parent.parent
QUERIES = {
    "range_by_source_and_time": (
        "SELECT count(*), avg(score) FROM events "
        "WHERE source_id = 1234 AND ts >= '2026-02-01' AND ts < '2026-02-15'"),
    "top_scores_for_source": (
        "SELECT id, score FROM events WHERE source_id = 1234 "
        "ORDER BY score DESC LIMIT 20"),
    "jsonb_tag_lookup": (
        "SELECT count(*) FROM events WHERE payload @> '{\"tag\": \"t7\"}'"),
}
INDEXES = [
    "CREATE INDEX idx_events_source_ts ON events (source_id, ts)",
    "CREATE INDEX idx_events_source_score ON events (source_id, score DESC)",
    "CREATE INDEX idx_events_payload_gin ON events USING gin (payload jsonb_path_ops)",
]


async def timed(coro):
    t = time.perf_counter()
    await coro
    return time.perf_counter() - t


async def explain_ms(con, q: str, runs: int = 3) -> tuple[float, str]:
    best, plan = 1e18, ""
    for _ in range(runs):
        rows = await con.fetch("EXPLAIN (ANALYZE, FORMAT JSON) " + q)
        j = json.loads(rows[0][0])[0]
        best = min(best, j["Execution Time"])
        plan = j["Plan"]["Node Type"]
        if plan == "Limit" or "Plans" in j["Plan"]:
            n = j["Plan"]
            while "Plans" in n:
                n = n["Plans"][0]
            plan = n["Node Type"]
    return best, plan


async def main(dsn: str, rows: int) -> None:
    pool = await asyncpg.create_pool(dsn, min_size=4, max_size=16)
    schema = (ROOT / "schema.sql").read_text()
    async with pool.acquire() as con:
        await con.execute(schema)
    out: dict = {"rows": rows, "python": platform.python_version(),
                 "cpu_count": __import__("os").cpu_count()}

    # 1) ingest strategies on a small sample (row-wise is far too slow for 2M)
    sample = 5_000
    ing = {}
    for name, fn in [("row_by_row_insert", p.insert_rowwise),
                     ("executemany", p.insert_executemany),
                     ("copy", p.insert_copy)]:
        async with pool.acquire() as con:
            await con.execute("TRUNCATE events")
        data = p.make_rows(0, sample)
        dt = await timed(fn(pool, data))
        ing[name] = {"rows": sample, "seconds": round(dt, 3),
                     "rows_per_sec": round(sample / dt)}
    out["ingest_strategies_5k_rows"] = ing

    # 2) full-size concurrent COPY ingest
    async with pool.acquire() as con:
        await con.execute("TRUNCATE events")
    dt = await timed(p.ingest_concurrent(pool, rows, batch=50_000, concurrency=4))
    async with pool.acquire() as con:
        n = await con.fetchval("SELECT count(*) FROM events")
        await con.execute("ANALYZE events")
    out["bulk_ingest"] = {"rows_loaded": n, "seconds": round(dt, 2),
                          "rows_per_sec": round(n / dt)}

    # 3) query timing before/after indexing
    async with pool.acquire() as con:
        before = {k: await explain_ms(con, q) for k, q in QUERIES.items()}
        t = time.perf_counter()
        for ddl in INDEXES:
            await con.execute(ddl)
        idx_secs = time.perf_counter() - t
        await con.execute("ANALYZE events")
        after = {k: await explain_ms(con, q) for k, q in QUERIES.items()}
    out["indexing"] = {"index_build_seconds": round(idx_secs, 1), "queries": {
        k: {"before_ms": round(before[k][0], 2), "before_plan": before[k][1],
            "after_ms": round(after[k][0], 3), "after_plan": after[k][1],
            "speedup_x": round(before[k][0] / max(after[k][0], 1e-6), 1)}
        for k in QUERIES}}

    # 4) job queue scaling (simulated 10 ms I/O per job)
    jobs = 400
    q = {}
    for w in (1, 4, 16):
        async with pool.acquire() as con:
            await con.execute("TRUNCATE jobs RESTART IDENTITY")
        await p.enqueue(pool, jobs)
        dt = await timed(p.run_workers(pool, w, 0.01))
        async with pool.acquire() as con:
            done = await con.fetchval("SELECT count(*) FROM jobs WHERE status='done'")
        q[f"{w}_workers"] = {"jobs": jobs, "done": done, "seconds": round(dt, 2),
                             "jobs_per_sec": round(jobs / dt)}
    out["job_queue_skip_locked"] = q

    (ROOT / "results").mkdir(exist_ok=True)
    (ROOT / "results" / "results.json").write_text(json.dumps(out, indent=2))
    (ROOT / "results" / "results.md").write_text(render(out))
    print(render(out))
    await pool.close()


def render(o: dict) -> str:
    L = [f"Measured on {o['cpu_count']} CPU cores, Python {o['python']}, "
         f"PostgreSQL 16 (local, default config), {o['rows']:,} rows.\n",
         "### Ingest strategies (5,000 rows)\n",
         "| strategy | seconds | rows/sec |", "|---|---|---|"]
    for k, v in o["ingest_strategies_5k_rows"].items():
        L.append(f"| {k} | {v['seconds']} | {v['rows_per_sec']:,} |")
    b = o["bulk_ingest"]
    L += ["", f"### Bulk ingest\n\n{b['rows_loaded']:,} rows via concurrent COPY in "
          f"{b['seconds']} s ({b['rows_per_sec']:,} rows/s).\n",
          f"### Query tuning (best of 3 EXPLAIN ANALYZE runs; index build "
          f"{o['indexing']['index_build_seconds']} s)\n",
          "| query | before ms | plan | after ms | plan | speedup |",
          "|---|---|---|---|---|---|"]
    for k, v in o["indexing"]["queries"].items():
        L.append(f"| {k} | {v['before_ms']} | {v['before_plan']} | "
                 f"{v['after_ms']} | {v['after_plan']} | {v['speedup_x']}x |")
    L += ["", "### Job queue (FOR UPDATE SKIP LOCKED, 10 ms simulated I/O per job)\n",
          "| workers | jobs done | seconds | jobs/sec |", "|---|---|---|---|"]
    for k, v in o["job_queue_skip_locked"].items():
        L.append(f"| {k} | {v['done']} | {v['seconds']} | {v['jobs_per_sec']} |")
    return "\n".join(L) + "\n"


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default="postgresql://localhost/postgres")
    ap.add_argument("--rows", type=int, default=2_000_000)
    a = ap.parse_args()
    asyncio.run(main(a.dsn, a.rows))
