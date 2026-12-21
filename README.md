# async-postgres-pipeline-demo

A small, self-contained demo of an async Python + PostgreSQL data pipeline: bulk ingest, query tuning with `EXPLAIN ANALYZE`, and a background job queue. **This is a personal demo built to show technique on synthetic data. It is not client work and does not collect data from any platform.**

## What it shows

| Area | What's in the code |
|---|---|
| Ingest | Row-by-row vs `executemany` vs binary `COPY`, plus bounded-concurrency batched COPY (`src/pipeline.py`) |
| Query tuning | 3 queries timed with `EXPLAIN (ANALYZE)` before and after composite, descending and GIN (jsonb) indexes (`src/bench.py`) |
| Background processing | Job queue using `FOR UPDATE SKIP LOCKED` with N async workers; tests assert every job runs exactly once |
| Tests | 7 pytest tests (ingest strategies agree, no gaps or duplicates, PK violations rejected, no double-processed jobs) |

## Measured results

Measured on 2 CPU cores, Python 3.13.18, PostgreSQL 16 (local, default config), 2,000,000 rows.

### Ingest strategies (5,000 rows)

| strategy | seconds | rows/sec |
|---|---|---|
| row_by_row_insert | 0.851 | 5,875 |
| executemany | 0.045 | 111,263 |
| copy | 0.026 | 192,722 |

### Bulk ingest

2,000,000 rows via concurrent COPY in 10.55 s (189,517 rows/s).

### Query tuning (best of 3 EXPLAIN ANALYZE runs; index build 2.9 s)

| query | before ms | plan | after ms | plan | speedup |
|---|---|---|---|---|---|
| range_by_source_and_time | 71.88 | Seq Scan | 0.09 | Bitmap Index Scan | 798.6x |
| top_scores_for_source | 78.52 | Seq Scan | 0.035 | Index Scan | 2243.3x |
| jsonb_tag_lookup | 186.96 | Seq Scan | 89.759 | Bitmap Index Scan | 2.1x |

### Job queue (FOR UPDATE SKIP LOCKED, 10 ms simulated I/O per job)

| workers | jobs done | seconds | jobs/sec |
|---|---|---|---|
| 1_workers | 400 | 4.8 | 83 |
| 4_workers | 400 | 1.29 | 309 |
| 16_workers | 400 | 0.43 | 923 |

Honest limits: single local Postgres with default settings on a 2-core sandbox, synthetic data, 2M rows (not billions), job work is simulated with `sleep`. The 2.1x on the jsonb lookup is low because that predicate matches about 2% of rows, so the planner still reads a lot. The raw output is in `results/results.json`.

## Run it

```bash
pip install -r requirements.txt
export DEMO_DSN=postgresql://localhost/postgres   # any scratch database; the schema DROPs tables events and jobs
pytest -q
python -m src.bench --dsn "$DEMO_DSN" --rows 2000000
```

Python 3.13, PostgreSQL 16, asyncpg.
