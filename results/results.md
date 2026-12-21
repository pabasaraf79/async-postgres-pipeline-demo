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
