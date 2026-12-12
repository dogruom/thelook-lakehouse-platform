# Benchmarks

Status: W6.D33.3 (local part). Method follows [PROJECT_CHARTER.md](PROJECT_CHARTER.md) section 8.
No improvement percentage was committed in advance. **Laptop numbers below are not performance
claims at scale**: the tables hold a few thousand rows and a few MB, so they show the mechanics of
`OPTIMIZE`, not production behaviour.

## 1. Table layout: small files, `OPTIMIZE`, `OPTIMIZE ... ZORDER BY`

### Method

- Job: `lakehouse.ops.jobs.table_layout` (pure maths in `table_layout_stats.py`, unit tests in
  `tests/unit/ops/test_table_layout_stats.py`).
- Command (repo root, core profile running):
  `python scripts/submit_job.py --timeout-seconds 3300 table_layout --table bronze/raw_clickstream --table silver/clickstream --zorder bronze/raw_clickstream=brand_id,_source_ref --zorder silver/clickstream=brand_id --warmup 1 --repeats 3`
- The live tables are only **read**. Every run copies the source Delta directory file-for-file
  (data files and `_delta_log`, Hadoop `FileUtil.copy`, no Spark rewrite) to
  `s3a://lakehouse/ops/_bench/<run_id>/<table>_<variant>_<i>`, so the streaming layout is
  preserved, then runs `OPTIMIZE delta.\`<copy>\`` (variant `optimize`) or
  `OPTIMIZE ... ZORDER BY (...)` (variant `zorder`) on a fresh copy per run. The job refuses to
  delete anything outside `ops/_bench/<run_id>` and removes that prefix in `finally`
  (`--keep-scratch` disables it). Row counts are asserted equal before and after.
- Statistics are over **live** files: `_metadata.file_size` per distinct `_metadata.file_path`
  (gives the median), cross-checked against `DESCRIBE DETAIL` (`numFiles`, `sizeInBytes`; both
  agreed in the reported last run of each variant). Time is the wall time of the `OPTIMIZE` statement only.
- Runs: 1 warm-up (discarded) + 3 measured per variant. **Deviation from section 8**: charter asks
  for 5 measured runs; 3 were used because each fresh copy over the local S3 endpoint is slow
  (the whole job took 1219 s). p95 over 3 runs is nearly the max and is weak evidence.
  Not collected: shuffle bytes and max/median task time (not read from the Spark UI).

### Environment

- Host: Windows 11, Docker Desktop, 8 CPUs, 10.4 GB RAM allocated to Docker (`docker info`).
- Spark 3.5.9 / Delta 3.3.3, standalone cluster: 1 worker (2 cores, 2048 MB); submit uses
  `spark.cores.max=1`, `spark.executor.memory=512m`, client mode (`scripts/submit_job.py`).
- Config: AQE enabled; `spark.sql.shuffle.partitions` and the `delta.optimize.*` size settings
  are unset (Spark/Delta defaults: OPTIMIZE target file size 1 GB, so everything in a partition
  merges into one file). Object store: SeaweedFS S3 (not AWS S3).
- Data: synthetic generator output already in the lake (no new generation).
  `bronze/raw_clickstream` 10,400 rows (incl. 50 `malformed_json` rows), partitioned by
  `event_date`; `silver/clickstream` 4,925 rows, partitioned by `event_date`.

### Results

| Table | Variant | Files before | Files after | Total bytes before | after | Avg file before | after | Median before | after | OPTIMIZE p50 (s) | p95 (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| bronze/raw_clickstream | OPTIMIZE | 12 | 2 | 2,243,977 | 1,593,321 | 186,998 | 796,661 | 183,790 | 796,661 | 12.7 | 16.6 |
| bronze/raw_clickstream | ZORDER (brand_id, _source_ref) | 12 | 2 | 2,243,977 | 1,593,321 | 186,998 | 796,661 | 183,790 | 796,661 | 32.2 | 39.7 |
| silver/clickstream | OPTIMIZE | 1 | 1 | 421,119 | 421,119 | 421,119 | 421,119 | 421,119 | 421,119 | 5.7 | 8.2 |
| silver/clickstream | ZORDER (brand_id) | 1 | 1 | 421,119 | 421,119 | 421,119 | 421,119 | 421,119 | 421,119 | 8.2 | 12.6 |

Min/max per run: OPTIMIZE bronze 10.6-17.0 s, ZORDER bronze 18.0-40.6 s, OPTIMIZE silver
5.3-8.5 s, ZORDER silver 6.1-13.1 s. Bronze min file size 7,688 B before, 11,312 B after.

### Interpretation

- **Bronze (streaming sink)**: OPTIMIZE cut 12 files to 2 (the 2 is consistent with one
  compacted file per `event_date` partition, not verified per partition) and raised the median file
  from about 180 KB to about 780 KB. Total bytes fell 29 percent (2.24 MB to 1.59 MB) because
  many small Parquet files carry repeated footers and compress worse than fewer larger ones. The
  old files stay on storage until `VACUUM` (not run; Bronze retention rules apply, and `VACUUM`
  is not erasure).
- **Scale caveat**: 12 files is a mild small-file problem. The benefit that matters (fewer
  S3 LIST/GET calls, less task-scheduling overhead per query) grows with thousands of files from
  long-running streams; at this size it is below the noise of a 2-core laptop. We did **not**
  measure query time before/after, so no read-speedup claim is made.
- **Silver**: one file per table copy, so OPTIMIZE left the layout unchanged (same file, same bytes). The 5.7 s is
  mostly fixed overhead (log scan, planning), not compaction work. This is the expected result,
  not a failure: Silver is written by MERGE and is already compact at this volume.
- **ZORDER**: the layout result is identical to plain OPTIMIZE here (same file count/sizes)
  because there is one output file per partition; Z-ordering needs several files to be able to skip
  any. It added about 2.5x time on bronze (extra sort/shuffle). Its benefit is data skipping on
  `brand_id`-style predicates, which only appears with many files per partition; **not measured**
  (no skipping metrics collected). Z-order columns cannot be partition columns, so `event_date`
  is excluded by construction. `brand_id` clustering is a performance feature, never a tenant
  boundary (Charter invariant: partitioning is not a security boundary).
- Wall times of single runs vary by up to 2x (bronze ZORDER 18-41 s) on this laptop; treat the
  ratios as indicative only.

### Limits of this measurement

3 measured runs; one machine; tiny data; storage is SeaweedFS not S3; no read-query benchmark; no
concurrent writer during OPTIMIZE (in production OPTIMIZE competes with the streaming writer and
needs conflict handling); scratch deletion was done by the job's `finally`, and the prefix was not
independently listed afterwards.

## 2. Databricks: Liquid Clustering vs Z-Order vs partitioning, predictive optimization

**Not measured; Databricks run pending (W6.D32).** The following is qualitative background only,
to be confirmed or corrected by the Databricks Free Edition run.

- **Partitioning** (used locally: `event_date`): good for low-cardinality, time-pruned columns and
  for retention/delete by date. Over-partitioning (for example by `brand_id` x date) recreates the
  small-file problem. Partitioning is not a security boundary.
- **Z-Order**: a one-off, multi-column sort applied during `OPTIMIZE`; must be re-run, rewrites
  affected files, cannot use partition columns, and has to be rechecked when query columns change.
- **Liquid Clustering** (`CLUSTER BY`): replaces partitioning and Z-Order on Delta tables, lets
  the clustering keys be changed without rewriting the whole table, and clusters incrementally
  during `OPTIMIZE`. Likely candidate for `brand_id` + time on Silver/Gold. Availability on the
  Free Edition and on Delta 3.3.3 (local OSS) has to be checked; do not assume the local Spark
  3.5.9 / Delta 3.3.3 stack supports it equally.
- **Predictive optimization**: Databricks-managed automatic `OPTIMIZE`/`VACUUM` for Unity Catalog
  managed tables, which would replace a scheduled OPTIMIZE job. It is a
  platform feature with no local equivalent; whether it is enabled on the Free Edition is unknown.

Open items for W6.D32: run `table_layout`-equivalent SQL (`DESCRIBE DETAIL`, `OPTIMIZE`) on a
Databricks copy, record file counts and times in the same table format, and add a read-query timing
with data-skipping metrics.
