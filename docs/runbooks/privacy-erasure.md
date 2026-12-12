# Runbook: privacy erasure (`ops.erasure`, W6.D31)

Status: BUILT (W6.D31). Sources: `src/lakehouse/ops/erasure.py` (pure plan), `src/lakehouse/ops/jobs/erasure.py` (job),
`src/lakehouse/common/redaction.py` (marker). Decision record: [ADR-0003](../adr/0003-append-only-bronze-and-erasure-exception.md).
Evidence: `tests/integration/test_erasure.py`, result recorded in PROGRESS W6.D31.1. This runbook is the single operator reference.
It demonstrates privacy controls. It does **not** claim legal (GDPR) compliance, and `VACUUM` is **not** erasure.
`[UNVERIFIED]` marks what no run has shown.

## 1. What the job does

Subject = `(brand_id, customer_id)`. Every predicate starts with `brand_id = s.brand_id`; `customer_id` is never matched alone.
Rows are **redacted in place**, never deleted, so counts and lineage reconcile. Never rewritten: `brand_id`, `_source_ref`, `_bronze_ref`,
`_batch_id`, `_bronze_batch_id`, `_ingest_ts`, `_parse_error`, `_dlq_id`, `event_date`.

Every core rewrite is `MERGE INTO <table> AS t USING erasure_subject | subject_refs_<bronze> AS s ON <predicate on t.* and s.*>
WHEN MATCHED THEN UPDATE SET ...`. The subject's values live only in the one-row temp view `erasure_subject` (`brand_id`, `customer_id`,
`raw_pattern`, `kafka_key`), so no subject literal reaches the Delta `commitInfo`. Proven on the Delta 3.3.3 image by grepping the new
commit JSON; `test_the_jobs_own_delta_commits_do_not_contain_the_subject` asserts it. Also shown on the image: `rlike` honours `\Q..\E`,
the `userMetadata` commit tag appears in `DESCRIBE HISTORY`, a MERGE accepts a non-equi `ON`, and Silver streams survive Bronze rewrites with `skipChangeCommits`.

### 1.1 Core phase: 11 tables, fixed order

| # | Table | Match (`t.brand_id = s.brand_id AND ...`) | SET |
|---|---|---|---|
| 1-3 | `dead_letter.dlq_customers`, `dlq_clickstream`, `dlq_orders` | `t._bronze_ref = s._source_ref`, `s` = `subject_refs_<bronze>` (refs of the subject computed on the still unredacted Bronze) | `event_id = NULL`, `_retryable = false`, `_replay_status = 'ERASED'` |
| 4 | `silver.order_items` | none (no customer column); log row `NOT_APPLICABLE` | nothing |
| 5-6 | `silver.orders`, `silver.clickstream` | `t.customer_id = s.customer_id` | `customer_id = NULL` |
| 7 | `silver.customers_history` (all SCD2 versions) | `t.customer_id = s.customer_id` | `first_name, last_name, email_token, phone_masked, city = NULL`; `is_deleted = true` where `is_current` |
| 8 | `silver.customers` | `t.customer_id = s.customer_id` | same five columns `NULL`; `is_deleted = true` |
| 9 | `bronze.raw_customers` | `t._raw_value rlike s.raw_pattern OR t.customer_id = s.customer_id OR t._kafka_key = s.kafka_key` | every payload column of `customer_cdc.v1` except `brand_id` = `NULL`; `_raw_value = '[ERASED]'`; `_kafka_key = cast(concat(<brand>, ':[ERASED]') as binary)` |
| 10-11 | `bronze.raw_clickstream`, `bronze.raw_orders` | `t._raw_value rlike s.raw_pattern OR t.customer_id = s.customer_id` | `customer_id = NULL`; `_raw_value = '[ERASED]'` (orders: embedded items stay in parsed `items`, amounts kept) |

`_kafka_key` is never NULL (the `kafka_key_missing` rule). In clickstream and orders it is `brand:session_id` / not the subject: kept.
`_kafka_headers` are kept: the producer sets only brand, schema version and event type. `_kafka_ts`, `event_date`, `_parse_error` kept.

The raw pattern is `"customer_id"\s*:\s*"\Q<json-escaped id>\E"`. The closing quote stops `c_12` matching `c_123`. A `customer_id` that contains `\E`,
control characters, or is longer than 128 characters is refused. The subject is passed as data, never concatenated into a MERGE.

The marker `_raw_value = '[ERASED]'` (`lakehouse.common.redaction`) is what consumers key on. `dlq_gate`, `replay` and the Silver rebuild sources
(`silver_customers_history`, `silver_customers`, `silver_orders`, `silver_clickstream`) exclude marker rows. The `dlq_gate` identity is
`rows_read = parse_errors + valid + rejected + erased_rows`. `reconcile` is unchanged: erased rows keep `_source_ref` and a NULL `_parse_error`,
and `ERASED` DLQ rows still count as not replayed.

**Unattributable rows** (reported per Bronze table as `unattributable_rows`, never touched): `brand_id = :b AND _parse_error = 'malformed_json'
AND instr(_raw_value, :c) > 0 AND NOT (raw pattern)`. `invalid_utf8` rows (base64 `_raw_value`) cannot be inspected and are not counted. Review manually.

### 1.2 Gold: dbt, then verify

The job does not write Gold. After `--phase core` the operator runs `dbt build --full-refresh` for the 7 models: `dim_customers`,
`dim_customers_history`, `obt_customer_360`, `agg_rfm_segments`, `fct_orders`, `fct_order_items`, `fct_sessions` (`GOLD_MODELS`).
`--phase verify-gold` reads `gold_marts.<model>` (namespaced test runs: the Delta table at `gold/<namespace>/<model>`), read-only, and appends
7 rows: `VERIFIED_CLEAN` or `FAILED`. Dimensions (`dim_customers`, `dim_customers_history`, `obt_customer_360`): rows of the subject must have
`email_token`, `phone_masked`, `city` all NULL. The other four: no row with that `customer_id`. A missing Gold table is `FAILED`. Any `FAILED` -> exit non-zero.

### 1.3 `ops.erasure_log` (Delta, layer `ops`, append-only, 14 columns, all NOT NULL)

`request_id`, `brand_id`, `subject_key`, `table_name` (`layer.table`), `phase` (`core`/`verify-gold`), `rows_rewritten`, `unattributable_rows`,
`delta_version_before`, `delta_version_after`, `status` (`APPLIED`, `NOOP`, `NOT_APPLICABLE`, `VERIFIED_CLEAN`, `FAILED`), `resumed_from_tag`,
`writers_confirmed`, `operator`, `executed_at` (UTC). One row per table per request: 11 core + 7 verify-gold. `subject_key` =
HMAC-SHA256(`PII_HMAC_KEY`, `erasure|<brand>|<customer_id>`), a domain-separated HMAC; the raw id is never stored. Dry runs write no log row.

### 1.4 Safety mechanisms

- **Commit tag.** Each rewrite sets `spark.databricks.delta.commitInfo.userMetadata = erasure:<request_id>` (unset in `finally`). A re-run finds
  the tagged UPDATE/MERGE in `DESCRIBE HISTORY` (last 20 commits) and logs that table with `resumed_from_tag = true` instead of rewriting it.
  A resumed Bronze table may report fewer rows than the first attempt; `before` is derived as `after - 1`.
- **Version fence.** `--apply` records the Delta version of all 11 tables at start. Before a table's rewrite its version must still equal that value,
  otherwise `<table>: concurrent writer detected, re-run` (resumable). After the rewrite exactly one tagged commit is allowed, else `foreign commit detected during the update`.
  A final check re-reads every versioned table: `foreign commit detected after the update`.
- `--confirm-writers-stopped` is required with `--apply` (core) and is logged as `writers_confirmed`. It is a declaration, not a check.
- Same `request_id` with another subject is refused. A new `request_id` for the same subject gives 0 rows / `NOOP`.
- **No leaks by design.** Errors are re-raised as the exception type only (Spark text can carry SQL). argparse errors name the argument, never the value.
  Logs carry table names and counts. `--customer-id-env VAR` is preferred over `--customer-id`. Hidden test-only fault flags
  (`--fault-bump-version-before-table`, `--fault-crash-after-commit-table`) are refused without `--namespace`.
- `PII_HMAC_KEY` missing or empty -> failure before any read.

## 2. CLI

`python scripts/submit_job.py [--skip-build] erasure --request-id R --brand-id B --operator O (--customer-id C | --customer-id-env VAR)
[--phase core|verify-gold] [--apply] [--confirm-writers-stopped] [--namespace N]`. Default is a dry run (counts, no writes). `request_id` and
`operator` match `^[A-Za-z0-9_.@-]{1,64}$`. Result: per table `rows`, `unattributable_rows`, `version_before/after`, `status`, `resumed_from_tag`;
core also `landing_files` (distinct landing files holding the subject; counts only).
`submit_job.py` forwards only the variable **name** given to `--customer-id-env` (`docker exec -e NAME`), so set it in the
operator's shell (`$env:ERASURE_CUSTOMER_ID = ...`) and the value reaches the job without appearing on any command line
(unit-tested, D-113; names must match `[A-Z_][A-Z0-9_]*`). `--customer-id` works but is visible in the process list, see 4.

## 3. Operator procedure

Use a throw-away request id per subject, e.g. `ER-2026-001`. Record the request (id, date, requester, brand, customer) outside Git and tickets.

1. **Drain the Silver streams (MUST).** Silver streams (`silver_customers`, `silver_customers_history`, `silver_orders`, `silver_clickstream`) read Bronze
   with `skipChangeCommits`, which skips only UPDATE/MERGE commits. A stream that is behind still reads the original unredacted *append* commit and
   re-inserts the subject. So before erasing: stop `bronze_stream` / `bronze_batch`, then run each Silver job once so its `availableNow` run
   finishes with exit 0 (it processes everything Bronze holds at start), and keep them stopped until step 7:
   ```powershell
   python scripts/submit_job.py --skip-build silver_customers
   python scripts/submit_job.py --skip-build silver_customers_history
   python scripts/submit_job.py --skip-build silver_orders
   python scripts/submit_job.py --skip-build silver_clickstream
   ```
   Check (manual): each exited 0; a second run processes 0 new Bronze rows; if in doubt compare the Silver checkpoint's last offset under
   `checkpoints/silver_<entity>/<table>/` with the Bronze Delta version (`DESCRIBE HISTORY`). No script automates this check.
2. **Stop all writers.** Pause Airflow DAGs; no `bronze_stream`, `bronze_batch`, Silver jobs, `dlq_gate`, `replay`, dbt. Confirm no driver:
   `docker exec crm_spark_master ps -eo pid,args`.
3. **Dry run** (no `--apply`):
   ```powershell
   python scripts/submit_job.py --skip-build erasure --request-id ER-2026-001 --brand-id <brand> --operator <you> --customer-id-env ERASURE_CUSTOMER_ID
   ```
   0 everywhere = wrong brand/id. Review `unattributable_rows` and `landing_files`.
4. **Apply core:** same command plus `--apply --confirm-writers-stopped`. On failure fix the cause and re-run with the **same** request id (resumes).
5. **Gold rebuild**, from `dbt_project` with the Thrift Server up (`docker compose --profile core --profile sql up -d`):
   ```powershell
   ..\.venv-dbt\Scripts\dbt build --full-refresh --profiles-dir profiles --select dim_customers dim_customers_history obt_customer_360 agg_rfm_segments fct_orders fct_order_items fct_sessions
   ```
6. **Verify Gold:** the erasure command with `--phase verify-gold --apply`. Any `FAILED` -> stop and investigate.
7. **Checks, then resume writers.** `python scripts/submit_job.py --skip-build dlq_gate` (0 new DLQ rows, `erased_rows` = redacted Bronze rows), `reconcile` (exit 0),
   compare `DESCRIBE HISTORY` of the 11 tables with `ops.erasure_log` (11 + 7 rows). Only then restart Silver streams and Airflow.
8. **Manual steps (the job does none of them):** redact or delete the subject's lines in `landing/{brand}/orders/...ndjson` (Bronze `_source_ref` is
   `file#L<n>`; keep line numbers stable); note the Kafka `retention.ms` end date; remove or request removal of cloud copies (S3, Glue, Athena results,
   Databricks), exports, backups and Docker volumes; calendar `VACUUM` eligibility and log cleanup (4).
9. **New data for the subject is not erased.** Anything that arrives after the run (new events, a Bronze replay, a Kafka re-read after checkpoint loss,
   an SCD2 rebuild from old sources) needs a new run with a **new** `request_id`. Do not reset offsets or checkpoints before Kafka retention has passed.

## 4. Caveats and residual risks (repeat in reports)

- **Time travel / VACUUM:** after the rewrite, `VERSION AS OF <before>` still returns the subject (asserted in the integration test). `VACUUM` removes
  unreferenced files only after `delta.deletedFileRetentionDuration` (Delta default 7 days; no override in this repo) and is not erasure. The job never runs it. Same for Gold versions kept by dbt.
- **`_delta_log`:** old log entries hold per-file min/max statistics of the original data until log cleanup (`delta.logRetentionDuration`, default 30 days)
  and a checkpoint. Not cleaned by the job.
- **Kafka:** events remain until `retention.ms`. Checkpoint loss or offset reset re-reads and reintroduces the subject (ADR-0006): run erasure again with a new id.
- **Landing files, other copies:** untouched (step 8). S3, Glue, Athena, Databricks, backups, Docker volumes are unverified.
- **Checkpoints:** hold offsets and file lists, not payload rows `[UNVERIFIED]` (no stateful operator found; not confirmed by a run). Never delete them to "erase".
- **Literals outside the commits:** two read-only queries still embed the id in SQL text (the `unattributable_rows` count and the Gold check). The Spark UI / event
  log may show that text. `--customer-id` also appears in the process command line; use the env option for real requests.
- **Pseudonymous residue:** the Silver tombstone key `(brand_id, customer_id)` and Gold `customer_sk` keep the subject linkable. Pseudonymised, not anonymised.
- **`erasure_log` oracle:** `subject_key` is a deterministic HMAC of a low-entropy id and the log is itself not erased: anyone holding `PII_HMAC_KEY` can test
  whether an id was erased. Rotating the key makes old values unverifiable and breaks the same-request-id subject check; record rotations.
- **Resume re-baselines:** a resumed run takes new fence versions for tables with no log row yet.
- **Compaction trips the fence:** Delta auto-compaction or an `OPTIMIZE` commit changes the version. The run fails closed; re-run resumes.
- **Marker collision:** a message whose body is exactly `[ERASED]` is treated as erased (low risk; still counted in `erased_rows`).
- **Encodings:** payloads with `\uXXXX` escapes, or non-UTF-8 bytes stored as base64, match only through the typed `customer_id` column; otherwise they land in `unattributable_rows` or are not seen.
- **Out of scope (no subject link, verified):** `products` tables, `dim_products`, `dim_date`, `gold_tenant.*` views, `ops.pipeline_metrics`.
- Wording: "subject records rewritten in current table versions; old versions, Kafka, landing files and external copies persist until handled."
  Never "deleted", "GDPR compliant" or "VACUUM erased".

## 5. Tests

`tests/unit/ops/test_erasure*.py` (plan, validation, quoting, log schema, `hmac_hex`) and `tests/integration/test_erasure.py` (Docker): dry run changes nothing,
subject absent from current versions, tenant isolation, over-match (`c_12` vs `c_123`), unattributable rows untouched, counts and lineage, `dlq_gate` after erasure,
`reconcile` unchanged, log contents, idempotent re-run, commit-tag resume, version fence, Gold verify clean/dirty, time travel still shows the data, refusals, no subject in the job's own commits.
Result: see PROGRESS W6.D31.1.
