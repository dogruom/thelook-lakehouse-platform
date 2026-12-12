# ADR-0003: Append-only Bronze and the erasure exception

- **Status:** Accepted for the append-only rules (W3.D18, 2026-11-11). Accepted for the erasure procedure
  (W6.D31, 2026-12-12), conditional on the integration evidence below.
- **Date:** 2026-11-11 (erasure section updated 2026-12-12)
- **Related:** Charter §3 invariant 1 and the privacy controls; ADR-0006 (restart, replay,
  checkpoint loss); D-047 (stable parse codes), D-057 (re-reads), D-062 (DLQ envelope),
  D-071 (file Bronze), D-072 (reconciliation terms), D-075 (PII key); operator reference:
  [privacy-erasure runbook](../runbooks/privacy-erasure.md)
- **Evidence:** `tests/integration/test_erasure.py` — result recorded in PROGRESS W6.D31.1
  — **not yet recorded (2026-12-12)**: unit (plan, CLI, HMAC, env passthrough) and the Spark exclusion suite
  (9 passed) are green; the local integration runs did not get past the test-world setup (an earlier
  schema-from-zip bug, fixed in D-113, then Spark job timeouts on an overloaded host). The suite runs next
  in the `integration` workflow (GitHub Actions). Until it passes, the procedure is implemented and
  unit/Spark-tested, not integration-verified.

## Context
Bronze is the only place where every message or landed line is kept as it arrived. Every later
layer (DLQ, Silver, SCD2 history, Gold, reconciliation) and every audit depend on being able to go
back to it: the DLQ references Bronze rows instead of copying them (`_bronze_ref`), the SCD2 history
is rebuilt from Bronze (D-076), the replay job joins DLQ rows back to Bronze (D-080), and
reconciliation counts Bronze rows (D-072). A Bronze that is updated in place would make all of
these unverifiable. At the same time the platform holds personal data (synthetic, but treated as
real), so a subject's erasure request must be possible in Bronze too.

## Decision
1. **Writers only append.** `bronze_stream` (Kafka) and `bronze_batch` (landing files) are the only
   writers; each micro-batch is one Delta append with `txnAppId` / `txnVersion` (ADR-0006). No job
   runs `UPDATE`, `DELETE`, `MERGE` or `OVERWRITE` against a Bronze table, except the erasure job (5).
   Unparseable input is stored, not dropped (`_raw_value` + `_parse_error`, D-047).
2. **Re-reads are tolerated, not repaired.** After a checkpoint loss the same source position can be
   appended again. Bronze keeps both rows; downstream jobs recognise the re-read by `_source_ref`
   and count it as `reread_rows` beside the reconciliation equation (D-057, D-072).
3. **Schema changes are additive only.** Kafka writes have no `mergeSchema` (an unplanned change
   fails loudly); landing-file writes use `mergeSchema` so a new contract version can add a column
   to the existing table (D-071). Columns are never dropped or retyped in place.
4. **Downstream references, not copies.** DLQ rows carry `_bronze_ref`; Silver rows carry
   `_bronze_ref`; replay re-reads Bronze. Bronze rows therefore must stay addressable by
   `_source_ref` for as long as they are retained.
5. **The one exception: audited erasure (Accepted, W6.D31).** The dedicated job `lakehouse.ops.jobs.erasure`
   redacts one subject `(brand_id, customer_id)` in place in 11 core tables (3 DLQ, 4 Silver incl. one not applicable,
   3 Bronze), never deleting rows and never touching lineage columns, so counts and references still reconcile. Decisions:
   - **MERGE with no literals.** Every rewrite is `MERGE INTO t USING erasure_subject | subject_refs_<bronze> s ON ...`; the subject's
     values sit in a one-row temp view, so no subject literal reaches the Delta `commitInfo`. Matching is brand-scoped; Bronze
     matches the raw JSON by an exact-id regex, the typed `customer_id`, and for customers the Kafka key.
   - **Marker semantics.** Bronze `_raw_value` becomes `[ERASED]` and payload columns NULL (headers kept: brand, schema version, event type only);
     DLQ rows get `_replay_status = 'ERASED'`, `_retryable = false`. `dlq_gate`, replay and Silver rebuilds exclude marker rows
     (single definition in `lakehouse.common.redaction`); the gate identity gains `erased_rows`. Silver streams read Bronze with
     `skipChangeCommits`.
   - **Gold through dbt plus verify.** The job does not write Gold. The operator rebuilds the 7 Gold models with `dbt build --full-refresh`,
     then `--phase verify-gold` appends `VERIFIED_CLEAN` / `FAILED` rows.
   - **Writer fence and commit tag.** Writers must be stopped (`--confirm-writers-stopped`); Silver streams must first be drained and stay
     stopped (a lagging stream would re-read the original append commit). A per-table version fence plus a final foreign-commit check
     fail closed. Each commit is tagged `erasure:<request_id>` (`userMetadata`), so an interrupted run resumes from `DESCRIBE HISTORY`.
   - **HMAC log key.** `ops.erasure_log` (14 NOT NULL columns, append-only, one row per table per request) identifies the subject by a
     domain-separated HMAC-SHA256 `subject_key`, never the raw id.
   Procedure and exact commands: [runbook](../runbooks/privacy-erasure.md).
6. **What erasure does not claim.** The project never claims "VACUUM = erasure", GDPR compliance or deletion; it demonstrates privacy controls.
   - Time travel keeps the subject until `VACUUM` after the retention period; `VACUUM` is not erasure and the job never runs it.
   - Old `_delta_log` entries keep per-file min/max statistics of the original data until log cleanup and checkpointing.
   - Kafka topic retention, landing files (manual step), copies on S3/Glue/Athena/Databricks, backups and Docker volumes persist.
   - Data that arrives after the run (new events, Bronze replay, SCD2 rebuild from old sources) is not erased; re-run with a new request id.
   - The Silver tombstone key `(brand_id, customer_id)` and Gold `customer_sk` keep the subject linkable: pseudonymised, not anonymised.
   - `subject_key` is a deterministic HMAC of a low-entropy id and the log is not erased: a membership oracle for anyone holding the key.
   - Payloads with `\uXXXX` escapes or base64 non-UTF-8 bodies match only through the typed column, else count as `unattributable_rows`.
   - The Spark UI / event log may show the SQL of the two read-only queries that still embed the id; `--customer-id` shows in the process command line.
   - Delta auto-compaction or `OPTIMIZE` trips the fence (fails closed, re-run resumes); a body exactly `[ERASED]` is treated as erased.

## Consequences
- Every Silver/DLQ/history result can be recomputed or audited from Bronze; this is what makes the
  SCD2 rebuild and DLQ replay possible.
- Bronze grows without bound until retention is applied: retention and `VACUUM` policy per layer is
  an operations task (M3, lifecycle rules on AWS S3, ADR-0008).
- Re-reads cost storage and must be counted everywhere a Bronze row count is used.
- Erasure is the only code path allowed to modify Bronze; it is isolated in one job, logged, and tested
  (subject absent from current versions; time-travel caveat asserted).
- Erasure is an operator procedure with a hard precondition (drained, stopped writers); it is not safe to run against live streams.
