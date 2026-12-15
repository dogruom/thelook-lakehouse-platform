# Portfolio Notes — Verified Capabilities, Talking Points and README Drafts

> **Purpose**: grows at every checkpoint (`checkpoint` skill) so that README, CV bullets and interview answers come from verified work, not from memory at the end.
> **Rule**: the *Verified* section contains only items with evidence (commit + verification output, linked to [PROGRESS.md](PROGRESS.md)). Everything else stays in *Drafts*. No invented metrics, impact, scale or production claims.
> **Restructured**: W6.D35.1 (interview narrative) and W6.D34.2 (README rewrite), 2026-12-12. Sections 1 and 2 are the evidence register; sections 3 to 5 are the narrative built on it; section 6 holds drafts.
> **Cloud status**: no AWS resource has been applied and nothing has run on Databricks. Every cloud or Databricks statement below is marked "pending cloud run".

---

## 1. Verified capabilities

| Date | Capability | Evidence | Competency |
|---|---|---|---|
| 2026-11-06 | Enforced component boundaries: import-linter contracts in CI, proven by a negative probe that breaks the contract | commit `00df04e`; PROGRESS W1.D1 Evidence | ARCH |
| 2026-11-06 | Supply-chain-aware CI: SHA-pinned actions, read-only token, checksum-verified gitleaks full-history scan with reviewed exceptions | commit `00df04e` (CI run link pending) | DE |
| 2026-11-06 | Versioned event contracts (Pydantic v2 + committed JSON Schema snapshots) with a breaking-change gate proven by a negative test; PII-safe validation errors | commit `6889317`; PROGRESS W1.D3 Evidence | DE |
| 2026-11-06 | Deterministic multi-tenant CDC generator with an exact-count ground-truth manifest (expected outcome per emission, batch-aware `classify_outcomes`, reconciliation equation) validated against an independent reference MERGE | commit `848d9c8`; PROGRESS W1.D4 Evidence | DE |
| 2026-11-06 | Keyed idempotent Kafka producer (`acks=all`, idempotence, delivery accounting per tenant) with a live round-trip test proving per-key partition affinity and no extra records; clickstream generator with exact defect manifest | commit `03d02b4`; PROGRESS W1.D5 Evidence | DE |
| 2026-11-09 | PySpark job framework: settings-driven session profiles, run ID on every log line, wheel-based packaging submitted to a standalone cluster, with a negative run proving the driver and the one executor in use (`spark.cores.max=1`) load the shipped code rather than a source mount; Spark tests run in the image, no PySpark on the host | commits `e82f91b`, `5836709`, `80a6e63`; PROGRESS W2.D7 Evidence | DE |
| 2026-11-09 | Kafka → Bronze Structured Streaming on Delta: one row per message including unparseable ones, lineage per offset, per-lineage idempotent batch writes; counts verified per topic, parse-error code and tenant against a generator manifest, and a rerun from the checkpoint adds no rows | commits `b67f155`, `78f3d60`; PROGRESS W2.D8 Evidence | DE |
| 2026-11-09 | Fault-injected restart suite for Kafka → Bronze (crash before/after commit, SIGKILL, callback exception, broker outage, full and partial checkpoint loss, retention gap): per-partition offset proof against Kafka watermarks; found and fixed a silent data-loss path on partial checkpoint loss | commit `c23e322`; PROGRESS W2.D9 Evidence; ADR-0006 | DE |
| 2026-11-09 | Contract validation gate in Spark: column rules with a fixed code/category/retryable taxonomy, insert-only idempotent DLQ (null-safe tenant key), independent post-write checks, PII-masked reporting; DLQ set reconciled exactly against a generator manifest, rerun inserts nothing | commits `5f64ad4`, `c91e03f`; PROGRESS W2.D10 Evidence | DE |
| 2026-11-10 | Catalog + dbt capability spike: Spark-written Delta tables registered by name in a Postgres-backed Hive metastore and read by jobs and dbt through a Spark Thrift Server; dbt-spark probes for incremental Delta `merge`, composite tenant key, enforced contracts and `persist_docs`, including two observed adapter gaps with workarounds | [ADR-0004](adr/0004-spark-dbt-ownership-and-adapter-capabilities.md), PROGRESS W2.D11, `f2f07f9` | DE, ARCH |
| 2026-11-11 | M1 release: reproducible demo runbook from a stopped stack (16 min), full regression on a digest- and SHA-256-pinned Spark image, transport-level tenant checks (missing/foreign/undecodable Kafka key, missing `brand_id` header) routed to the DLQ, and an explicit can/cannot-claim section | commits `0ba2cc2`, `782ec39`; PROGRESS W2.D12 Evidence; [runbook](runbooks/m1-streaming-demo.md) | DE |
| 2026-11-11 | File-based ingestion with the same Bronze guarantees as streaming: deterministic order/product landing with per-batch manifests (sha256, defect per line), incremental `availableNow` file source with exact file+line lineage, path-trusted tenant id alongside the payload claim, isolated test namespaces, and an integration test reconciling Bronze rows to the manifests | commit `be2ae2b`; PROGRESS W3.D13 Evidence | DE |
| 2026-11-12 | Correct multi-tenant Silver under duplicates, reordering and a SIGKILL at a batch start (`silver_customers`, `silver_orders`): sequence-guarded CDC MERGE with tombstones and keyed-HMAC pseudonymisation, deterministic SCD2 rebuild (shuffled delivery = identical hash), FK orphans as retryable DLQ with idempotent replay, per-batch reconciliation equation in a metrics table, SIGKILL mid-batch + re-submit = reference content, tenant isolation suite with a leaky-join detector proven on real id collisions | commits `505143c`…`c6ab4b9`; PROGRESS Week 3 Evidence (CDC 23, SCD2 11, orders 13, replay 9, reconciliation 9, re-run 5, isolation 7 passed; Spark 514 + 6 passed) | DE, ARCH |
| 2026-11-13 | Tenant-safe dbt testing: a generic `relationships_by_brand` test and a cross-tenant key-match check, proven against a leaky fixture where dbt's built-in `relationships` test misses the cross-tenant case (1 vs 2 failures); fixtures gated by a var and parsed in CI | commit `7397428`; CI run 43427736811; PROGRESS W4.D19.2 Evidence | DE, ARCH |
| 2026-11-13 | Kimball Gold layer in dbt on Spark/Delta: four dimensions and three facts with brand-aware surrogate keys, tenant-aware FK tests on order, item, product and customer-history links (session → customer at warn until W4.D21.0, V-26) and a per-brand staging-to-Gold reconciliation test; SQL designed for a second engine (Athena) through dispatched macros (untested until W5.D28.4) | `ff84b4b`; PROGRESS W4.D20 Evidence | DE, ARCH |
| 2026-11-14 | Airflow 3 orchestration of the batch chain: one DAG mapped per brand, retries from the job spec, DLQ-rate gate that halts `dbt_build`, alert payloads that keep the failure reason, idempotent backfill (identical Silver content hashes on a re-run of a past interval). Evidence is local and manual (not a scheduled production run) | `edf1b95`, `60ab192`, `cbf780e`; PROGRESS W4.D22/D23 (isolation + gate ITs 7 passed in 2561 s; backfill 1 passed in 3922 s) | DE |
| 2026-11-18 | Cloud code reviewed and tested offline: Terraform (S3 hardening, prefix-scoped Glue roles, GitHub OIDC trust, budgets) under `terraform test` with a mocked provider, security re-review with three MAJOR findings fixed (single-writer check, build before credentials, endpoint guard). **Configuration only; nothing applied to AWS (pending cloud run)** | `bdc700d`, `ad3e580`, D-110; CI run 44383228612 (22 passed) | DE, ARCH |
| 2026-12-12 | Databricks Free Edition track built offline: config-only runtime profile, bundle, UC SQL, dbt-databricks target; local `OPTIMIZE` measurement with methodology and a recorded deviation (3 repeats, not 5). **Databricks run pending**; the measurement is local, not a Databricks result | `ee23cf8`, `4d8c253`, D-111, D-112, [benchmarks](benchmarks.md) | DE |

Competency tags: **DE** = Senior Data Engineer · **ARCH** = Data Architect.

## 2. Interview talking points (decision → trade-off → evidence)

| Topic | Decision | Trade-off I can explain | Evidence |
|---|---|---|---|
| Event keys | `{brand_id}:{entity_id}` key + `brand_id` header | per-entity ordering vs hot tenant partitions; headers are not partition keys | [ADR-0002](adr/0002-event-interface-kafka-envelope.md); round-trip test W1.D5 |
| Delivery semantics | idempotent producer + `acks=all`, no Kafka transactions; dedup in Silver | at-least-once and simple vs transactional EOS that only covers Kafka→Kafka | D-036; W1.D5 |
| Runtime parity | Python 3.11 / Spark 3.5 / Delta 3.3 locally, on Glue 5.0 and Databricks | one codebase across three runtimes vs newest Spark 4 features | ADR-0007, ADR-0011 |
| Service boundaries | data contracts between independently deployable components, enforced by import-linter | microservice benefits without synchronous coupling | ADR-0009 |
| Schema evolution | strict producer (`extra="forbid"`), tolerant consumer; any constraint change = breaking | safety vs friction of version bumps on harmless tightening | DECISION_LOG D-006, D-015; W1.D3 |
| CDC correctness | outcome precedence DLQ → DUPLICATE → NOOP → ACCEPT, gate before dedup, sequence not wall clock | batch-local dedup drops intermediate versions (SCD2 needs them) vs simpler MERGE | DECISION_LOG D-022…D-024, D-029; W1.D4 |
| Parsing vs typing | money and timestamps stay strings in the Spark schema; typed casts happen in Silver after a validity check | one more step vs a cast that silently rounds `12.505`, accepts `1e2` and turns overflow into null (measured) | DECISION_LOG D-045; W2.D7 |
| Streaming idempotence | Delta `txnAppId` = streaming query id, `txnVersion` = batch id | stable per checkpoint lineage vs a fixed id, which would silently skip new data after a checkpoint loss; re-reads after a loss are appended and removed by Silver dedup | D-047; W2.D8, restart proof in W2.D9 |
| Checkpoint-loss safety | after a skipped Delta write, compare the batch's `_source_ref` set with the stored batch; mismatch = rewound checkpoint → fail | one extra read per skipped batch vs silent loss of new data when `offsets/` is lost but `metadata` survives (measured: half the rows) | D-050; ADR-0006 S9 |
| DLQ design | parse errors stay in Bronze, only contract failures go to the DLQ; insert-only MERGE on a deterministic `_dlq_id`; post-write checks computed independently of the MERGE metrics | quarantine table to maintain vs silently dropped rows; a self-consistent metric check proves nothing (review finding) | D-056, D-057; W2.D10 |
| Catalog and dbt engine | prove adapter capabilities with probes (incl. negatives) before modelling; writers keep the location, readers use the name; registered locations verified, never re-pointed | spike day vs discovering gaps mid-Gold; Thrift endpoint kept over `session`; FK-less local metastore accepted (local only) | ADR-0004 C1–C12, D-060, D-061 |
| SCD2 under late data | rebuild every affected key from the Bronze CDC log ordered by `_cdc_sequence` instead of patching versions | re-reads a key's full log per batch vs fragile in-place splitting of `valid_to` ranges; shuffled delivery gives the identical history hash | D-076; `test_scd2_history.py` |
| Crash safety proof | kill the driver mid-batch, prove "mid-batch" from the checkpoint (planned > committed offsets), compare content with a clean namespace | slow test (~40 min locally) vs a claim nobody has seen fail; the first version passed vacuously because a listing helper silently returned nothing | D-083/D-084; `test_idempotent_rerun.py` |
| Tenant isolation | every key and join includes `brand_id`; tenant views per brand; a detector that must flag a crafted id-only join | partitioning is not a security boundary; a negative test is only meaningful if the data really contains id collisions | ADR-0005, D-085; `test_tenant_isolation.py` |
| Multi-tenant referential tests | FK tests anti-join on `(brand_id, key)`, never on the key alone; negative fixtures as `VALUES` views behind a var | a custom test to maintain vs a built-in test that passes when an order points at another tenant's customer; seeds rejected because dbt-spark seeds leave S3 locations behind on drop | D-089; `test_dbt_tenant_tests.py` |
| Gold keys and portability | surrogate keys hashed from `(brand_id, natural key)` instead of looked up from dimensions; engine-specific SQL only behind `adapter.dispatch` | facts build in any order and keys never collide across tenants vs hash keys whose text form is engine-specific (Athena branch untested until W5.D28.4) | D-095, `assert_marts_reconcile_to_staging` |
| Cloud cost | serverless, ephemeral, budget-tracked | always-on convenience vs cost; measured spend per run | ADR-0008, ADR-0011 |
| CI credentials hygiene | build and install before assuming the OIDC role; only a hash-checked upload and the Glue calls run with the 1-hour credentials | two workflow steps and a manifest vs PyPI build dependencies running with cloud credentials (found in review) | D-110; `bdc700d` (cloud run pending) |
| Delta on S3 without put-if-absent | serial by convention + a start-time check over all job runs (several jobs write one metrics table); no DynamoDB LogStore | a non-atomic check vs an extra paid service; per-job concurrency 1 alone was not enough | D-103 → D-110 |
| IaC tests without a cloud account | `terraform test` with a mocked AWS provider asserts IAM conditions, S3 hardening, Glue limits and budgets in CI | proves configuration, not AWS behaviour; plan-time unknowns need `override_during = plan` | CI 44383228612 (22 passed) |

## 3. Design story (90-second version)

I built a multi-tenant CRM lakehouse whose goal is correctness under failure, not feature count.
Synthetic brand events enter Kafka with the key `{brand_id}:{entity_id}`, land in an append-only
Delta Bronze, pass a contract gate into a DLQ, and are merged into Silver by Spark (sequence-ordered
CDC, order-independent SCD2, keyed-HMAC pseudonymisation). dbt owns Gold only. Airflow orchestrates
micro-batches per brand; it does not supervise streams. The generator emits a ground-truth manifest
with exact defect counts, so every test reconciles actual tables against an independent expectation
instead of asserting "it looks right". Rules that shaped the design: `brand_id` in every key and
join (partitioning is not a security boundary); no silent data loss; at-least-once delivery made
idempotent by MERGE and deterministic dedup, never an exactly-once claim. The same job code is
meant to run on local Spark, AWS Glue 5.0 and Databricks serverless with configuration-only
differences. That last part is built and tested offline only (pending cloud run).

## 4. Failure-mode walkthroughs

Each walkthrough: what breaks, how the design responds, where to see it.

1. **Checkpoint loss.** If `offsets/` is lost but `metadata` survives, Spark restarts from the
   earliest offset and Delta's idempotent-write marker can skip batches that carry new data.
   Measured in the restart suite: half the rows silently missing. Response: after a skipped write,
   compare the batch's `_source_ref` set with the stored batch; a mismatch means a rewound
   checkpoint and the job fails (D-050). A full loss is replayed from Kafka; re-reads are counted in
   Bronze and removed by Silver dedup (D-047). Evidence: `test_stream_restart.py` (S5, S9),
   `test_bronze_rewound.py`, [ADR-0006](adr/0006-delivery-semantics-restart-and-checkpoint-loss.md).
   Limit: not re-tested on S3 without put-if-absent (LOCAL_VS_CLOUD #5; pending cloud run).
2. **Out-of-order CDC.** A stale update arrives after a newer one, or after a delete. Ordering is by
   `_cdc_sequence`, never wall clock; the MERGE applies only `s._cdc_sequence > t._cdc_sequence`,
   tombstones stay, duplicates count as no-ops. SCD2 is rebuilt per affected key from the CDC log
   instead of patching `valid_to` ranges, so shuffled delivery yields an identical history hash
   (D-076). Evidence: `test_cdc_correctness.py`, `test_scd2_history.py`, `test_idempotent_rerun.py`
   (SIGKILL mid-batch, D-083/D-084).
3. **Cross-tenant leaky join.** Two brands reuse the same `customer_id`; a join on the id alone
   attaches one brand's rows to the other's. The generator injects such collisions on purpose, a
   detector must flag a crafted id-only join, and dbt's built-in `relationships` test passes on the
   leak while `relationships_by_brand` fails (1 vs 2 failures). Evidence:
   `test_tenant_isolation.py`, `test_dbt_tenant_tests.py`, [ADR-0005](adr/0005-multi-tenant-isolation-and-partitioning.md),
   D-085, D-089. A negative test is only meaningful because the data really contains collisions.
4. **DLQ replay.** A contract failure or an orphan foreign key goes to the DLQ with `_bronze_ref`,
   category and `_retryable`. The DLQ write is an insert-only MERGE on a deterministic `_dlq_id`
   (a rerun inserts 0 rows); the DLQ set equals the manifest's set exactly. Retryable orphans are
   re-evaluated on replay and replaying twice does not duplicate Silver. Evidence:
   `test_dlq_reconciliation.py`, `test_dlq_replay.py`, [replay runbook](runbooks/replay.md), D-056, D-057.
5. **Airflow per-brand failure isolation.** One brand's landing check fails (injected). The other
   brands continue, the summary task runs on `all_done`, the run ends red through a `one_failed`
   verdict, and exactly one alert with that brand's id is emitted. A DLQ-rate breach halts
   `dbt_build` instead. Honest scope: isolation covers the per-brand landing check and the per-brand
   DLQ-rate gate; Bronze and Silver jobs run once for all brands. Evidence:
   `test_dag_failure_isolation.py`, `test_dag_dlq_gate.py` (7 passed), D-099, D-107.

## 5. CV evidence bullets

Rule: a bullet is allowed only with the evidence in its right-hand column. No scale, latency or
impact numbers beyond what is recorded.

| Bullet | Evidence | Status |
|---|---|---|
| Built a multi-tenant Kafka to Delta Lake pipeline (Spark Structured Streaming, Bronze/DLQ/Silver) with fault-injected restart and checkpoint-loss tests; found and fixed a silent data-loss path on partial checkpoint loss | `test_stream_restart.py`, D-050, PROGRESS W2.D9 | verified locally |
| Implemented sequence-ordered CDC MERGE and an order-independent SCD2 rebuild, proven by scenario tests and a SIGKILL mid-batch test | `test_cdc_correctness.py`, `test_scd2_history.py`, `test_idempotent_rerun.py` | verified locally |
| Proved tenant isolation with a leaky-join detector and tenant-safe dbt tests that catch a leak dbt's built-in test misses | `test_tenant_isolation.py`, `test_dbt_tenant_tests.py`, D-089 | verified locally |
| Designed a ground-truth manifest so DLQ and Silver reconciliation compare against an independent expectation | `test_dlq_reconciliation.py`, `test_reconciliation.py`, D-083 | verified locally |
| Modelled a Kimball Gold layer in dbt (brand-aware surrogate keys, Customer 360, RFM) with 149 passing build steps including PII-column and reconciliation tests | PROGRESS W4.D24.2 (`dbt build` PASS=149), `ff84b4b` | verified locally |
| Orchestrated per-brand batch processing in Airflow 3 with DLQ-rate gates, alert payloads and an idempotent backfill | W4.D22/D23 tests, `edf1b95` | verified locally (manual runs) |
| Enforced component boundaries and supply-chain-aware CI (import-linter, pinned actions, gitleaks) | `00df04e`, CI run 44383228612 (jobs `lint, types, boundaries, unit tests` and `secret scan (gitleaks, full history)` success; unit 2001 passed, coverage 82.25 %) | verified in CI |
| Wrote Terraform and Glue 5.0 jobs with prefix-scoped IAM, GitHub OIDC deploy and offline `terraform test` (22 passed) | CI 44383228612, D-102, D-105, D-110 | **pending cloud run** (nothing applied) |
| Ran the same Spark/Delta jobs and built Gold on Athena | none yet | **pending cloud run** |
| Built a Databricks Asset Bundle, Unity Catalog setup and grants as SQL, and a dbt-databricks target | `ee23cf8`, D-111, ADR-0012 | **pending cloud run** (offline only; no Databricks execution) |
| Measured local `OPTIMIZE` effect on small-file Bronze (12 to 2 files) with a documented method and deviation | [benchmarks](benchmarks.md), `4d8c253`, D-112 | verified locally; not a Databricks or speed claim |
| Privacy erasure procedure | in progress, see [privacy-erasure runbook](runbooks/privacy-erasure.md) | not claimable yet |

Do not write on a CV: exactly-once, GDPR compliant, production-ready, production Databricks
experience, managed Kafka.

## 6. Drafts (not yet verified, never copy to README before evidence exists)

- The same Spark/Delta jobs on local Spark, AWS Glue 5.0 and Databricks serverless with
  configuration-only differences, and dbt Gold on three engines (Spark, Athena, Databricks).
  Needs the owner's cloud day; see [m3-cloud-demo.md](runbooks/m3-cloud-demo.md) (not yet rehearsed).
- Liquid Clustering vs Z-Order on Databricks (qualitative plus file statistics).
- Timed clean-machine quickstart.
