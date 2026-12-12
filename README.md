# Multi-Tenant CRM Lakehouse Platform

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5.9-E25A1C?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-OSS_3.3-003366?style=flat&logo=delta&logoColor=white)](https://delta.io/)
[![dbt](https://img.shields.io/badge/dbt-Gold_layer-FF694B?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)

> A local-first, multi-tenant streaming lakehouse: Kafka, Spark Structured Streaming, Delta Lake
> (Bronze / DLQ / Silver), dbt Gold, Airflow 3. The point of the project is **correctness under
> failure** (duplicates, out-of-order CDC, late events, restarts, cross-tenant leakage), proven by
> tests rather than asserted. AWS and Databricks code exists but has **never run in a cloud**.

> [!IMPORTANT]
> **Status (2026-12-12).** M1 is released (`v0.1.0`). M2 is code-complete (35 of 37 tasks); it is
> **not released**: PR #19 is open, and the full e2e run with `land`, the learning gates and
> `v0.2.0` are pending the owner. M3 is in progress: the AWS code (W5) and the Databricks bundle
> (W6) are built **offline only**; no AWS resource was ever applied and nothing has run on
> Databricks. Privacy erasure is in progress, see [docs/runbooks/privacy-erasure.md](docs/runbooks/privacy-erasure.md).
> Source of truth for every status: [docs/PROGRESS.md](docs/PROGRESS.md).

> [!NOTE]
> All data is fully synthetic (Faker + Pydantic v2, `src/lakehouse/generator/`). The entity model
> is inspired by the *TheLook* e-commerce domain and reshaped into a multi-brand CRM event model.

---

## 1. Purpose

Scenario: a CRM / loyalty data platform serving several retail brands (tenants) from one shared
lakehouse. Engineering questions it answers, each with its test evidence in section 4:

- How do you turn at-least-once streams into idempotent tables?
- How do you apply out-of-order CDC and keep SCD2 history?
- How do you prevent cross-tenant leakage in shared tables, and prove the check can fail?
- How do you quarantine bad records without losing them, and replay them?
- What changes between local Spark, AWS Glue and Databricks serverless? (planned evidence)

## 2. Implemented architecture and status

Legend: **verified locally** = tests and run output in PROGRESS · **built, not run in the cloud** =
code and offline tests only · **planned** = no code.

```mermaid
flowchart LR
    GEN["Generator + Kafka producer<br/>verified locally"] --> KAFKA["Kafka 3.7 KRaft<br/>verified locally"]
    GEN --> LAND["Landing files (orders, products)<br/>verified locally"]
    KAFKA --> BRZ["Bronze (Delta, append-only)<br/>verified locally"]
    LAND --> BRZ
    BRZ --> GATE["Validation gate"]
    GATE --> DLQ["DLQ + replay<br/>verified locally"]
    BRZ --> SIL["Silver: CDC MERGE, SCD2, dedup, HMAC PII<br/>verified locally"]
    DLQ -.replay.-> SIL
    SIL --> GOLD["Gold (dbt-spark): Kimball marts, Customer 360, RFM<br/>verified locally"]
    AF["Airflow 3 DAG: per-brand mapping, gates, alerts<br/>verified locally"] -.orchestrates.-> BRZ
    AF -.dbt build.-> GOLD
    SIL --> GLUE["AWS Glue 5.0 jobs + Terraform + Athena/dbt-athena + OIDC deploy<br/>built, not run in the cloud"]
    SIL --> DBX["Databricks bundle + UC SQL + dbt-databricks<br/>built, not run in the cloud"]
    ERA["Audited erasure<br/>in progress"] -.-> BRZ
```

| Component | Status | Code | Evidence |
|---|---|---|---|
| Local stack (Kafka, SeaweedFS, Spark 3.5.9 / Delta 3.3.3, PostgreSQL), smoke test | verified locally | [docker-compose.yml](docker-compose.yml), [smoke_test.py](scripts/smoke_test.py) | PROGRESS W1.D2 |
| Contracts, deterministic generator with ground-truth manifest, keyed producer | verified locally | [contracts/](src/lakehouse/contracts/), [generator/](src/lakehouse/generator/) | PROGRESS W1.D3-D5 |
| Kafka and file batch to Bronze, restart / checkpoint-loss behaviour | verified locally | [ingestion/](src/lakehouse/ingestion/) | PROGRESS W2.D8-D9, W3.D13 |
| Validation gate, DLQ, replay | verified locally | [quality/](src/lakehouse/quality/) | PROGRESS W2.D10, W3 |
| Silver CDC MERGE, SCD2, orders, products, reconciliation, tenant isolation | verified locally | [silver/](src/lakehouse/silver/) | PROGRESS Week 3 and W4.D20 Evidence |
| dbt Gold and tenant-safe tests | verified locally | [dbt_project/](dbt_project/) | PROGRESS W4.D19-D21, D-089, D-095 |
| Airflow 3 DAG, gates, alerts, backfill | verified locally (manual runs) | [dags/](dags/), [orchestration/](src/lakehouse/orchestration/) | PROGRESS W4.D22-D23 |
| Terraform, Glue 5.0 jobs, dbt-athena, OIDC deploy workflow | built, not run in the cloud | [infra/terraform/](infra/terraform/), [scripts/cloud/](scripts/cloud/), [deploy-and-run.yml](.github/workflows/deploy-and-run.yml) | offline `terraform test` 22 passed, CI run 44383228612 |
| Databricks bundle, Unity Catalog SQL, dbt-databricks target | built, not run in the cloud | [databricks/](databricks/) | commit `ee23cf8`, D-111; offline only |
| Local `OPTIMIZE` / ZORDER file-layout measurement | verified locally | [table_layout.py](src/lakehouse/ops/jobs/table_layout.py) | commit `4d8c253`, [benchmarks](docs/benchmarks.md), D-112 |
| Privacy erasure | in progress | | [privacy-erasure runbook](docs/runbooks/privacy-erasure.md) |

Design intent and scope tiers: [docs/PROJECT_CHARTER.md](docs/PROJECT_CHARTER.md). Local vs cloud
differences: [docs/LOCAL_VS_CLOUD.md](docs/LOCAL_VS_CLOUD.md).

## 3. Quickstart (local stack)

Prerequisites: Docker Desktop with Compose v2 (about 10 GB for the Docker VM for the full chain),
Python 3.11, Git.

```powershell
git clone https://github.com/dogruom/thelook-lakehouse-platform.git
cd thelook-lakehouse-platform
py -3.11 -m venv .venv; .\.venv\Scripts\Activate.ps1; pip install -e .[dev]
python scripts/bootstrap_env.py          # local env file with random secrets; never overwrites
docker compose --profile core --profile sql up -d
python scripts/smoke_test.py             # topics, buckets, metastore DB, Delta round trip

# dbt environment (once)
py -3.11 -m venv .venv-dbt; .\.venv-dbt\Scripts\python -m pip install -r requirements/dbt.txt

# One-command pipeline: produce -> land -> Bronze -> DLQ gate -> Silver -> reconcile -> dbt build
python scripts/run_e2e.py                # ~25-30 min; --skip-land without local S3 keys, --skip-generate to reprocess

# Stop (never `down -v`)
docker compose --profile core --profile sql --profile orchestration stop
```

- `run_e2e --skip-generate` (processing chain, 10 steps) was green in 1519 s (PROGRESS W4.D24.1,
  `80d62da`). The full run including `land` needs local S3 keys in the shell and is **pending the
  owner**; W4.D24.1 stays in progress until then.
- The Thrift Server holds one of two Spark worker cores: stop it before Spark jobs or integration
  tests (`docker compose --profile sql stop spark-thrift`).
- Step-by-step demos: [M1 streaming](docs/runbooks/m1-streaming-demo.md),
  [M2 correctness](docs/runbooks/m2-correctness-demo.md); code map: [docs/DATA_FLOW.md](docs/DATA_FLOW.md).
- Quality commands: `ruff check src tests scripts`, `mypy src`, `pytest tests/unit -q`,
  `docker compose --profile tools run --rm spark-test pytest tests/spark -q`.
- A timed clean-machine quickstart has **not** been measured yet.

## 4. What is proven

Each row links to the test or record that proves it. Counts and dates are those in
[PROGRESS Current State](docs/PROGRESS.md) (2026-11-18): unit 2001 passed, coverage 82.25 %
(CI 44383228612); Spark 571 passed; integration CI 127 passed / 6 skipped (run 43580122008);
`terraform test` 22 passed; `dbt build --select staging marts` PASS=149 (W4.D24.2).

| Claim | Evidence |
|---|---|
| Kafka key `{brand_id}:{entity_id}` plus `brand_id` header; one partition per key, checked against the Java murmur2 partitioner | [test_producer_roundtrip.py](tests/integration/test_producer_roundtrip.py) |
| Restarts and crashes keep each `(topic, partition, offset)` once per checkpoint lineage; after a checkpoint loss re-reads are counted; a partial loss is detected and fails the job | [test_stream_restart.py](tests/integration/test_stream_restart.py), [test_bronze_rewound.py](tests/spark/test_bronze_rewound.py), [ADR-0006](docs/adr/0006-delivery-semantics-restart-and-checkpoint-loss.md), D-050 |
| Bronze rows equal produced messages (parse errors included); the DLQ set equals the manifest's DLQ set exactly | [test_bronze_stream.py](tests/integration/test_bronze_stream.py), [test_dlq_reconciliation.py](tests/integration/test_dlq_reconciliation.py) |
| Stale, duplicate and late CDC events never overwrite newer state; tombstones hold | [test_cdc_correctness.py](tests/integration/test_cdc_correctness.py) |
| SCD2 history is identical for any arrival order (shuffled delivery = same hash) | [test_scd2_history.py](tests/integration/test_scd2_history.py), D-076 |
| A SIGKILL mid-batch plus resubmit yields the reference content | [test_idempotent_rerun.py](tests/integration/test_idempotent_rerun.py), D-083, D-084 |
| Orphan foreign keys become retryable DLQ rows; replay is idempotent | [test_dlq_replay.py](tests/integration/test_dlq_replay.py), [test_silver_orders.py](tests/integration/test_silver_orders.py) |
| Tenant isolation: id collisions across brands stay separate; a leaky-join detector flags a crafted id-only join; dbt's built-in `relationships` misses the leak that `relationships_by_brand` catches | [test_tenant_isolation.py](tests/integration/test_tenant_isolation.py), [test_dbt_tenant_tests.py](tests/integration/test_dbt_tenant_tests.py), ADR-0005, D-085, D-089 |
| Silver and Gold hold no raw email or phone; the token is keyed HMAC-SHA256 | [test_cdc_correctness.py](tests/integration/test_cdc_correctness.py), dbt test `assert_no_raw_pii_columns` (PROGRESS W4.D24.2) |
| One failing brand does not stop healthy brands; the run still ends red with one alert | [test_dag_failure_isolation.py](tests/integration/test_dag_failure_isolation.py) (PROGRESS W4.D23.1) |
| A DLQ-rate breach halts `dbt_build` and alerts per brand | [test_dag_dlq_gate.py](tests/integration/test_dag_dlq_gate.py) (PROGRESS W4.D23.2) |
| Backfill of a past interval is idempotent (identical Silver content hashes) | [test_backfill_idempotent.py](tests/integration/test_backfill_idempotent.py) (PROGRESS W4.D23.4) |
| Component boundaries enforced in CI (import-linter, with a negative probe) | [ci.yml](.github/workflows/ci.yml), PROGRESS W1.D1 |
| Terraform IAM, S3 hardening, Glue limits and budgets hold under a mocked provider (configuration only) | `terraform test` 22 passed, CI run 44383228612 |
| Local `OPTIMIZE` merges small Bronze files (12 to 2 on the sample data); no query-speed claim | [docs/benchmarks.md](docs/benchmarks.md), D-112 |

## 5. What is not claimed

- **No cloud run of any kind.** No AWS resource has been applied; nothing has run on Databricks.
  The Terraform tests prove configuration against a mocked provider, not AWS behaviour. Glue,
  Athena, Unity Catalog and Databricks results are expectations until the owner's cloud day.
- Not exactly-once delivery. The model is at-least-once plus idempotent MERGE and deterministic
  dedup (ADR-0006).
- Not GDPR compliance. The project demonstrates privacy controls; `VACUUM` is not erasure. Erasure
  is in progress, see [docs/runbooks/privacy-erasure.md](docs/runbooks/privacy-erasure.md).
- Not production-ready; no behaviour at scale (runs use a few thousand events on one machine).
- Airflow orchestrates batch micro-batches (`availableNow`); it does not run or supervise streams.
- Delta commit safety on S3 without put-if-absent is serial by convention plus a best-effort check,
  not a lock (D-110); ADR-0006 results are not carried to AWS.
- Local Spark is not Glue or Databricks: runtime differences are catalogued, not assumed away
  ([LOCAL_VS_CLOUD](docs/LOCAL_VS_CLOUD.md)). SeaweedFS is not AWS S3.
- Databricks: `silver_customers*` use `sparkContext` for the HMAC key broadcast, which serverless
  does not expose; they are experimental until a run shows the failure mode (D-111).
- Orders are not Kafka-sourced on AWS; no Kafka runs in the cloud (D-101).
- Performance numbers: only the local file-layout measurement above, 3 repeats instead of the
  charter's 5 (recorded deviation).
- M2 and M3 acceptance are open: the owner's e2e with `land`, the learning gates, `v0.2.0` and the
  cloud days are pending.

## 6. Engineering workflow

Built with Claude Code under explicit controls, documented in [CLAUDE.md](CLAUDE.md) and
[.claude/](.claude/):

- A coordinator session plans each task; `implementer` and `test-author` agents work on disjoint
  files; a read-only `reviewer` gates complex, security and data-correctness work; an
  `evidence-auditor` checks that every verified row has a commit and verification output.
- Every change to a contract, threshold, default, boundary or plan has a row in
  [docs/DECISION_LOG.md](docs/DECISION_LOG.md) (D-001 to D-112); architecture-level ones also get an
  [ADR](docs/adr/).
- A task is marked verified in [PROGRESS](docs/PROGRESS.md) only with a commit hash **and**
  verification output; day closes are in [DAY_CLOSE_REPORTS](docs/DAY_CLOSE_REPORTS.md); open
  verification items are in [VERIFICATION_REGISTER](docs/VERIFICATION_REGISTER.md).
- Interview narrative and CV evidence: [docs/PORTFOLIO_NOTES.md](docs/PORTFOLIO_NOTES.md).

## 7. Repository layout

```
.
├── .claude/                 agents, skills, rules, hooks (guard_commands.py blocks secret reads)
├── .github/workflows/       ci.yml, integration.yml (CI job 2), deploy-and-run.yml (OIDC, not yet run)
├── dags/                    lakehouse_pipeline (local), lakehouse_glue (cloud, not run)
├── databricks/              bundle, Unity Catalog SQL, dashboard JSON (built, not run)
├── dbt_project/             models/{staging,intermediate,marts,tenant_fixtures,spike}, macros, profiles
├── docker/, docker-compose.yml   local stack (profiles: core, sql, orchestration, tools)
├── docs/                    charter, plan, PROGRESS, decisions, adr/, runbooks/, benchmarks
├── infra/terraform/         bootstrap, modules, envs/dev (never applied)
├── scripts/                 submit_job.py, run_e2e.py, smoke_test.py, bootstrap_env.py, cloud/
├── src/lakehouse/           common, contracts, generator, ingestion, quality, silver, ops, orchestration
└── tests/                   unit, spark (in the Spark image), integration (local stack)
```

## 8. Documentation

[Charter](docs/PROJECT_CHARTER.md) · [Data contracts](docs/DATA_CONTRACTS.md) ·
[Engineering standards](docs/ENGINEERING_STANDARDS.md) · [Delivery plan](docs/DELIVERY_PLAN.md) ·
[Progress](docs/PROGRESS.md) · [Architecture](docs/ARCHITECTURE.md) · [ADRs](docs/adr/) ·
[Runbooks](docs/runbooks/) · [Portfolio notes](docs/PORTFOLIO_NOTES.md) ·
[Local vs cloud](docs/LOCAL_VS_CLOUD.md)

## Author

**Ömer Faruk Doğru**, Senior Data / Analytics Engineer, Berlin.
[LinkedIn](https://linkedin.com/in/omer-faruk-dogru-2020d/) · [GitHub](https://github.com/dogruom) · dogruomerfaruk@outlook.com
