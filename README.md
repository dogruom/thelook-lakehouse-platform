# Multi-Tenant CRM Lakehouse Platform

> A local-first, multi-tenant streaming lakehouse (Kafka, Spark Structured Streaming, Delta Lake,
> dbt, Airflow 3) built around **correctness under failure**: duplicates, out-of-order CDC, restarts
> and cross-tenant leakage are checked by unit, Spark and integration tests. AWS and Databricks code exists but has
> **not run in a cloud yet**.

[![ci](https://github.com/dogruom/thelook-lakehouse-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/dogruom/thelook-lakehouse-platform/actions/workflows/ci.yml)
[![integration](https://github.com/dogruom/thelook-lakehouse-platform/actions/workflows/integration.yml/badge.svg)](https://github.com/dogruom/thelook-lakehouse-platform/actions/workflows/integration.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Spark 3.5 / Delta 3.3](https://img.shields.io/badge/Spark_3.5_/_Delta_3.3-E25A1C?logo=apachespark&logoColor=white)](https://delta.io/)
[![dbt](https://img.shields.io/badge/dbt-Gold_layer-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)

## Project status

Source of truth: [docs/PROGRESS.md](docs/PROGRESS.md#current-state). Latest CI (commit `f77d7dc`):
[`ci` run 49170207738](https://github.com/dogruom/thelook-lakehouse-platform/actions/runs/49170207738) all jobs green, 2223 unit tests passed;
[`integration` run 49170207576](https://github.com/dogruom/thelook-lakehouse-platform/actions/runs/49170207576) 151 passed, 14 skipped
(8 Airflow-container tests, 5 dbt tenant tests without a dbt venv, 1 opt-in broker chaos),
0 failed, including `tests/integration/test_erasure.py`.

| Milestone | Scope | Status | Evidence |
|---|---|---|---|
| M1 | Streaming ingestion: generator, Kafka, Bronze, DLQ | ✅ 37/37, released `v0.1.0` | [PROGRESS M1](docs/PROGRESS.md#milestone-1--reliable-streaming-ingestion-) |
| M2 | Correctness and analytics: CDC MERGE, SCD2, dbt Gold, Airflow | 🔄 35/37, release pending owner (`land` e2e run, learning gates, `v0.2.0`) | [PROGRESS M2](docs/PROGRESS.md#milestone-2--data-correctness--analytics-products-) |
| M3 local | Audited erasure, local OPTIMIZE measurement | ✅ erasure integration-verified in CI | [integration run](https://github.com/dogruom/thelook-lakehouse-platform/actions/runs/49170207576), D-113, D-114 |
| M3 AWS | Terraform, Glue 5.0 jobs, Athena / dbt-athena, OIDC deploy | ⏳ pending (owner run scheduled); code built and tested offline | [PROGRESS Week 5](docs/PROGRESS.md#week-5), `terraform test` 22 passed |
| M3 Databricks | Asset Bundle, Unity Catalog SQL, dbt-databricks | ⏳ pending (owner run scheduled); code built and tested offline | [PROGRESS Week 6](docs/PROGRESS.md#week-6), [ADR-0012](docs/adr/0012-databricks-free-edition-track.md) |

Results dashboard (published after the final run).
<!-- Enable after the final run: [Results dashboard](https://dogruom.github.io/thelook-lakehouse-platform/) -->
<!-- FINAL: dashboard URL (GitHub Pages, workflow pages.yml) -->
<!-- FINAL: v1.0.0 tag and M3 review result; also update the M2 row once v0.2.0 is tagged -->

```mermaid
flowchart LR
    GEN["Generator + manifest"] --> KAFKA["Kafka (KRaft)"]
    GEN --> LAND["Landing files"]
    KAFKA --> BRZ["Spark Bronze (Delta)"]
    LAND --> BRZ
    BRZ --> DLQ["Validation gate / DLQ + replay"]
    BRZ --> SIL["Spark Silver (Delta): CDC MERGE, SCD2"]
    DLQ -.replay.-> SIL
    SIL --> GOLD["dbt Gold: marts, Customer 360, RFM"]
    AF["Airflow 3 orchestration"] -.-> BRZ
    AF -.-> GOLD
    SIL -.-> GLUE["AWS Glue + Athena<br/>code ready, run pending"]
    SIL -.-> DBX["Databricks (UC + dbt)<br/>code ready, run pending"]
    classDef pending stroke-dasharray: 5 5,fill:#f6f6f6
    class GLUE,DBX pending
```

Solid boxes run locally and are covered by tests; dashed boxes are built and tested offline only.

<!-- FINAL: Glue run link and run id (deploy-and-run workflow) -->
<!-- FINAL: Athena row counts vs local reconcile -->
<!-- FINAL: Databricks job run link and dbt build result -->
<!-- FINAL: total cloud spend (docs/cloud_runs.csv) and teardown proof -->

### Verified highlights

- **Tenant isolation**: id collisions across brands stay separate; a leaky-join detector flags a
  crafted id-only join; dbt's `relationships` misses the leak that `relationships_by_brand` catches.
  [test_tenant_isolation.py](tests/integration/test_tenant_isolation.py), [ADR-0005](docs/adr/0005-multi-tenant-isolation-and-partitioning.md)
- **CDC ordering and SCD2**: stale, duplicate and late events never overwrite newer state; SCD2
  history hashes identically for any arrival order.
  [test_cdc_correctness.py](tests/integration/test_cdc_correctness.py), [test_scd2_history.py](tests/integration/test_scd2_history.py)
- **DLQ and reconcile identity**: Bronze rows equal produced messages, and the DLQ set equals the
  generator manifest's DLQ set exactly.
  [test_dlq_reconciliation.py](tests/integration/test_dlq_reconciliation.py)
- **Idempotent replay and rerun**: DLQ replay is idempotent; a SIGKILL mid-batch plus resubmit
  yields the reference content.
  [test_dlq_replay.py](tests/integration/test_dlq_replay.py), [test_idempotent_rerun.py](tests/integration/test_idempotent_rerun.py)
- **Audited erasure** (privacy controls, not GDPR compliance): one subject is rewritten across
  Bronze, DLQ and Silver with an `ops.erasure_log`, and new Delta commits carry no subject id or
  predicate. Old table versions stay readable until retention plus `VACUUM`.
  [test_erasure.py](tests/integration/test_erasure.py), [runbook](docs/runbooks/privacy-erasure.md), [ADR-0003](docs/adr/0003-append-only-bronze-and-erasure-exception.md)
- **CI on GitHub**: lint, types, import boundaries, secret scan, unit tests and the `core`-profile
  integration suite. [ci run](https://github.com/dogruom/thelook-lakehouse-platform/actions/runs/49170207738), [integration run](https://github.com/dogruom/thelook-lakehouse-platform/actions/runs/49170207576)

> All data is synthetic (Faker + Pydantic v2, `src/lakehouse/generator/`). The entity model is
> inspired by the *TheLook* e-commerce domain, reshaped into a multi-brand CRM event model.
> Scenario: one shared lakehouse serving several retail brands (tenants). Design intent:
> [Charter](docs/PROJECT_CHARTER.md); local vs cloud: [LOCAL_VS_CLOUD](docs/LOCAL_VS_CLOUD.md).

---

## 1. Components

| Component | Status | Code | Evidence |
|---|---|---|---|
| Local stack (Kafka, SeaweedFS, Spark 3.5.9 / Delta 3.3.3, PostgreSQL) | ✅ local | [docker-compose.yml](docker-compose.yml), [smoke_test.py](scripts/smoke_test.py) | PROGRESS W1.D2 |
| Contracts, deterministic generator, keyed producer | ✅ local | [contracts/](src/lakehouse/contracts/), [generator/](src/lakehouse/generator/) | PROGRESS W1.D3-D5 |
| Bronze (Kafka, files), DLQ gate, replay | ✅ local | [ingestion/](src/lakehouse/ingestion/), [quality/](src/lakehouse/quality/) | PROGRESS W2, W3 |
| Silver CDC MERGE, SCD2, reconciliation, tenant isolation | ✅ local | [silver/](src/lakehouse/silver/) | PROGRESS Week 3, W4.D20 |
| dbt Gold with tenant-safe tests | ✅ local | [dbt_project/](dbt_project/) | PROGRESS W4.D19-D21, D-089, D-095 |
| Airflow 3 DAG: gates, alerts, backfill | ✅ local (manual runs) | [dags/](dags/), [orchestration/](src/lakehouse/orchestration/) | PROGRESS W4.D22-D23 |
| Audited erasure | ✅ CI | [ops/](src/lakehouse/ops/) | [integration run 49170207576](https://github.com/dogruom/thelook-lakehouse-platform/actions/runs/49170207576), D-113, D-114 |
| Local `OPTIMIZE` / ZORDER measurement | ✅ local | [table_layout.py](src/lakehouse/ops/jobs/table_layout.py) | `4d8c253`, [benchmarks](docs/benchmarks.md), D-112 |
| Terraform, Glue 5.0 jobs, dbt-athena, OIDC deploy | built, not run in the cloud | [infra/terraform/](infra/terraform/), [scripts/cloud/](scripts/cloud/), [deploy-and-run.yml](.github/workflows/deploy-and-run.yml) | offline `terraform test` 22 passed |
| Databricks bundle, UC SQL, dbt-databricks target | built, not run in the cloud | [databricks/](databricks/) | `ee23cf8`, D-111 |

## 2. Quickstart (local stack)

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
python scripts/run_e2e.py                # processing chain ~25 min (1519 s, 80d62da); --skip-land without local S3 keys, --skip-generate to reprocess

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

## 3. Evidence table

Each row links to the test or record that proves it. Other counts: Spark suite 571 passed (W5 gate); `terraform test` 22 passed; `dbt build --select staging marts` PASS=149 (W4.D24.2); see [PROGRESS](docs/PROGRESS.md#current-state).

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

## 4. What is not claimed

- **No cloud run of any kind yet.** Nothing has been applied on AWS or run on Databricks. The
  Terraform tests check configuration against a mocked provider, not AWS behaviour. Glue, Athena,
  Unity Catalog and Databricks results are expectations until the owner's cloud run.
- Not exactly-once delivery: at-least-once plus idempotent MERGE and deterministic dedup (ADR-0006).
- Not GDPR compliance. The project demonstrates privacy controls; `VACUUM` alone is not erasure, and
  superseded versions, Kafka retention, checkpoints and landing files need their own handling
  ([runbook](docs/runbooks/privacy-erasure.md)).
- Not production-ready; no behaviour at scale (small synthetic samples on one machine).
- Airflow orchestrates batch micro-batches (`availableNow`); it does not supervise streams.
- Delta commit safety on S3 without put-if-absent is serial by convention plus a best-effort check,
  not a lock (D-110).
- Local Spark is not Glue or Databricks ([LOCAL_VS_CLOUD](docs/LOCAL_VS_CLOUD.md)); SeaweedFS is not S3.
- Databricks serverless does not expose `sparkContext`, so `silver_customers*` (HMAC key broadcast)
  are experimental until a run shows the failure mode (D-111).
- Orders are not Kafka-sourced on AWS; no Kafka runs in the cloud (D-101).
- Performance: only the local file-layout measurement, 3 repeats instead of the charter's 5.
- M2 acceptance is open (owner e2e with `land`, learning gates, `v0.2.0`); M3 acceptance needs the
  cloud runs. A timed clean-machine quickstart has not been measured.

## 5. Engineering workflow

Built with Claude Code under explicit controls, documented in [CLAUDE.md](CLAUDE.md) and
[.claude/](.claude/):

- A coordinator session plans each task; `implementer` and `test-author` agents work on disjoint
  files; a read-only `reviewer` gates complex, security and data-correctness work; an
  `evidence-auditor` checks that every verified row has a commit and verification output.
- Every change to a contract, threshold, default, boundary or plan has a row in
  [docs/DECISION_LOG.md](docs/DECISION_LOG.md) (D-001 to D-117); architecture-level ones also get an
  [ADR](docs/adr/).
- A task is marked verified in [PROGRESS](docs/PROGRESS.md) only with a commit hash **and**
  verification output; day closes are in [DAY_CLOSE_REPORTS](docs/DAY_CLOSE_REPORTS.md); open
  verification items are in [VERIFICATION_REGISTER](docs/VERIFICATION_REGISTER.md).
- Interview narrative and CV evidence: [docs/PORTFOLIO_NOTES.md](docs/PORTFOLIO_NOTES.md).

## 6. Repository layout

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

## 7. Documentation

[Charter](docs/PROJECT_CHARTER.md) · [Data contracts](docs/DATA_CONTRACTS.md) ·
[Engineering standards](docs/ENGINEERING_STANDARDS.md) · [Delivery plan](docs/DELIVERY_PLAN.md) ·
[Progress](docs/PROGRESS.md) · [Architecture](docs/ARCHITECTURE.md) · [ADRs](docs/adr/) ·
[Runbooks](docs/runbooks/) · [Portfolio notes](docs/PORTFOLIO_NOTES.md) ·
[Local vs cloud](docs/LOCAL_VS_CLOUD.md) · [Retrospective](docs/RETROSPECTIVE.md)

## Author

**Ömer Faruk Doğru**, Senior Data / Analytics Engineer, Berlin.
[LinkedIn](https://linkedin.com/in/omer-faruk-dogru-2020d/) · [GitHub](https://github.com/dogruom) · dogruomerfaruk@outlook.com
