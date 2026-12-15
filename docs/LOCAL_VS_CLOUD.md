# Local vs cloud differences

Observed differences between the local stack (Docker Compose) and the cloud targets
(AWS S3 / Glue 5.0, Databricks). One row per difference; add rows when a new one is observed.

| # | Area | Local (Compose) | Cloud target | Consequence | Since |
|---|---|---|---|---|---|
| 1 | Object storage auth | SeaweedFS S3 API (port 9000) uses identities rendered from env; the filer (9001) and master (9333) APIs are **unauthenticated** and can read/write the bucket | AWS S3: every request is IAM-authorised | Local-only, bound to `127.0.0.1`; not a security boundary. Never expose these ports | W1.D2 |
| 2 | Storage container user | SeaweedFS runs as root (image default); S3 keys are visible in `docker inspect` env output | Managed service, no container | Acceptable locally; do not describe the local stack as fully hardened | W1.D2 |
| 3 | S3A credentials | `EnvironmentVariableCredentialsProvider` (keys from container env) | Glue/Databricks: IAM role / instance profile provider | Jobs must not set credentials in code; provider is runtime configuration | W1.D2 |
| 4 | Postgres host port | `127.0.0.1:${POSTGRES_HOST_PORT:-15432}` (a native PostgreSQL often owns 5432 on Windows) | Glue Data Catalog replaces the Postgres-backed Hive Metastore | Host tools connect to 15432; containers still use `postgres:5432` | W1.D2 |
| 5 | Delta commit safety | S3A on SeaweedFS with the default LogStore: no put-if-absent, single writer assumed; `submit_job.py` refuses an identical running driver (best effort) | AWS S3 / Glue (Delta 3.3.0, no DynamoDB LogStore): also no put-if-absent. Serial by convention plus a start-time check: `run_job.py` and the cloud DAG refuse to start while any `crm-lakehouse-dev-*` job run is active (several jobs write `ops.pipeline_metrics`, so Glue's per-job max concurrency 1 alone is not enough; D-110). The check is not atomic with the start | Do not carry the [ADR-0006](adr/0006-delivery-semantics-restart-and-checkpoint-loss.md) results to AWS without re-testing | W2.D9 |
| 6 | Table catalog | Spark's embedded Hive 2.3.9 client per driver on the PostgreSQL `hive_metastore` database; schema auto-created by DataNucleus **without foreign keys** (ADR-0004 W1); warehouse `s3a://lakehouse/warehouse`; Thrift Server for dbt | AWS Glue Data Catalog (Glue 5.0); Databricks Unity Catalog (W6) | Same `bronze.raw_*` / `dead_letter.dlq_*` names on every target; DDL dialect and location URIs (`s3a://` vs `s3://`) differ and are re-tested in W5/W6 | W2.D11 |
| 7 | Storage URI scheme | `s3a://lakehouse/<layer>` (Hadoop S3A, path-style, SeaweedFS endpoint) | `s3://crm-lakehouse-dev-<account>/<layer>` (EMRFS on Glue) — `SparkSettings.storage_scheme` | Paths come from configuration only; a hard-coded `s3a://` would fail on Glue. **Expected (W5 design), to be confirmed on the first Glue run** | W5.D26 |
| 8 | Session creation | Driver builds the session (`get_spark_session`), static confs apply | Glue pre-creates the session; static confs (Delta extension, catalog) must come from job `--conf` / `--datalake-formats delta`, runtime SQL confs still apply (D-103) | Delta/catalog settings live in the Glue job definition, not in code. **Expected, to be confirmed** | W5.D26 |
| 9 | Ingestion scope | Kafka → `bronze_stream` for customers and clickstream | No Kafka on AWS: `raw_customers` / `raw_clickstream` are copied from the local Delta tables (`seed_bronze.py`, D-101); orders/products via landing files | The cloud proof covers batch Bronze, Silver, DLQ, reconcile — not streaming ingestion | W5.D27 |
| 10 | Gold engine | dbt-spark via the Thrift Server; Gold = Delta tables | dbt-athena on Athena engine v3 reading `athena_silver` Delta registrations; Gold = Hive/Parquet tables (D-093, D-104) | Spark-only configs (`file_format`, `persist_docs`, tenant views, `unit_spark`) are target-aware; row counts compared per mart. **Expected, to be confirmed** | W5.D28 |
| 11 | Job concurrency guard | `submit_job.py` refuses an identical running driver (best effort) | Glue `max_concurrent_runs = 1` per job definition (D-103) | Glue limits one run per *job*, not per table (several jobs write `ops.pipeline_metrics`); `run_job.py` and the cloud DAG add a start-time check over all job runs (D-110, not a lock) | W5.D26 |
| 12 | Credentials | Container env (`AWS_*`/`S3_*`) for SeaweedFS | Glue job role (prefix-scoped); owner CLI with short-lived credentials; GitHub via OIDC (D-105) | No keys in files on either side | W5.D26 |

## Three-environment view (W6.D33)

Same differences, one column per environment. **Local** cells are observed (tests and runs recorded
in [PROGRESS.md](PROGRESS.md)). **AWS Glue** and **Databricks Free Edition** cells are
**expected**, taken from the design documents and offline code ([ADR-0011](adr/0011-aws-glue-instead-of-emr-serverless.md),
[ADR-0012](adr/0012-databricks-free-edition-track.md), D-103, D-104, D-110, D-111). No AWS resource
has been applied and nothing has run on Databricks, so no cell outside the Local column is observed
yet. When a run happens, replace "expected" with "observed" and the run reference.

| Area | Local (Compose) | AWS Glue 5.0 | Databricks Free Edition (serverless) |
|---|---|---|---|
| Runtime | Observed: OSS Spark 3.5.9, Delta 3.3.3, Python 3.11 | Expected: Glue 5.0, Spark 3.5.4, Delta 3.3.0, Python 3.11 | Expected: serverless environment assumed Spark 3.5-compatible; if a run reports Spark 4, record it as a finding |
| Session | Observed: driver builds the session, static confs apply | Expected: Glue pre-creates it; Delta/catalog confs come from job `--conf` and `--datalake-formats delta` | Expected: pre-created serverless session is reused; minimal conf, no master/Hive/`SparkContext` (D-111) |
| Storage and paths | Observed: `s3a://lakehouse/<layer>` on SeaweedFS | Expected: `s3://crm-lakehouse-dev-<account>/<layer>` | Expected: UC volumes `/Volumes/lakehouse_dev/bronze/{landing,delta}`; custom storage unsupported on Free Edition |
| Catalog and table registration | Observed: Hive metastore on PostgreSQL, tables by name | Expected: Glue Data Catalog; Athena needs separately registered Silver tables (D-104) | Expected: Unity Catalog; tables are path-addressed because UC cannot register external tables on volume paths; dbt reads a CTAS snapshot in `lakehouse_dev.silver` |
| Credentials and identity | Observed: container env keys for SeaweedFS | Expected: Glue job role (prefix-scoped), owner short-lived credentials, GitHub OIDC (D-105) | Expected: CLI profile with OAuth U2M; no personal access token in the repo |
| Ingestion scope | Observed: Kafka to Bronze, plus landing files | Expected: no Kafka; customers/clickstream Bronze seeded from local Delta, orders/products via landing (D-101) | Expected: landing sample uploaded to the volume; Bronze to Silver with `availableNow` |
| Delta commit safety | Observed: single writer by convention, best-effort check; ADR-0006 tests | Expected: no put-if-absent on S3; serial by convention plus a start-time check over all job runs (D-110, not a lock) | Expected: not assessed; do not carry ADR-0006 results over without a test |
| Concurrency guard | Observed: `submit_job.py` refuses an identical running driver | Expected: `max_concurrent_runs = 1` per job plus `run_job.py` / DAG check | Expected: not designed; one bundle job at a time by convention |
| Gold engine | Observed: dbt-spark via Thrift Server; Delta tables | Expected: dbt-athena on Athena engine v3; Hive/Parquet Gold (D-093, D-104) | Expected: dbt-databricks on the SQL warehouse (D-111); same models, no new dispatch macros |
| PII key broadcast | Observed: `common/pii.py` uses `sparkContext` | Expected: works (Glue exposes the context); to be confirmed | Expected: **fails** on serverless (no `sparkContext`); `silver_customers*` experimental, not worked around (D-111) |
| Orchestration | Observed: Airflow 3 DAG `lakehouse_pipeline` | Expected: `lakehouse_glue` DAG, container parse only so far | Expected: bundle jobs run by hand; no Airflow integration |
| Table layout | Observed: local `OPTIMIZE` 12 to 2 files on sample data ([benchmarks](benchmarks.md), D-112) | Not planned | Expected: Liquid Clustering vs Z-Order note, qualitative plus file statistics; Free Edition timings are not benchmark-grade |
| Cost and limits | No cloud spend by construction (local resources only) | Expected: credits only, budgets at USD 5 / 20 / 40, ceiling USD 50 (ADR-0008, D-102); measured spend in `docs/cloud_runs.csv` (empty) | Expected: $0; daily compute quota, one SQL warehouse, inactive workspaces may be deleted |
