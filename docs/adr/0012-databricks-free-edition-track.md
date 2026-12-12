# ADR-0012: Bounded Databricks track on Databricks Free Edition

- **Status:** Accepted (owner, 2026-11-05) — reverses the "Databricks out of v1" cut in DELIVERY_PLAN v8.0
- **Date:** 2026-11-05 (as-built section added 2026-12-12, D-111)

## Context
Databricks is the lakehouse platform of several Berlin employers (Zalando among them, which is
under-represented in the ATS-based job sample), and the owner wants hands-on Unity Catalog
experience, including console/UI work that builds an architect's view. The earlier removal was
based on time and trial cost. **Databricks Free Edition** removes the cost: it is free,
serverless-only, includes Unity Catalog (one workspace, one metastore), jobs, one SQL warehouse
and dashboards, with daily compute quotas; custom workspace storage (own S3) is not supported
([limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)).
Our code is Spark 3.5 + Delta and portable; the dbt models are adapter-portable.

## Decision
Two days in Milestone 3 (W6.D32–D33), after the AWS core is green:
1. **Unity Catalog by hand, then as code**: create catalog/schemas/volume, grants for a
   tenant-scoped group, explore lineage in Catalog Explorer; then express the same grants as SQL in
   the bundle so the setup is reproducible.
2. **Same job code as a serverless job**: upload a generator sample into a UC volume; deploy the
   `lakehouse` wheel with a Databricks Asset Bundle; run Bronze → Silver with `availableNow`.
3. **Gold with dbt-databricks** on the SQL warehouse (same models, second adapter) and one
   AI/BI dashboard on Customer 360 / RFM.
4. **Liquid Clustering vs Z-Order** note on a Silver table (qualitative + file statistics; Free
   Edition timings are not benchmark-grade).
Everything is recorded in `docs/LOCAL_VS_CLOUD.md` (third column: expected until observed). Capability gaps found on Free
Edition (e.g. a bundle feature unavailable) are documented, not worked around with paid tiers.

## Consequences
- $0 cost; covers part of the warehouse/lakehouse-platform gap (Databricks SQL, Unity Catalog).
- Replaces the Snowflake stretch and shrinks the generic performance study (W6.D32 in v8.0).
- Claims stay bounded: "ran the same jobs and dbt models on Databricks Free Edition" — not
  "production Databricks experience".
- Free Edition quotas or inactivity deletion can interrupt; the track is time-boxed and its
  evidence (bundle, SQL, screenshots of lineage/grants) is kept in the repository.

## As built (D-111, commit `ee23cf8`)
The plan above was implemented offline. What differs from, or sharpens, the plan:
- **Runtime profile, configuration only.** `LAKEHOUSE_ENV=databricks` selects a `SparkSettings`
  profile; job code is unchanged. Landing and Delta paths are Unity Catalog **volumes**
  (`/Volumes/lakehouse_dev/bronze/{landing,delta}`). Unity Catalog cannot register external tables
  on volume paths, so tables are **path-addressed** (`effective_catalog = in_memory`).
- **Serverless session reuse.** `get_spark_session` reuses the pre-created serverless session; no
  master, Hive or `SparkContext` configuration is set, and the conf is minimal.
- **Bundle.** `databricks/` (target `dev`) holds serverless `spark_python_task` jobs that run the
  repo wheel through `databricks/entry/databricks_entry.py` (same shape as the Glue entry). Host
  and token are never in the repository.
- **Auth.** CLI profile with OAuth U2M; no personal access token, no long-lived secret.
- **Unity Catalog as code.** `databricks/sql/01_*` (catalog, schemas, volumes) and `02_*` (grants
  for `brand_alpha_analysts` on the brand_alpha tenant views, run after dbt). The group itself is
  created in the UI.
- **dbt-databricks.** An OAuth-only, env-driven `databricks` target. Silver reaches dbt through the
  `register_databricks_silver` run-operation, a **CTAS snapshot** from the Delta paths into
  `lakehouse_dev.silver` (re-run to refresh), mirroring `register_athena_silver`; no new dispatch
  macros.
- **Dashboard.** One AI/BI dashboard as a bundle resource (`customer_360_rfm.lvdash.json`, draft;
  UI export is the fallback).
- **Known gap, not worked around.** `common/pii.py` broadcasts the HMAC key through `sparkContext`,
  which serverless does not expose. `silver_customers*` are therefore experimental until the first
  run shows the failure mode. The PII key handling is deliberately not changed before it is observed.
- **Table layout.** The local `OPTIMIZE` measurement is done (D-112, `docs/benchmarks.md`); the
  Liquid Clustering vs Z-Order note on Databricks is pending a run.

## Evidence
**Offline only (unit tests, dbt parse); Databricks run pending.** Nothing has run on Databricks
Free Edition. Until the owner's run (see `docs/runbooks/databricks-owner-setup.md`), the only
permitted statement is that the bundle, SQL and dbt target are built; "ran the same jobs and dbt
models on Databricks Free Edition" must not be claimed.
