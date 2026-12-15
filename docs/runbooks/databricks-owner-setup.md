# Runbook: Databricks Free Edition track (owner steps)

Scope: ADR-0012, W6.D32.1-.3 and W6.D33.1-.2. Everything below the line "Owner steps" has been
prepared offline; none of it has run against a real workspace yet (status: implemented, **not
verified on Databricks**). The `databricks` CLI was not available when this was written, so
`bundle validate` is the first real check. Cost: $0 (Free Edition). Claim after success: "ran the
same jobs and dbt models on Databricks Free Edition", nothing more (honest-claims policy).

## What is in the repository

| Path | Purpose |
|---|---|
| `databricks/databricks.yml` | Bundle `lakehouse_free`, target `dev`; builds the `lakehouse` wheel from the repo root; no host, no token |
| `databricks/resources/jobs.yml` | `lakehouse-uc-setup`, `lakehouse-uc-grants`, `lakehouse-bronze-silver`, experimental `lakehouse-silver-seeded` (all serverless) |
| `databricks/resources/dashboards.yml`, `databricks/dashboards/customer_360_rfm.lvdash.json` | AI/BI dashboard (Customer 360 / RFM), draft JSON |
| `databricks/sql/01_catalog_schemas_volumes.sql`, `02_grants_brand_alpha.sql` | Unity Catalog setup and tenant grants as SQL |
| `databricks/entry/databricks_entry.py` | Task entry point (sets `LAKEHOUSE_ENV=databricks`, calls the job runner) |
| `dbt_project/profiles/profiles.yml` (target `databricks`), `macros/register_databricks_silver.sql`, `requirements/dbt-databricks.txt` | Gold on a SQL warehouse |

Runtime difference to local/Glue is configuration only (`SparkSettings`, `LAKEHOUSE_ENV=databricks`):
storage is `/Volumes/lakehouse_dev/bronze/landing` (input) and `/Volumes/lakehouse_dev/bronze/delta/<layer>`
(Delta tables, checkpoints); tables are path-addressed because Unity Catalog cannot register
external tables on volume paths. dbt therefore reads a managed copy in `lakehouse_dev.silver`
(`register_databricks_silver`, a snapshot, re-run to refresh).

## Owner steps

### 1. Account and CLI (W6.D32.1 prerequisite)
1. Sign up for Databricks Free Edition (free, no card). Note the workspace URL
   (`https://<id>.cloud.databricks.com`).
2. Install the Databricks CLI (current v0.2xx, `winget install Databricks.DatabricksCLI` or the
   official installer). `databricks -v`.
3. `databricks auth login --host https://<workspace-url> --profile lakehouse-free` (browser OAuth;
   no token is stored in the repo). `databricks auth profiles` should list it as valid.
4. Find the SQL warehouse ID: SQL Warehouses > Serverless Starter Warehouse > Connection details
   (`HTTP path` ends in `/sql/1.0/warehouses/<id>`).

### 2. Unity Catalog by hand (W6.D32.1)
In Catalog Explorer create: catalog `lakehouse_dev`; schemas `bronze`, `silver`, `gold`; volumes
`lakehouse_dev.bronze.landing` and `lakehouse_dev.bronze.delta`; group `brand_alpha_analysts`
(Settings > Identity and access > Groups). Then grant the group, in the UI, `USE CATALOG` and
read access to a test object, and open **Lineage** on a table after step 6. Take screenshots
(catalog tree, grants tab, lineage graph). If the UI refuses an object, note the exact message.

### 3. Same setup as SQL (W6.D32.2)
```powershell
cd databricks
databricks bundle validate -t dev --profile lakehouse-free --var warehouse_id=<id>
databricks bundle deploy   -t dev --profile lakehouse-free --var warehouse_id=<id>
databricks bundle run uc_setup -t dev --profile lakehouse-free --var warehouse_id=<id>
```
`validate` needs a clean wheel build first time (`deploy` runs it; `python -m pip` must be on PATH,
the build step deletes `build/lib` to avoid stale modules). The SQL is idempotent, so it is safe
after the manual step 2. Grants (`uc_grants`) run **after step 7**, not now.

### 4. Land a sample into the volume (W6.D32.3)
```powershell
.\.venv\Scripts\python -m lakehouse.generator land --dry-run --brands 3 --batches 12 --out-dir build\generated\landing
databricks fs cp -r build\generated\landing\landing dbfs:/Volumes/lakehouse_dev/bronze/landing --profile lakehouse-free
databricks fs ls dbfs:/Volumes/lakehouse_dev/bronze/landing --profile lakehouse-free
```
Expected layout in the volume: `<brand_id>/orders|products/<date>/...` (the glob of `bronze_batch` is
`<landing root>/*/orders/*/*`). If your `--out-dir` nests differently, copy so that brand folders
sit directly under the volume root.

### 5. Bronze -> Silver, `availableNow` (W6.D32.3)
```powershell
databricks bundle run lakehouse_bronze_silver -t dev --profile lakehouse-free --var warehouse_id=<id>
```
Then in the SQL editor: `SELECT count(*) FROM delta.\`/Volumes/lakehouse_dev/bronze/delta/silver/orders\``.
Compare counts with a local run of the same sample (`ops` reports) before claiming equality.

### 6. Gold with dbt (W6.D33.1)
```powershell
py -3.11 -m venv .venv-dbt-databricks
.\.venv-dbt-databricks\Scripts\python -m pip install -r requirements/dbt-databricks.txt
$env:DBT_DATABRICKS_HOST = "<workspace host without https://>"
$env:DBT_DATABRICKS_HTTP_PATH = "/sql/1.0/warehouses/<id>"
cd dbt_project
..\.venv-dbt-databricks\Scripts\dbt run-operation register_databricks_silver --target databricks --profiles-dir profiles --args "{tables: [orders, products]}"
..\.venv-dbt-databricks\Scripts\dbt build --target databricks --profiles-dir profiles
```
The first `dbt` call opens the OAuth browser flow (`DBT_DATABRICKS_AUTH_TYPE` defaults to `oauth`).
No token is read from any file; a PAT is not wired into the profile (add a `token:` key only if OAuth
fails, and record why).
Scope warning: Customer 360 / RFM need Silver `customers` and `clickstream`, which Bronze-from-landing
does not produce (Kafka stays local, D-101). With only `orders`/`products` the dbt build will fail on
models that select from the missing sources; build the reachable subset
(`dbt build --select +dim_products +fct_orders ...`) or do step 8 first.

### 7. Tenant grants (W6.D32.2)
After dbt created `lakehouse_dev.gold_tenant.*__brand_alpha`:
`databricks bundle run uc_grants -t dev --profile lakehouse-free --var warehouse_id=<id>`.
Evidence: the `SHOW GRANTS` output at the end of the SQL file (only the 4 grants).

### 8. Customers/clickstream (optional, needed for Customer 360 and the dashboard)
Copy the local Bronze Delta directories `bronze/raw_customers` and `bronze/raw_clickstream`
(export from the local stack to a folder first; complete directories incl. `_delta_log`) to
`/Volumes/lakehouse_dev/bronze/delta/bronze/` with `databricks fs cp -r`. Create the secret
(`databricks secrets create-scope lakehouse`; `databricks secrets put-secret lakehouse pii_hmac_key`,
use the same `PII_HMAC_KEY` as local, entered in the prompt, never on the command line history).
Run `databricks bundle run lakehouse_silver_seeded ...`, re-run `register_databricks_silver` without
`--args`, then `dbt build`. This job is experimental: pseudonymisation broadcasts the key through
`SparkContext`, which serverless may not expose. If it fails, record the error; it is a documented
gap, not something to work around with a paid tier.

### 9. Dashboard (W6.D33.2)
After step 6/8 the bundle dashboard is deployed by `bundle deploy` (re-run it). Open
Dashboards > "Customer 360 and RFM (lakehouse_dev)" and Publish. UI fallback if the draft JSON is
rejected: Dashboards > Create > add the two SQL datasets from the `.lvdash.json` (`queryLines`), add a
bar chart (x = `rfm_segment`, y = `customers`, colour = `brand_id`) and a table; File > Export and
overwrite `databricks/dashboards/customer_360_rfm.lvdash.json`.

## Evidence to paste back
- `databricks bundle validate` and `deploy` output; `bundle run` result URLs/statuses for steps 3, 5, 7.
- Row counts of Silver orders/products on Databricks vs local for the same sample.
- `dbt build --target databricks` summary line (pass/warn/error counts), and the first error text if any.
- `SHOW GRANTS` output; screenshots: catalog tree, group grants, lineage graph, dashboard.
- The exact text of every refused statement or missing feature (see below).

## Free Edition quotas and likely gaps (document, do not work around)
- Serverless only; daily compute quota (jobs stop when exhausted), one SQL warehouse (2X-Small),
  one workspace/metastore, no custom storage. Inactive workspaces may be deleted.
- Possibly refused: `CREATE CATALOG` (managed location), custom groups/extra users (grants to a
  group), bundle `dashboards` resource, job `environments` version, multi-statement SQL files in
  `sql_task` (split `01_...sql` into one file per statement if so), `/Volumes` Delta writes with
  checkpoints, `spark.sparkContext` use (pii broadcast, `metrics_report`, `reset_clickstream`).
- Serverless environment version `2` is assumed to match the Spark 3.5 / Delta code; if
  the run reports Spark 4, record it, it is a finding (code stays Spark 3.5-compatible).
- Timings on Free Edition are not benchmark-grade (ADR-0012).

## Teardown
`databricks bundle destroy -t dev --profile lakehouse-free` removes jobs and the dashboard. Data:
`DROP CATALOG lakehouse_dev CASCADE` in the SQL editor (also removes volumes and their files). Delete
the group and the `lakehouse` secret scope (`databricks secrets delete-scope lakehouse`). Optionally
`databricks auth logout --profile lakehouse-free`; local `.venv-dbt-databricks` can be deleted.
