-- W6.D32.2: Unity Catalog objects of the Free Edition track as SQL (ADR-0012). Idempotent.
-- Run as the workspace owner: `databricks bundle run uc_setup -t dev` (SQL task) or paste into the
-- SQL editor. Names are fixed on purpose; they match SparkSettings defaults (uc_catalog,
-- uc_schema, uc_landing_volume, uc_data_volume) and the dbt `databricks` target.
--
-- Free Edition may refuse (document the actual error in the runbook evidence, do not work around):
--   * CREATE CATALOG without a MANAGED LOCATION (Free Edition has no custom storage; the default
--     metastore storage is used) - if refused, create the catalog once in the UI and keep the rest.
--   * CREATE VOLUME (managed volumes are expected to work).

CREATE CATALOG IF NOT EXISTS lakehouse_dev
  COMMENT 'Lakehouse track on Databricks Free Edition (ADR-0012)';

-- bronze/silver/gold are the catalog layers; dbt (Gold) writes gold_staging, gold_marts and
-- gold_tenant itself (target schema gold + custom schema suffix), so `gold` stays an empty
-- namespace reserved for the profile default.
CREATE SCHEMA IF NOT EXISTS lakehouse_dev.bronze COMMENT 'Bronze; also holds the landing and data volumes';
CREATE SCHEMA IF NOT EXISTS lakehouse_dev.silver COMMENT 'Silver copies read by dbt (macro register_databricks_silver)';
CREATE SCHEMA IF NOT EXISTS lakehouse_dev.gold   COMMENT 'dbt target schema (marts land in gold_marts / gold_tenant)';

-- landing: generator sample (landing/{brand}/orders|products/...). delta: path-addressed Delta
-- tables written by the lakehouse jobs (bronze/, silver/, dead_letter/, ops/, checkpoints/).
CREATE VOLUME IF NOT EXISTS lakehouse_dev.bronze.landing COMMENT 'Generator landing files';
CREATE VOLUME IF NOT EXISTS lakehouse_dev.bronze.delta   COMMENT 'Delta tables and checkpoints of the jobs';
