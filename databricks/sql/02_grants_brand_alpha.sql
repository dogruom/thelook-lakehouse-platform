-- W6.D32.2: tenant-scoped access (ADR-0012). Run AFTER `dbt build --target databricks`: the
-- statements name the Gold tenant views (macro tenant_scoped_views) and fail if they do not exist.
--
-- Prerequisite (not expressible in SQL): the group `brand_alpha_analysts` must exist. Create it in
-- Settings > Identity and access > Groups (UI) or via SCIM. Free Edition may not allow custom
-- groups or additional users; if refused, document it and grant to the owner's own principal to
-- demonstrate the statements.
--
-- The tenant views are owned by the dbt principal; Unity Catalog evaluates a view with its owner's
-- rights, so the group needs no access to gold_marts. Brand isolation here = view filter
-- (brand_id = 'brand_alpha') + grants on those views only. It is a consumer convenience, not a
-- security boundary beyond UC grants (same stance as D-085 / macro tenant_scoped_views).

GRANT USE CATALOG ON CATALOG lakehouse_dev TO `brand_alpha_analysts`;
GRANT USE SCHEMA  ON SCHEMA  lakehouse_dev.gold_tenant TO `brand_alpha_analysts`;
GRANT SELECT ON TABLE lakehouse_dev.gold_tenant.obt_customer_360__brand_alpha TO `brand_alpha_analysts`;
GRANT SELECT ON TABLE lakehouse_dev.gold_tenant.agg_rfm_segments__brand_alpha TO `brand_alpha_analysts`;

-- Evidence for the runbook (the group must show only the four grants above):
SHOW GRANTS `brand_alpha_analysts` ON SCHEMA lakehouse_dev.gold_tenant;
