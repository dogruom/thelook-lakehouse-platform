# Runbook: results dashboard (GitHub Pages)

A static page (`site/`, vanilla JS, inline SVG, no CDN, no build step) that shows aggregate numbers
from the pipeline's final end-to-end run. Data is synthetic (Faker); no data is computed at view
time (the page only lays out what the export wrote).

**Status:** not executed yet — `showcase_export` and `pages.yml` have never run (see PROGRESS `Current State`).

## One-time owner step

Repository **Settings -> Pages -> Build and deployment -> Source: GitHub Actions**. Nothing else
(no secrets, no variables). The `github-pages` environment is created on the first deployment.

## Produce the snapshot (after the final run, core + sql profiles up, dbt Gold built)

1. Export (Spark job, read-only, aggregates only):
   `python scripts/submit_job.py showcase_export --output-uri s3a://lakehouse/ops/showcase --git-sha $(git rev-parse HEAD)`
   Writes `ops/showcase/latest/showcase.json` (and a copy under the run id). If
   `gold_marts.agg_rfm_segments` does not exist, `rfm_segments` is `null` with a reason; the page
   says so instead of drawing anything.
2. Optional: write `site/data/evidence.json` by hand, for example
   `{"ci_runs": [{"label": "ci run 123", "url": "https://github.com/.../actions/runs/123", "note": "all green"}],
   "cloud_run_links": [{"label": "Glue run", "url": "https://..."}], "tests": {"unit": 2223}}`.
   Only `https://` links are rendered as links. Cloud spend rows come from `docs/cloud_runs.csv`.
3. Fetch and merge (host; `S3_ACCESS_KEY` / `S3_SECRET_KEY` from the environment, endpoint is the
   host-published SeaweedFS S3 port, not the container host name):
   `python scripts/fetch_showcase.py --endpoint http://127.0.0.1:<s3-port>`
   Writes `site/data/showcase.json` (snapshot + `evidence` + `cloud_runs`). Benchmarks are not merged.
4. Preview: `python -m http.server -d site 8000`, open <http://127.0.0.1:8000>. Without
   `showcase.json` the page shows "No run snapshot published yet"; with only
   `data/showcase.sample.json` present it renders it under a red "SAMPLE DATA, not a real run" banner.
5. Check numbers against the run output (reconcile mismatches must be 0 or explained), commit
   `site/data/showcase.json` (+ `evidence.json`), merge to `main`.
6. Actions -> **pages** -> Run workflow. It fails if the snapshot is missing or `"sample": true`
   (`scripts/check_showcase.py`) and never copies `showcase.sample.json` into the artifact.

## What the page claims

- Event counts per layer and brand (Bronze, DLQ, Silver accepted), DLQ rate per brand and source,
  the reconciliation identity per table and brand (Bronze = accepted + DLQ + duplicates + stale +
  late; the export computes `identity_delta`, the page displays it), RFM segment counts per brand from the Gold mart.
- That these numbers come from one run of this pipeline on synthetic data, at the commit shown.

## What it does not claim

- Not production-ready, not performance at scale, not GDPR compliance, not exactly-once delivery.
- A dash means "not measurable" (e.g. Silver accepted for customers per brand), never zero; the
  brand totals then state which tables are missing from the sum.
- Evidence links and test counts are what the owner wrote in `evidence.json`; the page does not
  verify them. Local Spark is not the Glue or Databricks runtime.
- No customer ids, e-mails or tokens exist in the snapshot (aggregates only; brand ids that do not
  match the tenant-id contract are shown as `__invalid__`).
