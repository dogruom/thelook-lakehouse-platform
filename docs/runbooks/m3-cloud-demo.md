# Runbook: Milestone 3 cloud demo (target at most 25 minutes live)

> **Status: not yet rehearsed.** Nothing in this script has run. No AWS resource has been applied
> and nothing has run on Databricks (PROGRESS Current State, D-111). Every "Expected" line below is
> an expectation from the design documents, not an observation. Rehearse once on the owner's cloud
> day, record the real timings and outputs in `docs/cloud_runs.csv` and the day-close report, then
> remove this banner and replace expectations with observations.

Source: [DELIVERY_PLAN.md](../DELIVERY_PLAN.md) "M3 milestone review and demo". Commands are not
copied here; each step links to the runbook that owns them, so there is one place to fix a command.

What the demo may claim, if every step passes: "provisioned AWS with Terraform, deployed through
GitHub OIDC, ran the same Spark/Delta jobs locally, on AWS Glue 5.0 and on Databricks serverless,
built Gold with dbt on two engines, governed with Unity Catalog, measured cost".
What it does not claim: production readiness, managed Kafka (Kafka stays local, D-101), production
Databricks experience, exactly-once delivery, GDPR compliance. Erasure is in progress, see
[privacy-erasure.md](privacy-erasure.md).

## Prerequisites (before the audience arrives)

- Owner-only setup done once: [aws-owner-setup.md](aws-owner-setup.md) sections 1, 2 and 5
  (account, bootstrap state and budgets, GitHub environment with required reviewer) and
  [databricks-owner-setup.md](databricks-owner-setup.md) steps 1 to 3.
- Local stack running (`core` profile) because Bronze for customers and clickstream is seeded from
  it (D-101); see [m2-correctness-demo.md](m2-correctness-demo.md) "Prerequisites".
- Short-lived AWS credentials only, no access keys on disk ([aws-owner-setup.md](aws-owner-setup.md) section 1).
- Budget alerts at USD 5 / 20 / 40 to be applied and confirmed by the owner before the demo (Terraform code `8aaf927`, D-102); project ceiling USD 50 (ADR-0008).
- To fit 25 minutes, run the slow steps beforehand and show their recorded evidence: the Terraform
  apply and the first full `--sequence cloud` run. Live, show approval, one Glue job, one query.

## Script

| # | Min | Step | Where the commands live | Expected (not yet observed) |
|---|---|---|---|---|
| 1 | 0-4 | **Approve deploy.** Trigger `deploy-and-run`, show the pending required-reviewer gate, approve it. Point out: OIDC role, no stored AWS keys, wheel built before credentials are assumed (D-105, D-110) | [aws-owner-setup.md](aws-owner-setup.md) section 5 | Workflow waits for approval, then uploads the hash-checked wheel and starts the Glue sequence; summary shows job, run id, state, duration only |
| 2 | 4-9 | **Glue run.** Show a full recorded sequence and run one job live (`register_tables`), including the single-writer start check | [aws-owner-setup.md](aws-owner-setup.md) section 4 | Job `SUCCEEDED`; cost estimate row appended to `docs/cloud_runs.csv` |
| 3 | 9-12 | **Athena query.** Per-brand counts on Silver and a Gold mart in the `crm-lakehouse-dev` workgroup; show that dbt-athena built the same models | [aws-owner-setup.md](aws-owner-setup.md) section 4 and [cloud-teardown.md](cloud-teardown.md) (verification queries) | Counts reconcile with the local run per brand; mart row counts compared (LOCAL_VS_CLOUD #10) |
| 4 | 12-14 | **Tenant denial.** Assume the brand_alpha tenant role: listing `landing/brand_alpha/` succeeds, `landing/brand_beta/` is `AccessDenied` | [aws-owner-setup.md](aws-owner-setup.md) section 4 "Tenant denial evidence" | Success for the own prefix, AccessDenied for the other (W5.D28.2) |
| 5 | 14-16 | **Cost report.** Show `docs/cloud_runs.csv`, the metrics report written by `metrics_report`, and the budget alerts | [aws-owner-setup.md](aws-owner-setup.md) section 4 and header (cost frame) | Measured spend per run, total far below the USD 50 ceiling; any figure comes from the CSV, never from memory |
| 6 | 16-18 | **Teardown proof.** Show the destroy plan, run destroy, then the empty resource check | [cloud-teardown.md](cloud-teardown.md) | Destroy completes; verification section shows no project resources left; state bucket handling as that runbook states |
| 7 | 18-25 | **Databricks.** Run the bundle job Bronze to Silver, open Catalog Explorer lineage and the grants of `brand_alpha_analysts`, show the dbt-databricks Gold build and the AI/BI dashboard | [databricks-owner-setup.md](databricks-owner-setup.md) steps 3 to 9 | Job completes on serverless; lineage and grants visible; dashboard renders Customer 360 / RFM. Known risks to state openly: `silver_customers*` may fail on `sparkContext` (D-111), and Free Edition may refuse bundle features (listed in the runbook "likely gaps") |

If a step fails live, say so, show the recorded run if one exists, and move on; a failure is a
finding to record, not something to hide.

## After the demo

- Teardown of AWS (step 6) and Databricks ([databricks-owner-setup.md](databricks-owner-setup.md) "Teardown") done.
- Observed outputs and timings recorded in the day-close report and `docs/cloud_runs.csv`; the
  third column of [LOCAL_VS_CLOUD.md](../LOCAL_VS_CLOUD.md) updated from "expected" to "observed".
- README and [PORTFOLIO_NOTES.md](../PORTFOLIO_NOTES.md) bullets marked "pending cloud run" are
  promoted only with the linked evidence.
