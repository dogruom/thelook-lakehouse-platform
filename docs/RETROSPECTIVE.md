# Retrospective (W6.D36.3)

> **Document Version**: 0.9 (draft; final after the cloud runs)
> **Last Updated**: 2026-12-15
> Status of the project: [PROGRESS Current State](PROGRESS.md#current-state). Items marked
> `FINAL` are filled in after the AWS and Databricks runs.

## Context

The project is a local-first, multi-tenant CRM lakehouse (Kafka, Spark Structured Streaming, Delta
Lake, dbt, Airflow 3) with AWS Glue and Databricks tracks. It was built as a portfolio piece by one
owner working with Claude Code agents under review gates. The goal was correctness under failure
and honest evidence, not scale. M1 is released (`v0.1.0`), M2 is code-complete and waits for the
owner's release steps, and the M3 cloud code is built and tested offline; no cloud run exists yet.

## What worked

- **Contracts first.** Versioned Pydantic schemas with JSON Schema snapshots and a Kafka key/header
  convention were fixed before any job existed, so generator, producer, Bronze and Silver shared one
  definition ([DATA_CONTRACTS](DATA_CONTRACTS.md), ADR-0002).
- **Deterministic generator with a ground-truth manifest.** Tests compare pipeline output with what
  was produced, not with another run of the pipeline. This made restart, duplicate and late-event
  behaviour assertable (D-050, D-076).
- **Reconcile identity.** Bronze rows must equal produced messages and the DLQ set must equal the
  manifest's DLQ set exactly (`test_dlq_reconciliation.py`); a mismatch fails the run.
- **Integration tests on GitHub.** The long suites do not fit on the owner's machine, so they run in
  the `integration` workflow. At `f77d7dc`: 151 passed, 14 skipped, 0 failed (run 49170207576);
  `ci`: 2223 unit tests passed (run 49170207738). The skips are listed, not hidden.
- **Decision log and ADR discipline.** Every contract, threshold, default or plan change got a row
  (D-001 to D-117) in the same commit; ADR-0011 and D-110 record reversals openly (EMR Serverless
  replaced by Glue; the single-writer claim corrected).
- **Honest-claims policy.** A task is verified only with a commit hash and verification output.
  The `evidence-auditor` returned FAIL on the W6 README/docs on 2026-12-12 (missing benchmark
  evidence, wording drift); the fixes were made before the re-audit.
- **Agent-assisted delivery with review gates.** Implementer and test agents worked on disjoint
  files; a read-only reviewer gated security and data-correctness work. The W5 security re-review
  found three MAJOR issues (build ran after credentials, per-job-only single writer, local endpoint
  captured Glue calls), fixed in `bdc700d` (D-110). The erasure design review required 5 changes.

## What did not work, and what to change

- **Local machine limits.** The Spark suite took 2141 s (571 passed) and the integration suite 8587 s
  in CI (127 passed at that time); local runs competed with the owner's work and one hung pytest used
  a core for 11 h. Change: run long suites in CI first, keep local runs short and time-boxed.
- **Test fakes hid a hang.** A unit-test stub (`Perm`) iterated forever via `__getitem__` inside
  `exclude_erased`; the `ci` unit job hung at 72 %. Fixed in `f77d7dc`. Change: fakes must honour
  the iteration protocol of what they replace; pytest runs should get a per-test timeout (not yet configured).
- **A Delta log leak found only by review.** UPDATE predicates stored the subject id in `_delta_log`,
  defeating the erasure goal. No test had looked there. Fix: MERGE against a temp view (D-113), plus a
  test that inspects new commit JSON. Change: for privacy features, test the metadata, not only the data.
- **Schema read by path inside a zipped package.** The erasure job loaded a JSON schema by file path,
  which fails once the code ships as a wheel or zip (the same shape as Glue and Databricks). Fixed by
  deriving columns from the model. Change: run new jobs from the packaged artefact early.
- **Environment leakage between tests.** One unit test left `LAKEHOUSE_*` variables set; later tests
  failed as apparently transient catalog errors. Change: treat "flaky" as a defect in isolation first.
- **Stacked PRs waiting on the owner.** #19 (M2), #20 (W5) and `feat/w6` are stacked; merge, release and
  cloud steps need the owner, so reviewed work sits unmerged and the branch drifts from `main`.
  Change: keep owner-gated steps few, scheduled and batched; avoid deep stacks.
- **Rate limits.** Agent sessions hit the 5-hour limit at least once (SESSION_LOG). Change: smaller
  task cards, and docs and review work scheduled around heavy runs.
- **Cloud evidence last.** All AWS and Databricks claims are still expectations. Change: run a thin
  cloud slice earlier, so offline assumptions (for example the Databricks PII broadcast) are tested sooner.

## Numbers

Only figures recorded in [PROGRESS](PROGRESS.md) and [DAY_CLOSE_REPORTS](DAY_CLOSE_REPORTS.md):

| Item | Value | Source |
|---|---|---|
| M1 / M2 tasks verified | 37/37 / 35/37 | PROGRESS Macro Status |
| Unit tests (CI, `f77d7dc`) | 2223 passed | run 49170207738 |
| Integration (CI, `f77d7dc`) | 151 passed, 14 skipped, 0 failed | run 49170207576 |
| Spark suite | 571 passed in 2141 s | PROGRESS Week 5 Evidence (2026-11-18) |
| `run_e2e --skip-generate` | green, 1519 s | PROGRESS W4.D24.1, `80d62da` |
| `terraform test` (mocked provider) | 22 passed | CI run 44383228612 |
| `dbt build --select staging marts` | PASS=149 | PROGRESS W4.D24.2 |
| Local OPTIMIZE, Bronze clickstream | 12 to 2 files; 3 repeats | benchmarks.md, `4d8c253`, D-112 |
| Decisions recorded | D-001 to D-117 | DECISION_LOG |
| Full-history secret scan | no leaks, 145 commits | DAY_CLOSE W6 |
| Cloud spend, cloud run durations | FINAL (not yet measured) | |

## Open items before v1.0.0

- AWS cloud day: apply, Glue runs, Athena counts against local, tenant prefix denial, teardown, spend
  (OWNER_ACTIONS 6-8; W5.D25-D30, W6.D35.3). FINAL
- Databricks run: bundle validate and run, `dbt build --target databricks`, dashboard screenshot
  (OWNER_ACTIONS 9). Known gap D-111: the HMAC key broadcast in `silver_customers*` uses
  `sparkContext`, which serverless likely does not expose (D-111, unobserved), so those jobs are
  likely to fail or need a different design. Record the observed result; do not work around it before then. FINAL
- M2 release: `land` e2e run, learning gates, `v0.2.0` (PR #19).
- Clean-machine run, timed (W6.D34.1); README re-audit (W6.D34.2); final regression (W6.D35.2).
- M3 review and `v1.0.0` tag (W6.D36.1, owner).

## Lessons for the next project

1. Put owner-gated steps (merge, release, cloud access) in the first week and schedule them, so
   verified work does not queue behind one person.
2. Make CI the default place for slow suites from day one, and give every test a timeout.
3. Define the evidence format (commit hash plus command output) before writing status tables; it
   stops status from drifting ahead of proof.
4. Test what a privacy or security feature must not leave behind (logs, metadata, temp state), not
   only what it changes.
5. Run a thin end-to-end slice on the real target platform early; offline tests check configuration,
   not behaviour.
