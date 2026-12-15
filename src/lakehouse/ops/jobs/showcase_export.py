"""Write the results-dashboard snapshot: one aggregate-only JSON document (``showcase.json``).

Run as ``python scripts/submit_job.py showcase_export --output-uri s3a://lakehouse/ops/showcase
[--git-sha <sha>] [--namespace <segment>]``. It reuses the reads of ``metrics_report`` (latest
reconcile row per table and brand from ``ops.pipeline_metrics``, Bronze freshness) and the rules of
``lakehouse.ops.report``; ``lakehouse.ops.showcase`` shapes the document (unit-tested on the host).
RFM segment counts come from the dbt Gold table ``gold_marts.agg_rfm_segments`` (Hive metastore, so
only when the run uses a catalog and no namespace): ``count(*)`` per brand and segment, no customer
column is read. A missing table is written as ``null`` with a reason, never as zeros.

The file lands at ``<output-uri>/latest/showcase.json`` and ``<output-uri>/<run_id>/showcase.json``
(Hadoop FileSystem API, like ``metrics_report``). ``scripts/fetch_showcase.py`` copies the first.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from lakehouse.common.brand_key import brand_key
from lakehouse.common.jobs import SparkJob
from lakehouse.common.logging import get_logger
from lakehouse.common.tables import ResolvedTable, delta_exists_at_location
from lakehouse.ops.jobs.metrics_report import (
    DEFAULT_TABLES,
    _freshness,
    _output_uri,
    _reconcile_rows,
    write_report,
)
from lakehouse.ops.metrics import metrics_path
from lakehouse.ops.report import build_rows
from lakehouse.ops.showcase import build_document, to_json


if TYPE_CHECKING:
    import argparse
    from collections.abc import Mapping

    from pyspark.sql import SparkSession

    from lakehouse.common.jobs import JobContext

GOLD_RFM_TABLE = "gold_marts.agg_rfm_segments"
LATEST = "latest"
_SHA_ARG = re.compile(r"^[0-9a-fA-F]{7,40}$")
_log = get_logger(__name__)


def _git_sha(value: str) -> str:
    import argparse as _argparse

    if not _SHA_ARG.match(value):
        raise _argparse.ArgumentTypeError("--git-sha must be 7..40 hex characters")
    return value


def rfm_counts(
    spark: SparkSession, ctx: JobContext, namespace: str | None
) -> tuple[list[dict[str, Any]] | None, str | None]:
    """(rows, None) from Gold, or (None, reason) when the table is not available."""
    from pyspark.sql import functions as F

    if namespace or ctx.settings.effective_catalog == "in_memory":
        return None, "Gold is addressed through the Hive catalog; not available in this run scope"
    if not spark.catalog.tableExists(GOLD_RFM_TABLE):
        return None, f"table {GOLD_RFM_TABLE} not found (dbt Gold not built)"
    df = spark.read.table(GOLD_RFM_TABLE)
    out = df.groupBy(brand_key().alias("brand_id"), F.col("rfm_segment")).agg(
        F.count(F.lit(1)).alias("customers")
    )
    return [r.asDict() for r in out.collect()], None


class ShowcaseExportJob(SparkJob):
    """Aggregate the final run into the dashboard snapshot."""

    name = "showcase_export"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--namespace", default=None, help="optional single path segment")
        parser.add_argument("--git-sha", type=_git_sha, default=None, help="commit of the run")
        parser.add_argument(
            "--output-uri",
            type=_output_uri,
            required=True,
            help="base URI; writes <base>/latest/showcase.json and <base>/<run_id>/showcase.json",
        )

    def run(
        self, spark: SparkSession, args: argparse.Namespace, ctx: JobContext
    ) -> Mapping[str, Any]:
        namespace: str | None = args.namespace
        path = metrics_path(ctx.settings, namespace)
        if not delta_exists_at_location(spark, ResolvedTable(None, path)):
            raise RuntimeError(
                f"no ops.pipeline_metrics at {path}; run a Silver job and reconcile first"
            )
        now = datetime.now(UTC).replace(tzinfo=None)
        rows = build_rows(
            _reconcile_rows(spark, path),
            _freshness(spark, ctx, list(DEFAULT_TABLES), namespace),
            now=now,
        )
        rfm, reason = rfm_counts(spark, ctx, namespace)
        document = build_document(
            rows,
            rfm,
            generated_at=now,
            run_id=ctx.run_id,
            env=ctx.settings.env,
            namespace=namespace,
            git_sha=args.git_sha,
            rfm_unavailable_reason=reason,
        )
        text = to_json(document)
        for folder in (LATEST, ctx.run_id):
            write_report(spark, args.output_uri, folder, {"showcase.json": text})
        _log.info("showcase_export.written", base=args.output_uri, rfm=rfm is not None)
        return {
            "rows": len(rows),
            "reconcile_mismatches": document["kpis"]["reconcile_mismatches"],
            "rfm_available": rfm is not None,
        }


JOB = ShowcaseExportJob
