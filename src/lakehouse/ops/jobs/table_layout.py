"""Measure the small-file problem and Delta ``OPTIMIZE`` on scratch COPIES of lake tables.

Run as ``python scripts/submit_job.py table_layout --table bronze/raw_clickstream
--table silver/clickstream [--zorder bronze/raw_clickstream=brand_id,_source_ref] [--repeats N]
[--warmup N] [--keep-scratch]``.

Charter section 8: every run copies the source Delta directory file-for-file (data files and
``_delta_log``, so the small-file layout is preserved) into ``ops/_bench/<run_id>/`` and runs
``OPTIMIZE`` there; the live table is only read. ``--zorder`` adds an ``OPTIMIZE ... ZORDER BY`` on
a second fresh copy. Per variant it reports file count, total / avg / median bytes before and
after (live files, from ``_metadata.file_size``; ``DESCRIBE DETAIL`` numFiles/sizeInBytes as a
cross-check) and the wall time of the OPTIMIZE statement (``--warmup`` discarded runs, then
``--repeats`` measured runs, each on a fresh copy). The scratch prefix of this run is deleted at
the end unless ``--keep-scratch``. Local laptop numbers are not production-scale claims.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, cast

from lakehouse.common.jobs import SparkJob
from lakehouse.common.logging import get_logger
from lakehouse.common.tables import TableSpec, resolve, table_exists
from lakehouse.ops.jobs.table_layout_stats import file_size_stats, parse_zorder, timing_summary


if TYPE_CHECKING:
    import argparse
    from collections.abc import Mapping

    from pyspark.sql import SparkSession

    from lakehouse.common.jobs import JobContext
    from lakehouse.common.spark import Layer

SCRATCH_ROOT = "_bench"
_LAYERS = ("bronze", "silver", "dead_letter")
_log = get_logger(__name__)


def _non_negative_int(value: str) -> int:
    import argparse as _argparse

    try:
        number = int(value)
    except ValueError:
        raise _argparse.ArgumentTypeError(f"{value!r} is not an integer") from None
    if number < 0:
        raise _argparse.ArgumentTypeError(f"must be >= 0, got {number}")
    return number


def _split_table(value: str) -> tuple[str, str]:
    layer, _, name = value.partition("/")
    if layer not in _LAYERS or not name or "/" in name:
        raise ValueError(f"expected <layer>/<table> with layer in {_LAYERS}, got {value!r}")
    return layer, name


def _fs(spark: SparkSession, uri: str) -> tuple[Any, Any, Any]:
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return jvm, conf, path


def copy_dir(spark: SparkSession, src: str, dst: str) -> None:
    """Recursive file-for-file copy within the object store (no Spark rewrite)."""
    jvm, conf, src_path = _fs(spark, src)
    dst_path = jvm.org.apache.hadoop.fs.Path(dst)
    fs = src_path.getFileSystem(conf)
    if not jvm.org.apache.hadoop.fs.FileUtil.copy(fs, src_path, fs, dst_path, False, conf):
        raise RuntimeError(f"copy failed: {src} -> {dst}")


def delete_scratch(spark: SparkSession, uri: str, run_id: str) -> None:
    """Delete ``uri`` recursively; refuses anything outside ``ops/_bench/<run_id>``."""
    if f"/ops/{SCRATCH_ROOT}/{run_id}" not in uri or ".." in uri:
        raise RuntimeError(f"refusing to delete outside the scratch prefix: {uri}")
    _, conf, path = _fs(spark, uri)
    fs = path.getFileSystem(conf)
    if fs.exists(path):
        fs.delete(path, True)


def measure(spark: SparkSession, location: str) -> dict[str, Any]:
    """Live-file statistics of the Delta table at ``location``."""
    from pyspark.sql import functions as F

    rows = (
        spark.read.format("delta")
        .load(location)
        .select(F.col("_metadata.file_path").alias("p"), F.col("_metadata.file_size").alias("s"))
        .distinct()
        .collect()
    )
    stats: dict[str, Any] = dict(file_size_stats([int(r["s"]) for r in rows]))
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{location}`").first()
    if detail is not None:
        stats["detail_num_files"] = int(detail["numFiles"])
        stats["detail_size_in_bytes"] = int(detail["sizeInBytes"])
        stats["partition_columns"] = list(detail["partitionColumns"])
    return stats


def _optimize(spark: SparkSession, location: str, zorder: list[str] | None) -> tuple[float, int]:
    sql = f"OPTIMIZE delta.`{location}`"
    if zorder:
        sql += " ZORDER BY (" + ", ".join(f"`{c}`" for c in zorder) + ")"
    started = time.monotonic()
    row = spark.sql(sql).first()
    elapsed = time.monotonic() - started
    removed = 0
    if row is not None:
        metrics = row["metrics"]
        removed = int(metrics["numFilesRemoved"])
    return elapsed, removed


class TableLayoutJob(SparkJob):
    """OPTIMIZE / ZORDER benchmark on scratch copies."""

    name = "table_layout"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--table",
            action="append",
            required=True,
            help="<layer>/<table> to copy and measure, e.g. bronze/raw_clickstream (repeatable)",
        )
        parser.add_argument(
            "--zorder",
            action="append",
            default=[],
            help="<layer>/<table>=<col>[,<col>...]: also measure OPTIMIZE ZORDER BY (repeatable)",
        )
        parser.add_argument("--warmup", type=_non_negative_int, default=1)
        parser.add_argument("--repeats", type=_non_negative_int, default=5)
        parser.add_argument("--keep-scratch", action="store_true")

    def run(
        self, spark: SparkSession, args: argparse.Namespace, ctx: JobContext
    ) -> Mapping[str, Any]:
        if args.repeats < 1:
            raise ValueError("--repeats must be >= 1")
        zorders = dict(parse_zorder(z) for z in args.zorder)
        tables = list(dict.fromkeys(args.table))
        unknown = set(zorders) - set(tables)
        if unknown:
            raise ValueError(f"--zorder for tables not in --table: {sorted(unknown)}")
        scratch = ctx.settings.layer_uri("ops", SCRATCH_ROOT, ctx.run_id)
        report: dict[str, Any] = {
            "scratch": scratch,
            "spark_conf": {
                k: str(spark.sparkContext.getConf().get(k, None) or spark.conf.get(k, None))
                for k in (
                    "spark.sql.shuffle.partitions",
                    "spark.sql.adaptive.enabled",
                    "spark.databricks.delta.optimize.maxFileSize",
                    "spark.databricks.delta.optimize.minFileSize",
                )
            },
            "tables": {},
        }
        try:
            for table in tables:
                layer, name = _split_table(table)
                spec = TableSpec(cast("Layer", layer), cast("Layer", layer), name)
                source = resolve(ctx.settings, spec, None)
                if not table_exists(spark, source):
                    raise RuntimeError(f"no Delta table at {source.location}")
                report["tables"][table] = self._table(
                    spark, source.location, scratch, name, args, zorders.get(table)
                )
        finally:
            if args.keep_scratch:
                _log.warning("table_layout.scratch_kept", scratch=scratch)
            else:
                delete_scratch(spark, scratch, ctx.run_id)
        return report

    def _table(
        self,
        spark: SparkSession,
        source: str,
        scratch: str,
        name: str,
        args: argparse.Namespace,
        zorder: list[str] | None,
    ) -> dict[str, Any]:
        rows = spark.read.format("delta").load(source).count()
        variants: list[tuple[str, list[str] | None]] = [("optimize", None)]
        if zorder:
            variants.append(("zorder", zorder))
        out: dict[str, Any] = {"source": source, "rows": rows, "variants": {}}
        for label, cols in variants:
            before: dict[str, Any] = {}
            after: dict[str, Any] = {}
            times: list[float] = []
            for i in range(args.warmup + args.repeats):
                copy = f"{scratch}/{name}_{label}_{i}"
                copy_dir(spark, source, copy)
                before = measure(spark, copy)
                elapsed, _removed = _optimize(spark, copy, cols)
                after = measure(spark, copy)
                rows_after = spark.read.format("delta").load(copy).count()
                if rows_after != rows:
                    raise RuntimeError(f"row count changed on {copy}: {rows} -> {rows_after}")
                if i >= args.warmup:
                    times.append(elapsed)
                _log.info("table_layout.run", table=name, variant=label, i=i, seconds=elapsed)
            out["variants"][label] = {
                "zorder_by": cols,
                "before": before,
                "after": after,
                "optimize_time": timing_summary(times),
            }
        return out


JOB = TableLayoutJob
