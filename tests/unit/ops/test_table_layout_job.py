"""table_layout job: arguments, scratch safety, OPTIMIZE SQL and the run loop (no Spark session)."""

from __future__ import annotations

import argparse
from typing import Any

import pytest

from lakehouse.common.jobs import JobContext
from lakehouse.common.spark import SparkSettings
from lakehouse.ops.jobs import table_layout
from lakehouse.ops.jobs.table_layout import JOB, SCRATCH_ROOT


RUN_ID = "table_layout_20261213T000000Z_abcdef01"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("LAKEHOUSE_ENV", "LAKEHOUSE_BUCKET", "LAKEHOUSE_CATALOG", "S3_ENDPOINT"):
        monkeypatch.delenv(key, raising=False)


def _parse(*argv: str) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    JOB().add_arguments(parser)
    return parser.parse_args(list(argv))


class _Chain:
    def __init__(self, spark: FakeSpark) -> None:
        self.spark = spark

    def format(self, _fmt: str) -> _Chain:
        return self

    def load(self, location: str) -> _Chain:
        self.spark.loaded.append(location)
        return self

    def count(self) -> int:
        return self.spark.rows_by_load.pop(0) if self.spark.rows_by_load else self.spark.rows


class _Conf:
    def get(self, key: str, default: Any = None) -> Any:
        return "8" if key == "spark.sql.shuffle.partitions" else default


class FakeSpark:
    def __init__(self, rows: int = 10, first: Any = None) -> None:
        self.rows = rows
        self.rows_by_load: list[int] = []
        self.loaded: list[str] = []
        self.sqls: list[str] = []
        self.first_row = first
        self.read = _Chain(self)
        self.conf = _Conf()
        self.sparkContext = type("Sc", (), {"getConf": lambda _self: _Conf()})()

    def sql(self, text: str) -> Any:
        self.sqls.append(text)
        row = self.first_row
        return type("R", (), {"first": lambda _self: row})()


def test_job_name_and_defaults() -> None:
    assert JOB.name == "table_layout"
    args = _parse("--table", "bronze/raw_clickstream")
    assert (args.warmup, args.repeats, args.zorder, args.keep_scratch) == (1, 5, [], False)


@pytest.mark.parametrize("value", ["-1", "x"])
def test_warmup_and_repeats_reject_bad_numbers(value: str) -> None:
    with pytest.raises(SystemExit):
        _parse("--table", "bronze/raw_orders", "--repeats", value)


@pytest.mark.parametrize("value", ["gold/x", "bronze/", "bronze/a/b", "raw_orders"])
def test_split_table_rejects_unknown_layers_and_shapes(value: str) -> None:
    with pytest.raises(ValueError, match="expected <layer>/<table>"):
        table_layout._split_table(value)


def test_split_table_accepts_the_three_layers() -> None:
    assert table_layout._split_table("dead_letter/dlq_orders") == ("dead_letter", "dlq_orders")


@pytest.mark.parametrize(
    "uri",
    [
        "s3a://lakehouse/silver/customers",
        f"s3a://lakehouse/ops/{SCRATCH_ROOT}/other_run",
        f"s3a://lakehouse/ops/{SCRATCH_ROOT}/{RUN_ID}/../../silver",
    ],
)
def test_delete_scratch_refuses_anything_outside_its_run_prefix(uri: str) -> None:
    with pytest.raises(RuntimeError, match="refusing to delete"):
        table_layout.delete_scratch(None, uri, RUN_ID)  # type: ignore[arg-type]


def test_optimize_quotes_zorder_columns_and_reads_removed_files() -> None:
    spark = FakeSpark(first={"metrics": {"numFilesRemoved": 7}})
    _elapsed, removed = table_layout._optimize(spark, "s3a://b/t", ["brand_id", "ts"])  # type: ignore[arg-type]
    assert spark.sqls == ["OPTIMIZE delta.`s3a://b/t` ZORDER BY (`brand_id`, `ts`)"]
    assert removed == 7
    spark = FakeSpark(first=None)
    assert table_layout._optimize(spark, "s3a://b/t", None)[1] == 0  # type: ignore[arg-type]
    assert spark.sqls == ["OPTIMIZE delta.`s3a://b/t`"]


def _patch(monkeypatch: pytest.MonkeyPatch, *, exists: bool = True) -> dict[str, list[Any]]:
    calls: dict[str, list[Any]] = {"copy": [], "optimize": [], "delete": []}
    monkeypatch.setattr(table_layout, "table_exists", lambda _s, _t: exists)
    monkeypatch.setattr(
        table_layout, "copy_dir", lambda _s, src, dst: calls["copy"].append((src, dst))
    )
    monkeypatch.setattr(table_layout, "measure", lambda _s, loc: {"files": len(loc)})

    def optimize(_s: Any, loc: str, cols: Any) -> tuple[float, int]:
        calls["optimize"].append((loc, cols))
        return 0.5, 1

    monkeypatch.setattr(table_layout, "_optimize", optimize)
    monkeypatch.setattr(
        table_layout, "delete_scratch", lambda _s, uri, run: calls["delete"].append((uri, run))
    )
    return calls


def _ctx() -> JobContext:
    return JobContext("table_layout", RUN_ID, SparkSettings())


def test_run_measures_every_variant_on_fresh_copies_and_deletes_the_scratch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _patch(monkeypatch)
    args = _parse(
        "--table",
        "bronze/raw_clickstream",
        "--zorder",
        "bronze/raw_clickstream=brand_id,event_ts",
        "--warmup",
        "1",
        "--repeats",
        "2",
    )
    report = JOB().run(FakeSpark(), args, _ctx())  # type: ignore[arg-type]
    table = report["tables"]["bronze/raw_clickstream"]
    assert table["rows"] == 10 and set(table["variants"]) == {"optimize", "zorder"}
    assert table["variants"]["zorder"]["zorder_by"] == ["brand_id", "event_ts"]
    assert len(calls["copy"]) == len(calls["optimize"]) == 2 * 3  # 2 variants x (1 + 2) runs
    assert len({dst for _src, dst in calls["copy"]}) == 6  # every run gets its own copy
    assert all(f"/ops/{SCRATCH_ROOT}/{RUN_ID}/" in dst for _src, dst in calls["copy"])
    assert calls["delete"] == [(report["scratch"], RUN_ID)]
    assert report["spark_conf"]["spark.sql.shuffle.partitions"] == "8"


def test_run_fails_when_optimize_changes_the_row_count(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = _patch(monkeypatch)
    spark = FakeSpark()
    spark.rows_by_load = [10, 9]  # source count, then the optimized copy
    with pytest.raises(RuntimeError, match="row count changed"):
        JOB().run(
            spark, _parse("--table", "silver/orders", "--warmup", "0", "--repeats", "1"), _ctx()
        )  # type: ignore[arg-type]
    assert len(calls["delete"]) == 1  # the scratch is still removed


@pytest.mark.parametrize(
    ("argv", "match"),
    [
        (("--table", "silver/orders", "--repeats", "0"), "--repeats must be >= 1"),
        (("--table", "silver/orders", "--zorder", "silver/x=a"), "not in --table"),
    ],
)
def test_run_rejects_bad_combinations_before_any_work(
    monkeypatch: pytest.MonkeyPatch, argv: tuple[str, ...], match: str
) -> None:
    calls = _patch(monkeypatch)
    with pytest.raises(ValueError, match=match):
        JOB().run(FakeSpark(), _parse(*argv), _ctx())  # type: ignore[arg-type]
    assert calls["copy"] == []


def test_run_refuses_a_missing_source_and_can_keep_the_scratch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _patch(monkeypatch, exists=False)
    with pytest.raises(RuntimeError, match="no Delta table"):
        JOB().run(FakeSpark(), _parse("--table", "silver/orders", "--keep-scratch"), _ctx())  # type: ignore[arg-type]
    assert calls["delete"] == []
