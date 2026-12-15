"""erasure job ``_Run._process``: dry run, no-op guard, fence, tagged resume, foreign commit (stubs).

A fake Spark keeps one Delta-like history per test; the real MERGE semantics are covered by
``tests/integration/test_erasure.py``.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from lakehouse.ops.erasure import Subject, TableAction, build_plan, pending_condition
from lakehouse.ops.jobs import erasure as job
from lakehouse.ops.jobs.erasure import TAG_CONF, ErasureError


BRAND = "brand_alpha"
CUSTOMER = "00000000-0000-4000-8000-0000000000c1"
REQUEST = "REQ-1"
TABLE = SimpleNamespace(location="s3a://lakehouse/silver/customers")


class _Result:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def collect(self) -> list[dict[str, Any]]:
        return self.rows

    def first(self) -> dict[str, Any] | None:
        return self.rows[0] if self.rows else None


class _Conf:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def set(self, key: str, value: str) -> None:
        self.values[key] = value

    def unset(self, key: str) -> None:
        self.values.pop(key, None)


class FakeSpark:
    """``DESCRIBE HISTORY`` / count / ``MERGE`` over an in-memory commit list (newest first)."""

    def __init__(
        self,
        *,
        version: int = 3,
        pending: int = 2,
        unattributable: int = 0,
        commits_per_merge: int = 1,
        history: list[dict[str, Any]] | None = None,
    ) -> None:
        self.history = history or [
            {"version": v, "userMetadata": None, "operation": "WRITE", "operationMetrics": {}}
            for v in range(version, -1, -1)
        ]
        self.pending = pending
        self.unattributable = unattributable
        self.commits_per_merge = commits_per_merge
        self.conf = _Conf()
        self.statements: list[str] = []
        self.tags_during_merge: list[str | None] = []

    def sql(self, text: str) -> _Result:
        self.statements.append(text)
        if text.startswith("DESCRIBE HISTORY"):
            limit = int(text.rsplit(" ", 1)[-1])
            return _Result(self.history[:limit])
        if text.startswith("SELECT count(*)"):
            n = self.pending if " JOIN " in text else self.unattributable
            return _Result([{"n": n}])
        if text.startswith("MERGE INTO"):
            tag = self.conf.values.get(TAG_CONF)
            self.tags_during_merge.append(tag)
            for i in range(self.commits_per_merge):
                version = int(self.history[0]["version"]) + 1
                metrics = {"numTargetRowsUpdated": str(self.pending)}
                self.history.insert(
                    0,
                    {
                        "version": version,
                        "userMetadata": tag if i == 0 else None,
                        "operation": "MERGE",
                        "operationMetrics": metrics,
                    },
                )
            return _Result([])
        raise AssertionError(f"unexpected SQL: {text[:40]}")

    @property
    def merges(self) -> list[str]:
        return [s for s in self.statements if s.startswith("MERGE INTO")]


def _action(layer: str = "silver", table: str = "customers") -> TableAction:
    plan = {(a.layer, a.table): a for a in build_plan(Subject(BRAND, CUSTOMER))}
    return plan[(layer, table)]


def _run(spark: FakeSpark, *, apply: bool = True) -> Any:
    run = object.__new__(job._Run)
    run.spark = spark
    run.subject = Subject(BRAND, CUSTOMER)
    run.apply = apply
    run.tag = f"{job.TAG_PREFIX}{REQUEST}"
    return run


def _process(spark: FakeSpark, action: TableAction, *, apply: bool = True, v0: int = 3) -> Any:
    return _run(spark, apply=apply)._process(action, TABLE, True, {action.table_name: v0})


def test_dry_run_counts_only_rows_that_still_need_redaction_and_writes_nothing() -> None:
    spark = FakeSpark(pending=4)
    entry = _process(spark, _action(), apply=False)
    assert (entry["status"], entry["rows"]) == ("DRY_RUN", 4)
    assert entry["version_before"] == entry["version_after"] == 3
    count = next(s for s in spark.statements if s.startswith("SELECT count(*)"))
    assert count.endswith(f"WHERE {pending_condition(_action())}")
    assert spark.merges == []


def test_already_redacted_rows_are_a_noop_without_a_merge_or_commit() -> None:
    """A second request for the same subject matches the Silver tombstone rows again."""
    spark = FakeSpark(pending=0)
    entry = _process(spark, _action())
    assert entry["status"] == "NOOP" and entry["rows"] == 0
    assert entry["version_before"] == entry["version_after"] == 3
    assert spark.merges == [] and len(spark.history) == 4


def test_apply_merges_only_changed_rows_under_the_request_tag() -> None:
    spark = FakeSpark(pending=2)
    entry = _process(spark, _action())
    assert entry["status"] == "APPLIED" and entry["rows"] == 2
    assert (entry["version_before"], entry["version_after"]) == (3, 4)
    (merge,) = spark.merges
    assert f"WHEN MATCHED AND ({pending_condition(_action())}) THEN UPDATE SET" in merge
    assert CUSTOMER not in merge
    assert spark.tags_during_merge == [f"erasure:{REQUEST}"]
    assert TAG_CONF not in spark.conf.values  # unset after the statement


def test_a_concurrent_commit_before_the_table_fails_the_fence() -> None:
    spark = FakeSpark(version=5)
    with pytest.raises(ErasureError, match="concurrent writer detected"):
        _process(spark, _action(), v0=3)
    assert spark.merges == []


def test_a_foreign_commit_during_the_merge_is_detected() -> None:
    spark = FakeSpark(commits_per_merge=2)
    with pytest.raises(ErasureError, match="foreign commit detected"):
        _process(spark, _action())


def test_a_tagged_commit_resumes_without_a_second_merge() -> None:
    history = [
        {
            "version": 7,
            "userMetadata": f"erasure:{REQUEST}",
            "operation": "MERGE",
            "operationMetrics": {"numTargetRowsUpdated": "3"},
        },
        {"version": 6, "userMetadata": None, "operation": "WRITE", "operationMetrics": {}},
    ]
    spark = FakeSpark(history=history)
    entry = _process(spark, _action(), v0=7)
    assert entry["status"] == "APPLIED" and entry["resumed_from_tag"] is True
    assert (entry["version_before"], entry["version_after"], entry["rows"]) == (6, 7, 3)
    assert spark.merges == []


def test_bronze_tables_report_unattributable_rows() -> None:
    spark = FakeSpark(pending=0, unattributable=2)
    entry = _process(spark, _action("bronze", "raw_clickstream"))
    assert entry["status"] == "NOOP" and entry["unattributable_rows"] == 2


def test_missing_and_not_applicable_tables() -> None:
    spark = FakeSpark()
    run = _run(spark)
    missing = run._process(_action(), TABLE, False, {})
    assert missing["status"] == "NOOP" and spark.statements == []
    items = run._process(_action("silver", "order_items"), TABLE, True, {})
    assert items["status"] == "NOT_APPLICABLE"
    assert items["version_before"] == items["version_after"] == 3


@pytest.mark.parametrize(
    ("metrics", "rows"),
    [({"numUpdatedRows": "5"}, 5), ({"numTargetRowsUpdated": "2"}, 2), ({}, 0), (None, 0)],
)
def test_commit_rows_reads_update_or_merge_metrics(metrics: Any, rows: int) -> None:
    assert job._commit_rows({"operationMetrics": metrics}) == rows  # type: ignore[arg-type]


def test_tagged_commit_ignores_other_operations_and_tags() -> None:
    rows = [
        {"userMetadata": "erasure:X", "operation": "MERGE"},
        {"userMetadata": "erasure:Y", "operation": "OPTIMIZE"},
        {"userMetadata": "erasure:Y", "operation": "UPDATE"},
    ]
    assert job._tagged_commit(rows, "erasure:Y") is rows[2]  # type: ignore[arg-type]
    assert job._tagged_commit(rows, "erasure:Z") is None  # type: ignore[arg-type]


def test_safe_hides_the_original_message_which_may_carry_sql() -> None:
    def boom() -> None:
        raise RuntimeError(f"bad SQL with {CUSTOMER}")

    with pytest.raises(ErasureError) as info:
        job._safe("silver.customers", boom)
    assert str(info.value) == "silver.customers failed: RuntimeError"
    assert CUSTOMER not in str(info.value)
