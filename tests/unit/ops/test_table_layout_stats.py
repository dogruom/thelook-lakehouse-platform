"""Unit tests for the pure helpers of the table_layout job."""

from __future__ import annotations

import pytest

from lakehouse.ops.jobs.table_layout_stats import (
    file_size_stats,
    parse_zorder,
    percentile,
    timing_summary,
)


def test_percentile_interpolates() -> None:
    assert percentile([1, 2, 3, 4], 50) == 2.5
    assert percentile([10], 95) == 10.0
    assert percentile([], 50) is None
    assert percentile([0, 100], 95) == 95.0


def test_percentile_rejects_bad_q() -> None:
    with pytest.raises(ValueError, match="q must"):
        percentile([1], 101)


def test_file_size_stats() -> None:
    stats = file_size_stats([100, 300, 200])
    assert stats["files"] == 3
    assert stats["total_bytes"] == 600
    assert stats["avg_bytes"] == 200.0
    assert stats["median_bytes"] == 200.0
    assert stats["min_bytes"] == 100
    assert stats["max_bytes"] == 300


def test_file_size_stats_empty_and_negative() -> None:
    empty = file_size_stats([])
    assert empty["files"] == 0
    assert empty["avg_bytes"] is None
    assert empty["median_bytes"] is None
    with pytest.raises(ValueError, match=">= 0"):
        file_size_stats([-1])


def test_timing_summary() -> None:
    summary = timing_summary([1.0, 2.0, 3.0])
    assert summary["runs"] == 3
    assert summary["p50_s"] == 2.0
    assert summary["p95_s"] == 2.9
    assert timing_summary([])["p50_s"] is None


def test_parse_zorder() -> None:
    assert parse_zorder("bronze/raw_clickstream=brand_id, _source_ref") == (
        "bronze/raw_clickstream",
        ["brand_id", "_source_ref"],
    )


@pytest.mark.parametrize("bad", ["bronze/x", "bronze/x=", "=a", "bronze/x=a;drop"])
def test_parse_zorder_rejects(bad: str) -> None:
    with pytest.raises(ValueError):
        parse_zorder(bad)
