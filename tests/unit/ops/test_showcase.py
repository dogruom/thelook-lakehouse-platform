"""Showcase snapshot shaping: brand coverage, identity maths, missing Gold, no PII."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Any

import pytest

from lakehouse.common.jobs import resolve_job
from lakehouse.ops import showcase
from lakehouse.ops.report import build_rows


NOW = datetime(2026, 12, 20, 12, 0, 0)
BRANDS = ("brand_alpha", "brand_beta")
FORBIDDEN_KEY = re.compile(r"customer_id|email|token|secret|password|phone", re.IGNORECASE)
EMAIL_LIKE = re.compile(r"[^@\s]+@[^@\s]+\.[a-z]{2,}", re.IGNORECASE)


def _reconcile(table: str, brand: str, **over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "scope": "reconcile",
        "source_table": table,
        "brand_id": brand,
        "run_id": "r1",
        "recorded_at": datetime(2026, 12, 20, 11, 0),
        "balanced": True,
        "bronze": 100,
        "parse_errors": 0,
        "silver_accepted": 90,
        "dlq": 4,
        "duplicates_removed": 3,
        "stale_cdc_noop": 2,
        "late_beyond_window": 1,
    }
    row.update(over)
    return row


def _rows() -> list[dict[str, Any]]:
    recs = [_reconcile(t, b) for b in BRANDS for t in ("raw_orders", "raw_clickstream")]
    recs.append(
        _reconcile(
            "raw_customers",
            "brand_alpha",
            silver_accepted=None,
            duplicates_removed=None,
            stale_cdc_noop=None,
            late_beyond_window=None,
            balanced=None,
        )
    )
    fresh = [
        {"source_table": r["source_table"], "brand_id": r["brand_id"], "max_ingest_ts": NOW}
        for r in recs
    ]
    return build_rows(recs, fresh, now=NOW)


def _doc(rfm: Any = None, **kw: Any) -> dict[str, Any]:
    return showcase.build_document(_rows(), rfm, generated_at=NOW, run_id="run1", env="local", **kw)


def _walk(value: Any) -> list[str]:
    if isinstance(value, dict):
        out: list[str] = []
        for k, v in value.items():
            out += [str(k), *_walk(v)]
        return out
    if isinstance(value, list):
        return [s for v in value for s in _walk(v)]
    return [] if value is None else [str(value)]


def test_header_and_brand_coverage() -> None:
    doc = _doc(git_sha="ABCDEF1234567")
    assert doc["schema_version"] == 1
    assert doc["generated_at"] == "2026-12-20T12:00:00Z"
    assert doc["git_sha"] == "abcdef1234567"
    assert doc["run"] == {"run_id": "run1", "env": "local", "namespace": None}
    assert doc["brands"] == list(BRANDS)
    assert {r["brand_id"] for r in doc["dlq_rates"]} == set(BRANDS)
    assert {r["brand_id"] for r in doc["reconcile"]} == set(BRANDS)


def test_layers_sum_and_partial_flag() -> None:
    by = {b["brand_id"]: b for b in _doc()["layers"]["by_brand"]}
    assert by["brand_beta"]["bronze"] == 200
    assert by["brand_beta"]["silver_accepted"] == 180
    assert by["brand_beta"]["dlq"] == 8
    assert by["brand_beta"]["tables_with_unknown_terms"] == []
    # customers: Silver unknown per tenant -> not counted as 0, but flagged
    assert by["brand_alpha"]["bronze"] == 300
    assert by["brand_alpha"]["silver_accepted"] == 180
    assert by["brand_alpha"]["tables_with_unknown_terms"] == ["raw_customers"]


def test_identity_delta_and_status() -> None:
    assert showcase.identity_delta(_reconcile("t", "b")) == 0
    assert showcase.identity_delta(_reconcile("t", "b", dlq=10)) == -6
    assert showcase.identity_delta(_reconcile("t", "b", dlq=None)) is None
    doc = _doc()
    status = {(r["source_table"], r["brand_id"]): r["status"] for r in doc["reconcile"]}
    assert status[("raw_orders", "brand_alpha")] == "OK"
    assert status[("raw_customers", "brand_alpha")] == "n/a"
    assert doc["kpis"]["reconcile_mismatches"] == 0
    assert doc["kpis"]["reconcile_checks"] == 5


def test_recomputed_identity_catches_a_wrong_flag() -> None:
    bad = _reconcile("raw_orders", "brand_alpha", dlq=50)  # flag says balanced, maths disagrees
    rows = build_rows([bad], [], now=NOW)
    doc = showcase.build_document(rows, None, generated_at=NOW, run_id="r", env="local")
    assert doc["reconcile"][0]["identity_delta"] == -46
    assert doc["kpis"]["reconcile_mismatches"] == 1


def test_stored_mismatch_flag_counts() -> None:
    rows = build_rows([_reconcile("raw_orders", "brand_alpha", balanced=False)], [], now=NOW)
    doc = showcase.build_document(rows, None, generated_at=NOW, run_id="r", env="local")
    assert doc["kpis"]["reconcile_mismatches"] == 1


def test_dlq_rate_values() -> None:
    rates = {(r["brand_id"], r["source_table"]): r["dlq_rate"] for r in _doc()["dlq_rates"]}
    assert rates[("brand_beta", "raw_orders")] == pytest.approx(0.04)


def test_missing_gold_is_null_with_reason() -> None:
    doc = _doc(None, rfm_unavailable_reason="table gold_marts.agg_rfm_segments not found")
    assert doc["rfm_segments"] is None
    assert "not found" in doc["rfm_unavailable_reason"]
    assert _doc(None)["rfm_unavailable_reason"]  # a default reason, never empty


def test_rfm_counts_are_aggregated_per_brand_and_segment() -> None:
    rfm = [
        {"brand_id": "brand_alpha", "rfm_segment": "champions", "customers": 5},
        {"brand_id": "brand_alpha", "rfm_segment": "champions", "customers": 2},
        {"brand_id": "brand_beta", "rfm_segment": "loyal", "customers": 9},
        {"brand_id": "weird brand", "rfm_segment": "Bad Seg!", "customers": 1},
    ]
    doc = _doc(rfm)
    assert doc["rfm_unavailable_reason"] is None
    got = {(r["brand_id"], r["rfm_segment"]): r["customers"] for r in doc["rfm_segments"]}
    assert got[("brand_alpha", "champions")] == 7
    assert got[("brand_beta", "loyal")] == 9
    assert got[("__invalid__", "__invalid__")] == 1


def test_empty_rfm_list_is_not_null() -> None:
    assert _doc([])["rfm_segments"] == []


def test_unsafe_brand_and_sha_are_neutralised() -> None:
    assert showcase.safe_brand(None) == "__null__"
    assert showcase.safe_brand("a@b.com") == "__invalid__"
    assert showcase.safe_git_sha("not-a-sha; rm") is None
    assert showcase.safe_git_sha(None) is None


def test_no_pii_keys_or_values() -> None:
    rows = _rows()
    rows[0]["brand_id"] = "jane.doe@example.com"  # hostile brand value must not leak
    doc = showcase.build_document(
        rows,
        [{"brand_id": "brand_alpha", "rfm_segment": "loyal", "customers": 1}],
        generated_at=NOW,
        run_id="run1",
        env="local",
        git_sha="deadbeef",
    )
    text = showcase.to_json(doc)
    json.loads(text)
    strings = _walk(doc)
    assert not [s for s in strings if EMAIL_LIKE.search(s)]
    keys = [s for s in _walk_keys(doc) if FORBIDDEN_KEY.search(s)]
    assert keys == []
    assert "jane.doe" not in text


def _walk_keys(value: Any) -> list[str]:
    if isinstance(value, dict):
        return [str(k) for k in value] + [s for v in value.values() for s in _walk_keys(v)]
    if isinstance(value, list):
        return [s for v in value for s in _walk_keys(v)]
    return []


def test_job_is_registered_by_convention() -> None:
    assert resolve_job("showcase_export").name == "showcase_export"
