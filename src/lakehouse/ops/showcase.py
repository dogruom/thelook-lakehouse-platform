"""Pure shaping of the results-dashboard snapshot (``showcase_export``): rows in, one document out.

The ``showcase_export`` Spark job collects small aggregated rows (the rows of
``lakehouse.ops.report.build_rows`` and, when the Gold table exists, RFM segment counts per brand)
and hands them to :func:`build_document`. Everything here is plain Python so it is unit-testable on
the host without PySpark.

The document holds aggregates only: counts, rates and brand ids (tenant ids matching the contract
pattern; anything else is shown as ``__invalid__`` / ``__null__``). No customer id, e-mail, token
or payload value can reach it because no such column is ever read. Terms that the data does not
determine stay ``null`` (never 0), as in the ops report. A missing Gold table yields
``rfm_segments = null`` plus a reason, never invented numbers.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any

from lakehouse.common.brand_key import INVALID_BRAND_KEY, NULL_BRAND_KEY
from lakehouse.contracts.models import BRAND_ID_PATTERN
from lakehouse.ops.metrics import TERMS
from lakehouse.ops.report import dlq_rate


if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence
    from datetime import datetime

SCHEMA_VERSION = 1
RFM_SEGMENTS = ("champions", "loyal", "promising", "at_risk", "hibernating")
_BRAND_RE = re.compile(BRAND_ID_PATTERN)
_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")
_SEGMENT_RE = re.compile(r"^[a-z_]{1,32}$")


def safe_brand(value: object) -> str:
    """Tenant id as shown on the page: contract-conformant ids only; NULL/other are labelled."""
    if value is None:
        return NULL_BRAND_KEY
    text = str(value)
    return text if _BRAND_RE.match(text) else INVALID_BRAND_KEY


def safe_git_sha(value: str | None) -> str | None:
    """Lower-case hex commit id (7..40 chars) or ``None``."""
    if value is None:
        return None
    text = value.strip().lower()
    return text if _SHA_RE.match(text) else None


def identity_delta(row: Mapping[str, Any]) -> int | None:
    """``bronze - (accepted + dlq + duplicates + stale + late)``; ``None`` if any term is unknown."""
    values = [row.get("bronze"), *(row.get(t) for t in TERMS)]
    if any(v is None for v in values):
        return None
    bronze, *terms = (int(v) for v in values if v is not None)
    return bronze - sum(terms)


def _status(row: Mapping[str, Any], delta: int | None) -> str:
    """``MISMATCH`` if the stored flag says so or the recomputed identity is off by anything."""
    stored = row.get("reconcile", "n/a")
    if stored == "MISMATCH" or (delta is not None and delta != 0):
        return "MISMATCH"
    if stored == "OK" or delta == 0:
        return "OK"
    return "n/a"


def _sum_known(values: Iterable[Any]) -> int:
    return sum(v for v in values if v is not None)


def build_reconcile(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Per (table, brand) identity result with the recomputed delta."""
    out: list[dict[str, Any]] = []
    for r in rows:
        delta = identity_delta(r)
        out.append(
            {
                "source_table": str(r["source_table"]),
                "brand_id": safe_brand(r.get("brand_id")),
                "bronze": r.get("bronze"),
                **{t: r.get(t) for t in TERMS},
                "identity_delta": delta,
                "status": _status(r, delta),
            }
        )
    return out


def build_layers(rows: Sequence[Mapping[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Counts per layer and brand (``by_brand``, summed over tables) and per table and brand."""
    per_table: list[dict[str, Any]] = [
        {
            "source_table": str(r["source_table"]),
            "brand_id": safe_brand(r.get("brand_id")),
            "bronze": r.get("bronze"),
            "dlq": r.get("dlq"),
            "silver_accepted": r.get("silver_accepted"),
            "dlq_rate": r.get("dlq_rate"),
        }
        for r in rows
    ]
    brands = sorted({p["brand_id"] for p in per_table})
    by_brand = []
    for brand in brands:
        mine = [p for p in per_table if p["brand_id"] == brand]
        # a term unknown for some table (e.g. customers' Silver per tenant) is left out of the sum
        # and listed, so the page can say the sum is partial instead of showing a silent 0
        unknown = sorted(
            {str(p["source_table"]) for p in mine if p["silver_accepted"] is None}
            | {str(p["source_table"]) for p in mine if p["dlq"] is None}
        )
        by_brand.append(
            {
                "brand_id": brand,
                "bronze": _sum_known(p["bronze"] for p in mine),
                "dlq": _sum_known(p["dlq"] for p in mine),
                "silver_accepted": _sum_known(p["silver_accepted"] for p in mine),
                "tables_with_unknown_terms": unknown,
            }
        )
    return {"by_brand": by_brand, "by_table": per_table}


def build_dlq_rates(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """DLQ rate per (brand, source table); ``null`` when it is not measurable."""
    return [
        {
            "brand_id": safe_brand(r.get("brand_id")),
            "source_table": str(r["source_table"]),
            "dlq": r.get("dlq"),
            "bronze": r.get("bronze"),
            "dlq_rate": dlq_rate(r.get("dlq"), r.get("bronze")),
        }
        for r in rows
    ]


def build_freshness(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Freshness and ingest lag as computed by the ops report (minutes; ``null`` = n/a)."""
    return [
        {
            "source_table": str(r["source_table"]),
            "brand_id": safe_brand(r.get("brand_id")),
            "freshness_min": r.get("freshness_min"),
            "ingest_lag_min": r.get("ingest_lag_min"),
        }
        for r in rows
    ]


def build_rfm(rows: Iterable[Mapping[str, Any]] | None) -> list[dict[str, Any]] | None:
    """Segment counts per brand; ``None`` stays ``None`` (Gold table not available)."""
    if rows is None:
        return None
    counts: dict[tuple[str, str], int] = {}
    for r in rows:
        segment = str(r["rfm_segment"])
        if not _SEGMENT_RE.match(segment):
            segment = INVALID_BRAND_KEY
        key = (safe_brand(r.get("brand_id")), segment)
        counts[key] = counts.get(key, 0) + int(r["customers"])
    return [
        {"brand_id": b, "rfm_segment": s, "customers": n} for (b, s), n in sorted(counts.items())
    ]


def build_document(
    report_rows: Sequence[Mapping[str, Any]],
    rfm_rows: Iterable[Mapping[str, Any]] | None,
    *,
    generated_at: datetime,
    run_id: str,
    env: str,
    namespace: str | None = None,
    git_sha: str | None = None,
    rfm_unavailable_reason: str | None = None,
) -> dict[str, Any]:
    """The whole snapshot. ``report_rows`` are the rows of ``report.build_rows``."""
    layers = build_layers(report_rows)
    reconcile = build_reconcile(report_rows)
    rfm = build_rfm(rfm_rows)
    mismatches = sum(1 for r in reconcile if r["status"] == "MISMATCH")
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": generated_at.isoformat(timespec="seconds") + "Z",
        "git_sha": safe_git_sha(git_sha),
        "run": {"run_id": run_id, "env": env, "namespace": namespace},
        "data": "synthetic (Faker)",
        "brands": [b["brand_id"] for b in layers["by_brand"]],
        "kpis": {
            "bronze_events": sum(b["bronze"] for b in layers["by_brand"]),
            "silver_accepted": sum(b["silver_accepted"] for b in layers["by_brand"]),
            "dlq_events": sum(b["dlq"] for b in layers["by_brand"]),
            "reconcile_checks": len(reconcile),
            "reconcile_mismatches": mismatches,
        },
        "layers": layers,
        "dlq_rates": build_dlq_rates(report_rows),
        "reconcile": reconcile,
        "freshness": build_freshness(report_rows),
        "rfm_segments": rfm,
        "rfm_unavailable_reason": (
            None if rfm is not None else (rfm_unavailable_reason or "no Gold data supplied")
        ),
    }


def to_json(document: Mapping[str, Any]) -> str:
    """Stable, human-diffable JSON (sorted keys, ``null`` kept)."""
    return json.dumps(document, indent=2, sort_keys=True) + "\n"
