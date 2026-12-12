"""Pure helpers for the ``table_layout`` job: file-size statistics and run summaries.

No Spark import here, so the maths is unit-testable on any host.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from collections.abc import Sequence


def percentile(values: Sequence[float], q: float) -> float | None:
    """Linear-interpolated percentile (``q`` in 0..100) of ``values``; ``None`` when empty."""
    if not 0 <= q <= 100:
        raise ValueError(f"q must be within 0..100, got {q}")
    if not values:
        return None
    ordered = sorted(values)
    pos = (len(ordered) - 1) * q / 100
    low = math.floor(pos)
    high = math.ceil(pos)
    return float(ordered[low] + (ordered[high] - ordered[low]) * (pos - low))


def file_size_stats(sizes: Sequence[int]) -> dict[str, float | int | None]:
    """File count, total / min / avg / median / max bytes of the live data files."""
    if any(s < 0 for s in sizes):
        raise ValueError("file sizes must be >= 0")
    count = len(sizes)
    total = sum(sizes)
    return {
        "files": count,
        "total_bytes": total,
        "min_bytes": min(sizes) if sizes else None,
        "avg_bytes": round(total / count, 1) if count else None,
        "median_bytes": percentile(sizes, 50),
        "max_bytes": max(sizes) if sizes else None,
    }


def timing_summary(seconds: Sequence[float]) -> dict[str, float | int | None]:
    """Run count, p50, p95, min and max of measured wall times (seconds)."""
    p50 = percentile(seconds, 50)
    p95 = percentile(seconds, 95)
    return {
        "runs": len(seconds),
        "p50_s": None if p50 is None else round(p50, 3),
        "p95_s": None if p95 is None else round(p95, 3),
        "min_s": round(min(seconds), 3) if seconds else None,
        "max_s": round(max(seconds), 3) if seconds else None,
    }


def parse_zorder(spec: str) -> tuple[str, list[str]]:
    """``"layer/table=col1,col2"`` -> ``("layer/table", ["col1", "col2"])``."""
    name, sep, cols = spec.partition("=")
    columns = [c.strip() for c in cols.split(",") if c.strip()]
    if not sep or not name.strip() or not columns:
        raise ValueError(f"expected <layer>/<table>=<col>[,<col>...], got {spec!r}")
    for col in columns:
        if not col.replace("_", "").isalnum():
            raise ValueError(f"invalid column name {col!r}")
    return name.strip(), columns
