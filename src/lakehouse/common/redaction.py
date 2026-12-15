"""Constants and a Spark filter for audited privacy erasure (``lakehouse.ops.erasure``, W6.D31).

Erased Bronze rows keep their lineage columns but carry :data:`REDACTION_MARKER` in ``_raw_value``
and NULL in the personal payload columns. Consumers that re-judge or rebuild from Bronze (DLQ gate,
DLQ replay, Silver rebuilds) must skip those rows, otherwise the NULL payload would be rejected into
the DLQ again or the subject would be rebuilt. These helpers are the single definition of "erased".

PySpark is imported lazily so this module imports on hosts without it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame


REDACTION_MARKER = "[ERASED]"
REPLAY_STATUS_ERASED = "ERASED"
_RAW_COLUMN = "_raw_value"


def erased_mask() -> Column:
    """Boolean column: the row's ``_raw_value`` is the redaction marker (never NULL)."""
    from pyspark.sql import functions as F

    return F.coalesce(F.col(_RAW_COLUMN) == F.lit(REDACTION_MARKER), F.lit(False))


def exclude_erased(df: DataFrame) -> DataFrame:
    """``df`` without erased rows; unchanged when it has no ``_raw_value`` column."""
    if _RAW_COLUMN not in df.columns:
        return df
    return df.where(~erased_mask())
