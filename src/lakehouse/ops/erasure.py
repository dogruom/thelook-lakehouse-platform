"""Audited privacy erasure: the pure plan (``docs/runbooks/privacy-erasure.md``, W6.D31).

Everything here is free of Spark: the subject, the request validation, the SQL literal quoting, the
per-table plan and the ``ops.erasure_log`` schema. The job ``lakehouse.ops.jobs.erasure`` executes
the plan. It demonstrates privacy controls; it does not claim legal compliance, and ``VACUUM`` is
not erasure (old Delta versions, Kafka, landing files and external copies persist).

Every predicate starts with ``brand_id = '<brand>'``; ``customer_id`` is never matched alone.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal

from lakehouse.common.pii import hmac_hex
from lakehouse.common.redaction import REDACTION_MARKER, REPLAY_STATUS_ERASED
from lakehouse.common.tables import TableSpec
from lakehouse.contracts.models import CONTRACT_MODELS
from lakehouse.contracts.schema import build_schema


if TYPE_CHECKING:
    from collections.abc import Mapping

    from pyspark.sql.types import StructType

__all__ = [
    "GOLD_MODELS",
    "GOLD_TABLES",
    "REDACTION_MARKER",
    "ErasureRequestError",
    "Subject",
    "TableAction",
    "build_plan",
    "erasure_log_schema",
    "quote_literal",
    "raw_pattern",
    "raw_match_group",
    "subject_key",
    "unattributable_group",
    "validate_request",
]

Phase = Literal["core", "verify-gold"]

GOLD_MODELS = (
    "dim_customers",
    "dim_customers_history",
    "obt_customer_360",
    "agg_rfm_segments",
    "fct_orders",
    "fct_order_items",
    "fct_sessions",
)
# Gold models that carry the customer's attributes (checked column by column); the others must hold
# no row of the subject at all.
GOLD_DIMENSIONS = frozenset({"dim_customers", "dim_customers_history", "obt_customer_360"})
GOLD_PII_COLUMNS = ("email_token", "phone_masked", "city")
GOLD_DATABASE = "gold_marts"
# Where dbt writes Gold: catalog database ``gold_marts`` (dbt schema ``gold`` + ``marts``) through the
# Thrift Server. Named runs read ``gold_marts.<model>``; namespaced (test) runs read the Delta table
# at ``gold/<namespace>/<model>``.
GOLD_TABLES = MappingProxyType({m: TableSpec("gold", GOLD_DATABASE, m) for m in GOLD_MODELS})

MAX_ID_LENGTH = 128
_REQUEST_PATTERN = re.compile(r"^[A-Za-z0-9_.@-]{1,64}\Z")
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_SUBJECT_KEY_PREFIX = "erasure|"

# Columns the erasure never rewrites (lineage and partitioning, runbook section 1).
PROTECTED_COLUMNS = frozenset(
    {
        "brand_id",
        "_source_ref",
        "_bronze_ref",
        "_batch_id",
        "_bronze_batch_id",
        "_ingest_ts",
        "_parse_error",
        "_dlq_id",
        "event_date",
    }
)

_DLQ_BY_BRONZE = (
    ("raw_customers", "dlq_customers"),
    ("raw_clickstream", "dlq_clickstream"),
    ("raw_orders", "dlq_orders"),
)
_SILVER_PERSONAL = ("first_name", "last_name", "email_token", "phone_masked", "city")


class ErasureRequestError(ValueError):
    """The erasure request is invalid. Messages never contain the customer id."""


def _check_text(label: str, value: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ErasureRequestError(f"{label} is empty")
    if len(value) > MAX_ID_LENGTH:
        raise ErasureRequestError(f"{label} is longer than {MAX_ID_LENGTH} characters")
    if _CONTROL.search(value):
        raise ErasureRequestError(f"{label} contains control characters")


@dataclass(frozen=True)
class Subject:
    """The data subject ``(brand_id, customer_id)``; ``repr`` hides the customer id."""

    brand_id: str
    customer_id: str

    def __post_init__(self) -> None:
        _check_text("brand_id", self.brand_id)
        _check_text("customer_id", self.customer_id)
        if "|" in self.brand_id:
            raise ErasureRequestError("brand_id contains a rejected character")
        if "\\E" in self.customer_id:
            raise ErasureRequestError("customer_id contains a rejected sequence")

    def __repr__(self) -> str:
        return f"Subject(brand_id={self.brand_id!r}, customer_id=<hidden>)"


@dataclass(frozen=True)
class TableAction:
    """One step of the plan: a table, what to do, the SQL predicate and the SET clause."""

    phase: Phase
    layer: str
    table: str
    kind: Literal["update", "dlq_merge", "not_applicable", "gold_check"]
    predicate: str | None
    set_clause: Mapping[str, str]
    refs_from: str | None = None

    @property
    def table_name(self) -> str:
        """``layer.table`` as written to ``ops.erasure_log``."""
        return f"{self.layer}.{self.table}"


def quote_literal(value: str) -> str:
    """SQL string literal (with quotes) for ``value``: ``\\`` and ``'`` are escaped."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def raw_pattern(customer_id: str) -> str:
    """The regex ``"customer_id"\\s*:\\s*"\\Q<json-escaped id>\\E"`` (JSON-escaped, id exact)."""
    if "\\E" in customer_id:
        raise ErasureRequestError("customer_id contains a rejected sequence")
    escaped = json.dumps(customer_id, ensure_ascii=False)[1:-1]
    return '"customer_id"\\s*:\\s*"\\Q' + escaped + '\\E"'


def raw_match_group(customer_id: str) -> str:
    """``rlike`` expression matching ``"customer_id" : "<id>"`` in ``_raw_value`` (exact id).

    The closing quote makes ``c_12`` not match ``c_123``. The id is embedded as a ``\\Q..\\E``
    literal, JSON-escaped (identical for ordinary ids), and rejected when it contains ``\\E``.
    """
    pattern = raw_pattern(customer_id)
    return f"_raw_value rlike {quote_literal(pattern)}"


def unattributable_group(subject: Subject) -> str:
    """Rows that contain the id text but could not be attributed safely (counted, not touched)."""
    b, c = quote_literal(subject.brand_id), quote_literal(subject.customer_id)
    return (
        f"brand_id = {b} AND _parse_error = 'malformed_json' AND instr(_raw_value, {c}) > 0 "
        f"AND NOT ({raw_match_group(subject.customer_id)})"
    )


def validate_request(request_id: str, subject: Subject, operator: str) -> None:
    """Refuse an invalid request id or operator (``^[A-Za-z0-9_.@-]{1,64}$``)."""
    if not isinstance(subject, Subject):
        raise ErasureRequestError("subject is invalid")
    for label, value in (("request_id", request_id), ("operator", operator)):
        if not isinstance(value, str) or not _REQUEST_PATTERN.match(value):
            raise ErasureRequestError(f"{label} must match ^[A-Za-z0-9_.@-]{{1,64}}$")


def subject_key(pii_key: bytes, subject: Subject) -> str:
    """HMAC-SHA256 hex of ``erasure|<brand>|<customer>``: the log never stores the raw id."""
    return hmac_hex(pii_key, f"{_SUBJECT_KEY_PREFIX}{subject.brand_id}|{subject.customer_id}")


def _payload_columns(contract: str) -> tuple[str, ...]:
    # From the model, not the JSON snapshot: in a Spark job the package is a zip, so a
    # Path-based read fails. tests/unit/contracts keeps the snapshot equal to the model.
    schema = build_schema(CONTRACT_MODELS[contract])
    return tuple(name for name in schema["properties"] if name != "brand_id")


# The core rewrites run as ``MERGE INTO <table> AS t USING <source> AS s ON <predicate>``: the
# subject's values live only in the one-row temp view ``erasure_subject`` (columns brand_id,
# customer_id, raw_pattern, kafka_key), so no subject literal reaches the Delta commit info.
SUBJECT_VIEW = "erasure_subject"
SUBJECT_REFS_PREFIX = "subject_refs_"
RAW_MATCH = "t._raw_value rlike s.raw_pattern"


def pending_condition(action: TableAction) -> str:
    """``t.*`` rows of ``action`` that still differ from their redacted value (null-safe).

    Silver keeps the tombstone key, so a later request for the same subject matches the already
    redacted rows again; without this guard the MERGE would rewrite them and commit a new version.
    """
    if not action.set_clause:
        raise ErasureRequestError(f"{action.table_name}: no SET clause")
    return " OR ".join(f"NOT (t.{col} <=> {expr})" for col, expr in action.set_clause.items())


def _bronze_predicate(table: str) -> str:
    groups = [RAW_MATCH, "t.customer_id = s.customer_id"]
    if table == "raw_customers":
        groups.append("t._kafka_key = s.kafka_key")
    return f"t.brand_id = s.brand_id AND ({' OR '.join(groups)})"


def _bronze_set(subject: Subject, table: str) -> dict[str, str]:
    marker = quote_literal(REDACTION_MARKER)
    if table == "raw_customers":
        sets = {name: "NULL" for name in _payload_columns("customer_cdc.v1")}
        sets["_raw_value"] = marker
        b = quote_literal(subject.brand_id)
        sets["_kafka_key"] = f"cast(concat({b}, ':{REDACTION_MARKER}') as binary)"
        return sets
    return {"customer_id": "NULL", "_raw_value": marker}


def _core_plan(subject: Subject) -> tuple[TableAction, ...]:
    by_customer = "t.brand_id = s.brand_id AND (t.customer_id = s.customer_id)"
    actions: list[TableAction] = []
    for bronze, dlq in _DLQ_BY_BRONZE:
        actions.append(
            TableAction(
                "core",
                "dead_letter",
                dlq,
                "dlq_merge",
                "t.brand_id = s.brand_id AND t._bronze_ref = s._source_ref",
                {
                    "event_id": "NULL",
                    "_retryable": "false",
                    "_replay_status": quote_literal(REPLAY_STATUS_ERASED),
                },
                bronze,
            )
        )
    actions.append(TableAction("core", "silver", "order_items", "not_applicable", None, {}))
    for table in ("orders", "clickstream"):
        actions.append(
            TableAction("core", "silver", table, "update", by_customer, {"customer_id": "NULL"})
        )
    personal = {name: "NULL" for name in _SILVER_PERSONAL}
    history_set = {
        **personal,
        "is_deleted": "CASE WHEN t.is_current THEN true ELSE t.is_deleted END",
    }
    actions.append(
        TableAction("core", "silver", "customers_history", "update", by_customer, history_set)
    )
    actions.append(
        TableAction(
            "core", "silver", "customers", "update", by_customer, {**personal, "is_deleted": "true"}
        )
    )
    for bronze, _ in _DLQ_BY_BRONZE:
        actions.append(
            TableAction(
                "core",
                "bronze",
                bronze,
                "update",
                _bronze_predicate(bronze),
                _bronze_set(subject, bronze),
            )
        )
    return tuple(actions)


def _gold_plan(subject: Subject) -> tuple[TableAction, ...]:
    b, c = quote_literal(subject.brand_id), quote_literal(subject.customer_id)
    return tuple(
        TableAction(
            "verify-gold",
            GOLD_DATABASE,
            model,
            "gold_check",
            f"brand_id = {b} AND (customer_id = {c})",
            {},
        )
        for model in GOLD_MODELS
    )


def build_plan(subject: Subject, phase: Phase = "core") -> tuple[TableAction, ...]:
    """The ordered actions of ``phase``: 11 for ``core``, 7 for ``verify-gold``."""
    if phase == "core":
        return _core_plan(subject)
    if phase == "verify-gold":
        return _gold_plan(subject)
    raise ErasureRequestError("phase must be 'core' or 'verify-gold'")


def erasure_log_schema() -> StructType:
    """Schema of ``ops.erasure_log`` (runbook 2.3); every column NOT NULL."""
    from pyspark.sql.types import (
        BooleanType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    columns = (
        ("request_id", StringType()),
        ("brand_id", StringType()),
        ("subject_key", StringType()),
        ("table_name", StringType()),
        ("phase", StringType()),
        ("rows_rewritten", LongType()),
        ("unattributable_rows", LongType()),
        ("delta_version_before", LongType()),
        ("delta_version_after", LongType()),
        ("status", StringType()),
        ("resumed_from_tag", BooleanType()),
        ("writers_confirmed", BooleanType()),
        ("operator", StringType()),
        ("executed_at", TimestampType()),
    )
    return StructType([StructField(name, data_type, False) for name, data_type in columns])
