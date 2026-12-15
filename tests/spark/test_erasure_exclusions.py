"""Erasure exclusions in existing jobs (W6.D31, runbook section 2.5), derived from the design.

Bronze rows whose ``_raw_value`` equals the redaction marker were rewritten by the erasure job; the
gate and the replay must not re-judge or rebuild them:

* ``dlq_gate``: no new DLQ row for an erased row, ``erased_rows`` in the record, identity
  ``rows_read = parse_errors + valid + rejected + erased_rows`` (``rejected_duplicates`` is an extra
  term of the existing record);
* ``replay``: marker rows are not part of the Bronze source join, so an erased order is never
  re-inserted into Silver even when its parent customer arrives later.

The erasure itself is simulated with plain Delta ``UPDATE`` statements (not with the job) so these
tests do not depend on the implementation of the erasure job. Also checks ``erasure_log_schema``.
Runs inside the Spark image (``docker compose --profile tools run --rm spark-test``).
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import pytest


pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType,
    BinaryType,
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lakehouse.common.redaction import REDACTION_MARKER  # noqa: E402
from lakehouse.common.tables import ResolvedTable  # noqa: E402
from lakehouse.ingestion.bronze import CUSTOMERS, to_bronze_rows  # noqa: E402
from lakehouse.ops.erasure import erasure_log_schema  # noqa: E402
from lakehouse.quality.jobs.dlq_gate import _gate_table  # noqa: E402
from lakehouse.quality.rules import RULES_BY_TABLE, apply_rules  # noqa: E402

from .order_data import ALPHA, C1, C2, C3, O1, O2, order_path, ref  # noqa: E402
from .test_replay import replay  # noqa: E402
from .test_silver_orders import Lake, uid_missing  # noqa: E402


if TYPE_CHECKING:
    from pathlib import Path

    from pyspark.sql import DataFrame, SparkSession

BETA = "brand_beta"
KAFKA_SCHEMA = StructType(
    [
        StructField("key", BinaryType()),
        StructField("value", BinaryType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("timestamp", TimestampType()),
        StructField(
            "headers",
            ArrayType(
                StructType([StructField("key", StringType()), StructField("value", BinaryType())])
            ),
        ),
    ]
)
KAFKA_TS = datetime(2026, 3, 5, 10, 0, 0, tzinfo=UTC)


# ---- erasure_log_schema (runbook 2.3) --------------------------------------------------------


def test_erasure_log_schema_matches_the_documented_columns() -> None:
    expected = [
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
    ]
    schema = erasure_log_schema()
    assert [(f.name, f.dataType) for f in schema.fields] == expected
    assert all(f.nullable is False for f in schema.fields)


# ---- dlq_gate --------------------------------------------------------------------------------


def _cdc(customer: str, brand: str, n: int, *, phone: str | None = None) -> dict[str, Any]:
    return {
        "event_id": f"{n:08x}-1111-4111-8111-111111111111",
        "customer_id": customer,
        "brand_id": brand,
        "schema_version": 1,
        "produced_at": "2026-01-01T10:00:00.123Z",
        "first_name": "Ada",
        "last_name": "Lovelace",
        "email": "ada@example.com",
        "phone": phone,
        "city": "Berlin",
        "country": "DE",
        "loyalty_tier": "Gold",
        "signup_date": "2025-12-01",
        "_cdc_action": "I",
        "_cdc_sequence": n,
        "_cdc_ts": "2026-01-01T10:00:00.000Z",
    }


def _bronze_customers(spark: SparkSession, payloads: list[dict[str, Any]]) -> DataFrame:
    rows = [
        (
            f"{p['brand_id']}:{p['customer_id']}".encode(),
            json.dumps(p, separators=(",", ":")).encode(),
            "cdc",
            0,
            100 + i,
            KAFKA_TS,
            [("brand_id", p["brand_id"].encode())],
        )
        for i, p in enumerate(payloads)
    ]
    return to_bronze_rows(spark.createDataFrame(rows, KAFKA_SCHEMA), CUSTOMERS, "batch-1")


def _delta(path: str) -> str:
    return f"delta.`{path}`"


def _erase_bronze_customer(spark: SparkSession, path: str, brand: str, customer: str) -> None:
    """What the erasure job does to a Bronze customers row (runbook 1.1 row 9), in plain SQL."""
    spark.sql(
        f"""UPDATE {_delta(path)} SET customer_id = NULL, event_id = NULL, first_name = NULL,
            last_name = NULL, email = NULL, phone = NULL, city = NULL,
            _raw_value = '{REDACTION_MARKER}',
            _kafka_key = cast(concat(brand_id, ':{REDACTION_MARKER}') as binary)
            WHERE brand_id = '{brand}' AND customer_id = '{customer}'"""
    )


class Gate:
    """Bronze customers (four rows: S valid, S invalid phone, O valid, O invalid phone)."""

    def __init__(self, spark: SparkSession, root: Path) -> None:
        self.spark = spark
        self.bronze_path = (root / "bronze").as_posix()
        self.dlq_path = (root / "dlq").as_posix()
        _bronze_customers(
            spark,
            [
                _cdc(C1, ALPHA, 1),
                _cdc(C1, ALPHA, 2, phone="not-a-phone"),
                _cdc(C2, ALPHA, 3),
                _cdc(C2, ALPHA, 4, phone="not-a-phone"),
            ],
        ).write.format("delta").save(self.bronze_path)

    def gate(self) -> dict[str, Any]:
        record, problems = _gate_table(
            self.spark,
            table="raw_customers",
            bronze=ResolvedTable(None, self.bronze_path),
            dlq_path=self.dlq_path,
            run_id="test_run",
        )
        assert problems == []
        return record

    def dlq(self) -> list[dict[str, Any]]:
        return [r.asDict() for r in self.spark.read.format("delta").load(self.dlq_path).collect()]


@pytest.fixture
def gate(spark: SparkSession, tmp_path: Path) -> Gate:
    return Gate(spark, tmp_path)


def test_gate_baseline_rejects_the_two_invalid_rows(gate: Gate) -> None:
    record = gate.gate()
    assert (record["rows_read"], record["valid_rows"], record["rejected_rows"]) == (4, 2, 2)
    assert record["erased_rows"] == 0
    assert len(gate.dlq()) == 2


def test_gate_after_erasure_inserts_no_dlq_row_and_counts_erased_rows(gate: Gate) -> None:
    gate.gate()
    before = {r["_dlq_id"]: r for r in gate.dlq()}
    _erase_bronze_customer(gate.spark, gate.bronze_path, ALPHA, C1)

    # Negative control: without the exclusion the erased (all-NULL payload) rows are rejected.
    raw = gate.spark.read.format("delta").load(gate.bronze_path)
    erased = apply_rules(raw, RULES_BY_TABLE["raw_customers"]()).where(
        F.col("_raw_value") == REDACTION_MARKER
    )
    assert erased.count() == 2
    assert erased.where(F.size("_rejection_codes") > 0).count() == 2

    record = gate.gate()
    assert record["erased_rows"] == 2
    assert record["dlq_inserted"] == 0
    assert (record["rows_read"], record["valid_rows"], record["rejected_rows"]) == (4, 1, 1)
    assert record["rows_read"] == (
        record["parse_errors"]
        + record["valid_rows"]
        + record["rejected_rows"]
        + record["rejected_duplicates"]
        + record["erased_rows"]
    )
    after = {r["_dlq_id"]: r for r in gate.dlq()}
    assert set(after) == set(before)  # same DLQ ids: nothing added, nothing dropped


def test_gate_does_not_reset_a_dlq_row_that_was_marked_erased(gate: Gate) -> None:
    gate.gate()
    _erase_bronze_customer(gate.spark, gate.bronze_path, ALPHA, C1)
    # DLQ side of the erasure for the subject's invalid row (merge by _bronze_ref).
    refs = [
        r["_source_ref"]
        for r in gate.spark.read.format("delta")
        .load(gate.bronze_path)
        .where(F.col("_raw_value") == REDACTION_MARKER)
        .select("_source_ref")
        .collect()
    ]
    gate.spark.createDataFrame(
        [(ALPHA, ref) for ref in refs], "brand_id string, _source_ref string"
    ).createOrReplaceTempView("subject_refs_test")
    gate.spark.sql(
        f"""MERGE INTO {_delta(gate.dlq_path)} AS t USING subject_refs_test AS s
            ON t.brand_id = s.brand_id AND t._bronze_ref = s._source_ref
            WHEN MATCHED THEN UPDATE SET event_id = NULL, _retryable = false,
            _replay_status = 'ERASED'"""
    )
    marked = [r for r in gate.dlq() if r["_replay_status"] == "ERASED"]
    assert len(marked) == 1
    gate.gate()
    again = [r for r in gate.dlq() if r["_replay_status"] == "ERASED"]
    assert [(r["_dlq_id"], r["_retryable"], r["event_id"]) for r in again] == [
        (marked[0]["_dlq_id"], False, None)
    ]


def test_gate_still_rejects_a_genuinely_invalid_row_of_another_customer(gate: Gate) -> None:
    gate.gate()
    _erase_bronze_customer(gate.spark, gate.bronze_path, ALPHA, C1)
    rejected_refs = {r["_bronze_ref"] for r in gate.dlq()}
    gate.gate()
    assert {r["_bronze_ref"] for r in gate.dlq()} == rejected_refs
    other_invalid = (
        gate.spark.read.format("delta")
        .load(gate.bronze_path)
        .where((F.col("customer_id") == C2) & (F.col("phone") == "not-a-phone"))
    )
    assert other_invalid.count() == 1  # the exclusion is the marker, not "any invalid row"
    assert other_invalid.first()["_source_ref"] in rejected_refs  # type: ignore[index]


def test_marker_must_match_exactly_a_similar_raw_value_is_still_gated(gate: Gate) -> None:
    gate.spark.sql(
        f"UPDATE {_delta(gate.bronze_path)} SET _raw_value = '{REDACTION_MARKER} not exact', "
        f"customer_id = NULL WHERE brand_id = '{ALPHA}' AND customer_id = '{C2}' "
        "AND phone IS NULL"
    )
    record = gate.gate()
    assert record["erased_rows"] == 0  # not the marker: judged (and rejected) as any other row


# ---- replay ----------------------------------------------------------------------------------

LATE = uid_missing()


@pytest.fixture
def lake(spark: SparkSession, tmp_path: Path) -> Lake:
    lk = Lake(spark, tmp_path)
    lk.customers_rows = [(ALPHA, C1), (BETA, C3)]
    lk.products_rows = [(ALPHA, "PRD-00001"), (ALPHA, "PRD-00002")]
    return lk


def _orphan(lake: Lake) -> str:
    """One healthy order and one order of a not-yet-known customer (a PENDING DLQ row)."""
    from .order_data import order

    lake.ingest({order_path(): [order(O1), order(O2, customer=LATE)]})
    assert set(lake.orders()) == {(ALPHA, O1)}
    return ref(order_path(), 2)


def _mark_bronze_row(lake: Lake, source_ref: str) -> None:
    # Only the marker is set: the parsed customer_id stays, so a replay that ignored the marker
    # would find the parent and insert the order into Silver.
    lake.spark.sql(
        f"UPDATE {_delta(lake.bronze_path)} SET _raw_value = '{REDACTION_MARKER}' "
        f"WHERE _source_ref = '{source_ref}'"
    )


def test_replay_control_recovers_the_order_when_the_parent_arrives(lake: Lake) -> None:
    _orphan(lake)
    lake.customers_rows.append((ALPHA, LATE))
    counts = replay(lake)
    assert (counts["bronze_found"], counts["recovered"]) == (1, 1)
    assert (ALPHA, O2) in lake.orders()


def test_replay_does_not_rebuild_a_marker_row_into_silver(lake: Lake) -> None:
    source_ref = _orphan(lake)
    _mark_bronze_row(lake, source_ref)
    lake.customers_rows.append((ALPHA, LATE))
    silver_before = (lake.orders(), lake.items())
    counts = replay(lake)
    assert counts["bronze_found"] == 0  # the marker row is not part of the Bronze source
    assert counts["recovered"] == 0
    assert (counts["orders_inserted"], counts["items_inserted"]) == (0, 0)
    assert (lake.orders(), lake.items()) == silver_before
    assert (ALPHA, O2) not in lake.orders()


def test_replay_ignores_a_dlq_row_flagged_erased_even_if_the_parent_arrives(lake: Lake) -> None:
    source_ref = _orphan(lake)
    lake.spark.sql(
        f"UPDATE {_delta(lake.dlq_path)} SET event_id = NULL, _retryable = false, "
        f"_replay_status = 'ERASED' WHERE _bronze_ref = '{source_ref}'"
    )
    lake.customers_rows.append((ALPHA, LATE))
    counts = replay(lake)
    assert counts["candidates"] == 0
    assert (ALPHA, O2) not in lake.orders()
    assert [r["_replay_status"] for r in lake.dlq()] == ["ERASED"]
