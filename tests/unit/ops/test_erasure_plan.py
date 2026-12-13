"""Erasure plan, predicates, validation and subject key (W6.D31, docs/runbooks/privacy-erasure.md).

Written against the interface of the runbook (sections 1, 2.1, 3), not against the implementation.
Pure Python: no Spark, no Docker. Customer ids are synthetic.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import subprocess
import sys
from typing import Any

import pytest

from lakehouse.common.tables import CATALOG_TABLES
from lakehouse.ops.erasure import (
    GOLD_MODELS,
    REDACTION_MARKER,
    SUBJECT_REFS_PREFIX,
    SUBJECT_VIEW,
    ErasureRequestError,
    Subject,
    build_plan,
    pending_condition,
    quote_literal,
    raw_match_group,
    raw_pattern,
    subject_key,
    validate_request,
)


BRAND = "brand_alpha"
CUSTOMER = "00000000-0000-4000-8000-0000000000c1"
KEY = b"unit-test-pii-key-0123456789abcdef"

CORE_ORDER = [
    ("dead_letter", "dlq_customers"),
    ("dead_letter", "dlq_clickstream"),
    ("dead_letter", "dlq_orders"),
    ("silver", "order_items"),
    ("silver", "orders"),
    ("silver", "clickstream"),
    ("silver", "customers_history"),
    ("silver", "customers"),
    ("bronze", "raw_customers"),
    ("bronze", "raw_clickstream"),
    ("bronze", "raw_orders"),
]
EXPECTED_GOLD_MODELS = (
    "dim_customers",
    "dim_customers_history",
    "obt_customer_360",
    "agg_rfm_segments",
    "fct_orders",
    "fct_order_items",
    "fct_sessions",
)
#: Columns the job must never rewrite (runbook section 1).
PROTECTED = {
    "brand_id",
    "_source_ref",
    "_bronze_ref",
    "_batch_id",
    "_bronze_batch_id",
    "_ingest_ts",
    "_parse_error",
    "_dlq_id",
    "event_date",
    "_kafka_ts",
    "_kafka_headers",
}
#: Catalog tables that carry a customer link (columns ``customer_id`` or a DLQ / order_items
#: derivation). Adding a table to ``CATALOG_TABLES`` fails the coverage test until it is classified.
CUSTOMER_LINKED = {
    "raw_customers",
    "raw_clickstream",
    "raw_orders",
    "dlq_customers",
    "dlq_clickstream",
    "dlq_orders",
    "customers",
    "customers_history",
    "orders",
    "order_items",
    "clickstream",
}
NO_SUBJECT_LINK = {  # explicit exclusion list with the reason (runbook 1.5)
    "raw_products": "product catalogue, no customer column",
    "dlq_products": "rejected product rows, no customer column",
    "products": "product dimension, no customer column",
}


def _plan(customer: str = CUSTOMER, brand: str = BRAND) -> dict[tuple[str, str], Any]:
    return {(a.layer, a.table): a for a in build_plan(Subject(brand, customer))}


def _spark_unquote(literal: str) -> str:
    """Parse a Spark SQL string literal the way Spark does (backslash escapes, no ``''``)."""
    assert len(literal) >= 2 and literal[0] == "'" == literal[-1], literal
    body, out, i = literal[1:-1], [], 0
    while i < len(body):
        ch = body[i]
        if ch == "\\":
            assert i + 1 < len(body), f"dangling backslash in {literal!r}"
            nxt = body[i + 1]
            assert nxt in "\\'", f"unexpected escape \\{nxt} in {literal!r}"
            out.append(nxt)
            i += 2
            continue
        assert ch != "'", f"unescaped quote inside {literal!r}"  # would end the literal early
        out.append(ch)
        i += 1
    return "".join(out)


def _first_literal(expression: str) -> str:
    match = re.search(r"'(?:[^'\\]|\\.)*'", expression)
    assert match, expression
    return match.group(0)


def _java_to_python_regex(pattern: str) -> str:
    """Translate the ``\\Q..\\E`` quoting of a Java regex into ``re.escape`` (rest is shared)."""
    return re.sub(r"\\Q(.*?)\\E", lambda m: re.escape(m.group(1)), pattern)


# ---- Subject and request validation ---------------------------------------------------------


@pytest.mark.parametrize(
    ("brand", "customer"),
    [
        ("", CUSTOMER),
        ("   ", CUSTOMER),
        (BRAND, ""),
        (BRAND, "   "),
        (BRAND, "\t"),
        (BRAND, "abc\\Edef"),
        (BRAND, "\\E"),
        (BRAND, "abc\ndef"),
        (BRAND, "abc\x00def"),
        (BRAND, "abc\rdef"),
        (BRAND, "abc\tdef"),
        (BRAND, "a" * 129),
    ],
)
def test_subject_refuses_bad_input(brand: str, customer: str) -> None:
    with pytest.raises(ErasureRequestError):
        Subject(brand, customer)


def test_brand_id_with_the_key_separator_is_refused() -> None:
    """``|`` separates the parts of ``subject_key``; a brand containing it would be ambiguous."""
    with pytest.raises(ErasureRequestError):
        Subject("brand|alpha", CUSTOMER)
    with pytest.raises(ErasureRequestError):
        Subject("|", CUSTOMER)


def test_subject_accepts_the_length_limit_and_regex_metacharacters() -> None:
    assert Subject(BRAND, "a" * 128).customer_id == "a" * 128
    assert Subject(BRAND, "a.b*c+d").customer_id == "a.b*c+d"  # handled by quoting, not refusal


def test_subject_is_immutable() -> None:
    with pytest.raises(AttributeError):
        Subject(BRAND, CUSTOMER).customer_id = "other"  # type: ignore[misc]


def test_error_text_never_carries_the_customer_id() -> None:
    secret = "secret-id-\\E-4711"
    with pytest.raises(ErasureRequestError) as exc:
        Subject(BRAND, secret)
    assert "4711" not in str(exc.value)


@pytest.mark.parametrize("value", ["REQ-1", "a", "req_2026.12@ops-1", "A" * 64])
def test_validate_request_accepts_the_allowed_alphabet(value: str) -> None:
    validate_request(value, Subject(BRAND, CUSTOMER), value)


@pytest.mark.parametrize(
    "bad",
    ["", " ", "a b", "a;b", "a'b", 'a"b', "a/b", "../x", "a\nb", "a" * 65, "ä", "a$b", "a`b"],
)
def test_validate_request_refuses_bad_request_id_and_operator(bad: str) -> None:
    subject = Subject(BRAND, CUSTOMER)
    with pytest.raises(ErasureRequestError):
        validate_request(bad, subject, "operator")
    with pytest.raises(ErasureRequestError):
        validate_request("REQ-1", subject, bad)


# ---- quote_literal / raw_match_group --------------------------------------------------------


@pytest.mark.parametrize(
    "value",
    ["plain", "o'brien", "back\\slash", "x' OR 1=1 --", "\\'", "'", "\\", "a\\\\b", "%_*"],
)
def test_quote_literal_round_trips_under_spark_rules(value: str) -> None:
    assert _spark_unquote(quote_literal(value)) == value


def test_quote_literal_neutralises_an_injection_string() -> None:
    quoted = quote_literal("x' OR 1=1 --")
    assert quoted.startswith("'") and quoted.endswith("'")
    assert "x' OR" not in quoted  # the quote inside is escaped, the literal cannot end there


def test_raw_match_group_is_the_quoted_closing_quote_form() -> None:
    expression = raw_match_group(CUSTOMER)
    assert "rlike" in expression.lower()
    assert "_raw_value" in expression
    pattern = _spark_unquote(_first_literal(expression))
    assert pattern == r'"customer_id"\s*:\s*"\Q' + CUSTOMER + r'\E"'


def _regex(customer_id: str) -> re.Pattern[str]:
    return re.compile(_java_to_python_regex(raw_pattern(customer_id)))


def test_raw_pattern_is_the_quoted_closing_quote_form() -> None:
    assert raw_pattern(CUSTOMER) == r'"customer_id"\s*:\s*"\Q' + CUSTOMER + r'\E"'


def test_raw_pattern_does_not_over_match_a_longer_id() -> None:
    regex = _regex("c_12")
    assert regex.search('{"brand_id":"b","customer_id":"c_12","x":1}')
    assert regex.search('{"customer_id" : "c_12"}')  # whitespace around the colon
    assert not regex.search('{"customer_id":"c_123"}')  # c_12 vs c_123
    assert not regex.search('{"customer_id":"xc_12"}')
    assert not regex.search('{"order_id":"c_12"}')  # another field with the same text
    assert not regex.search('{"note":"c_12"}')


def test_raw_pattern_treats_regex_metacharacters_literally() -> None:
    regex = _regex("a.b")
    assert regex.search('{"customer_id":"a.b"}')
    assert not regex.search('{"customer_id":"axb"}')
    assert _regex("a+b(c)").search('{"customer_id":"a+b(c)"}')
    assert not _regex("a+b").search('{"customer_id":"aab"}')


def test_raw_pattern_json_escapes_the_id() -> None:
    regex = _regex('a"b\\c')  # the id as it appears inside the JSON text of the raw line
    assert regex.search(json.dumps({"customer_id": 'a"b\\c'}))


def test_raw_match_group_wraps_the_pattern_in_an_rlike_expression() -> None:
    expression = raw_match_group(CUSTOMER)
    assert "rlike" in expression.lower() and "_raw_value" in expression
    assert _spark_unquote(_first_literal(expression)) == raw_pattern(CUSTOMER)


def test_raw_pattern_refuses_the_end_of_quote_sequence() -> None:
    with pytest.raises(ErasureRequestError):
        raw_pattern("abc\\E.*")


def test_raw_match_group_refuses_the_end_of_quote_sequence() -> None:
    with pytest.raises(ErasureRequestError):
        raw_match_group("abc\\E.*")


# ---- build_plan -----------------------------------------------------------------------------


def test_core_plan_has_the_eleven_tables_in_the_fixed_order() -> None:
    plan = build_plan(Subject(BRAND, CUSTOMER))
    assert [(a.layer, a.table) for a in plan] == CORE_ORDER
    assert all(a.phase == "core" for a in plan)
    assert build_plan(Subject(BRAND, CUSTOMER), "core") == plan


def test_verify_gold_plan_has_the_seven_models_in_order() -> None:
    assert tuple(GOLD_MODELS) == EXPECTED_GOLD_MODELS
    plan = build_plan(Subject(BRAND, CUSTOMER), "verify-gold")
    assert [a.table for a in plan] == list(EXPECTED_GOLD_MODELS)
    assert all(a.phase == "verify-gold" and a.kind == "gold_check" for a in plan)


def test_plan_is_deterministic() -> None:
    assert build_plan(Subject(BRAND, CUSTOMER)) == build_plan(Subject(BRAND, CUSTOMER))


def test_kinds_follow_the_design() -> None:
    plan = _plan()
    for table in ("dlq_customers", "dlq_clickstream", "dlq_orders"):
        assert plan[("dead_letter", table)].kind == "dlq_merge"
    assert plan[("silver", "order_items")].kind == "not_applicable"
    assert plan[("silver", "order_items")].predicate is None
    assert plan[("silver", "order_items")].set_clause == {}
    for key in CORE_ORDER:
        if key not in {
            ("silver", "order_items"),
            *[("dead_letter", t) for t in ("dlq_customers", "dlq_clickstream", "dlq_orders")],
        }:
            assert plan[key].kind == "update", key


SILVER_PREDICATE = "t.brand_id = s.brand_id AND (t.customer_id = s.customer_id)"
DLQ_PREDICATE = "t.brand_id = s.brand_id AND t._bronze_ref = s._source_ref"


def _norm(sql: str | None) -> str:
    return re.sub(r"\s+", " ", sql or "").strip()


def test_every_core_predicate_joins_on_brand_first_and_has_no_literal() -> None:
    for action in build_plan(Subject(BRAND, CUSTOMER)):
        if action.kind == "not_applicable":
            continue
        assert _norm(action.predicate).startswith("t.brand_id = s.brand_id AND "), action


def test_verify_gold_predicates_are_brand_scoped() -> None:
    brand_prefix = f"brand_id = {quote_literal(BRAND)} AND"
    for action in build_plan(Subject(BRAND, CUSTOMER), "verify-gold"):
        assert action.predicate is not None and action.predicate.startswith(brand_prefix), action


def test_silver_predicates_match_the_customer_through_the_subject_view() -> None:
    plan = _plan()
    for key in (
        ("silver", "orders"),
        ("silver", "clickstream"),
        ("silver", "customers"),
        ("silver", "customers_history"),
    ):
        assert _norm(plan[key].predicate) == SILVER_PREDICATE, key


def test_bronze_predicates_combine_raw_pattern_and_customer_column() -> None:
    plan = _plan()
    for table in ("raw_customers", "raw_clickstream", "raw_orders"):
        predicate = _norm(plan[("bronze", table)].predicate)
        assert predicate.startswith("t.brand_id = s.brand_id AND ("), table
        assert "t._raw_value rlike s.raw_pattern" in predicate, table
        assert "t.customer_id = s.customer_id" in predicate, table
    assert "t._kafka_key = s.kafka_key" in _norm(plan[("bronze", "raw_customers")].predicate)
    # clickstream/orders keys are not the subject (brand:session_id): never matched on the key
    assert "_kafka_key" not in plan[("bronze", "raw_clickstream")].predicate
    assert "_kafka_key" not in plan[("bronze", "raw_orders")].predicate


def test_dlq_predicates_join_on_the_subject_refs_view() -> None:
    for table in ("dlq_customers", "dlq_clickstream", "dlq_orders"):
        action = _plan()[("dead_letter", table)]
        assert _norm(action.predicate) == DLQ_PREDICATE, table


def test_view_names_are_public_constants() -> None:
    assert SUBJECT_VIEW == "erasure_subject"
    assert SUBJECT_REFS_PREFIX == "subject_refs_"


@pytest.mark.parametrize("customer", [CUSTOMER, "x' OR 1=1 --", "a.b*c", "o'brien"])
def test_no_core_predicate_or_set_clause_carries_the_subject(customer: str) -> None:
    """Delta stores predicates in _delta_log: the id, its pattern and the brand must not be in them."""
    pattern = raw_pattern(customer)
    for action in build_plan(Subject(BRAND, customer)):
        texts = [action.predicate or "", *action.set_clause.values()]
        for text in texts:
            assert customer not in text, (action.table, text)
            assert quote_literal(customer) not in text, (action.table, text)
            assert pattern not in text and "\\Q" not in text, (action.table, text)
            assert quote_literal(BRAND) not in (action.predicate or ""), action.table


@pytest.mark.parametrize("customer", [CUSTOMER, "x' OR 1=1 --"])
def test_pending_condition_is_a_null_safe_difference_on_every_set_column(customer: str) -> None:
    """A re-run on already redacted rows matches nothing, so the MERGE commits no new version."""
    for action in build_plan(Subject(BRAND, customer)):
        if not action.set_clause:
            with pytest.raises(ErasureRequestError):
                pending_condition(action)
            continue
        terms = pending_condition(action).split(" OR ")
        assert terms == [f"NOT (t.{c} <=> {e})" for c, e in action.set_clause.items()]
        assert customer not in pending_condition(action), action.table


def test_dlq_merge_actions_name_their_bronze_source_and_set_the_erased_flags() -> None:
    plan = _plan()
    expected = {
        "dlq_customers": "raw_customers",
        "dlq_clickstream": "raw_clickstream",
        "dlq_orders": "raw_orders",
    }
    for dlq, bronze in expected.items():
        action = plan[("dead_letter", dlq)]
        assert action.refs_from is not None and action.refs_from.endswith(bronze), dlq
        assert set(action.set_clause) == {"event_id", "_retryable", "_replay_status"}, dlq
        assert action.set_clause["event_id"].strip().upper() == "NULL"
        assert action.set_clause["_retryable"].strip().lower() == "false"
        assert "ERASED" in action.set_clause["_replay_status"]
    assert all(
        a.refs_from is None for a in build_plan(Subject(BRAND, CUSTOMER)) if a.kind != "dlq_merge"
    )


def test_silver_set_clauses_null_exactly_the_personal_columns() -> None:
    plan = _plan()
    assert set(plan[("silver", "orders")].set_clause) == {"customer_id"}
    assert set(plan[("silver", "clickstream")].set_clause) == {"customer_id"}
    personal = {"first_name", "last_name", "email_token", "phone_masked", "city"}
    for table in ("customers", "customers_history"):
        clause = plan[("silver", table)].set_clause
        assert set(clause) == personal | {"is_deleted"}, table
        for column in personal:
            assert clause[column].strip().upper() == "NULL", (table, column)
    assert "customer_id" not in plan[("silver", "customers")].set_clause  # tombstone key stays
    history_flag = plan[("silver", "customers_history")].set_clause["is_deleted"]
    assert "is_current" in history_flag  # only the current SCD2 version becomes the tombstone
    assert plan[("silver", "customers")].set_clause["is_deleted"].strip().lower() == "true"


def test_bronze_set_clauses_redact_payload_and_marker() -> None:
    plan = _plan()
    customers = plan[("bronze", "raw_customers")].set_clause
    for column in ("customer_id", "event_id", "first_name", "last_name", "email", "phone", "city"):
        assert customers[column].strip().upper() == "NULL", column
    assert REDACTION_MARKER == "[ERASED]"
    for table in ("raw_customers", "raw_clickstream", "raw_orders"):
        clause = plan[("bronze", table)].set_clause
        assert REDACTION_MARKER in clause["_raw_value"], table
        assert clause["customer_id"].strip().upper() == "NULL", table
    key_expr = customers["_kafka_key"]  # never NULL: the kafka_key_missing rule would fire
    assert key_expr.strip().upper() != "NULL"
    assert REDACTION_MARKER in key_expr and quote_literal(BRAND) in key_expr
    assert CUSTOMER not in key_expr
    assert "_kafka_key" not in plan[("bronze", "raw_clickstream")].set_clause
    assert "_kafka_key" not in plan[("bronze", "raw_orders")].set_clause


def test_no_set_clause_touches_a_protected_column() -> None:
    for action in build_plan(Subject(BRAND, CUSTOMER)):
        assert not (set(action.set_clause) & PROTECTED), (action.table, action.set_clause)


def test_customer_id_text_never_appears_in_a_set_clause() -> None:
    for action in build_plan(Subject(BRAND, CUSTOMER)):
        for expression in action.set_clause.values():
            assert CUSTOMER not in expression, action.table


# ---- coverage of the catalog ----------------------------------------------------------------


def test_every_catalog_table_is_planned_or_explicitly_excluded() -> None:
    planned = {a.table for a in build_plan(Subject(BRAND, CUSTOMER))}
    assert planned == CUSTOMER_LINKED
    assert set(CATALOG_TABLES) == CUSTOMER_LINKED | set(NO_SUBJECT_LINK), (
        "a table was added to CATALOG_TABLES: decide whether it holds a customer link "
        "(add it to the erasure plan) or add it to the exclusion list with a reason"
    )
    assert all(NO_SUBJECT_LINK.values())
    assert not (planned & set(NO_SUBJECT_LINK))


def test_plan_layers_match_the_catalog() -> None:
    for action in build_plan(Subject(BRAND, CUSTOMER)):
        assert CATALOG_TABLES[action.table].layer == action.layer, action.table


# ---- subject_key ----------------------------------------------------------------------------


def test_subject_key_is_the_documented_hmac() -> None:
    expected = hmac.new(KEY, f"erasure|{BRAND}|{CUSTOMER}".encode(), hashlib.sha256).hexdigest()
    assert subject_key(KEY, Subject(BRAND, CUSTOMER)) == expected


def test_subject_key_is_not_a_plain_hash_and_hides_the_id() -> None:
    value = subject_key(KEY, Subject(BRAND, CUSTOMER))
    assert re.fullmatch(r"[0-9a-f]{64}", value)
    assert CUSTOMER not in value
    for plain in (CUSTOMER, f"{BRAND}|{CUSTOMER}", f"erasure|{BRAND}|{CUSTOMER}"):
        assert value != hashlib.sha256(plain.encode()).hexdigest()


def test_subject_key_is_deterministic_and_separates_brand_customer_and_key() -> None:
    base = subject_key(KEY, Subject(BRAND, CUSTOMER))
    assert base == subject_key(KEY, Subject(BRAND, CUSTOMER))
    assert base != subject_key(KEY, Subject("brand_beta", CUSTOMER))
    assert base != subject_key(KEY, Subject(BRAND, CUSTOMER + "1"))
    assert base != subject_key(KEY + b"x", Subject(BRAND, CUSTOMER))
    # the separator prevents ("ab","c") == ("a","bc") style collisions
    assert subject_key(KEY, Subject("ab", "c")) != subject_key(KEY, Subject("a", "bc"))


# ---- module hygiene -------------------------------------------------------------------------


def test_erasure_module_imports_without_pyspark() -> None:
    code = (
        "import sys; sys.modules['pyspark'] = None; sys.modules['delta'] = None; "
        "import lakehouse.ops.erasure"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=120, check=False
    )
    assert proc.returncode == 0, proc.stderr[-500:]
