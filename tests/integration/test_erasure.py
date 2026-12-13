"""Privacy erasure of one subject (W6.D31) against the core stack; interface: runbook section 2.

World (all in one ``it_<hex8>`` namespace, nothing touches the shared tables). Subject S =
``(brand_alpha, S_ID)`` has two CDC versions (SCD2), a rejected CDC event, orders (one rejected),
clickstream events (one rejected) and raw lines of every kind. Look-alikes that must stay intact:

* ``OTHER`` - another customer of the same brand;
* the same ``S_ID`` in ``brand_beta`` (cross-tenant id collision);
* ``NEAR`` = ``S_ID`` + "1" (an invalid id that contains the subject id as a prefix: over-match);
* a truncated raw line that mentions ``S_ID`` outside a ``customer_id`` field (unattributable) and
  an ``invalid_utf8`` line (cannot be inspected).

All expectations come from host-side snapshots of the tables (``erasure_support`` oracle), never
from the job's own output; the log table and job output are asserted against them. Run order of the
module fixture: build the lake, reconcile, refusals, dry run, apply with a concurrent-writer fault,
apply with a crash between commit and log, apply (resume), snapshots, idempotent re-runs, dlq_gate,
reconcile, Silver restart on the redacted Bronze, Gold verify (clean and dirty seeds).

Fault injection (command-line flags of the job, because environment variables of the host do not
reach the Spark container); tests that need them skip when the job rejects the flag (exit 2):

* ``--fault-bump-version-before-table N``: before table N (1-based plan index) is processed, a
  commit that changes no row (table property) simulates a concurrent writer;
* ``--fault-crash-after-commit-table N``: the job aborts after table N's UPDATE/MERGE commit and
  before its log row is written.

Budget: about 30 job runs and 30 table copies (roughly 25-40 minutes). Requires
``docker compose --profile core up -d``; skips cleanly when the broker is unreachable.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

import pytest

from lakehouse.common.redaction import REDACTION_MARKER
from lakehouse.contracts.kafka import clickstream_headers, clickstream_key
from lakehouse.generator.io import canonical_json
from lakehouse.generator.messages import OutboundMessage

from ..spark.order_data import (
    ALPHA,
    BETA,
    DAY,
    O1,
    O2,
    O3,
    O4,
    P1,
    P2,
    dump,
    order,
    order_path,
    product,
    product_path,
    uid,
)
from .delta_io import temp_topics
from .erasure_support import (
    bronze_subject_rows,
    canon,
    dlq_subject_rows,
    expected_subject_key,
    local_version,
    multiset,
    raw_matches,
    remote_version,
    rows_as_of,
    text_of,
    upload_table,
    write_delta_table,
)
from .order_flow import Row, cdc_message, land, produce, run, snapshot
from .spark_jobs import _records, metrics, submit


if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

pytestmark = pytest.mark.integration

S_ID = uid(0xC1)
OTHER_ID = uid(0xC2)
NEAR_ID = S_ID[:-1] + "1"  # valid UUID sharing the first 35 characters with S_ID
PREFIX_ID = S_ID + "1"  # not a UUID (no contract validation on raw/click lines): S_ID as a prefix
NEW_ID = uid(0xC9)  # arrives after the erasure
REQUEST = "REQ-2026-001"
REQUEST_NEW = "REQ-2026-002"
OPERATOR = "ops.tester@example.org"

CORE = [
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
BRONZE = {"raw_customers", "raw_clickstream", "raw_orders"}
DLQ_OF = {
    "dlq_customers": "raw_customers",
    "dlq_clickstream": "raw_clickstream",
    "dlq_orders": "raw_orders",
}
GOLD_MODELS = (
    "dim_customers",
    "dim_customers_history",
    "obt_customer_360",
    "agg_rfm_segments",
    "fct_orders",
    "fct_order_items",
    "fct_sessions",
)
GOLD_DIMS = {"dim_customers", "dim_customers_history", "obt_customer_360"}
GATE_TABLES = ("raw_customers", "raw_clickstream", "raw_orders", "raw_products")
BUMP_TABLE = 9  # bronze.raw_customers: the fault tables of the fence and crash scenarios
HOOK_UNSUPPORTED = 2  # argparse usage error: the job has no such flag


@dataclass(frozen=True)
class Person:
    first: str
    last: str
    email: str
    phone: str
    city: str


P_S = Person(
    "Zorica", "Quillfeather", "zorica.quillfeather@subject.example", "+4915700123456", "Quillburg"
)
P_OTHER = Person("Orlando", "Brasswhistle", "orlando@other.example", "+4915700999001", "Brassville")
P_BETA = Person("Bela", "Moonwhistle", "bela@beta.example", "+4915700888002", "Moonhaven")
P_NEAR = Person("Nena", "Nearfield", "nena@near.example", "+4915700777003", "Nearton")
SUBJECT_PII = ("Quillfeather", "Zorica", "zorica.quillfeather", "Quillburg", "4915700123456")


# ---- message builders ------------------------------------------------------------------------


def _cdc(
    topic: str,
    brand: str,
    cust: str,
    seq: int,
    n: int,
    who: Person,
    action: str = "I",
    *,
    bad_phone: bool = False,
) -> OutboundMessage:
    message = cdc_message(topic, brand, cust, seq, n, action)
    payload = json.loads(message.value)
    payload.update(
        first_name=who.first,
        last_name=who.last,
        email=who.email,
        phone="not-a-phone" if bad_phone else who.phone,
        city=who.city,
    )
    return replace(message, value=canonical_json(payload).encode("utf-8"))


def _click(
    topic: str, brand: str, n: int, customer: str | None, *, null_session: bool = False
) -> OutboundMessage:
    payload: dict[str, Any] = {
        "event_id": f"{n:08x}-2222-4222-8222-222222222222",
        "brand_id": brand,
        "schema_version": 1,
        "produced_at": "2026-03-01T10:00:00.500Z",
        "session_id": None if null_session else f"{n:08x}-3333-4333-8333-333333333333",
        "customer_id": customer,
        "event_type": "page_view",
        "page_url": "/home",
        "device_category": "mobile",
        "event_timestamp": "2026-03-01T09:59:59.000Z",
    }
    return OutboundMessage(
        topic=topic,
        key=clickstream_key(payload),
        value=canonical_json(payload).encode("utf-8"),
        headers=tuple(clickstream_headers(payload)),
        brand_id=brand,
    )


def _raw_click(topic: str, brand: str, name: str, value: bytes) -> OutboundMessage:
    return OutboundMessage(
        topic=topic,
        key=f"{brand}:{name}",
        value=value,
        headers=(
            ("brand_id", brand.encode()),
            ("schema_version", b"1"),
            ("event_type", b"page_view"),
        ),
        brand_id=brand,
    )


MALFORMED_UNATTRIBUTABLE = f'{{"brand_id":"{ALPHA}","ref":"{S_ID}","trunc'  # id outside customer_id
MALFORMED_ATTRIBUTABLE = (
    f'{{"brand_id":"{ALPHA}","customer_id":"{S_ID}","event_ty'  # field complete
)
INVALID_UTF8 = b"\xff\xfe" + S_ID.encode()


def _landing() -> dict[str, bytes]:
    def lines(*orders: dict[str, Any]) -> bytes:
        return "".join(dump(o) + "\n" for o in orders).encode()

    return {
        order_path(ALPHA, 1, DAY): lines(
            order(O1, customer=S_ID, n_item=0),
            order(O2, customer=OTHER_ID, n_item=10),
            order(O3, customer=NEAR_ID, n_item=20),
            order(O4, customer=S_ID, n_item=30, net_amount="1.00"),  # rejected: net mismatch
        ),
        order_path(BETA, 1, DAY): lines(order(O1, brand=BETA, customer=S_ID, n_item=0)),
        product_path(ALPHA, DAY): lines(product(P1, brand=ALPHA), product(P2, brand=ALPHA)),
        product_path(BETA, DAY): lines(product(P1, brand=BETA), product(P2, brand=BETA)),
    }


# ---- scenario --------------------------------------------------------------------------------


@dataclass
class Result:
    code: int
    out: str

    @property
    def records(self) -> str:
        return json.dumps(_records(self.out))


@dataclass
class Erasure:
    namespace: str
    tmp: Path
    before: dict[str, list[Row]] = field(default_factory=dict)
    after: dict[str, list[Row]] = field(default_factory=dict)
    dirs_after: dict[str, Path] = field(default_factory=dict)
    dirs_before: dict[str, Path] = field(default_factory=dict)
    v0: dict[str, int | None] = field(default_factory=dict)  # before refusals
    v_dry: dict[str, int | None] = field(default_factory=dict)  # after the dry run
    v_bump: dict[str, int | None] = field(default_factory=dict)
    v_crash: dict[str, int | None] = field(default_factory=dict)
    v_final: dict[str, int | None] = field(default_factory=dict)
    v_rerun: dict[str, int | None] = field(default_factory=dict)
    v_new: dict[str, int | None] = field(default_factory=dict)
    refusals: dict[str, Result] = field(default_factory=dict)
    dry: Result | None = None
    ops_before_apply: list[str] = field(default_factory=list)
    bump: Result | None = None
    crash: Result | None = None
    final: Result | None = None
    log_bump: list[Row] = field(default_factory=list)
    log_crash: list[Row] = field(default_factory=list)
    log_core: list[Row] = field(default_factory=list)
    log_all: list[Row] = field(default_factory=list)
    rerun: Result | None = None
    log_rerun: list[Row] = field(default_factory=list)
    rerun_new: Result | None = None
    log_new: list[Row] = field(default_factory=list)
    gate: dict[str, Any] = field(default_factory=dict)
    gate_out: str = ""
    reconcile_before: dict[str, Any] = field(default_factory=dict)
    reconcile_after: dict[str, Any] = field(default_factory=dict)
    restart_codes: dict[str, int] = field(default_factory=dict)
    restart: dict[str, list[Row]] = field(default_factory=dict)
    gold_clean: Result | None = None
    log_gold: list[Row] = field(default_factory=list)
    gold_dirty: Result | None = None
    log_dirty: list[Row] = field(default_factory=list)
    subject_key: str | None = None
    hooks: bool = True

    def oracle(self, _layer: str, table: str, state: str = "before") -> list[Row]:
        rows = getattr(self, state)
        if table in BRONZE:
            return bronze_subject_rows(table, rows[table], ALPHA, S_ID)
        if table in DLQ_OF:
            return dlq_subject_rows(rows[table], rows[DLQ_OF[table]], ALPHA, S_ID)
        if table == "order_items":
            return []
        return [r for r in rows[table] if r["brand_id"] == ALPHA and r["customer_id"] == S_ID]


def _args(
    namespace: str,
    request: str,
    *,
    apply: bool = False,
    confirm: bool = False,
    phase: str = "core",
    brand: str = ALPHA,
    customer: str = S_ID,
    operator: str = OPERATOR,
    extra: tuple[str, ...] = (),
) -> list[str]:
    args = [
        "--skip-build",
        "erasure",
        "--namespace",
        namespace,
        "--request-id",
        request,
        "--brand-id",
        brand,
        "--customer-id",
        customer,
        "--operator",
        operator,
        "--phase",
        phase,
    ]
    if apply:
        args.append("--apply")
    if confirm:
        args.append("--confirm-writers-stopped")
    return [*args, *extra]


def _erasure(args: list[str]) -> Result:
    code, out = submit(args)
    return Result(code, out)


def _versions(namespace: str) -> dict[str, int | None]:
    return {t: remote_version(layer, t, namespace) for layer, t in CORE}


def _snap(env: Erasure, tag: str) -> tuple[dict[str, list[Row]], dict[str, Path]]:
    rows: dict[str, list[Row]] = {}
    dirs: dict[str, Path] = {}
    for layer, table in CORE:
        rows[table] = snapshot(layer, table, env.namespace, env.tmp, tag)
        dirs[table] = env.tmp / f"{tag}_{layer}_{table}"
    return rows, dirs


def _log(env: Erasure, tag: str, namespace: str | None = None) -> list[Row]:
    return snapshot("ops", "erasure_log", namespace or env.namespace, env.tmp, tag)


def _gold_columns(
    model: str, rows: list[tuple[str, str, str | None]]
) -> dict[str, list[str | None]]:
    """Gold-shaped columns: ``rows`` = (brand_id, customer_id, personal value or None)."""
    columns: dict[str, list[str | None]] = {
        "brand_id": [r[0] for r in rows],
        "customer_id": [r[1] for r in rows],
    }
    if model in GOLD_DIMS:
        columns["customer_sk"] = [f"sk-{r[0]}-{r[1]}" for r in rows]
        columns["email_token"] = [r[2] for r in rows]
        columns["phone_masked"] = [None if r[2] is None else "3456" for r in rows]
        columns["city"] = [None if r[2] is None else "City" for r in rows]
    return columns


def _gold_location(model: str) -> tuple[str, str]:
    """(layer, table) of a Gold model: the job's ``GOLD_TABLES`` mapping when it has one."""
    from lakehouse.ops import erasure as module

    mapping = getattr(module, "GOLD_TABLES", None)
    if mapping is None:
        return "gold", model
    value = mapping[model]
    if hasattr(value, "layer"):
        return str(value.layer), str(value.name)
    if isinstance(value, tuple | list):
        return str(value[0]), str(value[1])
    return "gold", str(value)


def _seed_gold(namespace: str, tmp: Path, dirty: set[str]) -> None:
    """Seed the seven Gold-shaped tables; ``dirty`` models keep the subject's data."""
    for model in GOLD_MODELS:
        subject_value = "tok-subject" if model in dirty else None
        rows: list[tuple[str, str, str | None]] = [
            (ALPHA, OTHER_ID, "tok-other"),  # another customer of the brand: stays
            (BETA, S_ID, "tok-beta"),  # the same id in another brand: stays
        ]
        if model in GOLD_DIMS:
            rows.append((ALPHA, S_ID, subject_value))  # tombstone (clean) or still personal (dirty)
        elif model in dirty:
            rows.append((ALPHA, S_ID, None))  # a fact row that still links to the subject
        layer, table = _gold_location(model)
        local = tmp / f"gold_{namespace}_{model}"
        write_delta_table(local, _gold_columns(model, rows))
        upload_table(local, layer, namespace, table)


HARD_TIMEOUT_EXIT = 124


def _run(args: list[str]) -> str:
    """``run`` for the idempotent setup jobs; one retry when the host timeout killed the driver.

    Exit 124 means the wrapper stopped a hung driver (cluster contention); the jobs of the setup
    (gates, Silver, reconcile, Bronze) are idempotent, so a second attempt is safe.
    """
    try:
        return run(args)
    except AssertionError as exc:
        if f"exit {HARD_TIMEOUT_EXIT};" not in str(exc):
            raise
        return run(args)


@pytest.fixture(scope="module")
def env(  # noqa: PLR0915 (one linear scenario)
    bootstrap_servers: str, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Erasure]:
    namespace = f"it_{uuid.uuid4().hex[:8]}"
    tmp = tmp_path_factory.mktemp("erasure")
    e = Erasure(namespace, tmp)

    # ---- build the lake -------------------------------------------------------------------
    with temp_topics(bootstrap_servers, "er_cdc", "er_click") as (cdc_topic, click_topic):
        produce(
            bootstrap_servers,
            [
                _cdc(cdc_topic, ALPHA, S_ID, 1, 1, P_S),
                _cdc(cdc_topic, ALPHA, S_ID, 2, 2, P_S, "U"),
                _cdc(cdc_topic, ALPHA, OTHER_ID, 1, 3, P_OTHER),
                _cdc(cdc_topic, BETA, S_ID, 1, 4, P_BETA),
                _cdc(cdc_topic, BETA, S_ID, 2, 5, P_BETA, "U"),
                _cdc(cdc_topic, ALPHA, NEAR_ID, 1, 6, P_NEAR),
                _cdc(cdc_topic, ALPHA, S_ID, 3, 7, P_S, "U", bad_phone=True),
                _cdc(cdc_topic, ALPHA, OTHER_ID, 2, 8, P_OTHER, "U", bad_phone=True),
                _cdc(cdc_topic, BETA, S_ID, 3, 9, P_BETA, "U", bad_phone=True),
                _click(click_topic, ALPHA, 1, S_ID),
                _click(click_topic, ALPHA, 2, S_ID),
                _click(click_topic, ALPHA, 3, S_ID, null_session=True),
                _click(click_topic, ALPHA, 4, OTHER_ID),
                _click(click_topic, BETA, 5, S_ID),
                _click(click_topic, ALPHA, 6, NEAR_ID),
                _click(click_topic, ALPHA, 7, PREFIX_ID),
                _raw_click(click_topic, ALPHA, "m1", MALFORMED_UNATTRIBUTABLE.encode()),
                _raw_click(click_topic, ALPHA, "m2", MALFORMED_ATTRIBUTABLE.encode()),
                _raw_click(click_topic, ALPHA, "u1", INVALID_UTF8),
            ],
        )
        land(tmp / "stage", namespace, _landing())
        _run(
            [
                "bronze_stream",
                "--namespace",
                namespace,
                "--cdc-topic",
                cdc_topic,
                "--clickstream-topic",
                click_topic,
                "--max-offsets-per-trigger",
                "1000",
            ]
        )
        _run(["bronze_batch", "--namespace", namespace])
        gate_args = ["dlq_gate", "--namespace", namespace]
        for table in GATE_TABLES:
            gate_args += ["--table", table]
        _run(gate_args)
        _run(["silver_customers", "--namespace", namespace])
        _run(["silver_customers_history", "--namespace", namespace])
        _run(["silver_clickstream", "--namespace", namespace])
        _run(["silver_orders", "--namespace", namespace])
        e.reconcile_before = dict(metrics(_run(["reconcile", "--namespace", namespace]))["totals"])

        e.before, e.dirs_before = _snap(e, "before")

        # ---- refusals and dry run: nothing may change -----------------------------------
        e.v0 = _versions(namespace)
        bad: dict[str, list[str]] = {
            "empty_brand": _args(namespace, REQUEST, apply=True, confirm=True, brand=" "),
            "empty_customer": _args(namespace, REQUEST, apply=True, confirm=True, customer=" "),
            "end_of_quote_in_id": _args(
                namespace, REQUEST, apply=True, confirm=True, customer=S_ID + "\\E.*"
            ),
            "apply_without_confirmation": _args(namespace, REQUEST, apply=True),
            "bad_request_id": _args(namespace, "bad id;", apply=True, confirm=True),
            "bad_operator": _args(namespace, REQUEST, apply=True, confirm=True, operator="a b"),
        }
        for name, args in bad.items():
            e.refusals[name] = _erasure(args)
        e.dry = _erasure(_args(namespace, "REQ-DRY"))
        e.v_dry = _versions(namespace)
        e.ops_before_apply = _names_ops(namespace)

        # ---- apply: concurrent writer, crash between commit and log, resume ---------------
        apply_args = {"apply": True, "confirm": True}
        e.bump = _erasure(
            _args(
                namespace,
                REQUEST,
                **apply_args,
                extra=("--fault-bump-version-before-table", str(BUMP_TABLE)),
            )
        )
        e.hooks = e.bump.code != HOOK_UNSUPPORTED
        if e.hooks:
            e.v_bump = _versions(namespace)
            e.log_bump = _log(e, "log_bump")
            e.crash = _erasure(
                _args(
                    namespace,
                    REQUEST,
                    **apply_args,
                    extra=("--fault-crash-after-commit-table", str(BUMP_TABLE)),
                )
            )
            e.v_crash = _versions(namespace)
            e.log_crash = _log(e, "log_crash")
        e.final = _erasure(_args(namespace, REQUEST, **apply_args))
        e.v_final = _versions(namespace)
        e.log_core = _log(e, "log_core")
        e.after, e.dirs_after = _snap(e, "after")
        e.subject_key = expected_subject_key(ALPHA, S_ID)

        # ---- re-runs --------------------------------------------------------------------
        e.rerun = _erasure(_args(namespace, REQUEST, **apply_args))
        e.v_rerun = _versions(namespace)
        e.log_rerun = _log(e, "log_rerun")
        e.rerun_new = _erasure(_args(namespace, REQUEST_NEW, **apply_args))
        e.v_new = _versions(namespace)
        e.log_new = _log(e, "log_new")

        # ---- the pipeline after the erasure ----------------------------------------------
        e.gate_out = _run(gate_args)
        e.gate = dict(metrics(e.gate_out)["tables"])
        e.reconcile_after = dict(metrics(_run(["reconcile", "--namespace", namespace]))["totals"])
        produce(bootstrap_servers, [_cdc(cdc_topic, ALPHA, NEW_ID, 1, 20, P_OTHER)])
        _run(
            [
                "bronze_stream",
                "--namespace",
                namespace,
                "--cdc-topic",
                cdc_topic,
                "--clickstream-topic",
                click_topic,
                "--max-offsets-per-trigger",
                "1000",
            ]
        )
        for job in (
            "silver_customers",
            "silver_customers_history",
            "silver_clickstream",
            "silver_orders",
        ):
            code, _out = submit(["--skip-build", job, "--namespace", namespace])
            e.restart_codes[job] = code
        for table in ("customers", "customers_history"):
            e.restart[table] = snapshot("silver", table, namespace, tmp, f"restart_{table}")

    # ---- Gold: seeded clean tables, then a dirty namespace -------------------------------
    _seed_gold(namespace, tmp, dirty=set())
    e.gold_clean = _erasure(_args(namespace, REQUEST, apply=True, phase="verify-gold"))
    e.log_gold = _log(e, "log_gold")
    e.log_all = e.log_gold
    dirty_ns = f"it_{uuid.uuid4().hex[:8]}"
    _seed_gold(dirty_ns, tmp, dirty={"dim_customers", "fct_sessions"})
    e.gold_dirty = _erasure(_args(dirty_ns, "REQ-DIRTY", apply=True, phase="verify-gold"))
    e.log_dirty = _log(e, "log_dirty", dirty_ns)
    yield e


def _names_ops(namespace: str) -> list[str]:
    from .pipeline_flow import s3_names

    return s3_names(f"ops/{namespace}")


def _by_table(log: list[Row], phase: str = "core") -> dict[str, Row]:
    rows = {r["table_name"]: r for r in log if r["phase"] == phase}
    assert len(rows) == len([r for r in log if r["phase"] == phase]), "two log rows for one table"
    return rows


def _full(layer: str, table: str) -> str:
    return f"{layer}.{table}"


def _result_tables(result: Result) -> dict[str, dict[str, Any]]:
    return {str(t["table"]).split(".")[-1]: t for t in metrics(result.out)["tables"]}


def _find_int(value: Any, key_part: str) -> list[int]:
    found: list[int] = []
    if isinstance(value, dict):
        for k, v in value.items():
            if key_part in str(k).lower() and isinstance(v, int):
                found.append(v)
            found += _find_int(v, key_part)
    elif isinstance(value, list):
        for v in value:
            found += _find_int(v, key_part)
    return found


# ---- the world itself is not vacuous ---------------------------------------------------------


def test_the_world_contains_the_subject_and_every_look_alike(env: Erasure) -> None:
    for layer, table in CORE:
        if table == "order_items":
            continue
        assert env.oracle(layer, table), f"no subject rows in {table}: the test would be vacuous"
    history = env.oracle("silver", "customers_history")
    assert len(history) >= 2  # more than one SCD2 version
    assert any(r["brand_id"] == BETA and r["customer_id"] == S_ID for r in env.before["customers"])
    assert any(r["customer_id"] == OTHER_ID for r in env.before["customers"])
    near = [r for r in env.before["raw_customers"] if raw_matches(r["_raw_value"], NEAR_ID)]
    assert near and all(not raw_matches(r["_raw_value"], S_ID) for r in near)
    assert any(S_ID in text_of([r]) for r in env.before["raw_clickstream"] if r["_parse_error"])
    assert any(r["_parse_error"] == "invalid_utf8" for r in env.before["raw_clickstream"])
    assert env.oracle("bronze", "raw_orders"), "the subject's orders were not ingested"


# ---- 1 dry run, 15 refusals ------------------------------------------------------------------


def test_dry_run_changes_nothing_and_reports_the_expected_counts(env: Erasure) -> None:
    assert env.dry is not None and env.dry.code == 0, env.dry.out[-1500:]
    assert env.v_dry == env.v0
    assert "erasure_log" not in env.ops_before_apply
    assert metrics(env.dry.out)["apply"] is False
    reported = _result_tables(env.dry)
    for layer, table in CORE:
        assert reported[table]["rows"] == len(env.oracle(layer, table)), table
        assert reported[table]["version_before"] == reported[table]["version_after"], table
    assert reported["raw_clickstream"]["unattributable_rows"] == 1
    landing = _find_int(metrics(env.dry.out), "landing")
    assert 1 in landing, f"landing-file count (1 orders file) not reported: {landing}"


def test_refusals_exit_non_zero_touch_nothing_and_never_log_the_id(env: Erasure) -> None:
    assert set(env.refusals) == {
        "empty_brand", "empty_customer", "end_of_quote_in_id",
        "apply_without_confirmation", "bad_request_id", "bad_operator",
    }  # fmt: skip
    for name, result in env.refusals.items():
        assert result.code != 0, name
        assert S_ID not in result.records, name
    assert env.v_dry == env.v0  # no commit by any refusal (same versions as before them)


# ---- 2-6 correctness of the redaction --------------------------------------------------------


def test_subject_absent_in_the_current_versions_of_all_eleven_tables(env: Erasure) -> None:
    assert env.final is not None and env.final.code == 0, env.final.out[-1500:]
    for _layer, table in CORE:
        rows = env.after[table]
        for row in rows:  # no customer link of the subject, not even in raw text or Kafka key
            if row.get("brand_id") != ALPHA:
                continue
            if table not in ("customers", "customers_history"):  # the tombstone key stays
                assert row.get("customer_id") != S_ID, (table, canon(row)[:200])
            assert not raw_matches(row.get("_raw_value"), S_ID), table
            key = row.get("_kafka_key")
            assert key is None or key != f"{ALPHA}:{S_ID}".encode(), table
        everything = text_of(rows)
        for needle in SUBJECT_PII:
            assert needle not in everything, (table, needle)
    # non-vacuity of the needles: the look-alikes' personal data is still there
    assert "Moonwhistle" in text_of(env.after["raw_customers"])
    assert "Brasswhistle" in text_of(env.after["raw_customers"])


def test_subject_rows_are_redacted_column_by_column(env: Erasure) -> None:
    personal = ["first_name", "last_name", "email_token", "phone_masked", "city"]
    for table in ("customers", "customers_history"):
        mine = [r for r in env.after[table] if r["brand_id"] == ALPHA and r["customer_id"] == S_ID]
        assert len(mine) == len(env.oracle("silver", table)) >= 1  # tombstone key remains
        for row in mine:
            assert all(row[c] is None for c in personal), (table, row)
        current = [r for r in mine if r.get("is_current", True)]
        assert current and all(r["is_deleted"] is True for r in current), table
    for table in BRONZE:
        erased = [r for r in env.after[table] if r["_raw_value"] == REDACTION_MARKER]
        assert len(erased) == len(env.oracle("bronze", table)), table
        for row in erased:
            assert row["customer_id"] is None, table
            assert row["brand_id"] == ALPHA  # never touched
    for row in env.after["raw_customers"]:
        if row["_raw_value"] == REDACTION_MARKER:
            for column in ("event_id", "first_name", "last_name", "email", "phone", "city"):
                assert row[column] is None, column
            assert row["_kafka_key"] == f"{ALPHA}:{REDACTION_MARKER}".encode()  # never NULL
    for table in ("orders", "clickstream"):
        keys = {_lineage_key(table, r) for r in env.oracle("silver", table)}
        redacted = [r for r in env.after[table] if _lineage_key(table, r) in keys]
        assert len(redacted) == len(keys) >= 1, table
        assert all(r["customer_id"] is None for r in redacted), table


def test_tenant_isolation_other_rows_are_byte_identical(env: Erasure) -> None:
    for layer, table in CORE:
        keys = {_lineage_key(table, r) for r in env.oracle(layer, table)}
        untouched_before = [r for r in env.before[table] if _lineage_key(table, r) not in keys]
        untouched_after = [r for r in env.after[table] if _lineage_key(table, r) not in keys]
        assert len(untouched_before) == len(env.before[table]) - len(keys), table
        assert multiset(untouched_before) == multiset(untouched_after), table
    beta = [r for r in env.after["customers"] if r["brand_id"] == BETA and r["customer_id"] == S_ID]
    assert beta and all(r["email_token"] and r["is_deleted"] is not True for r in beta)
    assert any(r["customer_id"] == OTHER_ID and r["email_token"] for r in env.after["customers"])
    assert "Moonwhistle" in text_of(env.after["raw_customers"])


def _lineage_key(table: str, row: Row) -> tuple[Any, ...]:
    """Identity of a row that survives redaction (the columns the erasure never rewrites)."""
    if table in DLQ_OF:
        return (row["brand_id"], row["_dlq_id"])
    if table in BRONZE:
        return (row["brand_id"], row["_source_ref"])
    pk = {
        "orders": ("order_id",),
        "order_items": ("order_id", "item_id"),
        "clickstream": ("event_id",),
        "customers": ("customer_id",),
        "customers_history": ("customer_id", "_cdc_sequence"),
    }[table]
    return (row["brand_id"], *(row.get(k) for k in pk))


def test_overmatch_negative_near_id_and_cross_tenant_rows_are_untouched(env: Erasure) -> None:
    for other_id, tables in (
        (NEAR_ID, ("raw_customers", "raw_clickstream", "raw_orders")),
        (PREFIX_ID, ("raw_clickstream",)),
    ):
        for table in tables:
            near_before = [r for r in env.before[table] if raw_matches(r["_raw_value"], other_id)]
            assert near_before, (table, other_id)  # not vacuous
            refs = {r["_source_ref"] for r in near_before}
            near_after = [r for r in env.after[table] if r["_source_ref"] in refs]
            assert multiset(near_after) == multiset(near_before), (table, other_id)
    prefix_refs = {
        r["_source_ref"]
        for r in env.before["raw_clickstream"]
        if raw_matches(r["_raw_value"], PREFIX_ID)
    }
    prefix_dlq = [r for r in env.after["dlq_clickstream"] if r["_bronze_ref"] in prefix_refs]
    assert prefix_dlq, "the look-alike with a prefix id must have its own DLQ row"
    assert all(r["_replay_status"] != "ERASED" for r in prefix_dlq)
    # the same id in the other brand: every BETA row identical on every table
    for _layer, table in CORE:
        before = [r for r in env.before[table] if r.get("brand_id") == BETA]
        after = [r for r in env.after[table] if r.get("brand_id") == BETA]
        assert multiset(before) == multiset(after), table


def test_unattributable_rows_are_untouched_and_counted(env: Erasure) -> None:
    def pick(rows: list[Row], predicate: Any) -> list[Row]:
        return [r for r in rows if predicate(r)]

    def unattributable(r: Row) -> bool:
        return r["_parse_error"] == "malformed_json" and MALFORMED_UNATTRIBUTABLE in (
            r["_raw_value"] or ""
        )

    def invalid(r: Row) -> bool:
        return r["_parse_error"] == "invalid_utf8" and r["brand_id"] == ALPHA

    for predicate in (unattributable, invalid):
        before = pick(env.before["raw_clickstream"], predicate)
        after = pick(env.after["raw_clickstream"], predicate)
        assert len(before) == 1 and multiset(before) == multiset(after)
    redacted = pick(
        env.after["raw_clickstream"],
        lambda r: r["_parse_error"] == "malformed_json" and r["_raw_value"] == REDACTION_MARKER,
    )
    assert (
        len(redacted) == 1
    )  # the truncated line with a complete customer_id field is attributable
    log = _by_table(env.log_core)
    assert log["bronze.raw_clickstream"]["unattributable_rows"] == 1
    for table in ("raw_customers", "raw_orders"):
        assert log[f"bronze.{table}"]["unattributable_rows"] == 0
    assert all(r["unattributable_rows"] == 0 for n, r in log.items() if not n.startswith("bronze."))


def test_counts_and_lineage_are_preserved(env: Erasure) -> None:
    for _layer, table in CORE:
        assert len(env.after[table]) == len(env.before[table]), table  # redaction, not deletion
        for column in (
            "_source_ref",
            "_bronze_ref",
            "_batch_id",
            "_bronze_batch_id",
            "_ingest_ts",
            "_dlq_id",
            "brand_id",
        ):
            before = sorted(repr(r.get(column)) for r in env.before[table])
            after = sorted(repr(r.get(column)) for r in env.after[table])
            assert before == after, (table, column)
    bronze_refs = {(r["brand_id"], r["_source_ref"]) for t in BRONZE for r in env.after[t]}
    for table in (
        *DLQ_OF,
        "orders",
        "clickstream",
        "order_items",
        "customers",
        "customers_history",
    ):
        for row in env.after[table]:
            ref = row.get("_bronze_ref")
            if ref is not None:
                assert (row["brand_id"], ref) in bronze_refs, (table, ref)
    for table in DLQ_OF:
        mine = {_lineage_key(table, r) for r in env.oracle("dead_letter", table)}
        erased = [r for r in env.after[table] if _lineage_key(table, r) in mine]
        assert erased and all(
            r["_retryable"] is False and r["_replay_status"] == "ERASED" and r["event_id"] is None
            for r in erased
        ), table


# ---- 9 erasure_log ---------------------------------------------------------------------------


def test_erasure_log_has_one_row_per_table_with_the_designed_statuses(env: Erasure) -> None:
    log = _by_table(env.log_core)
    assert set(log) == {_full(layer, t) for layer, t in CORE}
    assert len(env.log_core) == 11
    assert log["silver.order_items"]["status"] == "NOT_APPLICABLE"
    assert log["silver.order_items"]["rows_rewritten"] == 0
    for layer, table in CORE:
        row = log[_full(layer, table)]
        if table == "order_items":
            continue
        resumed = row["resumed_from_tag"] is True
        assert row["status"] in ("APPLIED", "NOOP"), (table, row["status"])
        if row["status"] == "APPLIED":
            assert row["delta_version_before"] < row["delta_version_after"], table
            expected = len(env.oracle(layer, table))
            assert row["rows_rewritten"] in ((expected, 0) if resumed else (expected,)), table
        else:
            assert resumed is False and row["rows_rewritten"] == 0, table
            assert row["delta_version_before"] == row["delta_version_after"], table
    for row in env.log_core:
        assert row["request_id"] == REQUEST and row["brand_id"] == ALPHA
        assert row["operator"] == OPERATOR and row["writers_confirmed"] is True
        assert row["executed_at"] is not None and row["phase"] == "core"
        assert row["unattributable_rows"] is not None


def test_erasure_log_subject_key_is_an_hmac_and_the_raw_id_is_nowhere(env: Erasure) -> None:
    keys = {r["subject_key"] for r in env.log_core}
    assert len(keys) == 1
    (key,) = keys
    plain = {
        hashlib.sha256(x.encode()).hexdigest()
        for x in (S_ID, f"{ALPHA}:{S_ID}", f"{ALPHA}|{S_ID}", f"erasure|{ALPHA}|{S_ID}")
    }
    assert len(key) == 64 and key != S_ID and key not in plain
    expected = env.subject_key
    if expected is None:
        pytest.skip(
            "subject_key could not be computed in the Spark container (no key / no python3)"
        )
    assert key == expected
    assert S_ID not in text_of(env.log_all) and S_ID not in text_of(env.log_core)


def test_the_customer_id_is_never_in_the_job_logs(env: Erasure) -> None:
    for result in (
        env.dry,
        env.bump,
        env.crash,
        env.final,
        env.rerun,
        env.rerun_new,
        env.gold_clean,
        env.gold_dirty,
        *env.refusals.values(),
    ):
        if result is not None:
            assert S_ID not in result.records
            assert not any(needle in result.records for needle in SUBJECT_PII)


# ---- 10 idempotence --------------------------------------------------------------------------


def test_rerun_with_the_same_request_id_is_idempotent(env: Erasure) -> None:
    assert env.rerun is not None and env.rerun.code == 0, env.rerun.out[-1500:]
    # Compared with the versions right after the apply, not with the current ones: the
    # fixture runs the pipeline (dlq_gate, bronze_stream, Silver) after the re-runs.
    assert env.v_final and env.v_rerun == env.v_final
    assert len(env.log_rerun) == len(env.log_core) == 11  # no new rows
    assert multiset(env.log_rerun) == multiset(env.log_core)
    for _layer, table in CORE:  # versions did not move relative to the post-apply snapshots
        assert env.v_rerun[table] == local_version(env.dirs_after[table]), table


def test_rerun_with_a_new_request_id_is_all_noop(env: Erasure) -> None:
    assert env.rerun_new is not None and env.rerun_new.code == 0, env.rerun_new.out[-1500:]
    assert env.v_new == env.v_rerun  # no commit on any table
    new_rows = [r for r in env.log_new if r["request_id"] == REQUEST_NEW]
    assert len(new_rows) == 11
    for row in new_rows:
        expected = "NOT_APPLICABLE" if row["table_name"] == "silver.order_items" else "NOOP"
        assert row["status"] == expected, row["table_name"]
        assert row["rows_rewritten"] == 0
        assert row["delta_version_before"] == row["delta_version_after"]
    assert len([r for r in env.log_new if r["request_id"] == REQUEST]) == 11


# ---- 11 / 12 fault scenarios -----------------------------------------------------------------


def test_version_fence_fails_on_a_concurrent_commit_and_the_rerun_succeeds(env: Erasure) -> None:
    if not env.hooks:
        pytest.skip("job has no --fault-bump-version-before-table hook (exit 2)")
    assert env.bump is not None and env.bump.code != 0
    assert "concurrent writer detected" in env.bump.out
    done = {r["table_name"] for r in env.log_bump}
    assert done == {
        _full(layer, t) for layer, t in CORE[: BUMP_TABLE - 1]
    }  # stopped before table 9
    assert env.v_bump["raw_customers"] > env.v0["raw_customers"]  # the simulated writer's commit
    assert env.final is not None and env.final.code == 0  # the re-run (same request id) succeeded
    assert len(env.log_core) == 11


def test_commit_tag_resume_after_a_crash_between_commit_and_log(env: Erasure) -> None:
    if not env.hooks:
        pytest.skip("job has no --fault-crash-after-commit-table hook (exit 2)")
    assert env.crash is not None and env.crash.code != 0
    assert {r["table_name"] for r in env.log_crash} == {r["table_name"] for r in env.log_bump}
    assert env.v_crash["raw_customers"] == env.v_bump["raw_customers"] + 1  # committed, not logged
    log = _by_table(env.log_core)
    row = log["bronze.raw_customers"]
    if row["status"] == "NOOP" and row["resumed_from_tag"] is False:
        pytest.skip("commit tag (userMetadata) not honoured by this Delta image: documented gap")
    assert row["resumed_from_tag"] is True and row["status"] == "APPLIED"
    assert row["delta_version_before"] < row["delta_version_after"]
    assert [n for n, r in log.items() if r["resumed_from_tag"]] == ["bronze.raw_customers"]
    assert len(env.log_core) == 11
    assert env.v_crash["raw_customers"] == local_version(
        env.dirs_after["raw_customers"]
    )  # no 2nd UPDATE


# ---- 7 / 8 the pipeline after the erasure ----------------------------------------------------


def test_dlq_gate_after_erasure_inserts_nothing_and_counts_erased_rows(env: Erasure) -> None:
    for table in ("raw_customers", "raw_clickstream", "raw_orders"):
        record = env.gate[table]
        assert record["dlq_inserted"] == 0, table
        erased = [r for r in env.after[table] if r["_raw_value"] == REDACTION_MARKER]
        assert record["erased_rows"] == len(erased) > 0, table
        assert record["rows_read"] == (
            record["parse_errors"]
            + record["valid_rows"]
            + record["rejected_rows"]
            + record["rejected_duplicates"]
            + record["erased_rows"]
        ), table
        dlq = DLQ_OF_BRONZE[table]
        assert record["dlq_rows_after"] == record["dlq_rows_before"] == len(env.after[dlq]), table
    assert env.gate["raw_products"]["erased_rows"] == 0


DLQ_OF_BRONZE = {b: d for d, b in DLQ_OF.items()}


def test_reconcile_equation_is_unchanged_by_the_erasure(env: Erasure) -> None:
    assert env.reconcile_before and env.reconcile_before == env.reconcile_after


def test_silver_streams_continue_after_the_update_commits_and_do_not_reintroduce_the_subject(
    env: Erasure,
) -> None:
    assert env.restart_codes == dict.fromkeys(env.restart_codes, 0) and len(env.restart_codes) == 4
    customers = env.restart["customers"]
    assert any(r["customer_id"] == NEW_ID and r["brand_id"] == ALPHA for r in customers)  # new data
    for table in ("customers", "customers_history"):
        mine = [
            r for r in env.restart[table] if r["brand_id"] == ALPHA and r["customer_id"] == S_ID
        ]
        assert mine, table
        for row in mine:
            assert all(row[c] is None for c in ("first_name", "last_name", "email_token", "city"))
        assert not any(n in text_of(env.restart[table]) for n in SUBJECT_PII), table


# ---- 13 Gold ---------------------------------------------------------------------------------


def test_verify_gold_clean_seed_is_verified_clean_and_only_the_brand_is_checked(
    env: Erasure,
) -> None:
    assert env.gold_clean is not None and env.gold_clean.code == 0, env.gold_clean.out[-1500:]
    gold = _by_table(env.log_gold, "verify-gold")
    # the namespace's log also holds the 11 + 11 core rows of REQUEST and REQUEST_NEW
    assert len(gold) == 7 and len(env.log_gold) == len(env.log_new) + 7
    assert {n.split(".")[-1] for n in gold} == set(GOLD_MODELS)
    assert {r["status"] for r in gold.values()} == {"VERIFIED_CLEAN"}  # BETA/other rows ignored
    assert all(r["rows_rewritten"] == 0 for r in gold.values())


def test_verify_gold_dirty_seed_fails_exactly_the_dirty_models(env: Erasure) -> None:
    assert env.gold_dirty is not None and env.gold_dirty.code != 0
    gold = _by_table(env.log_dirty, "verify-gold")
    assert len(gold) == 7
    failed = {n.split(".")[-1] for n, r in gold.items() if r["status"] == "FAILED"}
    assert failed == {"dim_customers", "fct_sessions"}
    assert {r["status"] for n, r in gold.items() if n.split(".")[-1] not in failed} == {
        "VERIFIED_CLEAN"
    }
    assert S_ID not in env.gold_dirty.records


# ---- 14 time travel (documents the caveat) --------------------------------------------------


@pytest.mark.parametrize(("layer", "table"), [("silver", "customers"), ("bronze", "raw_customers")])
def test_time_travel_to_version_before_still_returns_the_subject(
    env: Erasure, layer: str, table: str
) -> None:
    """CAVEAT, asserted on purpose: erasure rewrites the *current* version only.

    ``VERSION AS OF version_before`` still holds the subject until old files are vacuumed after
    the retention window (7 days); VACUUM is file hygiene, not proof of erasure (runbook 4).
    """
    row = _by_table(env.log_core)[_full(layer, table)]
    old = rows_as_of(env.dirs_after[table], int(row["delta_version_before"]))
    assert any(r["customer_id"] == S_ID and r["brand_id"] == ALPHA for r in old)
    assert "Quillfeather" in text_of(old)
    assert "Quillfeather" not in text_of(
        rows_as_of(env.dirs_after[table], int(row["delta_version_after"]))
    )


def test_the_jobs_own_delta_commits_do_not_contain_the_subject(env: Erasure) -> None:
    """Delta stores the MERGE condition in ``_delta_log``: no id, pattern or personal value there."""
    log = _by_table(env.log_core)
    checked = 0
    for layer, table in CORE:
        row = log[_full(layer, table)]
        if row["status"] != "APPLIED":
            continue
        for version in range(
            int(row["delta_version_before"]) + 1, int(row["delta_version_after"]) + 1
        ):
            commit = env.dirs_after[table] / "_delta_log" / f"{version:020d}.json"
            text = commit.read_text(encoding="utf-8")
            assert S_ID not in text, (table, version)
            # The MERGE condition names the source column (``raw_pattern#2`` in the resolved
            # plan); the pattern value (``\\Q<id>\\E``) must never appear.
            assert "\\Q" not in text and "\\E" not in text, (table, version)
            assert not any(needle in text for needle in SUBJECT_PII), (table, version)
            checked += 1
    assert checked >= 10  # every core table but order_items (and possibly a NOOP) was committed
