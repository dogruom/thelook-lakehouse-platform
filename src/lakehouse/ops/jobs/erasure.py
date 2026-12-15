"""Audited privacy erasure job (``docs/runbooks/privacy-erasure.md``, W6.D31).

``python scripts/submit_job.py erasure --request-id R --brand-id B --operator O
(--customer-id C | --customer-id-env VAR) [--phase core|verify-gold] [--apply
--confirm-writers-stopped] [--namespace N]``

Default is a dry run: counts only, nothing is written, no log row. ``--apply`` redacts the subject
in place (Delta ``UPDATE`` / ``MERGE``) in 11 core tables in a fixed order and appends one row per
table to ``ops.erasure_log``; each commit is tagged ``erasure:<request_id>`` through
``spark.databricks.delta.commitInfo.userMetadata`` so an interrupted run resumes from
``DESCRIBE HISTORY``. ``--phase verify-gold`` (after ``dbt build --full-refresh`` of the Gold
models) only reads and logs ``VERIFIED_CLEAN`` / ``FAILED`` per model.

Test-only hidden flags (need ``--namespace``): ``--fault-bump-version-before-table N`` commits a
property change to plan table N (1-based) just before its turn, so the version fence trips;
``--fault-crash-after-commit-table N`` aborts after table N's UPDATE/MERGE commit and before its
log row, so a re-run resumes from the commit tag.

Writers must be stopped (``--confirm-writers-stopped``); a version fence per table fails the run
when something else committed to a table that was not erased yet. Logs carry table names and counts
only: never the customer id, payload or ``_raw_value``. Spark error text can contain the SQL
(including the id), so failures are re-raised with the exception type only.

Old Delta versions, Kafka topics, landing files and external copies persist; ``VACUUM`` is not
erasure and is never run here.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from lakehouse.common.jobs import SparkJob
from lakehouse.common.logging import get_logger
from lakehouse.common.pii import load_pii_key
from lakehouse.common.tables import CATALOG_TABLES, ResolvedTable, TableSpec, resolve
from lakehouse.ops.erasure import (
    GOLD_DIMENSIONS,
    GOLD_PII_COLUMNS,
    GOLD_TABLES,
    SUBJECT_REFS_PREFIX,
    SUBJECT_VIEW,
    ErasureRequestError,
    Subject,
    TableAction,
    build_plan,
    erasure_log_schema,
    pending_condition,
    raw_pattern,
    subject_key,
    unattributable_group,
    validate_request,
)


if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from pyspark.sql import Row, SparkSession

    from lakehouse.common.jobs import JobContext

_log = get_logger(__name__)

TAG_CONF = "spark.databricks.delta.commitInfo.userMetadata"
TAG_PREFIX = "erasure:"
HISTORY_LIMIT = 20
LOG_TABLE = TableSpec("ops", "ops", "erasure_log")
NO_VERSION = -1
CAVEATS = (
    "subject records rewritten in current table versions; old Delta versions (time travel), Kafka "
    "topics, landing files and external copies persist until handled; VACUUM is not erasure"
)


class ErasureError(RuntimeError):
    """The erasure run failed. Messages never contain the customer id."""


def _install_safe_errors(parser: argparse.ArgumentParser) -> None:
    """Usage errors name the argument only: argparse would echo rejected values (the id)."""

    def error(message: str) -> Any:
        match = re.match(r"argument ([^:]+):", message)
        which = match.group(1) if match else "arguments"
        parser.print_usage(sys.stderr)
        sys.stderr.write(f"{parser.prog}: error: invalid or missing value for {which}\n")
        raise SystemExit(2)

    parser.error = error  # type: ignore[method-assign]


# ---- Delta helpers (SQL on the table location) --------------------------------------------------


def _ref(table: ResolvedTable) -> str:
    return f"delta.`{table.location}`"


def _exists(spark: SparkSession, table: ResolvedTable) -> bool:
    from delta.tables import DeltaTable

    return bool(DeltaTable.isDeltaTable(spark, table.location))


def _history(spark: SparkSession, ref: str, limit: int = HISTORY_LIMIT) -> list[Row]:
    rows: list[Row] = spark.sql(f"DESCRIBE HISTORY {ref} LIMIT {limit}").collect()
    return rows


def _version(spark: SparkSession, ref: str) -> int:
    rows = _history(spark, ref, 1)
    return int(rows[0]["version"]) if rows else NO_VERSION


def _commit_rows(row: Row) -> int:
    metrics = row["operationMetrics"] or {}
    for name in ("numUpdatedRows", "numTargetRowsUpdated"):
        if name in metrics:
            return int(metrics[name])
    return 0


def _tagged_commit(rows: Sequence[Row], tag: str) -> Row | None:
    for row in rows:  # newest first
        if row["userMetadata"] == tag and row["operation"] in {"UPDATE", "MERGE"}:
            return row
    return None


def _safe(action: str, fn: Callable[..., Any], *args: Any) -> Any:
    """Run ``fn``; re-raise failures without the (SQL carrying) original message."""
    try:
        return fn(*args)
    except (ErasureError, ErasureRequestError):
        raise
    except Exception as exc:
        raise ErasureError(f"{action} failed: {type(exc).__name__}") from None


# ---- the job ------------------------------------------------------------------------------------


class ErasureJob(SparkJob):
    """Redact one data subject in Bronze/DLQ/Silver, or verify Gold after a dbt rebuild."""

    name = "erasure"

    def add_arguments(self, parser: argparse.ArgumentParser) -> None:
        _install_safe_errors(parser)
        parser.add_argument("--request-id", default=None)
        parser.add_argument("--brand-id", default=None)
        parser.add_argument("--operator", default=None)
        parser.add_argument("--customer-id", default=None, help="the subject (prefer -env)")
        parser.add_argument(
            "--customer-id-env", default=None, help="name of an env var holding the subject id"
        )
        parser.add_argument("--phase", choices=("core", "verify-gold"), default="core")
        parser.add_argument("--apply", action="store_true", help="write (default: dry run)")
        parser.add_argument("--confirm-writers-stopped", action="store_true")
        parser.add_argument("--namespace", default=None, help="optional single path segment")
        # Test-only fault injection (hidden; refused without --namespace). Host environment
        # variables do not reach the Spark container, hence flags.
        parser.add_argument(
            "--fault-bump-version-before-table",
            type=int,
            default=None,
            help=argparse.SUPPRESS,
        )
        parser.add_argument(
            "--fault-crash-after-commit-table",
            type=int,
            default=None,
            help=argparse.SUPPRESS,
        )

    # -- request ---------------------------------------------------------------------------------

    @staticmethod
    def _subject(args: argparse.Namespace) -> Subject:
        if (args.customer_id is None) == (args.customer_id_env is None):
            raise ErasureRequestError("exactly one of --customer-id / --customer-id-env is needed")
        customer = args.customer_id
        if args.customer_id_env is not None:
            customer = os.environ.get(args.customer_id_env)
            if customer is None:
                raise ErasureRequestError("the --customer-id-env variable is not set")
        return Subject(args.brand_id or "", customer or "")

    def run(
        self, spark: SparkSession, args: argparse.Namespace, ctx: JobContext
    ) -> Mapping[str, Any]:
        subject = self._subject(args)
        request_id, operator = args.request_id or "", args.operator or ""
        validate_request(request_id, subject, operator)
        phase = args.phase
        apply = bool(args.apply)
        if apply and phase == "core" and not args.confirm_writers_stopped:
            raise ErasureRequestError("--apply needs --confirm-writers-stopped")
        if (
            args.fault_bump_version_before_table is not None
            or args.fault_crash_after_commit_table is not None
        ) and not args.namespace:
            raise ErasureRequestError("the fault flags need --namespace (tests only)")
        pii_key = load_pii_key()  # fails loudly before any read
        run = _Run(
            spark=spark,
            ctx=ctx,
            subject=subject,
            request_id=request_id,
            operator=operator,
            namespace=args.namespace,
            apply=apply,
            writers_confirmed=bool(args.confirm_writers_stopped),
            subject_key=subject_key(pii_key, subject),
            fault_bump=args.fault_bump_version_before_table,
            fault_crash=args.fault_crash_after_commit_table,
        )
        result = run.core() if phase == "core" else run.verify_gold()
        _log.info("erasure.done", request_id=request_id, phase=phase, apply=apply, caveats=CAVEATS)
        return result


class _Run:
    """One erasure run: state shared by the steps (log rows, versions, hooks)."""

    def __init__(
        self,
        *,
        spark: SparkSession,
        ctx: JobContext,
        subject: Subject,
        request_id: str,
        operator: str,
        namespace: str | None,
        apply: bool,
        writers_confirmed: bool,
        subject_key: str,
        fault_bump: int | None = None,
        fault_crash: int | None = None,
    ) -> None:
        self.fault_bump = fault_bump
        self.fault_crash = fault_crash
        self.spark = spark
        self.settings = ctx.settings
        self.subject = subject
        self.request_id = request_id
        self.operator = operator
        self.namespace = namespace
        self.apply = apply
        self.writers_confirmed = writers_confirmed
        self.subject_key = subject_key
        self.tag = f"{TAG_PREFIX}{request_id}"
        ns = [namespace] if namespace else []
        self.log_location = self.settings.layer_uri("ops", *ns, LOG_TABLE.name)

    # -- table addressing ------------------------------------------------------------------------

    def _resolve(self, action: TableAction) -> ResolvedTable:
        if action.phase == "verify-gold":
            spec = GOLD_TABLES[action.table]
        else:
            spec = CATALOG_TABLES[action.table]
        return resolve(self.settings, spec, self.namespace)

    # -- erasure_log -----------------------------------------------------------------------------

    def _logged(self) -> dict[str, Row]:
        from delta.tables import DeltaTable
        from pyspark.sql import functions as F

        if not DeltaTable.isDeltaTable(self.spark, self.log_location):
            return {}
        rows = (
            self.spark.read.format("delta")
            .load(self.log_location)
            .where(F.col("request_id") == self.request_id)
            .collect()
        )
        if any(
            r["subject_key"] != self.subject_key or r["brand_id"] != self.subject.brand_id
            for r in rows
        ):
            raise ErasureRequestError("request_id was used for a different subject")
        return {str(r["table_name"]): r for r in rows}

    def _append_log(self, action: TableAction, entry: dict[str, Any]) -> None:
        row = (
            self.request_id,
            self.subject.brand_id,
            self.subject_key,
            action.table_name,
            action.phase,
            int(entry["rows"]),
            int(entry["unattributable_rows"]),
            int(entry["version_before"]),
            int(entry["version_after"]),
            str(entry["status"]),
            bool(entry["resumed_from_tag"]),
            self.writers_confirmed,
            self.operator,
            datetime.now(UTC),
        )
        df = self.spark.createDataFrame([row], erasure_log_schema())
        df.write.format("delta").mode("append").save(self.log_location)

    @staticmethod
    def _entry_from_log(action: TableAction, row: Row) -> dict[str, Any]:
        return {
            "table": action.table_name,
            "rows": int(row["rows_rewritten"]),
            "unattributable_rows": int(row["unattributable_rows"]),
            "version_before": int(row["delta_version_before"]),
            "version_after": int(row["delta_version_after"]),
            "status": str(row["status"]),
            "resumed_from_tag": bool(row["resumed_from_tag"]),
        }

    @staticmethod
    def _entry(
        action: TableAction,
        *,
        rows: int = 0,
        unattributable: int = 0,
        before: int = NO_VERSION,
        after: int = NO_VERSION,
        status: str,
        resumed: bool = False,
    ) -> dict[str, Any]:
        return {
            "table": action.table_name,
            "rows": rows,
            "unattributable_rows": unattributable,
            "version_before": before,
            "version_after": after,
            "status": status,
            "resumed_from_tag": resumed,
        }

    # -- core phase ------------------------------------------------------------------------------

    def core(self) -> dict[str, Any]:
        plan = build_plan(self.subject, "core")
        self._register_subject()
        tables = {a.table_name: self._resolve(a) for a in plan}
        existing = {name: _exists(self.spark, t) for name, t in tables.items()}
        logged = self._logged() if self.apply else {}
        versions0 = (
            {n: _version(self.spark, _ref(tables[n])) for n, ok in existing.items() if ok}
            if self.apply
            else {}
        )
        bronze_predicates = {a.table: a.predicate for a in plan if a.layer == "bronze"}
        results: list[dict[str, Any]] = []
        landing_files = 0
        for index, action in enumerate(plan, start=1):
            name = action.table_name
            if name in logged:
                results.append(self._entry_from_log(action, logged[name]))
                continue
            if self.apply and self.fault_bump == index:
                self._bump(action, tables[name], existing[name])
            if action.kind == "dlq_merge" and action.refs_from:
                self._refs_view(tables, action.refs_from, bronze_predicates)
            entry = _safe(name, self._process, action, tables[name], existing[name], versions0)
            if action.layer == "bronze" and action.table == "raw_orders":
                landing_files = _safe("landing count", self._landing_files, tables[name], action)
            results.append(entry)
            _log.info(
                "erasure.table",
                table=name,
                apply=self.apply,
                rows=entry["rows"],
                unattributable_rows=entry["unattributable_rows"],
                status=entry["status"],
                resumed=entry["resumed_from_tag"],
            )
            if self.apply:
                if self.fault_crash == index:
                    raise ErasureError(f"fault injected after table {index}")
                self._append_log(action, entry)
        if self.apply:
            self._final_check(plan, tables, existing, versions0, results)
        return {
            "request_id": self.request_id,
            "phase": "core",
            "apply": self.apply,
            "tables": results,
            "landing_files": landing_files,
        }

    def _refs_view(
        self, tables: Mapping[str, ResolvedTable], bronze: str, predicates: Mapping[str, str | None]
    ) -> None:
        source = tables[f"bronze.{bronze}"]
        if not _exists(self.spark, source):
            self.spark.sql(
                "SELECT '' AS brand_id, '' AS _source_ref WHERE 1 = 0"
            ).createOrReplaceTempView(f"{SUBJECT_REFS_PREFIX}{bronze}")
            return
        sql = (
            "SELECT DISTINCT t.brand_id AS brand_id, t._source_ref AS _source_ref "
            f"FROM {_ref(source)} AS t JOIN {SUBJECT_VIEW} AS s ON {predicates[bronze]}"
        )
        self.spark.sql(sql).createOrReplaceTempView(f"{SUBJECT_REFS_PREFIX}{bronze}")

    def _landing_files(self, bronze: ResolvedTable, action: TableAction) -> int:
        if not _exists(self.spark, bronze):
            return 0
        sql = (
            "SELECT count(DISTINCT split(t._source_ref, '#')[0]) AS n "
            f"FROM {_ref(bronze)} AS t JOIN {SUBJECT_VIEW} AS s ON {action.predicate}"
        )
        row = self.spark.sql(sql).first()
        return int(row["n"]) if row is not None else 0

    def _unattributable(self, table: ResolvedTable) -> int:
        sql = f"SELECT count(*) AS n FROM {_ref(table)} WHERE {unattributable_group(self.subject)}"
        row = self.spark.sql(sql).first()
        return int(row["n"]) if row is not None else 0

    def _process(
        self,
        action: TableAction,
        table: ResolvedTable,
        exists: bool,
        versions0: Mapping[str, int],
    ) -> dict[str, Any]:
        if action.kind == "not_applicable":
            version = _version(self.spark, _ref(table)) if exists else NO_VERSION
            return self._entry(action, before=version, after=version, status="NOT_APPLICABLE")
        if not exists:
            return self._entry(action, status="NOOP")
        ref = _ref(table)
        unattributable = self._unattributable(table) if action.layer == "bronze" else 0
        if not self.apply:
            version = _version(self.spark, ref)
            return self._entry(
                action,
                rows=self._pending(action, ref),
                unattributable=unattributable,
                before=version,
                after=version,
                status="DRY_RUN",
            )
        name = action.table_name
        tagged = _tagged_commit(_history(self.spark, ref), self.tag)
        if tagged is not None:
            after = int(tagged["version"])
            return self._entry(
                action,
                rows=_commit_rows(tagged),
                unattributable=unattributable,
                before=after - 1,
                after=after,
                status="APPLIED",
                resumed=True,
            )
        before = _version(self.spark, ref)
        if before != versions0[name]:
            raise ErasureError(f"{name}: concurrent writer detected, re-run")
        if self._pending(action, ref) == 0:  # already redacted: no MERGE, no commit
            return self._entry(
                action, unattributable=unattributable, before=before, after=before, status="NOOP"
            )
        self.spark.conf.set(TAG_CONF, self.tag)
        try:
            self.spark.sql(self._statement(action, ref))
        finally:
            self.spark.conf.unset(TAG_CONF)
        after = _version(self.spark, ref)
        rows = 0
        if after != before:
            latest = _history(self.spark, ref, after - before)
            commit = _tagged_commit(latest, self.tag)
            if after != before + 1 or commit is None:
                raise ErasureError(f"{name}: foreign commit detected during the update")
            rows = _commit_rows(commit)
        return self._entry(
            action,
            rows=rows,
            unattributable=unattributable,
            before=before,
            after=after,
            status="APPLIED" if after != before else "NOOP",
        )

    def _pending(self, action: TableAction, ref: str) -> int:
        """Matched rows that the MERGE would still change (the dry-run count)."""
        row = self.spark.sql(
            f"SELECT count(*) AS n FROM {ref} AS t JOIN {self._source(action)} AS s "
            f"ON {action.predicate} WHERE {pending_condition(action)}"
        ).first()
        return int(row["n"]) if row is not None else 0

    @staticmethod
    def _source(action: TableAction) -> str:
        """The MERGE source view: subject refs of a Bronze table (DLQ) or the one-row subject."""
        return f"{SUBJECT_REFS_PREFIX}{action.refs_from}" if action.refs_from else SUBJECT_VIEW

    def _statement(self, action: TableAction, ref: str) -> str:
        """MERGE whose condition and SET refer only to ``t.*`` / ``s.*`` (no subject literal)."""
        sets = ", ".join(f"t.{col} = {expr}" for col, expr in action.set_clause.items())
        return (
            f"MERGE INTO {ref} AS t USING {self._source(action)} AS s ON {action.predicate} "
            f"WHEN MATCHED AND ({pending_condition(action)}) THEN UPDATE SET {sets}"
        )

    def _register_subject(self) -> None:
        """One-row temp view with the subject's values; they never appear in a SQL string."""
        row = (
            self.subject.brand_id,
            self.subject.customer_id,
            raw_pattern(self.subject.customer_id),
            bytearray(f"{self.subject.brand_id}:{self.subject.customer_id}".encode()),
        )
        schema = "brand_id string, customer_id string, raw_pattern string, kafka_key binary"
        self.spark.createDataFrame([row], schema).createOrReplaceTempView(SUBJECT_VIEW)

    def _final_check(
        self,
        plan: Sequence[TableAction],
        tables: Mapping[str, ResolvedTable],
        existing: Mapping[str, bool],
        versions0: Mapping[str, int],
        results: Sequence[dict[str, Any]],
    ) -> None:
        """Bronze and Silver versions moved only through this job's tagged commits."""
        for action, entry in zip(plan, results, strict=True):
            name = action.table_name
            if not existing[name] or action.kind == "not_applicable" or name not in versions0:
                continue
            if _version(self.spark, _ref(tables[name])) != entry["version_after"]:
                raise ErasureError(f"{name}: foreign commit detected after the update")

    # -- test hooks (only with --namespace) ------------------------------------------------------

    def _bump(self, action: TableAction, table: ResolvedTable, exists: bool) -> None:
        """Test hook: a commit that changes no row, simulating a concurrent writer."""
        if exists and action.kind != "not_applicable":
            self.spark.sql(
                f"ALTER TABLE {_ref(table)} SET TBLPROPERTIES ('lakehouse.erasure_fence_test' = '1')"
            )

    # -- verify-gold -----------------------------------------------------------------------------

    def verify_gold(self) -> dict[str, Any]:
        plan = build_plan(self.subject, "verify-gold")
        logged = self._logged() if self.apply else {}
        results: list[dict[str, Any]] = []
        for action in plan:
            if action.table_name in logged:
                results.append(self._entry_from_log(action, logged[action.table_name]))
                continue
            entry = _safe(action.table_name, self._check_gold, action)
            results.append(entry)
            _log.info(
                "erasure.gold",
                table=action.table_name,
                apply=self.apply,
                dirty_rows=entry["rows"],
                status=entry["status"],
            )
            if self.apply:
                self._append_log(action, {**entry, "rows": 0})
        failed = [e["table"] for e in results if e["status"] == "FAILED"]
        if failed:
            raise ErasureError(f"Gold verification FAILED for: {', '.join(failed)}")
        return {
            "request_id": self.request_id,
            "phase": "verify-gold",
            "apply": self.apply,
            "tables": results,
        }

    def _check_gold(self, action: TableAction) -> dict[str, Any]:
        table = self._resolve(action)
        ref = table.name or _ref(table)
        if table.name is not None:
            exists = bool(self.spark.catalog.tableExists(table.name))
        else:
            exists = _exists(self.spark, table)
        if not exists:
            return self._entry(action, status="FAILED")
        version = _version(self.spark, ref)
        df = self.spark.sql(f"SELECT * FROM {ref} WHERE {action.predicate}")
        if action.table in GOLD_DIMENSIONS:
            columns = [c for c in GOLD_PII_COLUMNS if c in df.columns]
            dirty = " OR ".join(f"{c} IS NOT NULL" for c in columns)
            dirty_rows = df.where(dirty).count() if columns else 0
        else:
            dirty_rows = df.count()
        return self._entry(
            action,
            rows=dirty_rows,
            before=version,
            after=version,
            status="FAILED" if dirty_rows else "VERIFIED_CLEAN",
        )


JOB = ErasureJob
