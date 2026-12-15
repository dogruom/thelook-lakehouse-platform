"""Erasure job CLI: refusals happen before any table is touched; the id is never echoed (W6.D31).

Interface: runbook section 2.2. The parser is built exactly as ``lakehouse.common.jobs.main`` does
(plain ``ArgumentParser`` + ``add_arguments``), so a custom ``error()`` hook installed by the job is
exercised. A refusal is either a ``SystemExit`` (argparse usage error) or an ``ErasureRequestError``
at the start of ``run``; in both cases a mock Spark session must have recorded no call.
"""

from __future__ import annotations

import argparse
from unittest.mock import MagicMock

import pytest

from lakehouse.common.jobs import JobContext
from lakehouse.common.pii import PII_KEY_ENV, PiiKeyError
from lakehouse.common.spark import SparkSettings
from lakehouse.ops.erasure import ErasureRequestError
from lakehouse.ops.jobs.erasure import JOB


SECRET_ID = "00000000-0000-4000-8000-00000000d00d"
ENV_VAR = "ERASURE_TEST_CUSTOMER_ID"
RUN_ID = "erasure_20261211T000000Z_abcdef01"
BASE = ["--request-id", "REQ-1", "--brand-id", "brand_alpha", "--operator", "op_1"]


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("LAKEHOUSE_ENV", "LAKEHOUSE_BUCKET", "LAKEHOUSE_CATALOG", "S3_ENDPOINT"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv(PII_KEY_ENV, "unit-test-key-" + "k" * 32)
    monkeypatch.delenv(ENV_VAR, raising=False)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="erasure")
    JOB().add_arguments(parser)
    return parser


def _ctx() -> JobContext:
    return JobContext("erasure", RUN_ID, SparkSettings(catalog="hive"))


def _refused(argv: list[str], capsys: pytest.CaptureFixture[str]) -> MagicMock:
    """Parse + run ``argv``; asserts a refusal, no Spark call and no id in any output."""
    spark = MagicMock(name="spark")
    caught: BaseException | None = None
    try:
        args = _parser().parse_args(argv)
        JOB().run(spark, args, _ctx())
    except (SystemExit, ErasureRequestError) as exc:
        caught = exc
    assert caught is not None, f"expected a refusal for {argv!r}"
    if isinstance(caught, SystemExit):
        assert caught.code not in (0, None)
    out = capsys.readouterr()
    assert SECRET_ID not in out.err + out.out + str(caught)
    assert spark.mock_calls == [], f"Spark was used before the refusal: {spark.mock_calls[:3]}"
    return spark


def test_job_name_and_registration() -> None:
    assert JOB.name == "erasure"


def test_minimal_valid_command_line_parses() -> None:
    args = _parser().parse_args([*BASE, "--customer-id", SECRET_ID])
    assert getattr(args, "apply", False) is False  # dry run is the default
    assert getattr(args, "phase", "core") == "core"


def test_customer_id_env_variant_parses_without_the_id() -> None:
    args = _parser().parse_args([*BASE, "--customer-id-env", ENV_VAR])
    assert SECRET_ID not in repr(vars(args))


@pytest.mark.parametrize("phase", ["core", "verify-gold"])
def test_both_phases_are_accepted(phase: str) -> None:
    _parser().parse_args([*BASE, "--customer-id", SECRET_ID, "--phase", phase])


def test_unknown_phase_is_refused(capsys: pytest.CaptureFixture[str]) -> None:
    _refused([*BASE, "--customer-id", SECRET_ID, "--phase", "everything"], capsys)


@pytest.mark.parametrize("missing", ["--request-id", "--brand-id", "--operator"])
def test_missing_required_option_is_refused(
    missing: str, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = [*BASE, "--customer-id", SECRET_ID]
    i = argv.index(missing)
    del argv[i : i + 2]
    _refused(argv, capsys)


def test_neither_customer_option_is_refused(capsys: pytest.CaptureFixture[str]) -> None:
    _refused(BASE, capsys)


def test_both_customer_options_are_refused_without_echoing_the_id(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(ENV_VAR, SECRET_ID)
    _refused([*BASE, "--customer-id", SECRET_ID, "--customer-id-env", ENV_VAR], capsys)


@pytest.mark.parametrize("blank", ["", "   "])
@pytest.mark.parametrize("option", ["--brand-id", "--request-id", "--operator", "--customer-id"])
def test_blank_values_are_refused(
    option: str, blank: str, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = [*BASE, "--customer-id", SECRET_ID]
    argv[argv.index(option) + 1] = blank
    _refused(argv, capsys)


def test_end_of_quote_sequence_in_the_id_is_refused(capsys: pytest.CaptureFixture[str]) -> None:
    _refused([*BASE, "--customer-id", "abc\\E.*" + SECRET_ID], capsys)


@pytest.mark.parametrize("bad", ["a b", "a;b", "x" * 65, "a'b"])
def test_bad_request_id_or_operator_is_refused(
    bad: str, capsys: pytest.CaptureFixture[str]
) -> None:
    for option in ("--request-id", "--operator"):
        argv = [*BASE, "--customer-id", SECRET_ID]
        argv[argv.index(option) + 1] = bad
        _refused(argv, capsys)


def test_apply_core_without_confirmation_is_refused(capsys: pytest.CaptureFixture[str]) -> None:
    _refused([*BASE, "--customer-id", SECRET_ID, "--apply"], capsys)


def test_customer_id_env_that_is_unset_or_blank_is_refused(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    _refused([*BASE, "--customer-id-env", ENV_VAR], capsys)  # variable not set
    monkeypatch.setenv(ENV_VAR, "   ")
    _refused([*BASE, "--customer-id-env", ENV_VAR], capsys)


@pytest.mark.parametrize("flag", ["--bogus", "--customer-ids"])
def test_usage_errors_never_print_the_id(flag: str, capsys: pytest.CaptureFixture[str]) -> None:
    _refused([*BASE, "--customer-id", SECRET_ID, flag, "x"], capsys)
    # the id given as a value of an invalid choice must not come back either
    _refused([*BASE, "--phase", SECRET_ID, "--customer-id", SECRET_ID], capsys)


@pytest.mark.parametrize("state", ["unset", "blank", "placeholder"])
def test_missing_or_unusable_pii_key_fails_loudly_before_any_read(
    state: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if state == "unset":
        monkeypatch.delenv(PII_KEY_ENV)
    else:
        monkeypatch.setenv(PII_KEY_ENV, "" if state == "blank" else "change-me")
    spark = MagicMock(name="spark")
    args = _parser().parse_args([*BASE, "--customer-id", SECRET_ID])
    with pytest.raises((PiiKeyError, ErasureRequestError)) as exc:
        JOB().run(spark, args, _ctx())
    assert SECRET_ID not in str(exc.value)
    assert spark.mock_calls == []
