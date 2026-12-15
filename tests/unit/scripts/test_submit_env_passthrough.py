"""``--customer-id-env`` passthrough of ``submit_job.build_submit_command`` (W6.D31, offline).

Only the variable *name* reaches the command line (``docker exec -e NAME``); the value stays in the
host environment, so the subject id is never visible in ``ps``.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import TYPE_CHECKING

import pytest


if TYPE_CHECKING:
    from types import ModuleType

SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "submit_job.py"
ZIP = "lakehouse_app-0123456789ab.zip"
CONTAINER = "crm_spark_master"
BASE = ["--request-id", "REQ-1", "--brand-id", "brand_alpha", "--operator", "op_1"]


@pytest.fixture(scope="module")
def submit() -> ModuleType:
    spec = importlib.util.spec_from_file_location("_script_submit_job_env", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _build(submit: ModuleType, job: str, args: list[str]) -> list[str]:
    return submit.build_submit_command(job, args, app_zip=ZIP, marker="m-1")


def test_separate_value_form_forwards_the_name_only(submit: ModuleType) -> None:
    cmd = _build(submit, "erasure", [*BASE, "--customer-id-env", "ERASURE_CUSTOMER_ID"])
    assert cmd[:5] == ["docker", "exec", "-e", "ERASURE_CUSTOMER_ID", CONTAINER]
    assert cmd.count("-e") == 1


def test_equals_form_forwards_the_name_only(submit: ModuleType) -> None:
    cmd = _build(submit, "erasure", [*BASE, "--customer-id-env=MY_VAR_2"])
    assert cmd[:5] == ["docker", "exec", "-e", "MY_VAR_2", CONTAINER]
    assert "MY_VAR_2" in cmd[-1] and "=" in cmd[-1]  # the job still receives its own argument


@pytest.mark.parametrize("job", ["hello_delta", "erasure", "dlq_gate"])
def test_other_invocations_get_no_env_passthrough(submit: ModuleType, job: str) -> None:
    cmd = _build(submit, job, ["--namespace", "it_00000000"])
    assert cmd[:3] == ["docker", "exec", CONTAINER]
    assert "-e" not in cmd


def test_erasure_with_a_literal_customer_id_gets_no_passthrough(submit: ModuleType) -> None:
    cmd = _build(submit, "erasure", [*BASE, "--customer-id", "some-id"])
    assert cmd[:3] == ["docker", "exec", CONTAINER]


@pytest.mark.parametrize("name", ["x;rm", "lower_case", "1BAD", "A B", "A" * 65, "", "A$B", "A-B"])
def test_invalid_variable_names_are_refused(submit: ModuleType, name: str) -> None:
    with pytest.raises(SystemExit):
        _build(submit, "erasure", [*BASE, "--customer-id-env", name])
    with pytest.raises(SystemExit):
        _build(submit, "erasure", [*BASE, f"--customer-id-env={name}"])


def test_the_value_of_the_variable_is_never_put_on_the_command_line(
    submit: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ERASURE_CUSTOMER_ID", "secret-subject-id-4711")
    cmd = _build(submit, "erasure", [*BASE, "--customer-id-env", "ERASURE_CUSTOMER_ID"])
    assert not any("4711" in token for token in cmd)
