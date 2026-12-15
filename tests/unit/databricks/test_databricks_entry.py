"""``databricks/entry/databricks_entry.py`` and the bundle files (ADR-0012; offline)."""

from __future__ import annotations

import importlib.util
import os
import re
import sys
import types
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import yaml


if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import ModuleType

BUNDLE = Path(__file__).resolve().parents[3] / "databricks"


@pytest.fixture(autouse=True)
def _restore_environ() -> Iterator[None]:
    """``main`` writes LAKEHOUSE_* overrides into os.environ; never leak them to later tests."""
    saved = dict(os.environ)
    yield
    os.environ.clear()
    os.environ.update(saved)


@pytest.fixture(scope="module")
def entry() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "databricks_entry", BUNDLE / "entry" / "databricks_entry.py"
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_parse_minimal(entry: ModuleType) -> None:
    assert entry.parse_argv(["--lakehouse_job", "bronze_batch"]) == (
        "bronze_batch",
        [],
        {},
        None,
    )


def test_parse_full_and_foreign_args_ignored(entry: ModuleType) -> None:
    job, args, overrides, secret = entry.parse_argv(
        [
            "--foreign",
            "x",
            "--lakehouse_job=silver_orders",
            "--lakehouse_args",
            '["--namespace","t1"]',
            "--uc_catalog",
            "lakehouse_dev",
            "--uc_schema=bronze",
            "--pii_secret",
            "lakehouse/pii_hmac_key",
        ]
    )
    assert (job, args, secret) == ("silver_orders", ["--namespace", "t1"], "lakehouse/pii_hmac_key")
    assert overrides == {"LAKEHOUSE_UC_CATALOG": "lakehouse_dev", "LAKEHOUSE_UC_SCHEMA": "bronze"}


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--lakehouse_job", "Bad-Name"],
        ["--lakehouse_job", "a_job\n"],
        ["--lakehouse_job", "bronze_batch", "--lakehouse_job", "x_job"],
        ["--lakehouse_job", "bronze_batch", "--lakehouse_args", "not json"],
        ["--lakehouse_job", "bronze_batch", "--lakehouse_args", '{"a": 1}'],
        ["--lakehouse_job", "bronze_batch", "--lakehouse_args", "[1]"],
        ["--lakehouse_job", "bronze_batch", "--uc_catalog", "bad;drop"],
        ["--lakehouse_job", "bronze_batch", "--uc_schema", "Upper"],
        ["--lakehouse_job", "bronze_batch", "--pii_secret", "no-slash"],
        ["--lakehouse_job", "bronze_batch", "--pii_secret", "a/b\n"],
        ["--lakehouse_job"],
    ],
)
def test_parse_rejects_bad_input(entry: ModuleType, argv: list[str]) -> None:
    with pytest.raises(entry.DatabricksArgError):
        entry.parse_argv(argv)


def test_main_sets_env_and_hands_over_to_the_job_runner(
    entry: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[list[str]] = []
    fake = types.ModuleType("lakehouse.common.jobs")
    fake.main = lambda argv: seen.append(list(argv)) or 0  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "lakehouse.common.jobs", fake)
    monkeypatch.delenv("LAKEHOUSE_ENV", raising=False)
    monkeypatch.delenv("LAKEHOUSE_UC_CATALOG", raising=False)
    code = entry.main(
        ["--lakehouse_job", "bronze_batch", "--lakehouse_args", '["--x"]', "--uc_catalog", "c1"]
    )
    assert code == 0
    assert seen == [["bronze_batch", "--x"]]
    assert os.environ["LAKEHOUSE_ENV"] == "databricks"
    assert os.environ["LAKEHOUSE_UC_CATALOG"] == "c1"
    monkeypatch.delenv("LAKEHOUSE_ENV")
    monkeypatch.delenv("LAKEHOUSE_UC_CATALOG")


def test_main_returns_usage_code_without_importing_the_wheel(
    entry: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    assert entry.main(["--uc_catalog", "x"]) == 2
    assert "lakehouse_job is required" in capsys.readouterr().err


# ---- bundle files: no host, no tokens, wiring is consistent ---------------------------------


def _bundle_text() -> dict[Path, str]:
    files = [BUNDLE / "databricks.yml", *sorted((BUNDLE / "resources").glob("*.yml"))]
    return {f: f.read_text(encoding="utf-8") for f in files}


def test_bundle_has_no_host_or_token() -> None:
    for path, text in _bundle_text().items():
        assert not re.search(r"https?://", text), path
        assert not re.search(r"dapi[0-9a-f]{8}", text), path
        assert not re.search(r"^\s*host:", text, re.MULTILINE), path
        assert not re.search(r"^\s*token:", text, re.MULTILINE), path


def test_bundle_jobs_reference_existing_files_and_jobs() -> None:
    jobs = yaml.safe_load((BUNDLE / "resources" / "jobs.yml").read_text(encoding="utf-8"))[
        "resources"
    ]["jobs"]
    assert {"uc_setup", "uc_grants", "lakehouse_bronze_silver"} <= set(jobs)
    repo = BUNDLE.parent
    for job in jobs.values():
        for task in job["tasks"]:
            if "sql_task" in task:
                assert (BUNDLE / "resources" / task["sql_task"]["file"]["path"]).resolve().is_file()
                continue
            python_file = task["spark_python_task"]["python_file"]
            assert (BUNDLE / "resources" / python_file).resolve().is_file()
            params = task["spark_python_task"]["parameters"]
            name = params[params.index("--lakehouse_job") + 1]
            matches = list((repo / "src" / "lakehouse").glob(f"*/jobs/{name}.py"))
            assert len(matches) == 1, name


def test_dashboard_json_datasets_are_used_by_widgets() -> None:
    import json

    doc = json.loads((BUNDLE / "dashboards" / "customer_360_rfm.lvdash.json").read_text("utf-8"))
    names = {d["name"] for d in doc["datasets"]}
    used = {
        q["query"]["datasetName"]
        for page in doc["pages"]
        for item in page["layout"]
        for q in item["widget"]["queries"]
    }
    assert used == names
