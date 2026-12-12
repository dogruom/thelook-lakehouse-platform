#!/usr/bin/env python3
"""Databricks entry point: run one lakehouse job from the deployed wheel (ADR-0012, W6.D32.3).

The bundle runs this file as a serverless ``spark_python_task``; the wheel (job environment
dependency) provides the ``lakehouse`` package. Parameters::

    --lakehouse_job <job> [--lakehouse_args '["--namespace","x"]']
    [--uc_catalog lakehouse_dev] [--uc_schema bronze] [--pii_secret <scope>/<key>]

``--pii_secret`` names a Databricks secret (never its value); it is read at run time into
``PII_HMAC_KEY`` for the jobs that pseudonymise (``silver_customers*``).

The script sets ``LAKEHOUSE_ENV=databricks`` (storage = Unity Catalog volumes, see
``SparkSettings``) and runs ``lakehouse.common.jobs.main([job, *args])``; its exit code fails the
run. Same shape as ``scripts/cloud/glue_entry.py``; no credentials are read or logged.
"""

from __future__ import annotations

import json
import os
import re
import sys
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from collections.abc import Sequence

JOB_PATTERN = re.compile(r"^[a-z][a-z0-9_]{1,62}\Z")
UC_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,62}\Z")
_VALUE_FLAGS = (
    "--lakehouse_job",
    "--lakehouse_args",
    "--uc_catalog",
    "--uc_schema",
    "--pii_secret",
)
SECRET_REF_PATTERN = re.compile(r"^[A-Za-z0-9_.-]{1,128}/[A-Za-z0-9_.-]{1,128}\Z")
_EXIT_USAGE = 2


class DatabricksArgError(ValueError):
    """The task parameters are unusable."""


def _collect(argv: Sequence[str]) -> dict[str, str]:
    found: dict[str, str] = {}
    index = 0
    while index < len(argv):
        flag, sep, inline = argv[index].partition("=")
        index += 1
        if flag not in _VALUE_FLAGS:
            continue  # a foreign argument
        if sep:
            value = inline
        elif index < len(argv):
            value = argv[index]
            index += 1
        else:
            raise DatabricksArgError(f"{flag} needs a value")
        if flag in found:
            raise DatabricksArgError(f"{flag} given twice")
        found[flag] = value
    return found


def parse_argv(argv: Sequence[str]) -> tuple[str, list[str], dict[str, str], str | None]:
    """``(job, job_args, env_overrides, secret_ref)``; overrides are ``LAKEHOUSE_UC_*`` entries."""
    found = _collect(argv)
    job = found.get("--lakehouse_job")
    if job is None:
        raise DatabricksArgError("--lakehouse_job is required")
    if not JOB_PATTERN.match(job):
        raise DatabricksArgError("--lakehouse_job is not a valid job name")
    try:
        args = json.loads(found.get("--lakehouse_args", "[]"))
    except json.JSONDecodeError:
        raise DatabricksArgError("--lakehouse_args must be a JSON list of strings") from None
    if not isinstance(args, list) or not all(isinstance(item, str) for item in args):
        raise DatabricksArgError("--lakehouse_args must be a JSON list of strings")
    overrides: dict[str, str] = {}
    for flag, env_name in (
        ("--uc_catalog", "LAKEHOUSE_UC_CATALOG"),
        ("--uc_schema", "LAKEHOUSE_UC_SCHEMA"),
    ):
        if flag in found:
            if not UC_NAME_PATTERN.match(found[flag]):
                raise DatabricksArgError(f"{flag} is not a valid Unity Catalog name")
            overrides[env_name] = found[flag]
    secret_ref = found.get("--pii_secret")
    if secret_ref is not None and not SECRET_REF_PATTERN.match(secret_ref):
        raise DatabricksArgError("--pii_secret must look like <scope>/<key>")
    return job, args, overrides, secret_ref


def _load_pii_secret(secret_ref: str) -> None:
    """Read the secret into ``PII_HMAC_KEY`` (only possible inside a Databricks run)."""
    from databricks.sdk.runtime import dbutils

    scope, key = secret_ref.split("/", 1)
    os.environ["PII_HMAC_KEY"] = dbutils.secrets.get(scope, key)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the job; returns the exit code (0 ok, 1 job failed, 2 bad arguments)."""
    try:
        job, args, overrides, secret_ref = parse_argv(sys.argv[1:] if argv is None else argv)
    except DatabricksArgError as exc:
        print(f"databricks_entry: {exc}", file=sys.stderr)
        return _EXIT_USAGE
    os.environ["LAKEHOUSE_ENV"] = "databricks"
    os.environ.update(overrides)
    if secret_ref is not None:
        _load_pii_secret(secret_ref)
    print(f"databricks_entry: job={job} extra_args={len(args)}", flush=True)
    from lakehouse.common.jobs import main as run_job  # needs the installed wheel

    return int(run_job([job, *args]))


if __name__ == "__main__":
    sys.exit(main())
