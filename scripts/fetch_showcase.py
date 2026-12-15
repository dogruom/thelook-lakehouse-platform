#!/usr/bin/env python3
"""Copy the dashboard snapshot from the local S3 endpoint to ``site/data/showcase.json``.

Usage (repo root, after ``python scripts/submit_job.py showcase_export --output-uri
s3a://lakehouse/ops/showcase``)::

    python scripts/fetch_showcase.py [--endpoint http://127.0.0.1:8333] [--bucket lakehouse]
        [--key ops/showcase/latest/showcase.json] [--out site/data/showcase.json]

Credentials come from ``S3_ACCESS_KEY`` / ``S3_SECRET_KEY`` (never printed, never read from a file
here); the endpoint from ``--endpoint`` or ``S3_ENDPOINT`` (inside Docker that is a container host
name; pass the host-published port when running on the host). The fetched document is merged with
two optional repository inputs and written back as one file: ``site/data/evidence.json`` (written by
hand: CI run links and counts) under ``evidence`` and the rows of ``docs/cloud_runs.csv`` under
``cloud_runs``. Benchmarks are not merged. A snapshot marked ``sample`` is refused. Exit 0 ok,
1 snapshot unusable, 2 missing configuration.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import sys
from pathlib import Path
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from lakehouse.generator.landing import s3_client_from_env


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_KEY = "ops/showcase/latest/showcase.json"
DEFAULT_OUT = REPO_ROOT / "site" / "data" / "showcase.json"
DEFAULT_EVIDENCE = REPO_ROOT / "site" / "data" / "evidence.json"
DEFAULT_CLOUD_RUNS = REPO_ROOT / "docs" / "cloud_runs.csv"
CLOUD_RUN_COLUMNS = (
    "date",
    "job",
    "run_id",
    "state",
    "execution_seconds",
    "workers",
    "estimated_usd",
    "artifact_sha",
)
_EXIT_UNUSABLE = 1
_EXIT_CONFIG = 2


def read_cloud_runs(path: Path) -> list[dict[str, str]]:
    """Rows of ``docs/cloud_runs.csv`` (known columns only); ``[]`` if absent or header-only."""
    if not path.is_file():
        return []
    with path.open(encoding="utf-8", newline="") as handle:
        return [
            {c: (row.get(c) or "").strip() for c in CLOUD_RUN_COLUMNS}
            for row in csv.DictReader(handle)
        ]


def read_evidence(path: Path) -> dict[str, Any] | None:
    """The hand-written evidence object, or ``None`` when the file does not exist."""
    if not path.is_file():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path} must contain a JSON object")
    return data


def merge(
    snapshot: dict[str, Any], evidence: dict[str, Any] | None, cloud_runs: list[dict[str, str]]
) -> dict[str, Any]:
    """Snapshot plus ``evidence`` and ``cloud_runs`` (both always present; empty = nothing yet)."""
    if snapshot.get("sample") is True:
        raise ValueError("the snapshot is marked sample; refusing to use it")
    if "kpis" not in snapshot or "schema_version" not in snapshot:
        raise ValueError("the object is not a showcase snapshot")
    return {**snapshot, "evidence": evidence, "cloud_runs": cloud_runs}


def fetch(endpoint: str, bucket: str, key: str) -> dict[str, Any]:
    """Download and parse the snapshot object."""
    client = s3_client_from_env(endpoint)
    body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("the snapshot is not a JSON object")
    return data


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint", default=os.environ.get("S3_ENDPOINT"))
    parser.add_argument("--bucket", default=os.environ.get("LAKEHOUSE_BUCKET") or "lakehouse")
    parser.add_argument("--key", default=DEFAULT_KEY)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--evidence", type=Path, default=DEFAULT_EVIDENCE)
    parser.add_argument("--cloud-runs", type=Path, default=DEFAULT_CLOUD_RUNS)
    args = parser.parse_args(argv)
    if not args.endpoint:
        sys.stderr.write("fetch_showcase: set S3_ENDPOINT or pass --endpoint\n")
        return _EXIT_CONFIG
    try:
        snapshot = fetch(args.endpoint, args.bucket, args.key)
        document = merge(snapshot, read_evidence(args.evidence), read_cloud_runs(args.cloud_runs))
    except (ClientError, BotoCoreError) as exc:  # message may name the key, never a credential
        sys.stderr.write(f"fetch_showcase: S3 read failed ({type(exc).__name__})\n")
        return _EXIT_UNUSABLE
    except ValueError as exc:  # includes json.JSONDecodeError
        sys.stderr.write(f"fetch_showcase: {exc}\n")
        return _EXIT_UNUSABLE
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", encoding="utf-8", newline="\n") as handle:
        json.dump(document, handle, indent=2, sort_keys=True)
        handle.write("\n")
    sys.stdout.write(f"fetch_showcase: wrote {args.out}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
