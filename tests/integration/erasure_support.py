"""Helpers of the W6.D31 erasure integration tests (new file; existing helpers are reused as is).

* host-side oracle: which rows belong to a subject, computed from table snapshots (never from the
  erasure job's own output);
* Delta table seeding without S3 credentials on the host: a minimal Delta table (parquet + log) is
  written locally and copied into the bucket in a one-off ``seaweedfs-init`` container;
* remote Delta versions via ``aws s3 ls`` of the ``_delta_log`` directory (no table download);
* time travel on a downloaded table directory (live files as of version N);
* the expected ``subject_key`` computed inside the Spark master container, because the HMAC key
  exists only there (``PII_HMAC_KEY``); only the hex digest leaves the container.
"""

from __future__ import annotations

import json
import re
import subprocess
import uuid
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote

from .delta_io import DOCKER_TIMEOUT_S
from .pipeline_flow import s3_names
from .spark_jobs import REPO_ROOT, SPARK_CONTAINER


if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping
    from pathlib import Path

Row = dict[str, Any]
_AWS_CP = 'aws --endpoint-url "http://$S3_HOST:$S3_PORT" --no-cli-pager --only-show-errors s3 cp'


# ---- host-side oracle ------------------------------------------------------------------------


def raw_matches(raw: Any, customer_id: str) -> bool:
    """The documented attribution rule: the quoted ``customer_id`` field with its closing quote."""
    if not isinstance(raw, str):
        return False
    return re.search(r'"customer_id"\s*:\s*"' + re.escape(customer_id) + '"', raw) is not None


def _as_text(value: Any) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes | bytearray) else str(value)


def bronze_subject_rows(table: str, rows: list[Row], brand: str, customer_id: str) -> list[Row]:
    """Bronze rows the erasure must rewrite for ``(brand, customer_id)`` (runbook 1.1 / 1.2)."""
    key = f"{brand}:{customer_id}"
    out = []
    for row in rows:
        if row.get("brand_id") != brand:
            continue
        hit = row.get("customer_id") == customer_id or raw_matches(
            row.get("_raw_value"), customer_id
        )
        if table == "raw_customers" and row.get("_kafka_key") is not None:
            hit = hit or _as_text(row["_kafka_key"]) == key
        if hit:
            out.append(row)
    return out


def dlq_subject_rows(
    dlq_rows: list[Row], bronze_rows: list[Row], brand: str, cust: str
) -> list[Row]:
    """DLQ rows whose ``_bronze_ref`` is a subject Bronze ``_source_ref`` (same brand)."""
    refs = {r["_source_ref"] for r in bronze_subject_rows("", bronze_rows, brand, cust)}
    return [r for r in dlq_rows if r.get("brand_id") == brand and r.get("_bronze_ref") in refs]


def canon(row: Row) -> str:
    return json.dumps(row, sort_keys=True, default=lambda v: f"<{type(v).__name__}:{v!r}>")


def multiset(rows: Iterable[Row]) -> list[str]:
    return sorted(canon(r) for r in rows)


def text_of(rows: Iterable[Row]) -> str:
    """Every value of every row as one searchable text (bytes decoded)."""
    parts: list[str] = []
    for row in rows:
        for value in row.values():
            parts.append(_as_text(value))
    return "\n".join(parts)


# ---- Delta versions --------------------------------------------------------------------------


def remote_version(layer: str, table: str, namespace: str) -> int | None:
    """Latest Delta commit number of ``<layer>/<namespace>/<table>`` (None: no such table)."""
    names = s3_names(f"{layer}/{namespace}/{table}/_delta_log")
    versions = [int(n[:-5]) for n in names if re.fullmatch(r"\d{20}\.json", n)]
    return max(versions) if versions else None


def local_version(root: Path) -> int:
    return max(int(p.stem) for p in (root / "_delta_log").glob("*.json"))


def rows_as_of(root: Path, version: int) -> list[Row]:
    """Rows of a downloaded Delta table as of ``version`` (time travel; files are not vacuumed)."""
    import pyarrow.parquet as pq

    live: dict[str, Path] = {}
    for log in sorted((root / "_delta_log").glob("*.json")):
        if int(log.stem) > version:
            break
        for line in log.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            action = json.loads(line)
            if "add" in action:
                rel = unquote(action["add"]["path"])
                live[rel] = root / rel
            elif "remove" in action:
                live.pop(unquote(action["remove"]["path"]), None)
    rows: list[Row] = []
    for file in live.values():
        part = {
            seg.split("=", 1)[0]: unquote(seg.split("=", 1)[1])
            for seg in file.relative_to(root).parts[:-1]
            if "=" in seg
        }
        rows.extend({**part, **row} for row in pq.read_table(file).to_pylist())
    return rows


# ---- seeding a Delta table from the host -----------------------------------------------------


def write_delta_table(root: Path, columns: Mapping[str, list[str | None]]) -> None:
    """A one-commit Delta table with string columns only (enough for the Gold-shaped seeds)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    root.mkdir(parents=True, exist_ok=True)
    (root / "_delta_log").mkdir(exist_ok=True)
    table = pa.table({name: pa.array(values, type=pa.string()) for name, values in columns.items()})
    data_name = f"part-00000-{uuid.uuid4()}.snappy.parquet"
    pq.write_table(table, root / data_name, compression="snappy")
    schema = {
        "type": "struct",
        "fields": [
            {"name": n, "type": "string", "nullable": True, "metadata": {}} for n in columns
        ],
    }
    actions = [
        {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": json.dumps(schema),
                "partitionColumns": [],
                "configuration": {},
                "createdTime": 1_700_000_000_000,
            }
        },
        {
            "add": {
                "path": data_name,
                "partitionValues": {},
                "size": (root / data_name).stat().st_size,
                "modificationTime": 1_700_000_000_000,
                "dataChange": True,
            }
        },
    ]
    (root / "_delta_log" / f"{0:020d}.json").write_text(
        "\n".join(json.dumps(a) for a in actions) + "\n", encoding="utf-8"
    )


def upload_table(local: Path, layer: str, namespace: str, table: str) -> None:
    """Copy a local Delta directory to ``s3://<bucket>/<layer>/<namespace>/<table>``."""
    script = f'{_AWS_CP} /data "s3://$LAKEHOUSE_BUCKET/{layer}/{namespace}/{table}" --recursive'
    proc = subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "core",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "-v",
            f"{local.resolve().as_posix()}:/data",
            "--entrypoint",
            "/bin/sh",
            "seaweedfs-init",
            "-c",
            script,
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=DOCKER_TIMEOUT_S,
        check=False,
    )
    assert proc.returncode == 0, f"table upload failed: {proc.stderr[-400:]}"


# ---- subject key computed where the key lives ------------------------------------------------

_HMAC_SNIPPET = (
    "import hashlib, hmac, os, sys;"
    "print(hmac.new(os.environ['PII_HMAC_KEY'].encode(), sys.argv[1].encode(), "
    "hashlib.sha256).hexdigest())"
)


def expected_subject_key(brand: str, customer_id: str) -> str | None:
    """``HMAC-SHA256(PII_HMAC_KEY, "erasure|brand|customer")`` hex, computed in the Spark master.

    The key never leaves the container (only the digest is printed). None when the container or
    the key is not available.
    """
    proc = subprocess.run(
        [
            "docker",
            "exec",
            SPARK_CONTAINER,
            "python3",
            "-c",
            _HMAC_SNIPPET,
            f"erasure|{brand}|{customer_id}",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    value = proc.stdout.strip()
    return value if proc.returncode == 0 and re.fullmatch(r"[0-9a-f]{64}", value) else None
