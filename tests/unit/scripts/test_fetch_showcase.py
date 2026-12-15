"""fetch_showcase against moto S3: copy, merge with evidence and cloud runs, refuse samples."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from moto import mock_aws

from .conftest import load_script


if TYPE_CHECKING:
    from pathlib import Path

mod = load_script("fetch_showcase")
BUCKET = "lakehouse"
KEY = "ops/showcase/latest/showcase.json"
SNAPSHOT = {"schema_version": 1, "generated_at": "t", "kpis": {"bronze_events": 1}}
SECRET = "super-secret-value-123"


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setenv("S3_ACCESS_KEY", "testing")
    monkeypatch.setenv("S3_SECRET_KEY", SECRET)
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield client


def _put(client: Any, doc: object) -> None:
    client.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps(doc).encode())


def _args(tmp_path: Path, *extra: str) -> list[str]:
    return [
        "--endpoint", "https://s3.us-east-1.amazonaws.com",
        "--out", str(tmp_path / "site" / "data" / "showcase.json"),
        "--evidence", str(tmp_path / "evidence.json"),
        "--cloud-runs", str(tmp_path / "cloud_runs.csv"),
        *extra,
    ]  # fmt: skip


def test_copies_and_merges(s3: Any, tmp_path: Path) -> None:
    _put(s3, SNAPSHOT)
    (tmp_path / "evidence.json").write_text('{"ci_runs": [{"label": "x"}]}', encoding="utf-8")
    (tmp_path / "cloud_runs.csv").write_text(
        "date,job,run_id,state,execution_seconds,workers,estimated_usd,artifact_sha\n"
        "2026-12-21,silver_orders,jr_1,SUCCEEDED,100,2,0.12,abc\n",
        encoding="utf-8",
    )
    assert mod.main(_args(tmp_path)) == 0
    raw = (tmp_path / "site" / "data" / "showcase.json").read_bytes()
    assert b"\r\n" not in raw
    out = json.loads(raw)
    assert out["kpis"] == {"bronze_events": 1}
    assert out["evidence"] == {"ci_runs": [{"label": "x"}]}
    assert out["cloud_runs"][0]["estimated_usd"] == "0.12"


def test_optional_inputs_absent(s3: Any, tmp_path: Path) -> None:
    _put(s3, SNAPSHOT)
    assert mod.main(_args(tmp_path)) == 0
    out = json.loads((tmp_path / "site" / "data" / "showcase.json").read_text(encoding="utf-8"))
    assert out["evidence"] is None
    assert out["cloud_runs"] == []


def test_header_only_csv_gives_no_rows(tmp_path: Path) -> None:
    csv_path = tmp_path / "c.csv"
    csv_path.write_text(
        "date,job,run_id,state,execution_seconds,workers,estimated_usd,artifact_sha\n"
    )
    assert mod.read_cloud_runs(csv_path) == []


def test_sample_snapshot_is_refused(
    s3: Any, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _put(s3, {**SNAPSHOT, "sample": True})
    assert mod.main(_args(tmp_path)) == 1
    assert not (tmp_path / "site" / "data" / "showcase.json").exists()
    assert "sample" in capsys.readouterr().err


def test_missing_object_fails_without_leaking_secrets(
    s3: Any, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert mod.main(_args(tmp_path, "--key", "nope.json")) == 1
    captured = capsys.readouterr()
    assert SECRET not in captured.err + captured.out
    assert not (tmp_path / "site" / "data" / "showcase.json").exists()


def test_not_a_snapshot_is_refused(s3: Any, tmp_path: Path) -> None:
    _put(s3, {"hello": "world"})
    assert mod.main(_args(tmp_path)) == 1


def test_missing_endpoint_is_a_config_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("S3_ENDPOINT", raising=False)
    assert mod.main(["--out", str(tmp_path / "o.json")]) == 2
