"""Databricks runtime profile of SparkSettings (ADR-0012): volume paths, conf, validation."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from lakehouse.common.spark import SparkSettings, build_spark_conf
from lakehouse.common.tables import TableSpec, resolve


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "LAKEHOUSE_ENV",
        "LAKEHOUSE_CATALOG",
        "LAKEHOUSE_UC_CATALOG",
        "LAKEHOUSE_UC_SCHEMA",
        "LAKEHOUSE_UC_LANDING_VOLUME",
        "LAKEHOUSE_UC_DATA_VOLUME",
    ):
        monkeypatch.delenv(key, raising=False)


def _dbx(**kw: Any) -> SparkSettings:
    return SparkSettings(env="databricks", **kw)


def test_layer_uri_uses_unity_catalog_volumes() -> None:
    s = _dbx()
    assert s.layer_uri("landing") == "/Volumes/lakehouse_dev/bronze/landing"
    assert (
        s.layer_uri("bronze", "raw_orders")
        == "/Volumes/lakehouse_dev/bronze/delta/bronze/raw_orders"
    )
    assert s.layer_uri("checkpoints", "bronze_batch", "t") == (
        "/Volumes/lakehouse_dev/bronze/delta/checkpoints/bronze_batch/t"
    )


def test_layer_uri_still_validates_parts() -> None:
    with pytest.raises(ValueError, match="path part"):
        _dbx().layer_uri("bronze", "..")


def test_names_come_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LAKEHOUSE_ENV", "databricks")
    monkeypatch.setenv("LAKEHOUSE_UC_CATALOG", "my_cat")
    monkeypatch.setenv("LAKEHOUSE_UC_SCHEMA", "raw")
    assert SparkSettings().layer_uri("landing", "x") == "/Volumes/my_cat/raw/landing/x"


@pytest.mark.parametrize(
    "field", ["uc_catalog", "uc_schema", "uc_landing_volume", "uc_data_volume"]
)
@pytest.mark.parametrize("bad", ["Upper", "a-b", "a/b", "", "1abc", "a\n"])
def test_uc_names_are_validated(field: str, bad: str) -> None:
    with pytest.raises(ValidationError):
        _dbx(**{field: bad})


def test_tables_are_path_addressed() -> None:
    s = _dbx()
    assert s.effective_catalog == "in_memory"
    resolved = resolve(s, TableSpec("silver", "silver", "orders"))
    assert resolved.name is None
    assert resolved.location == "/Volumes/lakehouse_dev/bronze/delta/silver/orders"


def test_explicit_catalog_is_refused() -> None:
    with pytest.raises(ValidationError, match="path-addressed"):
        _dbx(catalog="glue")


def test_conf_is_minimal_and_has_no_storage_or_hive_keys() -> None:
    conf = build_spark_conf(_dbx(), app_name="a", run_id="job_20261106T120000Z_abcdef01")
    assert conf == {"spark.sql.session.timeZone": "UTC"}


def test_extra_conf_still_refuses_credentials() -> None:
    with pytest.raises(ValueError, match="credentials"):
        build_spark_conf(_dbx(), app_name="a", run_id="r", extra={"spark.x.token": "t"})


def test_local_and_aws_profiles_are_unchanged() -> None:
    assert SparkSettings().layer_uri("bronze", "t") == "s3a://lakehouse/bronze/t"
    assert SparkSettings(env="aws", bucket="crm-lakehouse-x").layer_uri("silver") == (
        "s3://crm-lakehouse-x/silver"
    )
