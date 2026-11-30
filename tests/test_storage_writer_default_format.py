"""Default table format resolution for pipelines' write_to_storage (#591)."""

from __future__ import annotations

import unittest.mock as mock
from pathlib import Path

import pandas as pd
import pytest

import pipeline.shared.storage_writer as sw

DF = pd.DataFrame([{"id": 1}])
TABLE = {"workspace": "dev", "catalog": "prod", "schema": "rev", "table": "orders"}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv("LOT_DEFAULT_TABLE_FORMAT", raising=False)


def _glob_counts(metadata: int, parquet: int):
    """A DuckDB connection whose glob() answers the metadata/ and *.parquet probes."""
    con = mock.MagicMock()

    def execute(sql):
        res = mock.MagicMock()
        res.fetchone.return_value = (metadata if "/metadata/" in sql else parquet,)
        return res

    con.execute.side_effect = execute
    return con


def _resolve(format=None, **over):
    return sw.resolve_table_format(format, **{**TABLE, **over})


class TestResolution:
    def test_new_catalog_table_defaults_to_iceberg(self):
        with mock.patch.object(sw, "get_duckdb_con", return_value=_glob_counts(0, 0)):
            assert _resolve() == "iceberg"

    def test_explicit_argument_wins_over_everything(self, monkeypatch):
        monkeypatch.setenv("LOT_DEFAULT_TABLE_FORMAT", "iceberg")
        assert _resolve("parquet") == "parquet"
        monkeypatch.setenv("LOT_DEFAULT_TABLE_FORMAT", "parquet")
        assert _resolve("iceberg") == "iceberg"

    def test_env_var_pins_the_default(self, monkeypatch):
        monkeypatch.setenv("LOT_DEFAULT_TABLE_FORMAT", "parquet")
        assert _resolve() == "parquet"
        monkeypatch.setenv("LOT_DEFAULT_TABLE_FORMAT", "iceberg")
        assert _resolve() == "iceberg"

    def test_env_iceberg_does_not_break_source_only_writes(self, monkeypatch):
        monkeypatch.setenv("LOT_DEFAULT_TABLE_FORMAT", "iceberg")
        assert _resolve(catalog=None, schema=None, table=None) == "parquet"

    def test_source_only_write_stays_parquet(self):
        assert _resolve(catalog=None, schema=None, table=None) == "parquet"

    def test_partial_table_reference_stays_parquet(self):
        assert _resolve(table=None) == "parquet"

    def test_existing_parquet_table_stays_parquet(self):
        with mock.patch.object(sw, "get_duckdb_con", return_value=_glob_counts(0, 12)):
            assert _resolve() == "parquet"

    def test_existing_iceberg_table_stays_iceberg(self):
        # Iceberg data files are parquet too; the metadata/ directory identifies the format.
        with mock.patch.object(sw, "get_duckdb_con", return_value=_glob_counts(3, 12)):
            assert _resolve() == "iceberg"

    def test_inspection_failure_keeps_parquet(self):
        with mock.patch.object(sw, "get_duckdb_con", side_effect=RuntimeError("minio down")):
            assert _resolve() == "parquet"

    def test_explicit_iceberg_converts_an_existing_parquet_table(self):
        with mock.patch.object(sw, "get_duckdb_con", return_value=_glob_counts(0, 12)):
            assert _resolve("iceberg") == "iceberg"

    @pytest.mark.parametrize("bad", ["delta", "csv"])
    def test_invalid_formats_are_rejected(self, bad, monkeypatch):
        with pytest.raises(ValueError, match="format must be"):
            _resolve(bad)
        monkeypatch.setenv("LOT_DEFAULT_TABLE_FORMAT", bad)
        with pytest.raises(ValueError, match="format must be"):
            _resolve()


class TestWriteToStorage:
    def test_new_catalog_table_is_written_through_the_iceberg_catalog(self):
        fake = mock.MagicMock()
        fake.write_table.return_value = {"location": "s3://datalake/workspaces/dev/prod/rev/orders"}
        with (
            mock.patch.object(sw, "get_duckdb_con", return_value=_glob_counts(0, 0)),
            mock.patch.dict("sys.modules", {"pipeline.shared.iceberg_client": fake}),
            mock.patch("pipeline.shared.iceberg_client", fake, create=True),
        ):
            loc = sw.write_to_storage(DF, **TABLE)
        assert loc.endswith("/prod/rev/orders")
        kwargs = fake.write_table.call_args.kwargs
        assert (kwargs["catalog"], kwargs["schema"], kwargs["table"]) == ("prod", "rev", "orders")

    def test_source_only_write_keeps_hive_parquet_layout(self):
        with mock.patch("duckdb.connect") as connect:
            connect.return_value = mock.MagicMock()
            path = sw.write_to_storage(DF, source="weather", date_str="2026-10-24", workspace="dev")
        assert (
            path
            == "s3://datalake/workspaces/dev/raw/weather/year=2026/month=10/day=24/data.parquet"
        )

    def test_existing_parquet_table_keeps_hive_parquet_layout(self):
        with mock.patch.object(sw, "get_duckdb_con", return_value=_glob_counts(0, 5)):
            path = sw.write_to_storage(DF, date_str="2026-10-24", **TABLE)
        assert path == (
            "s3://datalake/workspaces/dev/prod/rev/orders/year=2026/month=10/day=24/data.parquet"
        )

    def test_format_parquet_override_keeps_hive_parquet_layout(self):
        with mock.patch("duckdb.connect") as connect:
            connect.return_value = mock.MagicMock()
            path = sw.write_to_storage(DF, date_str="2026-10-24", format="parquet", **TABLE)
        assert path.endswith("/orders/year=2026/month=10/day=24/data.parquet")

    def test_explicit_iceberg_without_a_table_reference_is_an_error(self):
        with pytest.raises(ValueError, match="Iceberg writes need"):
            sw.write_to_storage(DF, source="x", format="iceberg")


def test_helm_exposes_a_default_table_format_opt_out():
    root = Path(__file__).parents[1] / "deploy" / "helm" / "lake-of-tears"
    values = (root / "values.yaml").read_text()
    template = (root / "templates" / "airflow.yaml").read_text()
    assert 'defaultTableFormat: ""' in values
    assert "LOT_DEFAULT_TABLE_FORMAT" in template
    assert ".Values.airflow.defaultTableFormat" in template
