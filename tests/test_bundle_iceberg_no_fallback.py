"""#596: a failed Iceberg write in a duckdb_sql bundle task must fail the task, not fall back
to writing a stray data.parquet and reporting success."""

from __future__ import annotations

import sys
import types
from unittest.mock import MagicMock

import pytest

from backend.bundles import deployer

SQL = "INSERT INTO silver.fact_orders SELECT 1 AS id"


class _Con:
    """Records DuckDB statements; just enough surface for the INSERT INTO path."""

    def __init__(self, arrow=None):
        self.arrow = arrow
        self.statements: list[str] = []
        self.closed = False

    def execute(self, sql, *a):
        self.statements.append(sql)
        rel = MagicMock()
        rel.to_arrow_table.return_value = (
            self.arrow if self.arrow is not None else MagicMock(num_rows=1, schema=MagicMock())
        )
        return rel

    def close(self):
        self.closed = True


def _run(monkeypatch, fmt: str, append_error: Exception | None, arrow=None, sort_fields=()):
    """Execute the generated runner for one INSERT task against fully faked backends."""
    con = _Con(arrow)
    duckdb = types.ModuleType("duckdb")
    duckdb.connect = lambda *a, **k: con

    boto3 = types.ModuleType("boto3")
    s3 = MagicMock()
    s3.get_object.return_value = {"Body": MagicMock(read=lambda: SQL.encode())}
    boto3.client = lambda *a, **k: s3

    pg_cursor = MagicMock()
    pg_cursor.fetchall.return_value = [
        ("Main", "main", "Silver", "silver", "fact_orders", "fact_orders", None, "tid", fmt, None)
    ]
    pg = types.ModuleType("psycopg2")
    pg.connect = lambda *a, **k: MagicMock(cursor=lambda: pg_cursor)

    ice_table = MagicMock()
    ice_table.append.side_effect = append_error
    ice_table.sort_order.return_value.fields = list(sort_fields)
    ice_table.schema.return_value.find_column_name.return_value = "ts"
    ice_catalog = MagicMock()
    ice_catalog.load_table.return_value = ice_table
    pyiceberg = types.ModuleType("pyiceberg")
    catalog_mod = types.ModuleType("pyiceberg.catalog")
    catalog_mod.load_catalog = lambda *a, **k: ice_catalog
    exc_mod = types.ModuleType("pyiceberg.exceptions")
    exc_mod.NoSuchTableError = type("NoSuchTableError", (Exception,), {})
    for name, mod in {
        "duckdb": duckdb,
        "boto3": boto3,
        "psycopg2": pg,
        "pyiceberg": pyiceberg,
        "pyiceberg.catalog": catalog_mod,
        "pyiceberg.exceptions": exc_mod,
    }.items():
        monkeypatch.setitem(sys.modules, name, mod)

    ns: dict = {"logger": MagicMock()}
    exec(deployer._BUNDLE_TASK_RUNNER_CODE, ns)  # noqa: S102 - the generated DAG runner
    kwargs = dict(
        workspace_slug="default",
        bundle_name="b",
        pipeline_name="p",
        task_name="t",
        task_type="duckdb_sql",
        entrypoint="tasks/t.sql",
    )
    try:
        result = ns["_run_bundle_task"](**kwargs)
        error = None
    except Exception as exc:  # noqa: BLE001
        result, error = None, exc
    copies = [s for s in con.statements if s.lstrip().upper().startswith("COPY")]
    return result, error, copies, ice_table, con


def test_failed_iceberg_append_fails_the_task_and_writes_no_parquet(monkeypatch):
    result, error, copies, ice_table, con = _run(
        monkeypatch, "iceberg", RuntimeError("catalog returned 503")
    )
    assert result is None
    assert isinstance(error, RuntimeError)
    assert "silver.fact_orders" in str(error)
    assert "catalog returned 503" in str(error)
    assert copies == [], "must not export a stray data.parquet for an Iceberg table"
    assert con.closed is True


@pytest.mark.parametrize(
    "boom", [ConnectionError("refused"), ValueError("schema conflict"), PermissionError("403")]
)
def test_any_iceberg_write_error_fails_the_task(monkeypatch, boom):
    result, error, copies, *_ = _run(monkeypatch, "iceberg", boom)
    assert error is not None and result is None and copies == []


def test_successful_iceberg_append_is_unchanged(monkeypatch):
    result, error, copies, ice_table, _ = _run(monkeypatch, "iceberg", None)
    assert error is None
    assert result["format"] == "iceberg"
    assert result["rows"] == 1
    assert copies == []
    ice_table.append.assert_called_once()


def test_parquet_tables_still_export_parquet(monkeypatch):
    result, error, copies, ice_table, _ = _run(monkeypatch, "parquet", None)
    assert error is None
    assert result["status"] == "success"
    assert len(copies) == 1 and "FORMAT PARQUET" in copies[0]
    ice_table.append.assert_not_called()


def test_runner_source_has_no_iceberg_parquet_fallback():
    assert "falling back to direct Parquet export" not in deployer._BUNDLE_TASK_RUNNER_CODE


def test_runner_sorts_by_the_tables_iceberg_sort_order(monkeypatch):
    """#104: appends are sorted by the table's identity sort order before they are written."""
    import pyarrow as pa

    arrow = pa.table({"ts": [3, 1, 2, 5, 4], "v": list("abcde")})
    field = MagicMock()
    field.transform = "identity"
    field.direction = "asc"
    field.source_id = 1
    _result, error, _copies, ice_table, _ = _run(
        monkeypatch, "iceberg", None, arrow=arrow, sort_fields=[field]
    )
    assert error is None
    written = ice_table.append.call_args.args[0]
    assert written["ts"].to_pylist() == [1, 2, 3, 4, 5]
