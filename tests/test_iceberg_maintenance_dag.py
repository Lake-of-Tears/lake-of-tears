"""Tests for the nightly Iceberg maintenance DAG (#590)."""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

DAG_PATH = Path(__file__).parents[1] / "pipeline" / "dags" / "iceberg_maintenance_dag.py"


@pytest.fixture
def dag(monkeypatch):
    """Load the DAG module with airflow stubbed (only importable in the Airflow image)."""
    airflow = types.ModuleType("airflow")
    airflow.DAG = MagicMock()
    operators = types.ModuleType("airflow.operators")
    python = types.ModuleType("airflow.operators.python")
    python.PythonOperator = MagicMock()
    monkeypatch.setitem(sys.modules, "airflow", airflow)
    monkeypatch.setitem(sys.modules, "airflow.operators", operators)
    monkeypatch.setitem(sys.modules, "airflow.operators.python", python)
    monkeypatch.setenv("AUTH_SECRET_KEY", "test-secret")
    spec = importlib.util.spec_from_file_location("iceberg_maintenance_dag", DAG_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _table(i, workspace="acme", enabled=True):
    return {
        "table_id": f"id-{i}",
        "table": f"t{i}",
        "schema": "silver",
        "catalog": "main",
        "workspace": workspace,
        "enabled": enabled,
    }


def _ok_report(**compact):
    return {
        "status": "ok",
        "steps": {
            "compact": {"files_before": 40, "files_rewritten": 40, **compact},
            "expire_snapshots": {"snapshots_expired": 2, "files_deleted": 3},
            "remove_orphan_files": {"orphan_files": 1, "files_deleted": 1},
        },
    }


def _backend(monkeypatch, dag, tables, reports):
    """Fake the backend: list returns `tables`; run returns/raises per table_id."""
    calls: list[tuple[str, str, dict | None]] = []

    def fake_request(method, path, body, timeout):
        calls.append((method, path, body))
        if method == "GET":
            return {"tables": tables}
        table_id = path.split("/")[2]
        result = reports[table_id]
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(dag, "_request", fake_request)
    monkeypatch.setattr("time.sleep", lambda s: None)
    return calls


def test_dag_definition(dag):
    kwargs = dag.DAG.call_args.kwargs
    assert kwargs["dag_id"] == "iceberg_table_maintenance"
    assert kwargs["schedule_interval"] == "0 3 * * *"
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert set(kwargs["params"]) == {"dry_run", "workspace", "max_parallel"}
    assert kwargs["params"]["dry_run"] is False
    assert dag.DEFAULT_MAX_PARALLEL == 1
    assert kwargs["params"]["max_parallel"] == 1


def test_disabled_tables_are_skipped(dag, monkeypatch):
    tables = [_table(1), _table(2, enabled=False), _table(3)]
    calls = _backend(monkeypatch, dag, tables, {"id-1": _ok_report(), "id-3": _ok_report()})
    results = dag.run_iceberg_maintenance(params={})
    assert [r["table"] for r in results] == ["acme.main.silver.t1", "acme.main.silver.t3"]
    assert not any("id-2" in path for _, path, _ in calls)


def test_workspace_filter(dag):
    tables = [_table(1, "acme"), _table(2, "other"), _table(3, "ACME")]
    assert [t["table_id"] for t in dag.select_tables(tables, "acme")] == ["id-1", "id-3"]
    assert len(dag.select_tables(tables, None)) == 3
    assert len(dag.select_tables(tables, "")) == 3


def test_dry_run_param_is_forwarded(dag, monkeypatch):
    calls = _backend(monkeypatch, dag, [_table(1)], {"id-1": _ok_report()})
    dag.run_iceberg_maintenance(params={"dry_run": True})
    runs = [c for c in calls if c[0] == "POST"]
    assert runs == [("POST", "/tables/id-1/run", {"dry_run": True})]


def test_one_failing_table_does_not_stop_the_rest_and_fails_the_run(dag, monkeypatch):
    reports = {
        "id-1": dag.MaintenanceError("boom"),
        "id-2": _ok_report(),
        "id-3": {"status": "error", "steps": {"compact": {"error": "S3 down"}}},
    }
    calls = _backend(monkeypatch, dag, [_table(1), _table(2), _table(3)], reports)
    with pytest.raises(dag.MaintenanceError) as exc:
        dag.run_iceberg_maintenance(params={})
    assert "2 of 3 table(s) failed" in str(exc.value)
    assert "t1" in str(exc.value) and "t3" in str(exc.value)
    # the healthy table was still maintained
    assert any(path == "/tables/id-2/run" for _, path, _ in calls)


def test_status_error_reports_count_as_failures_even_on_http_200(dag, monkeypatch):
    _backend(
        monkeypatch,
        dag,
        [_table(1)],
        {"id-1": {"status": "error", "steps": {"expire_snapshots": {"error": "locked"}}}},
    )
    result = dag.maintain_table(_table(1))
    assert result["ok"] is False
    assert "expire_snapshots: locked" in result["error"]


def test_transient_failures_are_retried(dag, monkeypatch):
    attempts = {"n": 0}

    def flaky(method, path, body, timeout):
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise dag.MaintenanceError("temporarily unavailable")
        return _ok_report()

    monkeypatch.setattr(dag, "_request", flaky)
    result = dag.maintain_table(_table(1), sleep=lambda s: None)
    assert result["ok"] is True
    assert attempts["n"] == 3


def test_gives_up_after_max_attempts(dag, monkeypatch):
    monkeypatch.setattr(dag, "_request", MagicMock(side_effect=dag.MaintenanceError("down")))
    result = dag.maintain_table(_table(1), sleep=lambda s: None)
    assert result["ok"] is False
    assert dag._request.call_count == dag.RUN_ATTEMPTS


def test_disabled_policy_report_is_skipped_not_failed(dag, monkeypatch):
    monkeypatch.setattr(dag, "_request", lambda *a, **k: {"status": "skipped", "steps": {}})
    result = dag.maintain_table(_table(1))
    assert result["ok"] is True and result["skipped"] is True


def test_summary_numbers(dag):
    s = dag.summarize_report(_ok_report())
    assert s["files_before"] == 40
    assert s["files_rewritten"] == 40
    assert s["snapshots_expired"] == 2
    assert s["files_deleted"] == 4
    assert s["orphan_files"] == 1


def test_missing_secret_raises_a_clear_error(dag, monkeypatch):
    monkeypatch.delenv("AUTH_SECRET_KEY", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)
    with pytest.raises(dag.MaintenanceError, match="AUTH_SECRET_KEY"):
        dag._secret()


def test_internal_secret_header_is_sent(dag, monkeypatch):
    seen = {}

    class _Resp:
        def read(self):
            return b'{"tables": []}'

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_urlopen(req, timeout):
        seen["headers"] = dict(req.header_items())
        seen["url"] = req.full_url
        return _Resp()

    monkeypatch.setattr(dag.urllib.request, "urlopen", fake_urlopen)
    assert dag._request("GET", "/tables", None, 5) == {"tables": []}
    assert seen["headers"]["X-internal-secret"] == "test-secret"
    assert seen["url"].endswith("/api/internal/iceberg/maintenance/tables")
