"""Phase 2 tests for Deterministic DuckDB Data Profiler, PII Safety & Airflow DAG (#626)."""

from __future__ import annotations

import importlib.util
import sys
import types
import uuid
from datetime import timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.dialects.sqlite.base import SQLiteTypeCompiler
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

SQLiteTypeCompiler.visit_JSONB = SQLiteTypeCompiler.visit_JSON

_REPO_ROOT = Path(__file__).resolve().parent.parent
backend_dir = str(_REPO_ROOT / "backend")
if backend_dir not in sys.path:
    sys.path.insert(0, backend_dir)

import auth  # noqa: E402
import database  # noqa: E402
from models import (  # noqa: E402
    Base,
    Catalog,
    CatalogColumnProfile,
    CatalogSchema,
    CatalogTable,
    IcebergTable,
    User,
    Workspace,
    WorkspaceMember,
)
from ontology import profiler  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "backend_main_ontology_p2", _REPO_ROOT / "backend" / "main.py"
)
backend_main = importlib.util.module_from_spec(_spec)
sys.modules["backend_main_ontology_p2"] = backend_main
_spec.loader.exec_module(backend_main)

client = TestClient(backend_main.app)


@pytest.fixture(name="prof_env")
def profiler_env(tmp_path):
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, autoflush=False)

    def _get_db():
        db = Session()
        try:
            yield db
        finally:
            db.close()

    backend_main.app.dependency_overrides[database.get_db] = _get_db

    # Write a realistic Parquet dataset with low-card, high-card, dates, all-null, and PII columns
    n = 65
    tbl_data = pa.table(
        {
            "order_id": [f"ORD-{i:04d}" for i in range(n)],
            "category": ["Food", "Paper & Packaging", "Beverages", "Food", "Food"] * 13,
            "business_date": [f"2026-10-{(i % 28) + 1:02d}" for i in range(n)],
            "customer_email": [f"guest{i}@example.com" for i in range(n)],
            "hourly_wage": [18.5 + (i % 5) for i in range(n)],
            "contact_blob": [f"555-123-{1000 + i}" for i in range(n)],  # value-detected phone PII
            "empty_col": pa.array([None] * n, type=pa.string()),
            "net_sales": [100.0 + i for i in range(n)],
        }
    )
    parquet_path = tmp_path / "orders.parquet"
    pq.write_table(tbl_data, parquet_path)

    db = Session()
    ws = Workspace(id=uuid.uuid4(), name="Ops", slug="ops", status="active")
    owner = User(id=uuid.uuid4(), email="owner2@lake.local", role="user", is_active=True)
    writer = User(id=uuid.uuid4(), email="writer2@lake.local", role="user", is_active=True)
    reader = User(id=uuid.uuid4(), email="reader2@lake.local", role="user", is_active=True)
    db.add_all([ws, owner, writer, reader])
    db.flush()
    db.add_all(
        [
            WorkspaceMember(workspace_id=ws.id, user_id=owner.id, role="admin"),
            WorkspaceMember(workspace_id=ws.id, user_id=writer.id, role="write"),
            WorkspaceMember(workspace_id=ws.id, user_id=reader.id, role="read"),
        ]
    )

    cat = Catalog(id=uuid.uuid4(), name="Store", slug="store_ops", owner_workspace_id=ws.id)
    db.add(cat)
    db.flush()
    gold = CatalogSchema(catalog_id=cat.id, name="gold", slug="gold", tier="gold")
    db.add(gold)
    db.flush()

    orders = CatalogTable(
        schema_id=gold.id,
        name="orders",
        slug="orders",
        format="parquet",
        s3_path_pattern=str(parquet_path),
    )
    broken = CatalogTable(
        schema_id=gold.id,
        name="broken_table",
        slug="broken_table",
        format="parquet",
        s3_path_pattern=str(tmp_path / "does_not_exist.parquet"),
    )
    db.add_all([orders, broken])
    db.commit()

    def _headers(user: User) -> dict[str, str]:
        session = auth.create_user_session(db, user, timedelta(hours=1))
        token = auth.create_token({"sub": str(user.id)}, session_id=session.id)
        return {"Authorization": f"Bearer {token}", "X-Workspace-Id": str(ws.id)}

    yield {
        "db": db,
        "tmp_path": tmp_path,
        "ws": ws,
        "cat": cat,
        "gold": gold,
        "orders": orders,
        "broken": broken,
        "owner": owner,
        "writer": writer,
        "reader": reader,
        "headers": _headers,
    }
    db.close()
    backend_main.app.dependency_overrides.pop(database.get_db, None)


def test_profiler_parquet_stats_pii_and_failure_isolation(prof_env):
    h_reader = prof_env["headers"](prof_env["reader"])
    h_writer = prof_env["headers"](prof_env["writer"])
    db = prof_env["db"]
    orders = prof_env["orders"]

    # Read-only user gets 403
    assert (
        client.post("/api/catalogs/store_ops/ontology/profile", headers=h_reader).status_code == 403
    )

    # Writer triggers profiling -> orders succeeds, broken_table skips cleanly
    resp = client.post("/api/catalogs/store_ops/ontology/profile", headers=h_writer)
    assert resp.status_code == 200
    data = resp.json()
    assert data["tables_profiled"] == 1
    assert data["columns_profiled"] == 8
    assert data["pii_columns_redacted"] == 3  # customer_email, hourly_wage, contact_blob
    assert len(data["skipped"]) == 1
    assert data["skipped"][0]["table"] == "gold.broken_table"

    profs = {
        p.column_name: p
        for p in db.query(CatalogColumnProfile)
        .filter(CatalogColumnProfile.table_id == orders.id)
        .all()
    }

    # Unique key column (65 distinct > 50 limit -> distinct_values is None, is_unique True)
    assert profs["order_id"].is_unique is True
    assert profs["order_id"].distinct_ratio == 1.0
    assert profs["order_id"].distinct_values is None
    assert len(profs["order_id"].sample_values) == 5

    # Low-cardinality enum column -> exact sorted distinct_values
    assert profs["category"].distinct_values == ["Beverages", "Food", "Paper & Packaging"]
    assert profs["category"].is_unique is False

    # Date format inferred
    assert profs["business_date"].date_format == "YYYY-MM-DD"
    assert profs["business_date"].semantic_role == "date"

    # All-NULL column
    assert profs["empty_col"].null_rate == 1.0

    # PII columns NEVER store sample_values or distinct_values in Postgres
    for pii_col in ("customer_email", "hourly_wage", "contact_blob"):
        assert profs[pii_col].semantic_role == "pii"
        assert profs[pii_col].sample_values is None
        assert profs[pii_col].distinct_values is None


def test_reprofiling_preserves_human_annotations(prof_env):
    h_owner = prof_env["headers"](prof_env["owner"])
    h_writer = prof_env["headers"](prof_env["writer"])
    db = prof_env["db"]
    orders = prof_env["orders"]

    # Human edits & certifies column description/unit/role
    r_upd = client.put(
        "/api/catalogs/store_ops/ontology/tables/gold/orders",
        json={
            "columns": [
                {
                    "column_name": "net_sales",
                    "description": "Certified net revenue after discounts",
                    "unit": "USD",
                    "semantic_role": "metric",
                    "certified": True,
                }
            ]
        },
        headers=h_owner,
    )
    assert r_upd.status_code == 200

    # Re-profile -> statistical fields populated, human fields preserved
    r_prof = client.post(
        "/api/catalogs/store_ops/ontology/profile",
        json={"table_ids": [str(orders.id)]},
        headers=h_writer,
    )
    assert r_prof.status_code == 200

    prof = (
        db.query(CatalogColumnProfile)
        .filter(
            CatalogColumnProfile.table_id == orders.id,
            CatalogColumnProfile.column_name == "net_sales",
        )
        .one()
    )
    assert prof.description == "Certified net revenue after discounts"
    assert prof.unit == "USD"
    assert prof.semantic_role == "metric"
    assert prof.certified is True
    assert prof.null_rate == 0.0
    assert prof.profiled_at is not None


def test_profiler_supports_iceberg_tables(prof_env):
    from pyiceberg.catalog.sql import SqlCatalog

    tmp_path = prof_env["tmp_path"]
    db = prof_env["db"]
    gold = prof_env["gold"]
    cat = prof_env["cat"]

    wh_dir = tmp_path / "ice_wh"
    wh_dir.mkdir()
    ice_cat = SqlCatalog(
        "local_ice",
        **{
            "uri": f"sqlite:///{tmp_path / 'ice_cat.db'}",
            "warehouse": f"file://{wh_dir}",
        },
    )
    ice_cat.create_namespace("gold")
    arrow_tbl = pa.table(
        {
            "store_id": ["291", "291", "292"],
            "channel": ["Dine-In", "Delivery", "Pickup"],
            "amount": [10.0, 20.0, 30.0],
        }
    )
    ice_tbl = ice_cat.create_table("gold.ice_sales", schema=arrow_tbl.schema)
    ice_tbl.append(arrow_tbl)

    con = duckdb.connect()
    try:
        from table_scan import ensure_iceberg_loaded

        if not ensure_iceberg_loaded(con):
            pytest.skip("DuckDB iceberg extension unavailable in test environment")
    finally:
        con.close()

    cat_tbl = CatalogTable(
        schema_id=gold.id,
        name="ice_sales",
        slug="ice_sales",
        format="iceberg",
        s3_path_pattern=ice_tbl.metadata.location,
    )
    db.add(cat_tbl)
    db.flush()
    db.add(
        IcebergTable(
            table_id=cat_tbl.id,
            location=ice_tbl.metadata.location,
            metadata_location=ice_tbl.metadata_location,
            current_snapshot_id=ice_tbl.current_snapshot().snapshot_id,
        )
    )
    db.commit()

    res = profiler.profile_catalog(db, cat, table_ids=[cat_tbl.id])
    assert res["tables_profiled"] == 1
    assert res["columns_profiled"] == 3
    prof_ch = (
        db.query(CatalogColumnProfile)
        .filter(
            CatalogColumnProfile.table_id == cat_tbl.id,
            CatalogColumnProfile.column_name == "channel",
        )
        .one()
    )
    assert prof_ch.distinct_values == ["Delivery", "Dine-In", "Pickup"]


def test_profiler_respects_rss_ceiling_and_internal_api(prof_env, monkeypatch):
    db = prof_env["db"]
    cat = prof_env["cat"]

    # Force RSS above ceiling -> gracefully skips without crashing
    monkeypatch.setattr(profiler, "_current_rss_mb", lambda: 9999.0)
    monkeypatch.setattr(profiler, "_max_rss_mb", lambda: 1024.0)
    res = profiler.profile_catalog(db, cat)
    assert res["tables_profiled"] == 0
    assert len(res["skipped"]) == 2
    assert "RSS ceiling" in res["skipped"][0]["reason"]

    # Internal maintenance endpoint rejects missing/wrong secret, accepts valid secret
    assert client.get("/api/internal/ontology/catalogs").status_code == 403
    r_int = client.get(
        "/api/internal/ontology/catalogs",
        headers={"X-Internal-Secret": auth.SECRET_KEY},
    )
    assert r_int.status_code == 200
    cats = r_int.json()["catalogs"]
    assert any(c["catalog_slug"] == "store_ops" and c["profiling_enabled"] is True for c in cats)


def test_ontology_maintenance_dag_loads_and_executes(monkeypatch):
    # Provide minimal airflow stub if airflow is not installed in unit-test venv
    if "airflow" not in sys.modules:
        airflow_mod = types.ModuleType("airflow")
        ops_mod = types.ModuleType("airflow.operators")
        py_mod = types.ModuleType("airflow.operators.python")

        class _StubDAG:
            def __init__(self, dag_id, **kwargs):
                self.dag_id = dag_id
                self.kwargs = kwargs

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        class _StubPythonOperator:
            def __init__(self, task_id, python_callable, **kwargs):
                self.task_id = task_id
                self.python_callable = python_callable

        airflow_mod.DAG = _StubDAG
        py_mod.PythonOperator = _StubPythonOperator
        sys.modules["airflow"] = airflow_mod
        sys.modules["airflow.operators"] = ops_mod
        sys.modules["airflow.operators.python"] = py_mod

    dag_path = _REPO_ROOT / "pipeline" / "dags" / "ontology_maintenance_dag.py"
    spec = importlib.util.spec_from_file_location("ontology_maintenance_dag_test", dag_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    assert mod.dag.dag_id == "ontology_maintenance"

    calls: list[tuple[str, str]] = []

    def _fake_req(method, path, body, timeout):
        calls.append((method, path))
        if path == "/catalogs":
            return {
                "catalogs": [
                    {
                        "catalog_id": "cat-1",
                        "catalog_slug": "store_ops",
                        "workspace": "ops",
                        "profiling_enabled": True,
                        "auto_compile_enabled": True,
                    },
                    {
                        "catalog_id": "cat-2",
                        "catalog_slug": "disabled_cat",
                        "workspace": "ops",
                        "profiling_enabled": False,
                        "auto_compile_enabled": False,
                    },
                ]
            }
        if path.endswith("/profile"):
            return {
                "tables_profiled": 2,
                "tables_total": 2,
                "columns_profiled": 10,
                "pii_columns_redacted": 1,
            }
        if path.endswith("/compile"):
            return {"status": "completed"}
        return {}

    monkeypatch.setattr(mod, "_request", _fake_req)
    results = mod.run_ontology_maintenance(params={"dry_run": False, "workspace": "ops"})
    assert len(results) == 1
    assert calls == [
        ("GET", "/catalogs"),
        ("POST", "/catalogs/cat-1/profile"),
        ("POST", "/catalogs/cat-1/compile"),
    ]
