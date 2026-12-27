"""Phase 4 tests for Opt-In LLM Auto-Compiler, DuckDB-Verified FK Discovery & Lake UI (#627)."""

from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
import uuid
from datetime import timedelta
from pathlib import Path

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
    SemanticRelationship,
    SemanticTerm,
    User,
    Workspace,
    WorkspaceMember,
)
from ontology import profiler  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "backend_main_ontology_p4", _REPO_ROOT / "backend" / "main.py"
)
backend_main = importlib.util.module_from_spec(_spec)
sys.modules["backend_main_ontology_p4"] = backend_main
_spec.loader.exec_module(backend_main)

client = TestClient(backend_main.app)


@pytest.fixture(name="comp_env")
def compiler_env(tmp_path, monkeypatch):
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
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    pq.write_table(
        pa.table(
            {
                "store_id": ["291", "292"],
                "store_name": ["Sheridan", "Lakewood"],
            }
        ),
        tmp_path / "dim_store.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "sale_id": ["S-1", "S-2", "S-3"],
                "store_id": ["291", "291", "292"],
                "customer_email": ["a@b.com", "c@d.com", "e@f.com"],
                "net_sales": [100.0, 200.0, 300.0],
            }
        ),
        tmp_path / "fact_sales.parquet",
    )

    db = Session()
    ws = Workspace(id=uuid.uuid4(), name="Comp WS", slug="comp-ws", status="active")
    owner = User(id=uuid.uuid4(), email="owner4@lake.local", role="user", is_active=True)
    writer = User(id=uuid.uuid4(), email="writer4@lake.local", role="user", is_active=True)
    reader = User(id=uuid.uuid4(), email="reader4@lake.local", role="user", is_active=True)
    db.add_all([ws, owner, writer, reader])
    db.flush()
    db.add_all(
        [
            WorkspaceMember(workspace_id=ws.id, user_id=owner.id, role="admin"),
            WorkspaceMember(workspace_id=ws.id, user_id=writer.id, role="write"),
            WorkspaceMember(workspace_id=ws.id, user_id=reader.id, role="read"),
        ]
    )

    cat = Catalog(id=uuid.uuid4(), name="Comp Cat", slug="comp_cat", owner_workspace_id=ws.id)
    db.add(cat)
    db.flush()
    gold = CatalogSchema(catalog_id=cat.id, name="gold", slug="gold", tier="gold")
    db.add(gold)
    db.flush()

    t_store = CatalogTable(
        schema_id=gold.id,
        name="dim_store",
        slug="dim_store",
        s3_path_pattern=str(tmp_path / "dim_store.parquet"),
        column_defs=[
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "store_name", "type": "VARCHAR"},
        ],
    )
    t_sales = CatalogTable(
        schema_id=gold.id,
        name="fact_sales",
        slug="fact_sales",
        s3_path_pattern=str(tmp_path / "fact_sales.parquet"),
        column_defs=[
            {"name": "sale_id", "type": "VARCHAR"},
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "customer_email", "type": "VARCHAR"},
            {"name": "net_sales", "type": "DOUBLE"},
        ],
    )
    db.add_all([t_store, t_sales])
    db.commit()

    # Profile deterministically first so compiler has uniqueness stats + PII flags
    profiler.profile_catalog(db, cat)

    def _headers(user: User) -> dict[str, str]:
        session = auth.create_user_session(db, user, timedelta(hours=1))
        token = auth.create_token({"sub": str(user.id)}, session_id=session.id)
        return {"Authorization": f"Bearer {token}", "X-Workspace-Id": str(ws.id)}

    yield {
        "db": db,
        "ws": ws,
        "cat": cat,
        "t_store": t_store,
        "t_sales": t_sales,
        "owner": owner,
        "writer": writer,
        "reader": reader,
        "headers": _headers,
    }
    db.close()
    backend_main.app.dependency_overrides.pop(database.get_db, None)


def test_compile_acl_and_unconfigured_provider_guard(comp_env):
    h_owner = comp_env["headers"](comp_env["owner"])
    h_writer = comp_env["headers"](comp_env["writer"])
    h_reader = comp_env["headers"](comp_env["reader"])

    # Read and write users get 403
    assert client.post("/api/catalogs/comp_cat/ontology/compile", headers=h_reader).status_code == 403
    assert client.post("/api/catalogs/comp_cat/ontology/compile", headers=h_writer).status_code == 403

    # Owner gets 503 with clear guidance when no AI provider is configured
    r_unconf = client.post(
        "/api/catalogs/comp_cat/ontology/compile",
        json={"sync": True},
        headers=h_owner,
    )
    assert r_unconf.status_code == 503
    assert "AI provider" in r_unconf.json()["detail"]


def test_auto_compiler_respects_certified_and_verifies_fks_in_duckdb(comp_env, monkeypatch):
    h_owner = comp_env["headers"](comp_env["owner"])
    db = comp_env["db"]
    t_sales = comp_env["t_sales"]

    # Pre-certify dim_store table semantics & a term so compiler MUST NOT overwrite them
    r_cert_tbl = client.put(
        "/api/catalogs/comp_cat/ontology/tables/gold/dim_store",
        json={"grain": "Human-certified store master", "certify": True},
        headers=h_owner,
    )
    assert r_cert_tbl.status_code == 200
    cert_term = client.post(
        "/api/catalogs/comp_cat/ontology/terms",
        json={"name": "Net Sales", "description": "Certified human revenue term"},
        headers=h_owner,
    ).json()
    client.post(
        f"/api/catalogs/comp_cat/ontology/term/{cert_term['id']}/certify", headers=h_owner
    )

    class _FakeAIProvider:
        embedding_model = "mock-embed-1"

        def embed_texts(self, texts, *, query=False):
            return [[0.5, 0.5] for _ in texts]

        def generate(self, prompt, *, system=None, model=None, temperature=None):
            if "foreign-key join relationships" in prompt:
                return json.dumps(
                    {
                        "relationships": [
                            {
                                # Valid join: matches 291 & 292 in DuckDB (dim_store.store_id is unique, fact_sales.store_id is non-unique -> 1:N)
                                "left_table": "gold.dim_store",
                                "right_table": "gold.fact_sales",
                                "left_column": "store_id",
                                "right_column": "store_id",
                                "description": "Store dimension to sales facts",
                            },
                            {
                                # Hallucinated join: 0 matched rows in DuckDB -> MUST BE REJECTED
                                "left_table": "gold.dim_store",
                                "right_table": "gold.fact_sales",
                                "left_column": "store_name",
                                "right_column": "sale_id",
                                "description": "Bogus join",
                            },
                        ]
                    }
                )
            # Per-table extraction for uncertified fact_sales
            return json.dumps(
                {
                    "description": "Transactional sales facts",
                    "grain": "one row per sale_id",
                    "primary_keys": ["sale_id"],
                    "business_rules": ["Exclude cancelled sales"],
                    "columns": [
                        {
                            "column_name": "net_sales",
                            "description": "Net sale amount",
                            "unit": "USD",
                            "semantic_role": "metric",
                        },
                        {
                            # Attempt to downgrade PII column -> compiler must keep 'pii'!
                            "column_name": "customer_email",
                            "description": "Customer email",
                            "semantic_role": "text",
                        },
                    ],
                    "terms": [
                        {
                            "name": "Net Sales",
                            "description": "LLM attempt to overwrite certified term",
                        },
                        {
                            "name": "Sale Revenue",
                            "description": "Per-transaction sales revenue",
                            "synonyms": ["txn_revenue"],
                            "column_name": "net_sales",
                        },
                    ],
                    "metrics": [
                        {
                            "name": "Total Sales",
                            "description": "Sum of net_sales",
                            "sql_expression": "SUM(net_sales)",
                            "unit": "USD",
                        }
                    ],
                }
            )

    monkeypatch.setattr("ai_providers.registry.get_active_provider", lambda db=None: _FakeAIProvider())

    r_comp = client.post(
        "/api/catalogs/comp_cat/ontology/compile",
        json={"include_relationships": True, "sync": True},
        headers=h_owner,
    )
    assert r_comp.status_code == 200
    job = r_comp.json()
    assert job["status"] == "completed"
    assert job["tables_skipped_certified"] == 1
    assert job["tables_done"] == 1
    assert job["terms_drafted"] == 1
    assert job["metrics_drafted"] == 1
    assert job["relationships_verified"] == 1
    assert job["relationships_rejected"] == 1

    # Job status endpoint works
    r_job = client.get(
        f"/api/catalogs/comp_cat/ontology/jobs/{job['job_id']}", headers=h_owner
    )
    assert r_job.status_code == 200
    assert r_job.json()["relationships_verified"] == 1

    # Verify certified items were untouched
    ont = client.get("/api/catalogs/comp_cat/ontology", headers=h_owner).json()
    store_sem = next(t for t in ont["tables"] if t["table_slug"] == "dim_store")
    assert store_sem["grain"] == "Human-certified store master"
    assert store_sem["certification_status"] == "certified"

    net_sales_term = next(t for t in ont["terms"] if t["slug"] == "net_sales")
    assert net_sales_term["description"] == "Certified human revenue term"
    assert net_sales_term["certification_status"] == "certified"

    # Verify drafted term & metric exist as drafts
    sale_rev = next(t for t in ont["terms"] if t["slug"] == "sale_revenue")
    assert sale_rev["certification_status"] == "draft"
    assert sale_rev["has_embedding"] is True

    # Verify PII role was NOT downgraded
    email_prof = (
        db.query(CatalogColumnProfile)
        .filter(
            CatalogColumnProfile.table_id == t_sales.id,
            CatalogColumnProfile.column_name == "customer_email",
        )
        .one()
    )
    assert email_prof.semantic_role == "pii"
    assert email_prof.sample_values is None

    # Verify ONLY the DuckDB-verified FK was persisted with deterministic 1:N cardinality
    rels = db.query(SemanticRelationship).all()
    assert len(rels) == 1
    assert rels[0].verified_by_data is True
    assert rels[0].cardinality == "1:N"


def test_catalog_ui_ontology_template_and_js_syntax():
    html = (_REPO_ROOT / "ui" / "templates" / "catalog.html").read_text(encoding="utf-8")
    assert 'id="ontology-drawer"' in html
    assert 'id="ontology-import-modal"' in html
    assert 'id="tab-btn-semantics"' in html
    assert 'id="drawer-tab-semantics"' in html
    assert "openCatalogOntology(" in html
    assert "/static/js/controllers/ontology.js" in html
    assert 'html[data-theme="light"] #ontology-drawer' in html

    js_path = _REPO_ROOT / "ui" / "static" / "js" / "controllers" / "ontology.js"
    assert js_path.exists()
    node_bin = shutil.which("node")
    if node_bin:
        res = subprocess.run([node_bin, "--check", str(js_path)], capture_output=True, text=True)
        assert res.returncode == 0, f"JS syntax error in ontology.js: {res.stderr}"
        cat_js = _REPO_ROOT / "ui" / "static" / "js" / "controllers" / "catalog.js"
        res2 = subprocess.run([node_bin, "--check", str(cat_js)], capture_output=True, text=True)
        assert res2.returncode == 0, f"JS syntax error in catalog.js: {res2.stderr}"
