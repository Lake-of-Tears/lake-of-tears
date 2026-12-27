"""Phase 1 tests for Native Semantic & Ontology Layer (#625):
- Alembic 0028 schema & revision chain
- ACL-gated REST API (read / write / owner / outsider)
- Certification locking & schema-drift staleness hook
- Apache Ossie YAML / TOON import-export round-trip & conflict preservation
- Metadata-only embeddings + graceful lexical fallback
- Lake Asset Bundle (LAB) `ontology:` section deployment
"""

from __future__ import annotations

import importlib.util
import sys
import uuid
from datetime import timedelta
from pathlib import Path

import pytest
import yaml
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
    CatalogSchema,
    CatalogTable,
    CatalogTableSemantics,
    SemanticMetric,
    SemanticRelationship,
    SemanticTerm,
    User,
    Workspace,
    WorkspaceMember,
)

_spec = importlib.util.spec_from_file_location(
    "backend_main_ontology_p1", _REPO_ROOT / "backend" / "main.py"
)
backend_main = importlib.util.module_from_spec(_spec)
sys.modules["backend_main_ontology_p1"] = backend_main
_spec.loader.exec_module(backend_main)

client = TestClient(backend_main.app)


@pytest.fixture(name="ont_env")
def ontology_env(monkeypatch):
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
    # Ensure no external AI provider call is attempted by default
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)

    db = Session()
    ws = Workspace(id=uuid.uuid4(), name="Store Ops", slug="store-ops", status="active")
    other_ws = Workspace(id=uuid.uuid4(), name="Other", slug="other-ws", status="active")
    owner = User(id=uuid.uuid4(), email="owner@lake.local", role="user", is_active=True)
    writer = User(id=uuid.uuid4(), email="writer@lake.local", role="user", is_active=True)
    reader = User(id=uuid.uuid4(), email="reader@lake.local", role="user", is_active=True)
    outsider = User(id=uuid.uuid4(), email="outsider@lake.local", role="user", is_active=True)
    db.add_all([ws, other_ws, owner, writer, reader, outsider])
    db.flush()
    db.add_all(
        [
            WorkspaceMember(workspace_id=ws.id, user_id=owner.id, role="admin"),
            WorkspaceMember(workspace_id=ws.id, user_id=writer.id, role="write"),
            WorkspaceMember(workspace_id=ws.id, user_id=reader.id, role="read"),
            WorkspaceMember(workspace_id=other_ws.id, user_id=outsider.id, role="admin"),
        ]
    )

    cat = Catalog(
        id=uuid.uuid4(), name="TMD 291", slug="tmd_291", owner_workspace_id=ws.id
    )
    db.add(cat)
    db.flush()
    gold = CatalogSchema(catalog_id=cat.id, name="gold", slug="gold", tier="gold")
    silver = CatalogSchema(catalog_id=cat.id, name="silver", slug="silver", tier="silver")
    db.add_all([gold, silver])
    db.flush()

    sales_tbl = CatalogTable(
        schema_id=gold.id,
        name="fact_daily_sales",
        slug="fact_daily_sales",
        description="Daily store sales",
        column_defs=[
            {"name": "business_date", "type": "DATE"},
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "net_sales", "type": "DOUBLE"},
            {"name": "cogs_covered", "type": "BOOLEAN"},
        ],
    )
    labor_tbl = CatalogTable(
        schema_id=silver.id,
        name="fact_labor_shifts",
        slug="fact_labor_shifts",
        description="Hourly shift punches",
        column_defs=[
            {"name": "shift_id", "type": "VARCHAR"},
            {"name": "business_date", "type": "DATE"},
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "labor_cost", "type": "DOUBLE"},
        ],
    )
    db.add_all([sales_tbl, labor_tbl])
    db.commit()

    def _headers(user: User, workspace: Workspace = ws) -> dict[str, str]:
        session = auth.create_user_session(db, user, timedelta(hours=1))
        token = auth.create_token({"sub": str(user.id)}, session_id=session.id)
        return {
            "Authorization": f"Bearer {token}",
            "X-Workspace-Id": str(workspace.id),
        }

    yield {
        "db": db,
        "Session": Session,
        "ws": ws,
        "other_ws": other_ws,
        "owner": owner,
        "writer": writer,
        "reader": reader,
        "outsider": outsider,
        "cat": cat,
        "sales": sales_tbl,
        "labor": labor_tbl,
        "headers": _headers,
    }
    db.close()
    backend_main.app.dependency_overrides.pop(database.get_db, None)


def test_alembic_0028_migration_structure():
    mig_path = _REPO_ROOT / "backend" / "alembic" / "versions" / "0028_semantic_ontology.py"
    assert mig_path.exists()
    spec = importlib.util.spec_from_file_location("mig_0028", mig_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.revision == "0028"
    assert mod.down_revision == "0027"
    assert callable(mod.upgrade)
    assert callable(mod.downgrade)
    src = mig_path.read_text(encoding="utf-8")
    for tbl in (
        "catalog_ontology_settings",
        "catalog_table_semantics",
        "catalog_column_profiles",
        "semantic_terms",
        "semantic_term_mappings",
        "semantic_relationships",
        "semantic_metrics",
    ):
        assert f'"{tbl}"' in src


def test_acl_matrix_and_certification_lock(ont_env):
    h_owner = ont_env["headers"](ont_env["owner"])
    h_writer = ont_env["headers"](ont_env["writer"])
    h_reader = ont_env["headers"](ont_env["reader"])
    h_outsider = ont_env["headers"](ont_env["outsider"], ont_env["other_ws"])

    # Outsider gets 403
    assert client.get("/api/catalogs/tmd_291/ontology", headers=h_outsider).status_code == 403

    # Reader can read, search, export, view settings, but cannot create/edit
    assert client.get("/api/catalogs/tmd_291/ontology", headers=h_reader).status_code == 200
    assert client.get("/api/catalogs/tmd_291/ontology/settings", headers=h_reader).status_code == 200
    assert (
        client.post(
            "/api/catalogs/tmd_291/ontology/terms",
            json={"name": "Net Sales", "description": "Gross minus comps"},
            headers=h_reader,
        ).status_code
        == 403
    )

    # Writer can create and edit draft term, but cannot certify or update settings
    r_create = client.post(
        "/api/catalogs/tmd_291/ontology/terms",
        json={
            "name": "Net Sales",
            "description": "Revenue after discounts and voids",
            "synonyms": ["revenue", "sales"],
            "mappings": [{"table": "gold.fact_daily_sales", "column_name": "net_sales"}],
        },
        headers=h_writer,
    )
    assert r_create.status_code == 201
    term_id = r_create.json()["id"]
    assert r_create.json()["certification_status"] == "draft"

    # Writer can edit draft
    r_edit = client.put(
        f"/api/catalogs/tmd_291/ontology/terms/{term_id}",
        json={"description": "Net sales after comps and promos"},
        headers=h_writer,
    )
    assert r_edit.status_code == 200

    # Writer cannot certify or change settings
    assert (
        client.post(
            f"/api/catalogs/tmd_291/ontology/term/{term_id}/certify", headers=h_writer
        ).status_code
        == 403
    )
    assert (
        client.put(
            "/api/catalogs/tmd_291/ontology/settings",
            json={"auto_compile_enabled": True},
            headers=h_writer,
        ).status_code
        == 403
    )

    # Owner certifies term
    r_cert = client.post(
        f"/api/catalogs/tmd_291/ontology/term/{term_id}/certify", headers=h_owner
    )
    assert r_cert.status_code == 200
    assert r_cert.json()["certification_status"] == "certified"

    # Now writer is blocked from modifying or deleting certified term (403)
    assert (
        client.put(
            f"/api/catalogs/tmd_291/ontology/terms/{term_id}",
            json={"description": "Unauthorized overwrite"},
            headers=h_writer,
        ).status_code
        == 403
    )
    assert (
        client.delete(
            f"/api/catalogs/tmd_291/ontology/terms/{term_id}", headers=h_writer
        ).status_code
        == 403
    )

    # Owner can uncertify or update settings
    r_set = client.put(
        "/api/catalogs/tmd_291/ontology/settings",
        json={"auto_compile_enabled": True, "pii_column_patterns": ["^custom_secret"]},
        headers=h_owner,
    )
    assert r_set.status_code == 200
    assert r_set.json()["auto_compile_enabled"] is True


def test_metrics_sql_validation_and_ossie_toon_roundtrip(ont_env):
    h_owner = ont_env["headers"](ont_env["owner"])

    # Reject non-read-only SQL expression
    bad_metric = client.post(
        "/api/catalogs/tmd_291/ontology/metrics",
        json={"name": "Bad", "sql_expression": "DROP TABLE fact_daily_sales"},
        headers=h_owner,
    )
    assert bad_metric.status_code == 400

    # Table semantics + certified metric + relationship + term
    r_tbl = client.put(
        "/api/catalogs/tmd_291/ontology/tables/gold/fact_daily_sales",
        json={
            "grain": "one row per store per business_date",
            "primary_keys": ["store_id", "business_date"],
            "priority": 1,
            "business_rules": ["Always filter cogs_covered = true for COGS %"],
            "columns": [
                {"column_name": "net_sales", "unit": "USD", "semantic_role": "metric"},
            ],
            "certify": True,
        },
        headers=h_owner,
    )
    assert r_tbl.status_code == 200
    assert r_tbl.json()["certification_status"] == "certified"

    r_rel = client.post(
        "/api/catalogs/tmd_291/ontology/relationships",
        json={
            "left_table": "gold.fact_daily_sales",
            "right_table": "silver.fact_labor_shifts",
            "join_keys": [
                {"left_column": "business_date", "right_column": "business_date"},
                {"left_column": "store_id", "right_column": "store_id"},
            ],
            "cardinality": "1:N",
            "description": "Daily sales to hourly labor shifts",
        },
        headers=h_owner,
    )
    assert r_rel.status_code == 201

    r_metric = client.post(
        "/api/catalogs/tmd_291/ontology/metrics",
        json={
            "name": "Total Net Sales",
            "description": "Sum of daily net sales",
            "base_table": "gold.fact_daily_sales",
            "sql_expression": "SUM(net_sales)",
            "required_filters": ["cogs_covered = true"],
            "unit": "USD",
            "tags": ["finance", "sales"],
        },
        headers=h_owner,
    )
    assert r_metric.status_code == 201
    metric_id = r_metric.json()["id"]
    assert (
        client.post(
            f"/api/catalogs/tmd_291/ontology/metric/{metric_id}/certify", headers=h_owner
        ).status_code
        == 200
    )

    # Export as Apache Ossie YAML
    r_ossie = client.get("/api/catalogs/tmd_291/ontology/export?format=ossie", headers=h_owner)
    assert r_ossie.status_code == 200
    ossie_yaml = r_ossie.text
    parsed = yaml.safe_load(ossie_yaml)
    assert parsed["ossie_version"] == "1.0"
    assert len(parsed["sql_attributes"]) == 1
    assert len(parsed["relationships"]) == 1

    # Export as compact TOON
    r_toon = client.get("/api/catalogs/tmd_291/ontology/export?format=toon", headers=h_owner)
    assert r_toon.status_code == 200
    assert "ontology_catalog: tmd_291" in r_toon.text
    assert "Total Net Sales" in r_toon.text
    assert "cogs_covered = true" in r_toon.text

    # Re-import with modified description on UI-certified metric (replace=false, force=false)
    parsed["sql_attributes"][0]["description"] = "Attempted overwrite"
    parsed["terms"] = [
        {"name": "Prime Cost", "description": "COGS plus labor", "synonyms": ["prime"]}
    ]
    r_imp = client.post(
        "/api/catalogs/tmd_291/ontology/import?format=ossie&replace=false&force_overwrite_certified=false",
        json={"content": yaml.safe_dump(parsed)},
        headers=h_owner,
    )
    assert r_imp.status_code == 200
    imp_data = r_imp.json()
    assert "metric:total_net_sales" in imp_data["skipped_certified"]
    assert "table:gold.fact_daily_sales" in imp_data["skipped_certified"]
    assert imp_data["terms_upserted"] == 1

    # Verify certified metric text was protected
    metrics = client.get("/api/catalogs/tmd_291/ontology/metrics", headers=h_owner).json()
    assert metrics[0]["description"] == "Sum of daily net sales"

    # Re-import with force_overwrite_certified=true succeeds
    r_force = client.post(
        "/api/catalogs/tmd_291/ontology/import?format=ossie&replace=false&force_overwrite_certified=true",
        json={"content": yaml.safe_dump(parsed)},
        headers=h_owner,
    )
    assert r_force.status_code == 200
    assert r_force.json()["skipped_certified"] == []
    metrics_after = client.get("/api/catalogs/tmd_291/ontology/metrics", headers=h_owner).json()
    assert metrics_after[0]["description"] == "Attempted overwrite"


def test_metadata_embeddings_and_search_fallback(ont_env, monkeypatch):
    h_owner = ont_env["headers"](ont_env["owner"])
    h_reader = ont_env["headers"](ont_env["reader"])

    # 1. Without AI provider configured -> graceful fallback to lexical + synonym search
    r_t = client.post(
        "/api/catalogs/tmd_291/ontology/terms",
        json={
            "name": "Food Cost Percentage",
            "description": "Food COGS divided by net sales",
            "synonyms": ["food_pct", "cogs_ratio"],
        },
        headers=h_owner,
    )
    assert r_t.status_code == 201
    assert r_t.json()["has_embedding"] is False

    r_search = client.get(
        "/api/catalogs/tmd_291/ontology/search?q=cogs_ratio&kinds=term",
        headers=h_reader,
    )
    assert r_search.status_code == 200
    assert len(r_search.json()) == 1
    assert r_search.json()[0]["slug"] == "food_cost_percentage"

    # 2. With mocked embedding provider -> stores metadata-only embedding & scores via cosine
    class _FakeProvider:
        embedding_model = "fake-embed-v1"

        def embed_texts(self, texts, *, query=False):
            return [[0.9, 0.1, 0.0] if "margin" in t.lower() else [0.1, 0.9, 0.0] for t in texts]

    monkeypatch.setattr("ai_providers.registry.get_active_provider", lambda db=None: _FakeProvider())
    r_m = client.post(
        "/api/catalogs/tmd_291/ontology/metrics",
        json={
            "name": "Gross Margin",
            "description": "Profit margin after COGS",
            "sql_expression": "SUM(net_sales) * 0.7",
        },
        headers=h_owner,
    )
    assert r_m.status_code == 201
    assert r_m.json()["has_embedding"] is True
    assert r_m.json()["embedding_model"] == "fake-embed-v1"

    r_sem = client.get(
        "/api/catalogs/tmd_291/ontology/search?q=margin&kinds=metric",
        headers=h_reader,
    )
    assert r_sem.status_code == 200
    assert r_sem.json()[0]["slug"] == "gross_margin"
    assert r_sem.json()[0]["score"] > 0.7


def test_schema_drift_flips_certified_items_to_stale(ont_env):
    h_owner = ont_env["headers"](ont_env["owner"])
    cat = ont_env["cat"]
    sales = ont_env["sales"]

    # Certify table, relationship, and metric
    client.put(
        "/api/catalogs/tmd_291/ontology/tables/gold/fact_daily_sales",
        json={"grain": "daily per store", "certify": True},
        headers=h_owner,
    )
    rel_id = client.post(
        "/api/catalogs/tmd_291/ontology/relationships",
        json={
            "left_table": "gold.fact_daily_sales",
            "right_table": "silver.fact_labor_shifts",
            "join_keys": [{"left_column": "store_id", "right_column": "store_id"}],
        },
        headers=h_owner,
    ).json()["id"]
    client.post(f"/api/catalogs/tmd_291/ontology/relationship/{rel_id}/certify", headers=h_owner)
    metric_id = client.post(
        "/api/catalogs/tmd_291/ontology/metrics",
        json={
            "name": "Daily Revenue",
            "base_table": "gold.fact_daily_sales",
            "sql_expression": "SUM(net_sales)",
        },
        headers=h_owner,
    ).json()["id"]
    client.post(f"/api/catalogs/tmd_291/ontology/metric/{metric_id}/certify", headers=h_owner)

    # Simulate removing a column via PATCH table endpoint (triggers schema drift)
    r_patch = client.patch(
        f"/api/catalogs/{cat.slug}/schemas/gold/tables/{sales.slug}",
        json={
            "column_defs": [
                {"name": "business_date", "type": "DATE"},
                {"name": "store_id", "type": "VARCHAR"},
            ]
        },
        headers=h_owner,
    )
    assert r_patch.status_code == 200

    ont = client.get("/api/catalogs/tmd_291/ontology", headers=h_owner).json()
    sales_sem = next(t for t in ont["tables"] if t["table_slug"] == "fact_daily_sales")
    assert sales_sem["certification_status"] == "stale"
    assert sales_sem["grain"] == "daily per store"  # text preserved
    assert ont["relationships"][0]["certification_status"] == "stale"
    assert ont["metrics"][0]["certification_status"] == "stale"


def test_lab_bundle_ontology_deploy_protects_ui_certified(ont_env):
    from bundles.deployer import BundleDeployer

    db = ont_env["db"]
    ws = ont_env["ws"]
    owner = ont_env["owner"]
    h_owner = ont_env["headers"](owner)

    # Pre-create a UI-certified term that must NOT be clobbered by bundle deploy
    ui_term = client.post(
        "/api/catalogs/tmd_291/ontology/terms",
        json={"name": "Net Sales", "description": "UI certified definition"},
        headers=h_owner,
    ).json()
    client.post(
        f"/api/catalogs/tmd_291/ontology/term/{ui_term['id']}/certify", headers=h_owner
    )

    manifest = yaml.safe_dump(
        {
            "bundle": {"name": "tmd-ontology-bundle", "version": "1.0.0"},
            "targets": {"dev": {"workspace": ws.slug, "default_catalog": "tmd_291"}},
            "resources": {
                "catalogs": [{"name": "TMD 291"}],
            },
            "ontology": {
                "catalog": "tmd_291",
                "terms": [
                    {
                        "name": "Net Sales",
                        "description": "Bundle attempt to overwrite",
                        "certification_status": "certified",
                    },
                    {
                        "name": "Labor Percentage",
                        "description": "Total labor cost / net sales",
                        "synonyms": ["labor_pct"],
                        "certification_status": "certified",
                    },
                ],
                "metrics": [
                    {
                        "name": "Bundle Sales",
                        "base_table": "gold.fact_daily_sales",
                        "sql_expression": "SUM(net_sales)",
                        "certification_status": "certified",
                    }
                ],
            },
        }
    )

    resp = BundleDeployer.deploy(
        db=db,
        workspace=ws,
        user=owner,
        manifest_content=manifest,
        manifest_format="yaml",
        target_name="dev",
    )
    assert resp.status == "active"
    assert "ontology" in resp.resources_map
    assert len(resp.resources_map["ontology"]) == 2  # labor_percentage + bundle_sales

    # Verify UI-certified term was preserved and bundle-managed items were created
    terms = {
        t["slug"]: t
        for t in client.get("/api/catalogs/tmd_291/ontology/terms", headers=h_owner).json()
    }
    assert terms["net_sales"]["description"] == "UI certified definition"
    assert terms["labor_percentage"]["managed_by"] == "bundle"
    assert terms["labor_percentage"]["certification_status"] == "certified"

    # Re-deploy with updated bundle-managed term -> deterministically updates
    manifest_v2 = manifest.replace(
        "Total labor cost / net sales", "Total hourly + GM salary / net sales"
    )
    resp2 = BundleDeployer.deploy(
        db=db,
        workspace=ws,
        user=owner,
        manifest_content=manifest_v2,
        manifest_format="yaml",
        target_name="dev",
    )
    assert resp2.status == "active"
    terms_v2 = {
        t["slug"]: t
        for t in client.get("/api/catalogs/tmd_291/ontology/terms", headers=h_owner).json()
    }
    assert terms_v2["labor_percentage"]["description"] == "Total hourly + GM salary / net sales"
    assert terms_v2["net_sales"]["description"] == "UI certified definition"
