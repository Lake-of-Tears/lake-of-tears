"""Integration and API unit tests for Lake Asset Bundles deployment engine and REST API suite (#423)."""

from __future__ import annotations

import ast
import importlib.util
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.testclient import TestClient


# Handle SQLite JSONB compilation in unit test environment
@compiles(JSONB, "sqlite")
def _compile_jsonb_sqlite(type_, compiler, **kw):
    return "TEXT"


backend_dir = str(Path(__file__).parents[1] / "backend")
if backend_dir not in sys.path:
    sys.path.insert(0, backend_dir)

import auth  # noqa: E402
import database  # noqa: E402
import pipeline_service  # noqa: E402
import storage_service  # noqa: E402
from database import Base  # noqa: E402
from models import (  # noqa: E402
    Catalog,
    CatalogTable,
    DeletedCatalogAsset,
    PipelineMetadata,
    User,
    Workspace,
    WorkspaceBundle,
    WorkspaceDashboard,
    WorkspaceMember,
)

spec = importlib.util.spec_from_file_location(
    "backend_main_bundles", Path(__file__).parents[1] / "backend" / "main.py"
)
backend_main = importlib.util.module_from_spec(spec)
sys.modules["backend_main_bundles"] = backend_main
spec.loader.exec_module(backend_main)
app = backend_main.app

from backend.bundles import (  # noqa: E402
    generate_bundle_dag_code,
    parse_bundle_str,
)

SAMPLE_CUSTOMER360_TOON = """
bundle:
  name: customer360-medallion
  version: 0.1.0
  author: data-team@lake.local
  description: Customer 360 Medallion Architecture

variables:
  raw_bucket:
    default: datalake-bronze
    type: string

targets:
  dev:
    workspace: dev-workspace
    default_catalog: main_lake
    variables:
      raw_bucket: datalake-dev
  prod:
    workspace: prod-workspace
    default_catalog: main_lake
    variables:
      raw_bucket: datalake-prod

resources:
  catalogs[1]{name,description}:
    main_lake,Primary analytics lakehouse catalog

  schemas[3]{catalog,name,tier,description}:
    main_lake,bronze,bronze,Raw ingested customer events
    main_lake,silver,silver,Cleaned customer entities
    main_lake,gold,gold,Aggregated revenue analytical marts

  tables[2]{name,catalog,schema,format,s3_path_pattern}:
    raw_customers,main_lake,bronze,parquet,"s3://${var.raw_bucket}/customers/*.parquet"
    dim_customers,main_lake,silver,parquet,"s3://${var.raw_bucket}/silver/dim_customers/*.parquet"

  vector_indexes[1]{name,table,column,metric}:
    customer_notes_idx,main_lake.silver.dim_customers,notes,cosine

  pipelines:
    customer_medallion_pipeline:
      description: Daily ingestion and medallion dimensional build
      schedule: "0 2 * * *"
      tasks[3]{name,type,entrypoint,upstream_tasks}:
        extract_events,duckdb_sql,sql/extract.sql,[]
        clean_silver,duckdb_sql,sql/silver_transform.sql,[extract_events]
        build_gold_marts,duckdb_sql,sql/gold_marts.sql,[clean_silver]

  dashboards:
    executive_overview:
      description: Executive KPI Dashboard
      widgets:
        revenue_metric:
          type: metric
          query: "SELECT sum(ltv) FROM main_lake.gold.customer_ltv"
          width: 4
          height: 2
"""


# Customer 360 plus a second pipeline, and the original with its dashboard removed,
# used to exercise redeploys that drop resources from the manifest (#511).
TWO_PIPELINE_TOON = SAMPLE_CUSTOMER360_TOON.replace(
    "  dashboards:\n",
    """    backfill_pipeline:
      description: One-off historical backfill
      schedule: "@once"
      tasks[1]{name,type,entrypoint,upstream_tasks}:
        backfill_events,duckdb_sql,sql/backfill.sql,[]

  dashboards:
""",
)
NO_DASHBOARDS_TOON = SAMPLE_CUSTOMER360_TOON.split("  dashboards:")[0]


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest.fixture
def db_session(tmp_path):
    """Temporary SQLite test database session with StaticPool."""
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(bind=engine)
    session_factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
    session = session_factory()
    yield session
    session.close()


@pytest.fixture
def mock_dags_dir(tmp_path):
    """Temporary Airflow DAGs directory."""
    dags_dir = tmp_path / "airflow_dags"
    dags_dir.mkdir(parents=True, exist_ok=True)
    with patch.object(pipeline_service, "get_airflow_dags_dir", return_value=dags_dir):
        yield dags_dir


@pytest.fixture
def test_setup(db_session: Session):
    """Create test users, workspace, and workspace memberships."""
    ws_id = uuid.uuid4()
    workspace = Workspace(
        id=ws_id,
        name="Data Platform",
        slug="data-platform",
        status="active",
        created_at=datetime.now(UTC),
    )
    db_session.add(workspace)

    # Admin user
    admin_user = User(
        id=uuid.uuid4(),
        email="admin@lake.local",
        display_name="Admin User",
        role="user",
        is_active=True,
    )
    db_session.add(admin_user)
    db_session.flush()

    admin_membership = WorkspaceMember(
        id=uuid.uuid4(),
        workspace_id=workspace.id,
        user_id=admin_user.id,
        role="admin",
    )
    db_session.add(admin_membership)

    # Read-only viewer
    viewer_user = User(
        id=uuid.uuid4(),
        email="viewer@lake.local",
        display_name="Viewer User",
        role="user",
        is_active=True,
    )
    db_session.add(viewer_user)
    db_session.flush()

    viewer_membership = WorkspaceMember(
        id=uuid.uuid4(),
        workspace_id=workspace.id,
        user_id=viewer_user.id,
        role="viewer",
    )
    db_session.add(viewer_membership)

    # Other workspace
    other_ws = Workspace(
        id=uuid.uuid4(),
        name="Other Workspace",
        slug="other-ws",
        status="active",
        created_at=datetime.now(UTC),
    )
    db_session.add(other_ws)

    db_session.commit()

    return {
        "workspace": workspace,
        "admin_user": admin_user,
        "viewer_user": viewer_user,
        "other_workspace": other_ws,
    }


@pytest.fixture
def client_admin(db_session: Session, test_setup: dict, mock_dags_dir: Path):
    """Test client authenticated as admin user."""
    admin_user = test_setup["admin_user"]
    ws = test_setup["workspace"]

    app.dependency_overrides[database.get_db] = lambda: db_session
    app.dependency_overrides[auth.get_current_user] = lambda: admin_user

    test_client = TestClient(app, cookies={"lake_active_workspace": str(ws.id)})
    yield test_client
    app.dependency_overrides.clear()


@pytest.fixture
def client_viewer(db_session: Session, test_setup: dict, mock_dags_dir: Path):
    """Test client authenticated as viewer (read-only) user."""
    viewer_user = test_setup["viewer_user"]
    ws = test_setup["workspace"]

    app.dependency_overrides[database.get_db] = lambda: db_session
    app.dependency_overrides[auth.get_current_user] = lambda: viewer_user

    test_client = TestClient(app, cookies={"lake_active_workspace": str(ws.id)})
    yield test_client
    app.dependency_overrides.clear()


# ── Unit Tests: DAG Code Generation ──────────────────────────────────────────


def test_generate_bundle_dag_code_valid():
    """Verify that multi-task bundle pipelines compile into syntactically valid Python DAGs."""
    spec = parse_bundle_str(SAMPLE_CUSTOMER360_TOON, format="toon")
    pipeline = spec.resources.pipelines[0]

    dag_id, code = generate_bundle_dag_code(
        workspace_slug="analytics",
        bundle_name="customer360",
        target_name="dev",
        pipeline=pipeline,
    )

    assert dag_id == "ws_analytics_customer360_customer_medallion_pipeline"
    assert "from airflow import DAG" in code
    assert "task_extract_events" in code
    assert "task_clean_silver" in code
    assert "task_build_gold_marts" in code
    assert "task_extract_events >> task_clean_silver" in code
    assert "task_clean_silver >> task_build_gold_marts" in code

    # Verify abstract syntax tree parse succeeds without syntax errors
    parsed_ast = ast.parse(code)
    assert parsed_ast is not None


# ── REST API Integration Tests: Validate ─────────────────────────────────────


def test_validate_bundle_endpoint_valid_manifest(client_admin: TestClient, test_setup: dict):
    """Test POST /api/bundles/validate with a valid TOON manifest."""
    ws = test_setup["workspace"]
    resp = client_admin.post(
        f"/api/bundles/validate?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )

    assert resp.status_code == 200
    data = resp.json()
    assert data["valid"] is True
    assert data["bundle_name"] == "customer360-medallion"
    assert data["target"] == "dev"
    assert len(data["errors"]) == 0
    assert "diff" in data
    assert data["diff"]["summary"]["create"] >= 3
    assert data["resolved_bundle"] is not None


def test_validate_bundle_endpoint_syntax_error(client_admin: TestClient, test_setup: dict):
    """Test POST /api/bundles/validate with malformed manifest content."""
    ws = test_setup["workspace"]
    resp = client_admin.post(
        f"/api/bundles/validate?workspace_slug={ws.slug}",
        json={
            "manifest_content": "bundle: {invalid_syntax [}",
            "manifest_format": "yaml",
        },
    )

    assert resp.status_code == 200
    data = resp.json()
    assert data["valid"] is False
    assert len(data["errors"]) > 0
    assert "Manifest parse error" in data["errors"][0]


def test_validate_bundle_endpoint_dag_cycle_detected(client_admin: TestClient, test_setup: dict):
    """Test POST /api/bundles/validate catching circular dependencies in pipeline tasks."""
    ws = test_setup["workspace"]
    cycle_manifest = """
bundle:
  name: cyclic-bundle
resources:
  pipelines:
    cyclic_pipe:
      tasks[2]{name,type,entrypoint,upstream_tasks}:
        task_a,duckdb_sql,query_a.sql,[task_b]
        task_b,duckdb_sql,query_b.sql,[task_a]
"""
    resp = client_admin.post(
        f"/api/bundles/validate?workspace_slug={ws.slug}",
        json={
            "manifest_content": cycle_manifest,
            "manifest_format": "toon",
        },
    )

    assert resp.status_code == 200
    data = resp.json()
    assert data["valid"] is False
    assert any("cycle" in err.lower() for err in data["errors"])


def test_validate_bundle_endpoint_sql_syntax_error(client_admin: TestClient, test_setup: dict):
    """Test POST /api/bundles/validate detecting DuckDB SQL syntax errors in widget queries."""
    ws = test_setup["workspace"]
    bad_sql_manifest = """
bundle:
  name: bad-sql-bundle
resources:
  dashboards:
    test_dash:
      widgets:
        bad_widget:
          type: metric
          query: "SELECT FROM WHERE"
"""
    resp = client_admin.post(
        f"/api/bundles/validate?workspace_slug={ws.slug}",
        json={
            "manifest_content": bad_sql_manifest,
            "manifest_format": "toon",
        },
    )

    assert resp.status_code == 200
    data = resp.json()
    assert data["valid"] is False
    assert any("SQL syntax error" in err for err in data["errors"])


# ── REST API Integration Tests: Deploy ───────────────────────────────────────


def test_deploy_bundle_endpoint_dry_run(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    """Test POST /api/bundles/deploy with dry_run=True performs diff calculation without mutating DB."""
    ws = test_setup["workspace"]
    resp = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
            "dry_run": True,
        },
    )

    assert resp.status_code == 201
    data = resp.json()
    assert data["status"] == "active"
    assert "Dry run succeeded" in data["message"]

    # Verify no bundle persisted in database
    count = db_session.query(WorkspaceBundle).filter_by(workspace_id=ws.id).count()
    assert count == 0


def test_deploy_bundle_endpoint_full_execution(
    client_admin: TestClient,
    test_setup: dict,
    db_session: Session,
    mock_dags_dir: Path,
):
    """Test POST /api/bundles/deploy fully provisions all resources and records bundle state."""
    ws = test_setup["workspace"]

    with patch.object(storage_service, "upload_object") as mock_upload:
        mock_upload.return_value = {"key": "workspaces/data-platform/bundles/customer360/model.sql"}

        resp = client_admin.post(
            f"/api/bundles/deploy?workspace_slug={ws.slug}",
            json={
                "manifest_content": SAMPLE_CUSTOMER360_TOON,
                "manifest_format": "toon",
                "target": "dev",
                "files": {
                    "sql/extract.sql": "SELECT 1;",
                    "sql/silver_transform.sql": "SELECT 2;",
                },
            },
        )

    assert resp.status_code == 201
    data = resp.json()
    assert data["status"] == "active"
    assert data["bundle_name"] == "customer360-medallion"
    assert data["target"] == "dev"

    res_map = data["resources_map"]
    assert len(res_map["catalogs"]) == 1
    assert len(res_map["schemas"]) >= 3
    assert len(res_map["tables"]) == 2
    assert len(res_map["vector_indexes"]) == 1
    assert len(res_map["pipelines"]) == 1
    assert len(res_map["dashboards"]) == 1
    assert len(res_map["artifacts"]) == 2

    # Verify database state
    bundle = (
        db_session.query(WorkspaceBundle)
        .filter_by(
            workspace_id=ws.id,
            bundle_name="customer360-medallion",
            target="dev",
        )
        .first()
    )
    assert bundle is not None
    assert bundle.status == "active"
    assert bundle.deployed_by == test_setup["admin_user"].id

    # Verify catalog and schemas
    cat = db_session.query(Catalog).filter_by(id=uuid.UUID(res_map["catalogs"][0])).first()
    assert cat is not None
    assert cat.name == "main_lake"
    schema_names = [s.name.lower() for s in cat.schemas]
    assert "bronze" in schema_names
    assert "silver" in schema_names
    assert "gold" in schema_names

    # Verify tables
    tables = db_session.query(CatalogTable).all()
    assert len(tables) >= 2
    table_names = [t.name for t in tables]
    assert "raw_customers" in table_names
    assert "dim_customers" in table_names

    # Verify vector index
    dim_cust = db_session.query(CatalogTable).filter_by(name="dim_customers").first()
    assert dim_cust is not None
    assert dim_cust.vector_index is not None
    assert dim_cust.vector_index["index_name"] == "customer_notes_idx"
    assert dim_cust.vector_index["status"] == "ready"

    # Verify pipeline DAG file and PipelineMetadata
    ws_dag_folder = mock_dags_dir / "workspaces" / ws.slug
    assert ws_dag_folder.exists()
    dag_files = list(ws_dag_folder.glob("*.py"))
    assert len(dag_files) == 1
    dag_meta = (
        db_session.query(PipelineMetadata)
        .filter_by(
            workspace_id=ws.id,
            dag_id=res_map["pipelines"][0],
        )
        .first()
    )
    assert dag_meta is not None
    assert dag_meta.color_hex == "#10B981"

    # Verify dashboard
    dash = (
        db_session.query(WorkspaceDashboard)
        .filter_by(id=uuid.UUID(res_map["dashboards"][0]))
        .first()
    )
    assert dash is not None
    assert dash.title == "executive_overview"
    assert len(dash.layout_config) == 1


def test_deploy_bundle_idempotency_and_update(client_admin: TestClient, test_setup: dict):
    """Test deploying the same bundle twice idempotently updates resources."""
    ws = test_setup["workspace"]

    # 1. Initial deployment
    resp1 = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    assert resp1.status_code == 201
    bundle_id = resp1.json()["id"]

    # 2. Deploy again with updated description
    updated_toon = SAMPLE_CUSTOMER360_TOON.replace(
        "Executive KPI Dashboard", "Updated Executive KPI Dashboard v2"
    )
    resp2 = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": updated_toon,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    assert resp2.status_code == 201
    data2 = resp2.json()
    assert data2["id"] == bundle_id
    assert data2["status"] == "active"


def test_redeploy_prunes_pipelines_and_dashboards_removed_from_manifest(
    client_admin: TestClient,
    test_setup: dict,
    db_session: Session,
    mock_dags_dir: Path,
):
    """Redeploying without a pipeline/dashboard removes its DAG file, metadata and dashboard (#511)."""
    ws = test_setup["workspace"]
    resp1 = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={"manifest_content": TWO_PIPELINE_TOON, "manifest_format": "toon", "target": "dev"},
    )
    assert resp1.status_code == 201
    first_map = resp1.json()["resources_map"]
    assert len(first_map["pipelines"]) == 2
    backfill_dag = next(d for d in first_map["pipelines"] if d.endswith("_backfill_pipeline"))
    daily_dag = next(d for d in first_map["pipelines"] if d != backfill_dag)
    removed_dash_id = first_map["dashboards"][0]

    ws_dag_folder = mock_dags_dir / "workspaces" / ws.slug
    assert (ws_dag_folder / f"{backfill_dag}.py").exists()

    # Drop the backfill pipeline and every dashboard from the manifest, then redeploy
    resp2 = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={"manifest_content": NO_DASHBOARDS_TOON, "manifest_format": "toon", "target": "dev"},
    )
    assert resp2.status_code == 201
    second_map = resp2.json()["resources_map"]
    assert second_map["pipelines"] == [daily_dag]
    assert second_map["dashboards"] == []

    db_session.expire_all()
    assert not (ws_dag_folder / f"{backfill_dag}.py").exists()
    assert (ws_dag_folder / f"{daily_dag}.py").exists()
    assert (
        db_session.query(PipelineMetadata)
        .filter_by(workspace_id=ws.id, dag_id=backfill_dag)
        .first()
        is None
    )
    assert (
        db_session.query(PipelineMetadata).filter_by(workspace_id=ws.id, dag_id=daily_dag).first()
        is not None
    )
    assert (
        db_session.query(WorkspaceDashboard).filter_by(id=uuid.UUID(removed_dash_id)).first()
        is None
    )


def test_validate_plan_lists_pipelines_and_dashboards_removed_from_manifest(
    client_admin: TestClient, test_setup: dict
):
    """The validate/dry-run plan reports removed pipelines and dashboards under to_delete (#511)."""
    ws = test_setup["workspace"]

    resp1 = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={"manifest_content": TWO_PIPELINE_TOON, "manifest_format": "toon", "target": "dev"},
    )
    assert resp1.status_code == 201
    first_map = resp1.json()["resources_map"]
    backfill_dag = next(d for d in first_map["pipelines"] if d.endswith("_backfill_pipeline"))
    removed_dash_id = first_map["dashboards"][0]

    resp2 = client_admin.post(
        f"/api/bundles/validate?workspace_slug={ws.slug}",
        json={"manifest_content": NO_DASHBOARDS_TOON, "manifest_format": "toon", "target": "dev"},
    )
    assert resp2.status_code == 200
    diff = resp2.json()["diff"]
    assert {"type": "pipeline", "dag_id": backfill_dag} in diff["to_delete"]
    assert {
        "type": "dashboard",
        "id": removed_dash_id,
        "title": "executive_overview",
    } in diff["to_delete"]
    assert diff["summary"]["delete"] == 2


# ── REST API Integration Tests: List & Get ───────────────────────────────────


def test_list_bundles_endpoint(client_admin: TestClient, test_setup: dict):
    """Test GET /api/bundles lists all deployed bundles with filtering."""
    ws = test_setup["workspace"]

    # Deploy customer360
    client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )

    resp = client_admin.get(f"/api/bundles?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] == 1
    item = data["bundles"][0]
    assert item["bundle_name"] == "customer360-medallion"
    assert item["target"] == "dev"
    assert item["status"] == "active"
    assert item["resources_count"] > 0
    assert "resources_map" in item
    assert item["catalogs_count"] == len(item["resources_map"].get("catalogs", []))
    assert item["tables_count"] == len(item["resources_map"].get("tables", []))
    assert item["pipelines_count"] == len(item["resources_map"].get("pipelines", []))
    assert item["dashboards_count"] == len(item["resources_map"].get("dashboards", []))

    # Test filtering by status
    resp_filtered = client_admin.get(f"/api/bundles?workspace_slug={ws.slug}&status=active")
    assert resp_filtered.status_code == 200
    assert resp_filtered.json()["total"] == 1

    resp_empty = client_admin.get(f"/api/bundles?workspace_slug={ws.slug}&status=destroyed")
    assert resp_empty.status_code == 200
    assert resp_empty.json()["total"] == 0


def test_get_bundle_detail_endpoint(client_admin: TestClient, test_setup: dict):
    """Test GET /api/bundles/{bundle_id} returns manifest snapshot, resource map, and drift."""
    ws = test_setup["workspace"]

    deploy_res = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
            "commit_hash": "a1b2c3d4",
        },
    )
    bundle_id = deploy_res.json()["id"]

    resp = client_admin.get(f"/api/bundles/{bundle_id}?workspace_slug={ws.slug}&include_drift=true")
    assert resp.status_code == 200
    data = resp.json()
    assert data["id"] == bundle_id
    assert data["bundle_name"] == "customer360-medallion"
    assert data["commit_hash"] == "a1b2c3d4"
    assert "manifest_raw" in data
    assert "resources_map" in data
    assert "drift" in data
    assert data["drift"]["in_sync"] is True


def test_get_bundle_detail_not_found(client_admin: TestClient, test_setup: dict):
    """Test GET /api/bundles/{bundle_id} returns 404 for unknown bundle UUID."""
    ws = test_setup["workspace"]
    random_id = uuid.uuid4()
    resp = client_admin.get(f"/api/bundles/{random_id}?workspace_slug={ws.slug}")
    assert resp.status_code == 404


# ── REST API Integration Tests: Run ──────────────────────────────────────────


def test_run_bundle_pipeline_endpoint(client_admin: TestClient, test_setup: dict):
    """Test POST /api/bundles/{bundle_id}/run triggers ad-hoc pipeline execution."""
    ws = test_setup["workspace"]

    deploy_res = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    bundle_id = deploy_res.json()["id"]

    with patch.object(pipeline_service, "trigger_dag_run", new_callable=AsyncMock) as mock_trigger:
        mock_trigger.return_value = {
            "dag_id": "ws_data_platform_customer360_medallion_customer_medallion_pipeline",
            "dag_run_id": "manual__test_run",
            "state": "running",
            "execution_date": "2026-11-07T12:00:00Z",
        }

        resp = client_admin.post(
            f"/api/bundles/{bundle_id}/run?workspace_slug={ws.slug}",
            json={
                "pipeline_name": "customer_medallion_pipeline",
                "conf": {"batch_id": 123},
            },
        )

    assert resp.status_code == 200
    data = resp.json()
    assert data["bundle_id"] == bundle_id
    assert "customer_medallion_pipeline" in data["dag_id"]
    assert data["status"] in ("running", "queued")


# ── REST API Integration Tests: Destroy ──────────────────────────────────────


def test_destroy_bundle_endpoint(
    client_admin: TestClient,
    test_setup: dict,
    db_session: Session,
    mock_dags_dir: Path,
):
    """Test DELETE /api/bundles/{bundle_id} safely purges all provisioned bundle resources."""
    ws = test_setup["workspace"]

    deploy_res = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    bundle_id = deploy_res.json()["id"]

    # Teardown / destroy bundle
    del_resp = client_admin.delete(
        f"/api/bundles/{bundle_id}?workspace_slug={ws.slug}&purge_storage=true"
    )
    assert del_resp.status_code == 200
    del_data = del_resp.json()
    assert del_data["status"] == "destroyed"
    assert len(del_data["purged_resources"]["pipelines"]) == 1
    assert len(del_data["purged_resources"]["dashboards"]) == 1

    # Verify bundle record status updated to destroyed
    bundle = db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(bundle_id)).first()
    assert bundle is not None
    assert bundle.status == "destroyed"

    # Verify DAG file was deleted from disk
    ws_dag_folder = mock_dags_dir / "workspaces" / ws.slug
    assert len(list(ws_dag_folder.glob("*.py"))) == 0

    # Verify dashboard was removed
    dashboards = db_session.query(WorkspaceDashboard).filter_by(workspace_id=ws.id).all()
    assert len(dashboards) == 0


def test_destroy_bundle_preserves_shared_catalog_schemas_and_other_bundle_tables(
    client_admin: TestClient,
    test_setup: dict,
    db_session: Session,
):
    """Destroying one bundle must never delete a shared catalog, its schemas, or another bundle's tables (#527)."""
    ws = test_setup["workspace"]

    # Bundle A deploys into main_lake (raw_customers, dim_customers)
    resp_a = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    assert resp_a.status_code == 201
    bundle_a_id = resp_a.json()["id"]
    bundle_a_tables = resp_a.json()["resources_map"]["tables"]
    assert len(bundle_a_tables) == 2

    # Bundle B deploys into the SAME main_lake catalog with its own tables
    bundle_b_toon = (
        SAMPLE_CUSTOMER360_TOON.replace(
            "name: customer360-medallion", "name: store-orders-medallion"
        )
        .replace("raw_customers,", "raw_orders,")
        .replace("dim_customers,", "fact_orders,")
        .replace("dim_customers", "fact_orders")
        .replace("customer_medallion_pipeline:", "orders_medallion_pipeline:")
        .replace("executive_overview:", "orders_overview:")
    )

    resp_b = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": bundle_b_toon,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    assert resp_b.status_code == 201
    bundle_b_id = resp_b.json()["id"]

    # Destroy Bundle B
    del_b = client_admin.delete(f"/api/bundles/{bundle_b_id}?workspace_slug={ws.slug}")
    assert del_b.status_code == 200
    purged_b = del_b.json()["purged_resources"]
    assert purged_b["catalogs"] == []
    assert purged_b["schemas"] == []
    assert len(purged_b["tables"]) == 2

    db_session.expire_all()

    # Verify main_lake catalog and all 3 medallion schemas still exist
    cat = db_session.query(Catalog).filter_by(owner_workspace_id=ws.id, name="main_lake").first()
    assert cat is not None
    assert len(cat.schemas) == 3

    # Verify Bundle A's tables still exist intact
    remaining_tables = [
        t.name
        for s in cat.schemas
        for t in db_session.query(CatalogTable).filter_by(schema_id=s.id).all()
    ]
    assert sorted(remaining_tables) == ["dim_customers", "raw_customers"]

    # Verify Bundle A has zero drift
    drift_a = client_admin.get(
        f"/api/bundles/{bundle_a_id}?workspace_slug={ws.slug}&include_drift=true"
    ).json()["drift"]
    assert drift_a["in_sync"] is True


def _shared_stale_record(client_admin, test_setup, db_session):
    """Deploy to `dev`, then add a stale `default` record referencing the same resources."""
    ws = test_setup["workspace"]
    live = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    ).json()
    live_row = db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(live["id"])).first()
    stale = WorkspaceBundle(
        workspace_id=ws.id,
        bundle_name=live_row.bundle_name,
        target="default",
        version="1.0.0",
        status="active",
        manifest_snapshot=live_row.manifest_snapshot,
        resources_map=dict(live_row.resources_map),
    )
    db_session.add(stale)
    db_session.commit()
    return live, stale


def test_destroy_stale_record_keeps_resources_shared_with_live_record(
    client_admin: TestClient,
    test_setup: dict,
    db_session: Session,
    mock_dags_dir: Path,
):
    ws = test_setup["workspace"]
    live, stale = _shared_stale_record(client_admin, test_setup, db_session)

    resp = client_admin.delete(f"/api/bundles/{stale.id}?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    data = resp.json()
    assert data["purged_resources"]["tables"] == []
    assert data["purged_resources"]["pipelines"] == []
    assert data["purged_resources"]["dashboards"] == []
    assert len(data["skipped_shared"]["tables"]) == 2
    assert len(data["skipped_shared"]["pipelines"]) == 1

    db_session.expire_all()
    assert db_session.query(WorkspaceBundle).filter_by(id=stale.id).first().status == "destroyed"
    assert db_session.query(CatalogTable).count() == 2
    assert len(list((mock_dags_dir / "workspaces" / ws.slug).glob("*.py"))) == 1
    assert db_session.query(WorkspaceDashboard).filter_by(workspace_id=ws.id).count() == 1


def test_destroy_dry_run_changes_nothing_and_flags_shared(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    ws = test_setup["workspace"]
    live, stale = _shared_stale_record(client_admin, test_setup, db_session)

    resp = client_admin.delete(f"/api/bundles/{stale.id}?workspace_slug={ws.slug}&dry_run=true")
    assert resp.status_code == 200
    data = resp.json()
    assert data["dry_run"] is True
    assert len(data["skipped_shared"]["tables"]) == 2

    db_session.expire_all()
    assert db_session.query(WorkspaceBundle).filter_by(id=stale.id).first().status == "active"

    # Dry run of the unshared live record would list its own resources... but they are shared
    # both ways, so nothing is purgeable from either side.
    assert data["purged_resources"]["tables"] == []


def test_destroy_record_only_keeps_all_resources(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    ws = test_setup["workspace"]
    resp = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    bundle_id = resp.json()["id"]

    del_resp = client_admin.delete(
        f"/api/bundles/{bundle_id}?workspace_slug={ws.slug}&record_only=true"
    )
    assert del_resp.status_code == 200
    assert del_resp.json()["purged_resources"]["tables"] == []

    db_session.expire_all()
    assert (
        db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(bundle_id)).first().status
        == "destroyed"
    )
    assert db_session.query(CatalogTable).count() == 2


def _deploy_sample(client_admin, ws):
    resp = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    assert resp.status_code == 201
    return resp.json()


def test_destroy_moves_tables_to_trash_and_removes_bundle_created_catalog(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    """Tables go to Trash (#574) and the catalog the bundle created is soft-deleted."""
    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)
    assert len(deployed["resources_map"]["created_catalogs"]) == 1

    resp = client_admin.delete(f"/api/bundles/{deployed['id']}?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["purged_resources"]["tables"]) == 2
    assert data["purged_resources"]["catalogs"] == deployed["resources_map"]["created_catalogs"]

    db_session.expire_all()
    assert db_session.query(CatalogTable).count() == 0
    trashed = db_session.query(DeletedCatalogAsset).filter_by(asset_type="table").all()
    assert len(trashed) == 2
    assert len({t.batch_id for t in trashed}) == 1 and trashed[0].batch_id is not None
    cat = db_session.query(Catalog).filter_by(owner_workspace_id=ws.id, name="main_lake").first()
    assert cat is not None and cat.deleted_at is not None
    assert cat.scheduled_purge_at is not None


def test_destroy_keep_catalogs_leaves_containers_but_trashes_tables(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)

    resp = client_admin.delete(
        f"/api/bundles/{deployed['id']}?workspace_slug={ws.slug}&keep_catalogs=true"
    )
    assert resp.status_code == 200
    assert resp.json()["purged_resources"]["catalogs"] == []

    db_session.expire_all()
    cat = db_session.query(Catalog).filter_by(owner_workspace_id=ws.id, name="main_lake").first()
    assert cat.deleted_at is None
    assert db_session.query(DeletedCatalogAsset).filter_by(asset_type="table").count() == 2


def test_destroy_never_removes_preexisting_catalog(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    ws = test_setup["workspace"]
    db_session.add(
        Catalog(
            name="main_lake",
            slug="main-lake",
            owner_workspace_id=ws.id,
            created_by=test_setup["admin_user"].id,
        )
    )
    db_session.commit()
    deployed = _deploy_sample(client_admin, ws)
    assert deployed["resources_map"]["created_catalogs"] == []

    resp = client_admin.delete(f"/api/bundles/{deployed['id']}?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    assert resp.json()["purged_resources"]["catalogs"] == []
    db_session.expire_all()
    cat = db_session.query(Catalog).filter_by(owner_workspace_id=ws.id, name="main_lake").first()
    assert cat.deleted_at is None


def test_destroy_keeps_catalog_with_foreign_table(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)
    cat = db_session.query(Catalog).filter_by(owner_workspace_id=ws.id, name="main_lake").first()
    gold = next(s for s in cat.schemas if s.tier == "gold")
    db_session.add(CatalogTable(schema_id=gold.id, name="hand_made", slug="hand-made"))
    db_session.commit()

    resp = client_admin.delete(f"/api/bundles/{deployed['id']}?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    assert resp.json()["purged_resources"]["catalogs"] == []
    db_session.expire_all()
    assert db_session.query(CatalogTable).filter_by(slug="hand-made").count() == 1


def test_destroy_dry_run_lists_tables_and_catalogs(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)

    resp = client_admin.delete(
        f"/api/bundles/{deployed['id']}?workspace_slug={ws.slug}&dry_run=true"
    )
    data = resp.json()
    assert len(data["purged_resources"]["tables"]) == 2
    assert len(data["purged_resources"]["catalogs"]) == 1
    db_session.expire_all()
    assert db_session.query(CatalogTable).count() == 2
    assert db_session.query(DeletedCatalogAsset).count() == 0


def test_list_bundles_filters_by_target(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    ws = test_setup["workspace"]
    live, stale = _shared_stale_record(client_admin, test_setup, db_session)

    everything = client_admin.get(f"/api/bundles?workspace_slug={ws.slug}").json()
    assert {b["target"] for b in everything["bundles"]} == {"dev", "default"}

    dev_only = client_admin.get(f"/api/bundles?workspace_slug={ws.slug}&target=dev").json()
    assert [b["target"] for b in dev_only["bundles"]] == ["dev"]


# ── RBAC & Isolation Tests ───────────────────────────────────────────────────


def test_viewer_cannot_deploy_or_destroy(client_viewer: TestClient, test_setup: dict):
    """Verify that read-only viewers receive 403 Forbidden when deploying or deleting bundles."""
    ws = test_setup["workspace"]

    # Attempt deploy
    resp_deploy = client_viewer.post(
        f"/api/bundles/deploy?workspace_slug={ws.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
        },
    )
    assert resp_deploy.status_code == 403
    assert "read-only" in resp_deploy.json()["detail"].lower()

    # Attempt destroy
    fake_id = uuid.uuid4()
    resp_destroy = client_viewer.delete(f"/api/bundles/{fake_id}?workspace_slug={ws.slug}")
    assert resp_destroy.status_code == 403


def test_cross_workspace_isolation(client_admin: TestClient, test_setup: dict):
    """Verify that a bundle belonging to Workspace A is inaccessible from Workspace B."""
    ws_a = test_setup["workspace"]
    ws_b = test_setup["other_workspace"]

    # Deploy in Workspace A
    deploy_res = client_admin.post(
        f"/api/bundles/deploy?workspace_slug={ws_a.slug}",
        json={
            "manifest_content": SAMPLE_CUSTOMER360_TOON,
            "manifest_format": "toon",
            "target": "dev",
        },
    )
    bundle_id = deploy_res.json()["id"]

    # Attempt to access bundle from Workspace B
    resp_b = client_admin.get(f"/api/bundles/{bundle_id}?workspace_slug={ws_b.slug}")
    assert resp_b.status_code in (403, 404)


def test_deploy_same_bundle_to_second_target_is_rejected(
    client_admin: TestClient, test_setup: dict
):
    """A second target must not adopt/overwrite the first target's DAG and tables."""
    ws = test_setup["workspace"]
    url = f"/api/bundles/deploy?workspace_slug={ws.slug}"
    body = {"manifest_content": SAMPLE_CUSTOMER360_TOON, "manifest_format": "toon"}

    assert client_admin.post(url, json={**body, "target": "dev"}).status_code == 201

    resp = client_admin.post(url, json={**body, "target": "prod"})
    assert resp.status_code == 409
    assert "dev" in resp.json()["detail"]

    # Redeploying the owning target still works
    assert client_admin.post(url, json={**body, "target": "dev"}).status_code == 201


def test_bundle_detail_includes_resolved_resources(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    """#577: detail returns names/ids in resources_detail; resources_map is untouched."""
    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)

    resp = client_admin.get(f"/api/bundles/{deployed['id']}?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    data = resp.json()

    assert data["resources_map"] == deployed["resources_map"]
    detail = data["resources_detail"]
    assert detail, "resources_detail should be populated"
    assert all(r["name"] and r["id"] for r in detail)
    assert not any(r["missing"] for r in detail)
    tables = [r for r in detail if r["kind"] == "table"]
    assert len(tables) == len(deployed["resources_map"]["tables"])
    assert all(r["name"].count(".") == 2 for r in tables)
    assert all(r["table_id"] and r["schema_id"] and r["catalog_id"] for r in tables)
    assert "created_catalogs" not in {r["kind"] for r in detail}


def test_bundle_detail_marks_out_of_band_deleted_table_missing(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    from models import CatalogTable

    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)
    gone_id = deployed["resources_map"]["tables"][0]
    db_session.query(CatalogTable).filter(CatalogTable.id == uuid.UUID(gone_id)).delete()
    db_session.commit()

    resp = client_admin.get(f"/api/bundles/{deployed['id']}?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    by_id = {r["id"]: r for r in resp.json()["resources_detail"] if r["kind"] == "table"}
    assert by_id[gone_id]["missing"] is True
    assert by_id[gone_id]["name"] == gone_id
    assert sum(1 for r in by_id.values() if not r["missing"]) == len(by_id) - 1


# ── #621: permanently deleting DESTROYED bundle records & bulk clear ──────────


def test_delete_already_destroyed_bundle_hard_deletes_record_without_teardown(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    """#621: DELETE on a DESTROYED bundle removes the DB row and never re-runs teardown."""
    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)
    bundle_id = deployed["id"]

    # Step 1: Tear down active bundle -> moves tables to Trash and marks DESTROYED
    first = client_admin.delete(f"/api/bundles/{bundle_id}?workspace_slug={ws.slug}")
    assert first.status_code == 200
    assert first.json()["status"] == "destroyed"

    db_session.expire_all()
    trashed_before = db_session.query(DeletedCatalogAsset).filter_by(asset_type="table").count()
    assert trashed_before == 2
    assert db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(bundle_id)).first() is not None

    # Step 2a: dry_run on DESTROYED bundle must NOT remove the DB row
    dry = client_admin.delete(f"/api/bundles/{bundle_id}?workspace_slug={ws.slug}&dry_run=true")
    assert dry.status_code == 200
    assert dry.json()["dry_run"] is True
    assert dry.json()["status"] == "destroyed"
    db_session.expire_all()
    assert db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(bundle_id)).first() is not None

    # Step 2b: DELETE on DESTROYED bundle permanently removes the DB row
    second = client_admin.delete(f"/api/bundles/{bundle_id}?workspace_slug={ws.slug}")
    assert second.status_code == 200
    data = second.json()
    assert data["status"] == "deleted"
    assert data["purged_resources"] == {}

    db_session.expire_all()
    assert db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(bundle_id)).first() is None
    # Trash entries remain safely intact for UNDROP recovery
    assert (
        db_session.query(DeletedCatalogAsset).filter_by(asset_type="table").count()
        == trashed_before
    )


def test_delete_active_bundle_with_purge_record_tears_down_and_deletes_row(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    """#621: purge_record=true runs full #574 teardown (Trash + created catalog) and deletes row."""
    ws = test_setup["workspace"]
    deployed = _deploy_sample(client_admin, ws)
    bundle_id = deployed["id"]

    resp = client_admin.delete(
        f"/api/bundles/{bundle_id}?workspace_slug={ws.slug}&purge_record=true"
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "deleted"
    assert len(data["purged_resources"]["tables"]) == 2
    assert data["purged_resources"]["catalogs"] == deployed["resources_map"]["created_catalogs"]

    db_session.expire_all()
    assert db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(bundle_id)).first() is None
    assert db_session.query(CatalogTable).count() == 0
    assert db_session.query(DeletedCatalogAsset).filter_by(asset_type="table").count() == 2
    cat = db_session.query(Catalog).filter_by(owner_workspace_id=ws.id, name="main_lake").first()
    assert cat is not None and cat.deleted_at is not None


def test_purge_destroyed_bundles_endpoint_atomic(
    client_admin: TestClient, test_setup: dict, db_session: Session
):
    """#621: DELETE /api/bundles/destroyed clears only destroyed records in the workspace."""
    ws = test_setup["workspace"]
    other_ws = Workspace(
        id=uuid.uuid4(), name="Other WS", slug=f"other-ws-{uuid.uuid4().hex[:6]}", status="active"
    )
    db_session.add(other_ws)
    db_session.flush()

    active_b = _deploy_sample(client_admin, ws)
    # Seed two destroyed records in ws and one destroyed record in other_ws
    d1 = WorkspaceBundle(
        id=uuid.uuid4(),
        workspace_id=ws.id,
        bundle_name="old-bundle-a",
        target="dev",
        version="1.0.0",
        status="destroyed",
        manifest_snapshot={},
        resources_map={},
    )
    d2 = WorkspaceBundle(
        id=uuid.uuid4(),
        workspace_id=ws.id,
        bundle_name="old-bundle-b",
        target="prod",
        version="2.0.0",
        status="destroyed",
        manifest_snapshot={},
        resources_map={},
    )
    d_other = WorkspaceBundle(
        id=uuid.uuid4(),
        workspace_id=other_ws.id,
        bundle_name="other-destroyed",
        target="dev",
        version="1.0.0",
        status="destroyed",
        manifest_snapshot={},
        resources_map={},
    )
    db_session.add_all([d1, d2, d_other])
    db_session.commit()

    # Dry run lists destroyed IDs without deleting
    dry_resp = client_admin.delete(f"/api/bundles/destroyed?workspace_slug={ws.slug}&dry_run=true")
    assert dry_resp.status_code == 200
    dry_data = dry_resp.json()
    assert dry_data["dry_run"] is True
    assert dry_data["deleted_count"] == 2
    assert set(dry_data["deleted_ids"]) == {str(d1.id), str(d2.id)}

    # Actual purge removes both destroyed rows in ws, preserves active bundle and other workspace
    resp = client_admin.delete(f"/api/bundles/destroyed?workspace_slug={ws.slug}")
    assert resp.status_code == 200
    data = resp.json()
    assert data["dry_run"] is False
    assert data["deleted_count"] == 2
    assert set(data["deleted_ids"]) == {str(d1.id), str(d2.id)}

    db_session.expire_all()
    assert db_session.query(WorkspaceBundle).filter_by(id=d1.id).first() is None
    assert db_session.query(WorkspaceBundle).filter_by(id=d2.id).first() is None
    assert (
        db_session.query(WorkspaceBundle).filter_by(id=uuid.UUID(active_b["id"])).first()
        is not None
    )
    assert db_session.query(WorkspaceBundle).filter_by(id=d_other.id).first() is not None


def test_viewer_cannot_purge_destroyed_bundles(client_viewer: TestClient, test_setup: dict):
    """#621: Workspace viewer role cannot call DELETE /api/bundles/destroyed."""
    ws = test_setup["workspace"]
    resp = client_viewer.delete(f"/api/bundles/destroyed?workspace_slug={ws.slug}")
    assert resp.status_code == 403


def test_pipeline_bundle_map_excludes_destroyed_bundles(test_setup: dict, db_session: Session):
    """#621: get_bundle_pipeline_map ignores destroyed bundles so they cannot shadow active ones."""
    from backend import pipeline_service

    ws = test_setup["workspace"]
    active = WorkspaceBundle(
        id=uuid.uuid4(),
        workspace_id=ws.id,
        bundle_name="live-bundle",
        target="dev",
        version="2.0.0",
        status="active",
        manifest_snapshot={},
        resources_map={"pipelines": ["shared_dag"]},
    )
    destroyed = WorkspaceBundle(
        id=uuid.uuid4(),
        workspace_id=ws.id,
        bundle_name="dead-bundle",
        target="prod",
        version="1.0.0",
        status="destroyed",
        manifest_snapshot={},
        resources_map={"pipelines": ["shared_dag", "dead_only_dag"]},
    )
    db_session.add_all([active, destroyed])
    db_session.commit()

    mapping = pipeline_service.get_bundle_pipeline_map(ws.id, db_session)
    assert mapping["shared_dag"]["bundle_name"] == "live-bundle"
    assert "dead_only_dag" not in mapping
