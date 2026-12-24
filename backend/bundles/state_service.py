"""State management and drift detection service for Lake Asset Bundles."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

try:
    from backend.bundles.schemas import BundleSpec
except ImportError:
    from .schemas import BundleSpec

try:
    from models import (
        Catalog,
        CatalogSchema,
        CatalogTable,
        PipelineMetadata,
        WorkspaceBundle,
        WorkspaceDashboard,
    )
except ImportError:
    from backend.models import (
        Catalog,
        CatalogSchema,
        CatalogTable,
        PipelineMetadata,
        WorkspaceBundle,
        WorkspaceDashboard,
    )


class BundleStateService:
    """Service managing WorkspaceBundle persistence, revision history, and resource drift."""

    @staticmethod
    def register_or_update_bundle(
        db: Session,
        workspace_id: uuid.UUID,
        bundle_spec: BundleSpec,
        target: str = "dev",
        deployed_by: uuid.UUID | None = None,
        git_commit_sha: str | None = None,
        resources_map: dict[str, Any] | None = None,
        status: str = "deployed",
    ) -> WorkspaceBundle:
        """Register a new bundle or update an existing deployment record for the specified target."""
        bundle_name = bundle_spec.bundle.name
        stmt = select(WorkspaceBundle).where(
            WorkspaceBundle.workspace_id == workspace_id,
            WorkspaceBundle.bundle_name == bundle_name,
            WorkspaceBundle.target == target,
        )
        bundle = db.scalar(stmt)

        manifest_data = bundle_spec.model_dump(by_alias=True, exclude_none=True)
        now = datetime.now(UTC)

        if bundle:
            bundle.version = bundle_spec.bundle.version
            if git_commit_sha is not None:
                bundle.git_commit_sha = git_commit_sha
            if deployed_by is not None:
                bundle.deployed_by = deployed_by
            bundle.status = status
            bundle.manifest_snapshot = manifest_data
            if resources_map is not None:
                bundle.resources_map = resources_map
            bundle.last_deployed_at = now
            bundle.updated_at = now
        else:
            bundle = WorkspaceBundle(
                id=uuid.uuid4(),
                workspace_id=workspace_id,
                bundle_name=bundle_name,
                target=target,
                version=bundle_spec.bundle.version,
                git_commit_sha=git_commit_sha,
                deployed_by=deployed_by,
                status=status,
                manifest_snapshot=manifest_data,
                resources_map=resources_map or {},
                created_at=now,
                updated_at=now,
                last_deployed_at=now,
            )
            db.add(bundle)

        db.flush()
        db.refresh(bundle)
        return bundle

    @staticmethod
    def get_bundle(
        db: Session,
        workspace_id: uuid.UUID,
        bundle_name: str,
        target: str = "dev",
    ) -> WorkspaceBundle | None:
        """Retrieve a specific bundle by workspace, name, and target."""
        stmt = select(WorkspaceBundle).where(
            WorkspaceBundle.workspace_id == workspace_id,
            WorkspaceBundle.bundle_name == bundle_name,
            WorkspaceBundle.target == target,
        )
        return db.scalar(stmt)

    @staticmethod
    def get_bundle_by_id(db: Session, bundle_id: uuid.UUID) -> WorkspaceBundle | None:
        """Retrieve a bundle by its primary key UUID."""
        stmt = select(WorkspaceBundle).where(WorkspaceBundle.id == bundle_id)
        return db.scalar(stmt)

    @staticmethod
    def list_bundles(
        db: Session,
        workspace_id: uuid.UUID,
        target: str | None = None,
        status: str | None = None,
    ) -> list[WorkspaceBundle]:
        """List all bundles deployed within a workspace, optionally filtered by target and status."""
        stmt = select(WorkspaceBundle).where(WorkspaceBundle.workspace_id == workspace_id)
        if target:
            stmt = stmt.where(WorkspaceBundle.target == target)
        if status:
            stmt = stmt.where(WorkspaceBundle.status == status)
        stmt = stmt.order_by(WorkspaceBundle.updated_at.desc())
        return list(db.scalars(stmt).all())

    @staticmethod
    def update_bundle_status(
        db: Session,
        bundle_id: uuid.UUID,
        status: str,
    ) -> WorkspaceBundle:
        """Update the deployment status of a bundle."""
        bundle = BundleStateService.get_bundle_by_id(db, bundle_id)
        if not bundle:
            raise ValueError(f"Bundle with ID '{bundle_id}' not found")
        bundle.status = status
        bundle.updated_at = datetime.now(UTC)
        db.flush()
        db.refresh(bundle)
        return bundle

    @staticmethod
    def update_resources_map(
        db: Session,
        bundle_id: uuid.UUID,
        resources_map: dict[str, Any],
    ) -> WorkspaceBundle:
        """Update the deployed resource UUID inventory of a bundle."""
        bundle = BundleStateService.get_bundle_by_id(db, bundle_id)
        if not bundle:
            raise ValueError(f"Bundle with ID '{bundle_id}' not found")
        bundle.resources_map = resources_map
        bundle.updated_at = datetime.now(UTC)
        db.flush()
        db.refresh(bundle)
        return bundle

    @staticmethod
    def delete_bundle(db: Session, bundle_id: uuid.UUID) -> bool:
        """Delete a bundle record from PostgreSQL state tracking."""
        bundle = BundleStateService.get_bundle_by_id(db, bundle_id)
        if not bundle:
            return False
        db.delete(bundle)
        db.flush()
        return True

    @staticmethod
    def delete_destroyed_bundles(db: Session, workspace_id: uuid.UUID) -> list[uuid.UUID]:
        """Atomically delete all destroyed bundle records in a workspace."""
        stmt = select(WorkspaceBundle).where(
            WorkspaceBundle.workspace_id == workspace_id,
            WorkspaceBundle.status == "destroyed",
        )
        destroyed = list(db.scalars(stmt).all())
        deleted_ids: list[uuid.UUID] = []
        for bundle in destroyed:
            deleted_ids.append(bundle.id)
            db.delete(bundle)
        if deleted_ids:
            db.flush()
        return deleted_ids

    @staticmethod
    def detect_drift(db: Session, bundle: WorkspaceBundle | uuid.UUID) -> dict[str, Any]:
        """Inspect tracked resources against live database records and identify missing assets."""
        if isinstance(bundle, uuid.UUID):
            bundle_obj = db.get(WorkspaceBundle, bundle)
            if not bundle_obj:
                raise ValueError("Bundle not found")
            bundle = bundle_obj

        res_map = bundle.resources_map or {}
        missing_resources: dict[str, list[str]] = {
            "catalogs": [],
            "schemas": [],
            "tables": [],
            "dashboards": [],
            "pipelines": [],
        }

        total_checked = 0
        missing_count = 0

        # Helper to parse string or UUID
        def _to_uuid(val: Any) -> uuid.UUID | None:
            if isinstance(val, uuid.UUID):
                return val
            if isinstance(val, str):
                try:
                    return uuid.UUID(val)
                except ValueError:
                    return None
            return None

        # 1. Verify Catalogs
        raw_catalogs = res_map.get("catalogs", [])
        for item in raw_catalogs:
            total_checked += 1
            cid = _to_uuid(item)
            if cid:
                cat = db.scalar(
                    select(Catalog).where(
                        Catalog.id == cid,
                        Catalog.owner_workspace_id == bundle.workspace_id,
                    )
                )
            else:
                cat = db.scalar(
                    select(Catalog).where(
                        Catalog.name == str(item),
                        Catalog.owner_workspace_id == bundle.workspace_id,
                    )
                )
            if not cat:
                missing_resources["catalogs"].append(str(item))
                missing_count += 1

        # 2. Verify Schemas
        raw_schemas = res_map.get("schemas", [])
        for item in raw_schemas:
            total_checked += 1
            sid = _to_uuid(item)
            if sid:
                sch = db.scalar(select(CatalogSchema).where(CatalogSchema.id == sid))
            else:
                sch = db.scalar(select(CatalogSchema).where(CatalogSchema.name == str(item)))
            if not sch:
                missing_resources["schemas"].append(str(item))
                missing_count += 1

        # 3. Verify Tables
        raw_tables = res_map.get("tables", [])
        for item in raw_tables:
            total_checked += 1
            tid = _to_uuid(item)
            if tid:
                tbl = db.scalar(select(CatalogTable).where(CatalogTable.id == tid))
            else:
                tbl = db.scalar(select(CatalogTable).where(CatalogTable.name == str(item)))
            if not tbl:
                missing_resources["tables"].append(str(item))
                missing_count += 1

        # 4. Verify Dashboards
        raw_dashboards = res_map.get("dashboards", [])
        for item in raw_dashboards:
            total_checked += 1
            did = _to_uuid(item)
            if did:
                dash = db.scalar(
                    select(WorkspaceDashboard).where(
                        WorkspaceDashboard.id == did,
                        WorkspaceDashboard.workspace_id == bundle.workspace_id,
                    )
                )
            else:
                dash = db.scalar(
                    select(WorkspaceDashboard).where(
                        (WorkspaceDashboard.title == str(item))
                        | (WorkspaceDashboard.slug == str(item)),
                        WorkspaceDashboard.workspace_id == bundle.workspace_id,
                    )
                )
            if not dash:
                missing_resources["dashboards"].append(str(item))
                missing_count += 1

        # 5. Verify Pipelines
        raw_pipelines = res_map.get("pipelines", [])
        for item in raw_pipelines:
            total_checked += 1
            pid = _to_uuid(item)
            if pid:
                pipe = db.scalar(
                    select(PipelineMetadata).where(
                        PipelineMetadata.id == pid,
                        PipelineMetadata.workspace_id == bundle.workspace_id,
                    )
                )
            else:
                pipe = db.scalar(
                    select(PipelineMetadata).where(
                        (PipelineMetadata.dag_id == str(item))
                        | (PipelineMetadata.display_label == str(item)),
                        PipelineMetadata.workspace_id == bundle.workspace_id,
                    )
                )
            if not pipe:
                missing_resources["pipelines"].append(str(item))
                missing_count += 1

        in_sync = missing_count == 0
        if not in_sync and bundle.status == "deployed":
            bundle.status = "pending_drift_sync"
            bundle.updated_at = datetime.now(UTC)
            db.flush()
            db.refresh(bundle)

        return {
            "bundle_id": str(bundle.id),
            "bundle_name": bundle.bundle_name,
            "target": bundle.target,
            "in_sync": in_sync,
            "total_checked": total_checked,
            "missing_count": missing_count,
            "missing_resources": missing_resources,
            "current_status": bundle.status,
            "checked_at": datetime.now(UTC).isoformat(),
        }

    @staticmethod
    def resolve_resources(db: Session, bundle: WorkspaceBundle) -> list[dict[str, Any]]:
        """Resolve tracked resource ids to display names for the bundle detail view (#577).

        Uses one batched query per resource kind. Resources whose row no longer exists are
        returned with ``missing=True`` and the raw id as ``name``. Internal ``created_*``
        bookkeeping keys are never emitted. Lookups are workspace-scoped, so a stale id that
        points at another workspace's object resolves as missing instead of leaking its name.
        """
        res_map = bundle.resources_map or {}
        ws_id = bundle.workspace_id

        def _ids(key: str) -> list[str]:
            return [str(v) for v in (res_map.get(key) or []) if v not in (None, "")]

        def _uuid(val: str) -> uuid.UUID | None:
            try:
                return uuid.UUID(val)
            except ValueError:
                return None

        out: list[dict[str, Any]] = []

        # Catalogs (match by id; legacy name entries fall back to name)
        cats_by_key: dict[str, Catalog] = {}
        cat_ids = _ids("catalogs")
        if cat_ids:
            uuids = [u for u in map(_uuid, cat_ids) if u]
            names = [c for c in cat_ids if not _uuid(c)]
            clauses = []
            if uuids:
                clauses.append(Catalog.id.in_(uuids))
            if names:
                clauses.append(Catalog.name.in_(names))
            for cat in db.scalars(
                select(Catalog).where(Catalog.owner_workspace_id == ws_id, or_(*clauses))
            ):
                cats_by_key[str(cat.id)] = cat
                cats_by_key[cat.name] = cat
        for cid in cat_ids:
            cat = cats_by_key.get(cid)
            out.append(
                {
                    "kind": "catalog",
                    "id": cid,
                    "name": cat.name if cat else cid,
                    "missing": cat is None,
                    "catalog_id": str(cat.id) if cat else None,
                }
            )

        # Schemas and tables, joined up to the owning catalog (workspace-scoped)
        sch_ids = _ids("schemas")
        sch_rows: dict[str, tuple[CatalogSchema, Catalog]] = {}
        sch_uuids = [u for u in map(_uuid, sch_ids) if u]
        if sch_uuids:
            for sch, cat in db.execute(
                select(CatalogSchema, Catalog)
                .join(Catalog, Catalog.id == CatalogSchema.catalog_id)
                .where(CatalogSchema.id.in_(sch_uuids), Catalog.owner_workspace_id == ws_id)
            ):
                sch_rows[str(sch.id)] = (sch, cat)
        for sid in sch_ids:
            row = sch_rows.get(sid)
            out.append(
                {
                    "kind": "schema",
                    "id": sid,
                    "name": f"{row[1].name}.{row[0].name}" if row else sid,
                    "missing": row is None,
                    "catalog_id": str(row[1].id) if row else None,
                    "schema_id": str(row[0].id) if row else None,
                }
            )

        tbl_ids = _ids("tables")
        tbl_rows: dict[str, tuple[CatalogTable, CatalogSchema, Catalog]] = {}
        tbl_uuids = [u for u in map(_uuid, tbl_ids) if u]
        if tbl_uuids:
            for tbl, sch, cat in db.execute(
                select(CatalogTable, CatalogSchema, Catalog)
                .join(CatalogSchema, CatalogSchema.id == CatalogTable.schema_id)
                .join(Catalog, Catalog.id == CatalogSchema.catalog_id)
                .where(CatalogTable.id.in_(tbl_uuids), Catalog.owner_workspace_id == ws_id)
            ):
                tbl_rows[str(tbl.id)] = (tbl, sch, cat)
        for tid in tbl_ids:
            row = tbl_rows.get(tid)
            out.append(
                {
                    "kind": "table",
                    "id": tid,
                    "name": f"{row[2].name}.{row[1].name}.{row[0].name}" if row else tid,
                    "missing": row is None,
                    "catalog_id": str(row[2].id) if row else None,
                    "schema_id": str(row[1].id) if row else None,
                    "table_id": str(row[0].id) if row else None,
                }
            )

        # Vector indexes are stored by index name; link them to the owning table
        vec_names = _ids("vector_indexes")
        vec_owner: dict[str, tuple[CatalogTable, CatalogSchema, Catalog]] = {}
        if vec_names and tbl_rows:
            for tbl, sch, cat in tbl_rows.values():
                idx = (tbl.vector_index or {}).get("index_name")
                if idx:
                    vec_owner[str(idx)] = (tbl, sch, cat)
        for vname in vec_names:
            row = vec_owner.get(vname)
            out.append(
                {
                    "kind": "vector_index",
                    "id": vname,
                    "name": vname,
                    "missing": row is None,
                    "catalog_id": str(row[2].id) if row else None,
                    "schema_id": str(row[1].id) if row else None,
                    "table_id": str(row[0].id) if row else None,
                }
            )

        # Pipelines: tracked as DAG ids (UUID/label entries from older records also resolve)
        pipe_ids = _ids("pipelines")
        pipes: dict[str, PipelineMetadata] = {}
        if pipe_ids:
            clauses = [
                PipelineMetadata.dag_id.in_(pipe_ids),
                PipelineMetadata.display_label.in_(pipe_ids),
            ]
            pipe_uuids = [u for u in map(_uuid, pipe_ids) if u]
            if pipe_uuids:
                clauses.append(PipelineMetadata.id.in_(pipe_uuids))
            for pipe in db.scalars(
                select(PipelineMetadata).where(
                    PipelineMetadata.workspace_id == ws_id, or_(*clauses)
                )
            ):
                for key in (pipe.dag_id, pipe.display_label, str(pipe.id)):
                    if key:
                        pipes.setdefault(key, pipe)
        for pid in pipe_ids:
            pipe = pipes.get(pid)
            out.append(
                {
                    "kind": "pipeline",
                    "id": pipe.dag_id if pipe else pid,
                    "name": pipe.dag_id if pipe else pid,
                    "missing": pipe is None,
                }
            )

        # Dashboards
        dash_ids = _ids("dashboards")
        dashes: dict[str, WorkspaceDashboard] = {}
        dash_uuids = [u for u in map(_uuid, dash_ids) if u]
        if dash_uuids:
            for dash in db.scalars(
                select(WorkspaceDashboard).where(
                    WorkspaceDashboard.workspace_id == ws_id,
                    WorkspaceDashboard.id.in_(dash_uuids),
                )
            ):
                dashes[str(dash.id)] = dash
        for did in dash_ids:
            dash = dashes.get(did)
            out.append(
                {
                    "kind": "dashboard",
                    "id": did,
                    "name": dash.title if dash else did,
                    "missing": dash is None,
                }
            )

        # Artifacts are storage paths; there is no row to verify
        for path in _ids("artifacts"):
            out.append({"kind": "artifact", "id": path, "name": path, "missing": False})

        return out
