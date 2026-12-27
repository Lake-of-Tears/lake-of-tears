"""ACL-gated REST API router for the Native Semantic & Ontology Layer (#624-#628)."""

from __future__ import annotations

import hmac
import logging
import uuid
from typing import Any

from auth import SECRET_KEY, get_catalog_workspace_and_role, get_current_user
from catalog_acl import caller_access
from database import get_db
from fastapi import APIRouter, Body, Depends, Header, HTTPException, Query, Response, status
from models import (
    Catalog,
    CatalogOntologySettings,
    CatalogSchema,
    CatalogTable,
    SemanticMetric,
    SemanticRelationship,
    SemanticTerm,
    User,
    Workspace,
)
from sqlalchemy.orm import Session

from . import ossie, service
from .schemas import (
    CompileRequest,
    OntologyImportSummary,
    OntologySearchResult,
    OntologySettingsResponse,
    OntologySettingsUpdate,
    ProfileRequest,
    SemanticMetricCreate,
    SemanticMetricResponse,
    SemanticMetricUpdate,
    SemanticRelationshipCreate,
    SemanticRelationshipResponse,
    SemanticRelationshipUpdate,
    SemanticTermCreate,
    SemanticTermResponse,
    SemanticTermUpdate,
    TableSemanticsResponse,
    TableSemanticsUpsert,
)

logger = logging.getLogger("lake.backend.ontology.router")

router = APIRouter()
internal_router = APIRouter()

_ACCESS_RANK = {"read": 1, "write": 2, "owner": 3}


def _as_uuid(raw: str | None) -> uuid.UUID | None:
    if not raw:
        return None
    try:
        return uuid.UUID(str(raw))
    except ValueError:
        return None


def _resolve_catalog_and_access(
    db: Session,
    catalog_slug: str,
    current_user: User,
    ws_ctx: tuple[Workspace, str] | None,
    min_level: str = "read",
) -> tuple[Catalog, str, Workspace | None]:
    ws = ws_ctx[0] if ws_ctx else None
    cat_uuid = _as_uuid(catalog_slug)
    catalog = (
        db.query(Catalog).filter(Catalog.id == cat_uuid, Catalog.deleted_at.is_(None)).first()
        if cat_uuid
        else None
    )
    if catalog is None:
        catalog = (
            db.query(Catalog)
            .filter(Catalog.slug == catalog_slug, Catalog.deleted_at.is_(None))
            .first()
        )
    if catalog is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Catalog '{catalog_slug}' not found",
        )

    access = caller_access(db, catalog, current_user, ws)
    if access is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You do not have access to this catalog",
        )
    if _ACCESS_RANK.get(access, 0) < _ACCESS_RANK.get(min_level, 1):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Requires '{min_level}' access to catalog '{catalog.slug}' (current: '{access}')",
        )
    return catalog, access, ws


# ── Catalog Ontology Overview & Export ────────────────────────────────────────


@router.get("/{catalog_slug}/ontology")
def get_catalog_ontology(
    catalog_slug: str,
    format: str = Query("json", pattern="^(json|toon|ossie|yaml)$"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> Any:
    catalog, access, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    payload = service.build_catalog_ontology_payload(db, catalog)
    payload["access_level"] = access

    fmt = format.lower()
    if fmt == "toon":
        return Response(
            content=ossie.export_ontology_toon(payload),
            media_type="text/plain; charset=utf-8",
        )
    if fmt in ("ossie", "yaml"):
        return Response(
            content=ossie.export_ossie_yaml(payload),
            media_type="application/x-yaml; charset=utf-8",
        )
    return payload


@router.get("/{catalog_slug}/ontology/export")
def export_catalog_ontology(
    catalog_slug: str,
    format: str = Query("ossie", pattern="^(ossie|yaml|toon|json)$"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> Any:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    payload = service.build_catalog_ontology_payload(db, catalog)
    fmt = format.lower()
    if fmt == "toon":
        return Response(
            content=ossie.export_ontology_toon(payload),
            media_type="text/plain; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="{catalog.slug}_ontology.toon"'
            },
        )
    if fmt in ("ossie", "yaml"):
        return Response(
            content=ossie.export_ossie_yaml(payload),
            media_type="application/x-yaml; charset=utf-8",
            headers={
                "Content-Disposition": f'attachment; filename="{catalog.slug}_ossie.yaml"'
            },
        )
    return payload


@router.post("/{catalog_slug}/ontology/import", response_model=OntologyImportSummary)
def import_catalog_ontology(
    catalog_slug: str,
    body: Any = Body(...),
    format: str = Query("ossie", pattern="^(ossie|yaml|json)$"),
    replace: bool = Query(False),
    force_overwrite_certified: bool = Query(False),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> OntologyImportSummary:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "owner")
    content = body.get("content") if isinstance(body, dict) and "content" in body else body
    try:
        return service.import_ontology(
            db,
            catalog,
            content,
            fmt=format,
            managed_by="ui",
            replace=replace,
            force_overwrite_certified=force_overwrite_certified,
            user_id=current_user.id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


# ── Search & Join Paths ───────────────────────────────────────────────────────


@router.get("/{catalog_slug}/ontology/search", response_model=list[OntologySearchResult])
def search_catalog_ontology(
    catalog_slug: str,
    q: str = Query(""),
    kinds: str | None = Query(None, description="Comma-separated kinds: term,metric,table"),
    top_k: int = Query(10, ge=1, le=50),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> list[OntologySearchResult]:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    kind_list = [k.strip() for k in kinds.split(",") if k.strip()] if kinds else None
    return service.search_ontology(db, catalog, q, kinds=kind_list, top_k=top_k)


@router.get("/{catalog_slug}/ontology/join-paths")
def get_catalog_join_paths(
    catalog_slug: str,
    tables: str = Query(..., description="Comma-separated list of 2+ table names"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> dict[str, Any]:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    table_list = [t.strip() for t in tables.split(",") if t.strip()]
    return service.find_join_path(db, catalog, table_list)


# ── Settings ──────────────────────────────────────────────────────────────────


@router.get("/{catalog_slug}/ontology/settings", response_model=OntologySettingsResponse)
def get_ontology_settings(
    catalog_slug: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> OntologySettingsResponse:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    settings = service.get_or_create_settings(db, catalog)
    db.commit()
    return OntologySettingsResponse(
        catalog_id=settings.catalog_id,
        profiling_enabled=settings.profiling_enabled,
        auto_compile_enabled=settings.auto_compile_enabled,
        pii_column_patterns=list(settings.pii_column_patterns or []),
        last_profiled_at=settings.last_profiled_at,
        last_compiled_at=settings.last_compiled_at,
        updated_at=settings.updated_at,
    )


@router.put("/{catalog_slug}/ontology/settings", response_model=OntologySettingsResponse)
def update_ontology_settings(
    catalog_slug: str,
    payload: OntologySettingsUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> OntologySettingsResponse:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "owner")
    try:
        settings = service.update_settings(db, catalog, payload)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc
    return OntologySettingsResponse(
        catalog_id=settings.catalog_id,
        profiling_enabled=settings.profiling_enabled,
        auto_compile_enabled=settings.auto_compile_enabled,
        pii_column_patterns=list(settings.pii_column_patterns or []),
        last_profiled_at=settings.last_profiled_at,
        last_compiled_at=settings.last_compiled_at,
        updated_at=settings.updated_at,
    )


# ── Table Semantics ───────────────────────────────────────────────────────────


@router.put(
    "/{catalog_slug}/ontology/tables/{schema_slug}/{table_slug}",
    response_model=TableSemanticsResponse,
)
def upsert_table_semantics(
    catalog_slug: str,
    schema_slug: str,
    table_slug: str,
    payload: TableSemanticsUpsert,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> TableSemanticsResponse:
    catalog, access, _ = _resolve_catalog_and_access(
        db, catalog_slug, current_user, ws_ctx, "write"
    )
    table = service.resolve_catalog_table(
        db, catalog, schema_slug=schema_slug, table_slug=table_slug
    )
    if table is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Table '{schema_slug}.{table_slug}' not found in catalog '{catalog.slug}'",
        )
    try:
        res = service.upsert_table_semantics(
            db,
            table,
            payload,
            is_owner=(access == "owner"),
            user_id=current_user.id,
        )
        return TableSemanticsResponse(**res)
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


# ── Terms CRUD ────────────────────────────────────────────────────────────────


@router.get("/{catalog_slug}/ontology/terms", response_model=list[SemanticTermResponse])
def list_terms(
    catalog_slug: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> list[SemanticTermResponse]:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    terms = (
        db.query(SemanticTerm)
        .filter(SemanticTerm.catalog_id == catalog.id)
        .order_by(SemanticTerm.slug)
        .all()
    )
    return [SemanticTermResponse(**service.serialize_term(t)) for t in terms]


@router.post(
    "/{catalog_slug}/ontology/terms",
    response_model=SemanticTermResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_term(
    catalog_slug: str,
    payload: SemanticTermCreate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> SemanticTermResponse:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "write")
    try:
        term = service.create_term(db, catalog, payload)
        return SemanticTermResponse(**service.serialize_term(term))
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.put("/{catalog_slug}/ontology/terms/{term_id}", response_model=SemanticTermResponse)
def update_term(
    catalog_slug: str,
    term_id: uuid.UUID,
    payload: SemanticTermUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> SemanticTermResponse:
    catalog, access, _ = _resolve_catalog_and_access(
        db, catalog_slug, current_user, ws_ctx, "write"
    )
    term = (
        db.query(SemanticTerm)
        .filter(SemanticTerm.catalog_id == catalog.id, SemanticTerm.id == term_id)
        .first()
    )
    if term is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Semantic term not found")
    try:
        updated = service.update_term(db, catalog, term, payload, is_owner=(access == "owner"))
        return SemanticTermResponse(**service.serialize_term(updated))
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.delete("/{catalog_slug}/ontology/terms/{term_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_term(
    catalog_slug: str,
    term_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> Response:
    catalog, access, _ = _resolve_catalog_and_access(
        db, catalog_slug, current_user, ws_ctx, "write"
    )
    term = (
        db.query(SemanticTerm)
        .filter(SemanticTerm.catalog_id == catalog.id, SemanticTerm.id == term_id)
        .first()
    )
    if term is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Semantic term not found")
    try:
        service.delete_term(db, term, is_owner=(access == "owner"))
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc


# ── Relationships CRUD ────────────────────────────────────────────────────────


@router.get(
    "/{catalog_slug}/ontology/relationships",
    response_model=list[SemanticRelationshipResponse],
)
def list_relationships(
    catalog_slug: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> list[SemanticRelationshipResponse]:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    rels = (
        db.query(SemanticRelationship)
        .filter(SemanticRelationship.catalog_id == catalog.id)
        .order_by(SemanticRelationship.created_at)
        .all()
    )
    return [SemanticRelationshipResponse(**service.serialize_relationship(r)) for r in rels]


@router.post(
    "/{catalog_slug}/ontology/relationships",
    response_model=SemanticRelationshipResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_relationship(
    catalog_slug: str,
    payload: SemanticRelationshipCreate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> SemanticRelationshipResponse:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "write")
    try:
        rel = service.create_relationship(db, catalog, payload)
        return SemanticRelationshipResponse(**service.serialize_relationship(rel))
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.put(
    "/{catalog_slug}/ontology/relationships/{rel_id}",
    response_model=SemanticRelationshipResponse,
)
def update_relationship(
    catalog_slug: str,
    rel_id: uuid.UUID,
    payload: SemanticRelationshipUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> SemanticRelationshipResponse:
    catalog, access, _ = _resolve_catalog_and_access(
        db, catalog_slug, current_user, ws_ctx, "write"
    )
    rel = (
        db.query(SemanticRelationship)
        .filter(SemanticRelationship.catalog_id == catalog.id, SemanticRelationship.id == rel_id)
        .first()
    )
    if rel is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Semantic relationship not found"
        )
    try:
        updated = service.update_relationship(db, rel, payload, is_owner=(access == "owner"))
        return SemanticRelationshipResponse(**service.serialize_relationship(updated))
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.delete(
    "/{catalog_slug}/ontology/relationships/{rel_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def delete_relationship(
    catalog_slug: str,
    rel_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> Response:
    catalog, access, _ = _resolve_catalog_and_access(
        db, catalog_slug, current_user, ws_ctx, "write"
    )
    rel = (
        db.query(SemanticRelationship)
        .filter(SemanticRelationship.catalog_id == catalog.id, SemanticRelationship.id == rel_id)
        .first()
    )
    if rel is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Semantic relationship not found"
        )
    try:
        service.delete_relationship(db, rel, is_owner=(access == "owner"))
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc


# ── Metrics CRUD ──────────────────────────────────────────────────────────────


@router.get("/{catalog_slug}/ontology/metrics", response_model=list[SemanticMetricResponse])
def list_metrics(
    catalog_slug: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> list[SemanticMetricResponse]:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    metrics = (
        db.query(SemanticMetric)
        .filter(SemanticMetric.catalog_id == catalog.id)
        .order_by(SemanticMetric.slug)
        .all()
    )
    return [SemanticMetricResponse(**service.serialize_metric(m)) for m in metrics]


@router.post(
    "/{catalog_slug}/ontology/metrics",
    response_model=SemanticMetricResponse,
    status_code=status.HTTP_201_CREATED,
)
def create_metric(
    catalog_slug: str,
    payload: SemanticMetricCreate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> SemanticMetricResponse:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "write")
    try:
        metric = service.create_metric(db, catalog, payload)
        return SemanticMetricResponse(**service.serialize_metric(metric))
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.put("/{catalog_slug}/ontology/metrics/{metric_id}", response_model=SemanticMetricResponse)
def update_metric(
    catalog_slug: str,
    metric_id: uuid.UUID,
    payload: SemanticMetricUpdate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> SemanticMetricResponse:
    catalog, access, _ = _resolve_catalog_and_access(
        db, catalog_slug, current_user, ws_ctx, "write"
    )
    metric = (
        db.query(SemanticMetric)
        .filter(SemanticMetric.catalog_id == catalog.id, SemanticMetric.id == metric_id)
        .first()
    )
    if metric is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Semantic metric not found"
        )
    try:
        updated = service.update_metric(db, catalog, metric, payload, is_owner=(access == "owner"))
        return SemanticMetricResponse(**service.serialize_metric(updated))
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.delete(
    "/{catalog_slug}/ontology/metrics/{metric_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
def delete_metric(
    catalog_slug: str,
    metric_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> Response:
    catalog, access, _ = _resolve_catalog_and_access(
        db, catalog_slug, current_user, ws_ctx, "write"
    )
    metric = (
        db.query(SemanticMetric)
        .filter(SemanticMetric.catalog_id == catalog.id, SemanticMetric.id == metric_id)
        .first()
    )
    if metric is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Semantic metric not found"
        )
    try:
        service.delete_metric(db, metric, is_owner=(access == "owner"))
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc


@router.post("/{catalog_slug}/ontology/metrics/{metric_id}/test")
def test_metric_sql(
    catalog_slug: str,
    metric_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> dict[str, Any]:
    """Dry-run a metric's SQL expression against the catalog via DuckDB."""
    import ai_service

    catalog, _, ws = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    metric = (
        db.query(SemanticMetric)
        .filter(SemanticMetric.catalog_id == catalog.id, SemanticMetric.id == metric_id)
        .first()
    )
    if metric is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Semantic metric not found"
        )

    expr = metric.sql_expression.strip()
    if expr.lower().startswith(("select", "with")):
        test_sql = expr
    elif metric.base_table is not None:
        fq = service.table_fq_name(metric.base_table)
        where = (
            " WHERE " + " AND ".join(metric.required_filters)
            if metric.required_filters
            else ""
        )
        test_sql = f"SELECT {expr} AS {metric.slug} FROM {fq}{where} LIMIT 10"
    else:
        test_sql = f"SELECT {expr} AS {metric.slug}"

    target_ws = ws or catalog.owner_workspace
    catalogs = ai_service.get_workspace_catalogs_from_db(
        db,
        target_ws.id,
        user_id=None if current_user.role == "superadmin" else current_user.id,
    )
    res = ai_service.execute_sql_query(
        sql=test_sql,
        catalogs=catalogs,
        read_only=True,
        workspace_slug=target_ws.slug,
        is_superadmin=(current_user.role == "superadmin"),
    )
    return {
        "ok": bool(res.get("ok")),
        "sql": test_sql,
        "columns": res.get("columns", []),
        "rows": (res.get("rows") or [])[:10],
        "row_count": res.get("row_count", 0),
        "execution_ms": res.get("execution_ms", 0.0),
        "error": res.get("error"),
    }


# ── Certification Endpoints ───────────────────────────────────────────────────


@router.post("/{catalog_slug}/ontology/{kind}/{item_id}/certify")
def certify_ontology_item(
    catalog_slug: str,
    kind: str,
    item_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> dict[str, Any]:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "owner")
    try:
        return service.set_certification(
            db, catalog, kind, item_id, certify=True, user_id=current_user.id
        )
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.post("/{catalog_slug}/ontology/{kind}/{item_id}/uncertify")
def uncertify_ontology_item(
    catalog_slug: str,
    kind: str,
    item_id: uuid.UUID,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> dict[str, Any]:
    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "owner")
    try:
        return service.set_certification(
            db, catalog, kind, item_id, certify=False, user_id=current_user.id
        )
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


# ── Profiler & Auto-Compiler Endpoints (Wired in Phases 2 & 4) ────────────────


@router.post("/{catalog_slug}/ontology/profile")
def profile_catalog_endpoint(
    catalog_slug: str,
    payload: ProfileRequest | None = None,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> dict[str, Any]:
    from . import profiler

    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "write")
    req = payload or ProfileRequest()
    return profiler.profile_catalog(
        db,
        catalog,
        table_ids=req.table_ids,
        dry_run=req.dry_run,
    )


@router.post("/{catalog_slug}/ontology/compile")
def compile_catalog_endpoint(
    catalog_slug: str,
    payload: CompileRequest | None = None,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> dict[str, Any]:
    from . import compiler

    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "owner")
    req = payload or CompileRequest()
    try:
        return compiler.start_compile_job(
            db,
            catalog,
            table_ids=req.table_ids,
            include_relationships=req.include_relationships,
            sync=req.sync,
        )
    except compiler.CompilerProviderError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=str(exc),
        ) from exc


@router.get("/{catalog_slug}/ontology/jobs/{job_id}")
def get_compile_job_status(
    catalog_slug: str,
    job_id: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
    ws_ctx: tuple[Workspace, str] | None = Depends(get_catalog_workspace_and_role),
) -> dict[str, Any]:
    from . import compiler

    catalog, _, _ = _resolve_catalog_and_access(db, catalog_slug, current_user, ws_ctx, "read")
    job = compiler.get_job(job_id, catalog_id=catalog.id)
    if job is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Compile job not found")
    return job


# ── Internal Maintenance Endpoints (Airflow DAG) ──────────────────────────────


def _require_internal_secret(x_internal_secret: str | None = Header(default=None)) -> None:
    if not x_internal_secret or not hmac.compare_digest(
        x_internal_secret.encode("utf-8"), SECRET_KEY.encode("utf-8")
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="Invalid internal secret"
        )


@internal_router.get("/catalogs", dependencies=[Depends(_require_internal_secret)])
def list_internal_ontology_catalogs(db: Session = Depends(get_db)) -> dict[str, Any]:
    catalogs = db.query(Catalog).filter(Catalog.deleted_at.is_(None)).all()
    items = []
    for cat in catalogs:
        settings = (
            db.query(CatalogOntologySettings)
            .filter(CatalogOntologySettings.catalog_id == cat.id)
            .first()
        )
        table_count = (
            db.query(CatalogTable)
            .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
            .filter(CatalogSchema.catalog_id == cat.id)
            .count()
        )
        items.append(
            {
                "catalog_id": str(cat.id),
                "catalog_slug": cat.slug,
                "workspace": cat.owner_workspace.slug if cat.owner_workspace else None,
                "profiling_enabled": True if settings is None else bool(settings.profiling_enabled),
                "auto_compile_enabled": False
                if settings is None
                else bool(settings.auto_compile_enabled),
                "table_count": table_count,
            }
        )
    return {"catalogs": items}


@internal_router.post(
    "/catalogs/{catalog_id}/profile", dependencies=[Depends(_require_internal_secret)]
)
def run_internal_catalog_profile(
    catalog_id: uuid.UUID,
    payload: ProfileRequest | None = None,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    from . import profiler

    catalog = (
        db.query(Catalog)
        .filter(Catalog.id == catalog_id, Catalog.deleted_at.is_(None))
        .first()
    )
    if catalog is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Catalog not found")
    req = payload or ProfileRequest()
    return profiler.profile_catalog(
        db, catalog, table_ids=req.table_ids, dry_run=req.dry_run
    )


@internal_router.post(
    "/catalogs/{catalog_id}/compile", dependencies=[Depends(_require_internal_secret)]
)
def run_internal_catalog_compile(
    catalog_id: uuid.UUID,
    payload: CompileRequest | None = None,
    db: Session = Depends(get_db),
) -> dict[str, Any]:
    from . import compiler

    catalog = (
        db.query(Catalog)
        .filter(Catalog.id == catalog_id, Catalog.deleted_at.is_(None))
        .first()
    )
    if catalog is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Catalog not found")
    settings = service.get_or_create_settings(db, catalog)
    if not settings.auto_compile_enabled:
        return {
            "ok": True,
            "status": "skipped",
            "reason": "auto_compile_enabled is false for this catalog",
        }
    req = payload or CompileRequest()
    try:
        return compiler.start_compile_job(
            db,
            catalog,
            table_ids=req.table_ids,
            include_relationships=req.include_relationships,
            sync=True,
        )
    except compiler.CompilerProviderError as exc:
        return {"ok": False, "status": "skipped", "error": str(exc)}
