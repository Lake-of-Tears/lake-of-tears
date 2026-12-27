"""Core service layer for the Native Semantic & Ontology Layer (#624, #625)."""

from __future__ import annotations

import logging
import math
import re
import uuid
from collections import deque
from datetime import UTC, datetime
from typing import Any

import sqlglot
from models import (
    Catalog,
    CatalogColumnProfile,
    CatalogOntologySettings,
    CatalogSchema,
    CatalogTable,
    CatalogTableSemantics,
    SemanticMetric,
    SemanticRelationship,
    SemanticTerm,
    SemanticTermMapping,
)
from sqlalchemy.orm import Session
from sqlglot import exp

from . import ossie
from .schemas import (
    ColumnProfileUpsert,
    OntologyImportSummary,
    OntologySearchResult,
    OntologySettingsUpdate,
    SemanticMetricCreate,
    SemanticMetricUpdate,
    SemanticRelationshipCreate,
    SemanticRelationshipUpdate,
    SemanticTermCreate,
    SemanticTermUpdate,
    TableSemanticsUpsert,
    TermMappingInput,
)

logger = logging.getLogger("lake.backend.ontology")

_FORBIDDEN_SQL_NODES = (
    exp.Drop,
    exp.Delete,
    exp.Insert,
    exp.Update,
    exp.Alter,
    exp.Create,
    exp.Copy,
    exp.Attach,
    exp.Detach,
    exp.Pragma,
    exp.Merge,
    exp.Command,
)
_FORBIDDEN_SQL_KEYWORDS = re.compile(
    r"\b(DROP|DELETE|INSERT|UPDATE|ALTER|CREATE|TRUNCATE|ATTACH|DETACH|COPY|PRAGMA|EXEC|EXECUTE|MERGE|GRANT|REVOKE)\b",
    re.IGNORECASE,
)
_VALID_CARDINALITIES = {"1:1", "1:N", "N:1", "M:N"}
_VALID_ROLES = {"dimension", "metric", "date", "key", "pii", "text"}
_VALID_CERT_STATUSES = {"draft", "certified", "stale"}


def slugify_name(name: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", (name or "").strip().lower()).strip("_")
    return cleaned or f"item_{uuid.uuid4().hex[:8]}"


def validate_read_only_sql_expression(sql_expression: str) -> str:
    """Validate that a metric SQL expression or query is strictly read-only via sqlglot."""
    expr_str = (sql_expression or "").strip().rstrip(";")
    if not expr_str:
        raise ValueError("sql_expression cannot be empty")
    if ";" in expr_str:
        raise ValueError("sql_expression must be a single read-only SQL expression or SELECT query")
    if _FORBIDDEN_SQL_KEYWORDS.search(expr_str):
        raise ValueError("sql_expression contains forbidden write/DDL SQL keywords")

    # Try parsing as a full SELECT/WITH statement first, else wrap in SELECT <expr>
    probe_sql = (
        expr_str
        if re.match(r"^\s*(SELECT|WITH)\b", expr_str, re.IGNORECASE)
        else f"SELECT {expr_str}"
    )
    try:
        parsed = sqlglot.parse_one(probe_sql, read="duckdb")
    except Exception as exc:
        raise ValueError(f"Invalid DuckDB SQL expression: {exc}") from exc

    for node in parsed.walk():
        if isinstance(node, _FORBIDDEN_SQL_NODES):
            raise ValueError(f"sql_expression must be read-only (disallowed {type(node).__name__})")
    return expr_str


def embed_metadata_text(
    db: Session | None,
    text: str,
    *,
    query: bool = False,
) -> tuple[list[float] | None, str | None]:
    """Generate a metadata-only embedding via LOT's configured AI provider, failing soft."""
    clean = (text or "").strip()
    if not clean:
        return None, None
    try:
        from ai_providers.registry import get_active_provider

        provider = get_active_provider(db)
        vectors = provider.embed_texts([clean], query=query)
        if vectors and isinstance(vectors[0], list) and vectors[0]:
            vec = [float(v) for v in vectors[0]]
            return vec, provider.embedding_model
    except Exception as exc:
        logger.debug("Metadata embedding skipped (provider unavailable): %s", exc)
    return None, None


def cosine_similarity(a: list[float] | None, b: list[float] | None) -> float:
    """Compute cosine similarity between two equal-length float vectors."""
    if not a or not b or len(a) != len(b):
        return 0.0
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for x, y in zip(a, b, strict=False):
        dot += x * y
        norm_a += x * x
        norm_b += y * y
    if norm_a <= 0.0 or norm_b <= 0.0:
        return 0.0
    return dot / (math.sqrt(norm_a) * math.sqrt(norm_b))


def _lexical_score(query: str, *fields: str) -> float:
    """Fast, deterministic lexical relevance score in [0.0, 1.0]."""
    q = (query or "").strip().lower()
    if not q:
        return 0.0
    q_tokens = [t for t in re.split(r"[^a-z0-9]+", q) if t]
    best = 0.0
    combined = " ".join(f.lower() for f in fields if f)
    if not combined:
        return 0.0

    for idx, f in enumerate(fields):
        fl = (f or "").strip().lower()
        if not fl:
            continue
        weight = 1.0 if idx == 0 else (0.9 if idx == 1 else 0.75)
        if fl == q:
            best = max(best, 1.0 * weight)
        elif fl.startswith(q) or q in fl:
            best = max(best, 0.85 * weight)

    if q_tokens:
        hits = sum(1 for tok in q_tokens if tok in combined)
        token_ratio = hits / len(q_tokens)
        best = max(best, 0.75 * token_ratio)
    return round(min(best, 1.0), 4)


def _catalog_table_index(db: Session, catalog: Catalog) -> dict[str, CatalogTable]:
    """Build lookup map for all tables in a catalog by id, 'schema.table', and unique bare slug."""
    tables = (
        db.query(CatalogTable)
        .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
        .filter(CatalogSchema.catalog_id == catalog.id)
        .all()
    )
    index: dict[str, CatalogTable] = {}
    bare_counts: dict[str, int] = {}
    for tbl in tables:
        sch = tbl.schema
        sch_slug = (sch.slug if sch else "").lower()
        tbl_slug = (tbl.slug or "").lower()
        index[str(tbl.id)] = tbl
        if sch_slug:
            index[f"{sch_slug}.{tbl_slug}"] = tbl
            index[f"{catalog.slug.lower()}.{sch_slug}.{tbl_slug}"] = tbl
        bare_counts[tbl_slug] = bare_counts.get(tbl_slug, 0) + 1

    for tbl in tables:
        tbl_slug = (tbl.slug or "").lower()
        if bare_counts.get(tbl_slug, 0) == 1:
            index.setdefault(tbl_slug, tbl)
        else:
            # Prefer gold/silver if ambiguous bare name
            existing = index.get(tbl_slug)
            if existing is None:
                index[tbl_slug] = tbl
    return index


def resolve_catalog_table(
    db: Session,
    catalog: Catalog,
    *,
    table_id: uuid.UUID | None = None,
    table_ref: str | None = None,
    schema_slug: str | None = None,
    table_slug: str | None = None,
    index: dict[str, CatalogTable] | None = None,
) -> CatalogTable | None:
    idx = index if index is not None else _catalog_table_index(db, catalog)
    if table_id is not None:
        hit = idx.get(str(table_id))
        if hit:
            return hit
    if schema_slug and table_slug:
        hit = idx.get(f"{schema_slug.strip().lower()}.{table_slug.strip().lower()}")
        if hit:
            return hit
    if table_ref:
        ref_norm = table_ref.strip().strip('"').lower()
        hit = idx.get(ref_norm)
        if hit:
            return hit
        if "." in ref_norm:
            parts = [p.strip().strip('"') for p in ref_norm.split(".") if p.strip()]
            if len(parts) >= 2:
                hit = idx.get(f"{parts[-2]}.{parts[-1]}")
                if hit:
                    return hit
            if parts:
                hit = idx.get(parts[-1])
                if hit:
                    return hit
    if table_slug:
        return idx.get(table_slug.strip().lower())
    return None


def table_fq_name(tbl: CatalogTable) -> str:
    sch = tbl.schema
    if sch and sch.slug:
        return f"{sch.slug}.{tbl.slug}"
    return tbl.slug


def _assert_can_mutate_certified(status: str, is_owner: bool, label: str = "item") -> None:
    if status == "certified" and not is_owner:
        raise PermissionError(
            f"Cannot modify or delete certified {label}: catalog owner permissions required."
        )


# ── Settings ──────────────────────────────────────────────────────────────────


def get_or_create_settings(db: Session, catalog: Catalog) -> CatalogOntologySettings:
    settings = (
        db.query(CatalogOntologySettings)
        .filter(CatalogOntologySettings.catalog_id == catalog.id)
        .first()
    )
    if settings is None:
        settings = CatalogOntologySettings(
            catalog_id=catalog.id,
            profiling_enabled=True,
            auto_compile_enabled=False,
            pii_column_patterns=[],
        )
        db.add(settings)
        db.flush()
    return settings


def update_settings(
    db: Session,
    catalog: Catalog,
    payload: OntologySettingsUpdate,
) -> CatalogOntologySettings:
    settings = get_or_create_settings(db, catalog)
    if payload.profiling_enabled is not None:
        settings.profiling_enabled = payload.profiling_enabled
    if payload.auto_compile_enabled is not None:
        settings.auto_compile_enabled = payload.auto_compile_enabled
    if payload.pii_column_patterns is not None:
        cleaned = []
        for pat in payload.pii_column_patterns:
            p = str(pat).strip()
            if not p:
                continue
            try:
                re.compile(p)
            except re.error as exc:
                raise ValueError(f"Invalid regex in pii_column_patterns '{p}': {exc}") from exc
            cleaned.append(p)
        settings.pii_column_patterns = cleaned
    settings.updated_at = datetime.now(UTC)
    db.commit()
    db.refresh(settings)
    return settings


# ── Table Semantics & Column Profiles ─────────────────────────────────────────


def serialize_column_profile(col: CatalogColumnProfile) -> dict[str, Any]:
    is_pii = col.semantic_role == "pii"
    return {
        "id": col.id,
        "table_id": col.table_id,
        "column_name": col.column_name,
        "description": col.description,
        "unit": col.unit,
        "semantic_role": col.semantic_role,
        "null_rate": col.null_rate,
        "distinct_ratio": col.distinct_ratio,
        "is_unique": bool(col.is_unique),
        "distinct_values": None if is_pii else col.distinct_values,
        "sample_values": None if is_pii else col.sample_values,
        "date_format": col.date_format,
        "certified": bool(col.certified),
        "profiled_at": col.profiled_at,
        "updated_at": col.updated_at,
    }


def serialize_table_semantics(
    db: Session,
    table: CatalogTable,
    sem: CatalogTableSemantics | None = None,
    profiles: list[CatalogColumnProfile] | None = None,
) -> dict[str, Any]:
    if sem is None:
        sem = (
            db.query(CatalogTableSemantics)
            .filter(CatalogTableSemantics.table_id == table.id)
            .first()
        )
    if profiles is None:
        profiles = (
            db.query(CatalogColumnProfile)
            .filter(CatalogColumnProfile.table_id == table.id)
            .order_by(CatalogColumnProfile.column_name)
            .all()
        )
    sch_slug = table.schema.slug if table.schema else ""
    return {
        "id": sem.id if sem else None,
        "table_id": table.id,
        "schema_slug": sch_slug,
        "table_slug": table.slug,
        "table_name": table.name,
        "description": table.description,
        "grain": sem.grain if sem else None,
        "primary_keys": list(sem.primary_keys or []) if sem else [],
        "priority": int(sem.priority) if sem else 2,
        "deprecated": bool(sem.deprecated) if sem else False,
        "use_instead": sem.use_instead if sem else None,
        "business_rules": list(sem.business_rules or []) if sem else [],
        "example_queries": list(sem.example_queries or []) if sem else [],
        "managed_by": sem.managed_by if sem else "ui",
        "certification_status": sem.certification_status if sem else "draft",
        "certified_by": sem.certified_by if sem else None,
        "certified_at": sem.certified_at if sem else None,
        "profiled_at": sem.profiled_at if sem else None,
        "updated_at": sem.updated_at if sem else None,
        "columns": [serialize_column_profile(c) for c in profiles],
    }


def upsert_table_semantics(
    db: Session,
    table: CatalogTable,
    payload: TableSemanticsUpsert,
    *,
    is_owner: bool,
    user_id: uuid.UUID | None = None,
    managed_by: str = "ui",
) -> dict[str, Any]:
    sem = db.query(CatalogTableSemantics).filter(CatalogTableSemantics.table_id == table.id).first()
    if sem is not None:
        _assert_can_mutate_certified(sem.certification_status, is_owner, "table semantics")
    if payload.certify is not None and not is_owner:
        raise PermissionError("Only catalog owners can certify or uncertify table semantics.")

    if sem is None:
        sem = CatalogTableSemantics(table_id=table.id, managed_by=managed_by)
        db.add(sem)

    if payload.description is not None:
        table.description = payload.description
    if payload.grain is not None:
        sem.grain = payload.grain
    if payload.primary_keys is not None:
        sem.primary_keys = [str(k).strip() for k in payload.primary_keys if str(k).strip()]
    if payload.priority is not None:
        sem.priority = max(1, min(3, int(payload.priority)))
    if payload.deprecated is not None:
        sem.deprecated = payload.deprecated
    if payload.use_instead is not None:
        sem.use_instead = payload.use_instead
    if payload.business_rules is not None:
        sem.business_rules = [str(r).strip() for r in payload.business_rules if str(r).strip()]
    if payload.example_queries is not None:
        sem.example_queries = [q.model_dump() for q in payload.example_queries]

    if payload.certify is True:
        sem.certification_status = "certified"
        sem.certified_by = user_id
        sem.certified_at = datetime.now(UTC)
    elif payload.certify is False:
        sem.certification_status = "draft"
        sem.certified_by = None
        sem.certified_at = None

    sem.managed_by = managed_by
    sem.updated_at = datetime.now(UTC)

    if payload.columns is not None:
        for col_in in payload.columns:
            _upsert_column_profile_row(db, table, col_in, is_owner=is_owner)

    db.commit()
    db.refresh(sem)
    return serialize_table_semantics(db, table, sem=sem)


def _upsert_column_profile_row(
    db: Session,
    table: CatalogTable,
    col_in: ColumnProfileUpsert,
    *,
    is_owner: bool,
) -> CatalogColumnProfile:
    prof = (
        db.query(CatalogColumnProfile)
        .filter(
            CatalogColumnProfile.table_id == table.id,
            CatalogColumnProfile.column_name == col_in.column_name,
        )
        .first()
    )
    if prof is not None and prof.certified and not is_owner:
        raise PermissionError(
            f"Cannot modify certified column '{col_in.column_name}': catalog owner required."
        )
    if col_in.certified is not None and not is_owner:
        raise PermissionError("Only catalog owners can certify or uncertify columns.")

    if prof is None:
        prof = CatalogColumnProfile(
            table_id=table.id,
            column_name=col_in.column_name,
        )
        db.add(prof)

    if col_in.description is not None:
        prof.description = col_in.description
    if col_in.unit is not None:
        prof.unit = col_in.unit
    if col_in.semantic_role is not None:
        prof.semantic_role = col_in.semantic_role
        if col_in.semantic_role == "pii":
            prof.distinct_values = None
            prof.sample_values = None
    if col_in.certified is not None:
        prof.certified = col_in.certified
    prof.updated_at = datetime.now(UTC)
    return prof


# ── Terms ─────────────────────────────────────────────────────────────────────


def serialize_term(term: SemanticTerm) -> dict[str, Any]:
    mappings_out = []
    for m in term.mappings or []:
        tbl = m.table
        sch_slug = tbl.schema.slug if tbl and tbl.schema else None
        tbl_slug = tbl.slug if tbl else None
        mappings_out.append(
            {
                "id": m.id,
                "table_id": m.table_id,
                "schema_slug": sch_slug,
                "table_slug": tbl_slug,
                "column_name": m.column_name,
            }
        )
    return {
        "id": term.id,
        "catalog_id": term.catalog_id,
        "name": term.name,
        "slug": term.slug,
        "description": term.description,
        "synonyms": list(term.synonyms or []),
        "source": term.source,
        "managed_by": term.managed_by,
        "certification_status": term.certification_status,
        "certified_by": term.certified_by,
        "certified_at": term.certified_at,
        "embedding_model": term.embedding_model,
        "has_embedding": bool(term.embedding),
        "mappings": mappings_out,
        "updated_at": term.updated_at,
    }


def _sync_term_mappings(
    db: Session,
    catalog: Catalog,
    term: SemanticTerm,
    mappings_in: list[TermMappingInput],
    table_index: dict[str, CatalogTable] | None = None,
) -> list[str]:
    warnings: list[str] = []
    idx = table_index if table_index is not None else _catalog_table_index(db, catalog)
    db.query(SemanticTermMapping).filter(SemanticTermMapping.term_id == term.id).delete()
    db.flush()

    seen: set[tuple[uuid.UUID, str | None]] = set()
    for m in mappings_in:
        tbl = resolve_catalog_table(db, catalog, table_id=m.table_id, table_ref=m.table, index=idx)
        if tbl is None:
            warnings.append(f"Term '{term.slug}': target table '{m.table or m.table_id}' not found")
            continue
        col_name = (m.column_name or "").strip() or None
        key = (tbl.id, col_name)
        if key in seen:
            continue
        seen.add(key)
        db.add(SemanticTermMapping(term_id=term.id, table_id=tbl.id, column_name=col_name))
    db.flush()
    return warnings


def _term_embed_text(term: SemanticTerm) -> str:
    parts = [term.name, term.description or ""]
    if term.synonyms:
        parts.append("Synonyms: " + ", ".join(term.synonyms))
    return " | ".join(p for p in parts if p)


def create_term(
    db: Session,
    catalog: Catalog,
    payload: SemanticTermCreate,
    *,
    managed_by: str = "ui",
) -> SemanticTerm:
    slug = slugify_name(payload.slug or payload.name)
    existing = (
        db.query(SemanticTerm)
        .filter(SemanticTerm.catalog_id == catalog.id, SemanticTerm.slug == slug)
        .first()
    )
    if existing:
        raise ValueError(f"Semantic term with slug '{slug}' already exists in this catalog")

    term = SemanticTerm(
        catalog_id=catalog.id,
        name=payload.name.strip(),
        slug=slug,
        description=payload.description.strip(),
        synonyms=[s.strip() for s in payload.synonyms if s.strip()],
        source=payload.source,
        managed_by=managed_by,
        certification_status="draft",
    )
    vec, model_name = embed_metadata_text(db, _term_embed_text(term))
    term.embedding = vec
    term.embedding_model = model_name
    db.add(term)
    db.flush()

    if payload.mappings:
        _sync_term_mappings(db, catalog, term, payload.mappings)
    db.commit()
    db.refresh(term)
    return term


def update_term(
    db: Session,
    catalog: Catalog,
    term: SemanticTerm,
    payload: SemanticTermUpdate,
    *,
    is_owner: bool,
) -> SemanticTerm:
    _assert_can_mutate_certified(term.certification_status, is_owner, f"term '{term.slug}'")
    if payload.name is not None:
        term.name = payload.name.strip()
    if payload.description is not None:
        term.description = payload.description.strip()
    if payload.synonyms is not None:
        term.synonyms = [s.strip() for s in payload.synonyms if s.strip()]
    if payload.mappings is not None:
        _sync_term_mappings(db, catalog, term, payload.mappings)

    vec, model_name = embed_metadata_text(db, _term_embed_text(term))
    if vec is not None:
        term.embedding = vec
        term.embedding_model = model_name
    term.updated_at = datetime.now(UTC)
    db.commit()
    db.refresh(term)
    return term


def delete_term(db: Session, term: SemanticTerm, *, is_owner: bool) -> None:
    _assert_can_mutate_certified(term.certification_status, is_owner, f"term '{term.slug}'")
    db.delete(term)
    db.commit()


# ── Relationships ─────────────────────────────────────────────────────────────


def serialize_relationship(rel: SemanticRelationship) -> dict[str, Any]:
    return {
        "id": rel.id,
        "catalog_id": rel.catalog_id,
        "left_table_id": rel.left_table_id,
        "left_table": table_fq_name(rel.left_table) if rel.left_table else str(rel.left_table_id),
        "right_table_id": rel.right_table_id,
        "right_table": table_fq_name(rel.right_table)
        if rel.right_table
        else str(rel.right_table_id),
        "join_keys": list(rel.join_keys or []),
        "cardinality": rel.cardinality,
        "description": rel.description,
        "verified_by_data": bool(rel.verified_by_data),
        "is_default": bool(rel.is_default),
        "managed_by": rel.managed_by,
        "certification_status": rel.certification_status,
        "certified_by": rel.certified_by,
        "certified_at": rel.certified_at,
        "updated_at": rel.updated_at,
    }


def _normalize_join_keys(keys: list[Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for k in keys:
        d = k.model_dump(exclude_none=True) if hasattr(k, "model_dump") else dict(k)
        if d.get("expression"):
            out.append({"expression": str(d["expression"]).strip()})
        elif d.get("left_column") and d.get("right_column"):
            out.append(
                {
                    "left_column": str(d["left_column"]).strip(),
                    "right_column": str(d["right_column"]).strip(),
                }
            )
    if not out:
        raise ValueError(
            "join_keys must contain at least one {left_column, right_column} or {expression}"
        )
    return out


def create_relationship(
    db: Session,
    catalog: Catalog,
    payload: SemanticRelationshipCreate,
    *,
    managed_by: str = "ui",
) -> SemanticRelationship:
    idx = _catalog_table_index(db, catalog)
    left_tbl = resolve_catalog_table(
        db, catalog, table_id=payload.left_table_id, table_ref=payload.left_table, index=idx
    )
    right_tbl = resolve_catalog_table(
        db, catalog, table_id=payload.right_table_id, table_ref=payload.right_table, index=idx
    )
    if left_tbl is None:
        raise ValueError(f"Left table '{payload.left_table or payload.left_table_id}' not found")
    if right_tbl is None:
        raise ValueError(f"Right table '{payload.right_table or payload.right_table_id}' not found")
    join_keys = _normalize_join_keys(payload.join_keys)

    rel = SemanticRelationship(
        catalog_id=catalog.id,
        left_table_id=left_tbl.id,
        right_table_id=right_tbl.id,
        join_keys=join_keys,
        cardinality=payload.cardinality,
        description=payload.description,
        verified_by_data=payload.verified_by_data,
        is_default=payload.is_default,
        managed_by=managed_by,
        certification_status="draft",
    )
    db.add(rel)
    db.commit()
    db.refresh(rel)
    return rel


def update_relationship(
    db: Session,
    rel: SemanticRelationship,
    payload: SemanticRelationshipUpdate,
    *,
    is_owner: bool,
) -> SemanticRelationship:
    _assert_can_mutate_certified(rel.certification_status, is_owner, "relationship")
    if payload.join_keys is not None:
        rel.join_keys = _normalize_join_keys(payload.join_keys)
    if payload.cardinality is not None:
        rel.cardinality = payload.cardinality
    if payload.description is not None:
        rel.description = payload.description
    if payload.verified_by_data is not None:
        rel.verified_by_data = payload.verified_by_data
    if payload.is_default is not None:
        rel.is_default = payload.is_default
    rel.updated_at = datetime.now(UTC)
    db.commit()
    db.refresh(rel)
    return rel


def delete_relationship(db: Session, rel: SemanticRelationship, *, is_owner: bool) -> None:
    _assert_can_mutate_certified(rel.certification_status, is_owner, "relationship")
    db.delete(rel)
    db.commit()


# ── Metrics ───────────────────────────────────────────────────────────────────


def serialize_metric(metric: SemanticMetric) -> dict[str, Any]:
    return {
        "id": metric.id,
        "catalog_id": metric.catalog_id,
        "name": metric.name,
        "slug": metric.slug,
        "description": metric.description,
        "base_table_id": metric.base_table_id,
        "base_table": table_fq_name(metric.base_table) if metric.base_table else None,
        "sql_expression": metric.sql_expression,
        "required_filters": list(metric.required_filters or []),
        "unit": metric.unit,
        "tags": list(metric.tags or []),
        "example_sql": metric.example_sql,
        "managed_by": metric.managed_by,
        "certification_status": metric.certification_status,
        "certified_by": metric.certified_by,
        "certified_at": metric.certified_at,
        "embedding_model": metric.embedding_model,
        "has_embedding": bool(metric.embedding),
        "updated_at": metric.updated_at,
    }


def _metric_embed_text(metric: SemanticMetric) -> str:
    parts = [metric.name, metric.description or "", metric.sql_expression or ""]
    if metric.tags:
        parts.append("Tags: " + ", ".join(metric.tags))
    if metric.unit:
        parts.append(f"Unit: {metric.unit}")
    return " | ".join(p for p in parts if p)


def create_metric(
    db: Session,
    catalog: Catalog,
    payload: SemanticMetricCreate,
    *,
    managed_by: str = "ui",
) -> SemanticMetric:
    slug = slugify_name(payload.slug or payload.name)
    existing = (
        db.query(SemanticMetric)
        .filter(SemanticMetric.catalog_id == catalog.id, SemanticMetric.slug == slug)
        .first()
    )
    if existing:
        raise ValueError(f"Semantic metric with slug '{slug}' already exists in this catalog")

    sql_expr = validate_read_only_sql_expression(payload.sql_expression)
    base_tbl = None
    if payload.base_table_id or payload.base_table:
        base_tbl = resolve_catalog_table(
            db, catalog, table_id=payload.base_table_id, table_ref=payload.base_table
        )
        if base_tbl is None:
            raise ValueError(
                f"Base table '{payload.base_table or payload.base_table_id}' not found"
            )

    metric = SemanticMetric(
        catalog_id=catalog.id,
        name=payload.name.strip(),
        slug=slug,
        description=payload.description.strip(),
        base_table_id=base_tbl.id if base_tbl else None,
        sql_expression=sql_expr,
        required_filters=[f.strip() for f in payload.required_filters if f.strip()],
        unit=payload.unit,
        tags=[t.strip() for t in payload.tags if t.strip()],
        example_sql=payload.example_sql,
        managed_by=managed_by,
        certification_status="draft",
    )
    vec, model_name = embed_metadata_text(db, _metric_embed_text(metric))
    metric.embedding = vec
    metric.embedding_model = model_name
    db.add(metric)
    db.commit()
    db.refresh(metric)
    return metric


def update_metric(
    db: Session,
    catalog: Catalog,
    metric: SemanticMetric,
    payload: SemanticMetricUpdate,
    *,
    is_owner: bool,
) -> SemanticMetric:
    _assert_can_mutate_certified(metric.certification_status, is_owner, f"metric '{metric.slug}'")
    if payload.name is not None:
        metric.name = payload.name.strip()
    if payload.description is not None:
        metric.description = payload.description.strip()
    if payload.base_table_id is not None or payload.base_table is not None:
        base_tbl = resolve_catalog_table(
            db, catalog, table_id=payload.base_table_id, table_ref=payload.base_table
        )
        if base_tbl is None and (payload.base_table_id or payload.base_table):
            raise ValueError(
                f"Base table '{payload.base_table or payload.base_table_id}' not found"
            )
        metric.base_table_id = base_tbl.id if base_tbl else None
    if payload.sql_expression is not None:
        metric.sql_expression = validate_read_only_sql_expression(payload.sql_expression)
    if payload.required_filters is not None:
        metric.required_filters = [f.strip() for f in payload.required_filters if f.strip()]
    if payload.unit is not None:
        metric.unit = payload.unit
    if payload.tags is not None:
        metric.tags = [t.strip() for t in payload.tags if t.strip()]
    if payload.example_sql is not None:
        metric.example_sql = payload.example_sql

    vec, model_name = embed_metadata_text(db, _metric_embed_text(metric))
    if vec is not None:
        metric.embedding = vec
        metric.embedding_model = model_name
    metric.updated_at = datetime.now(UTC)
    db.commit()
    db.refresh(metric)
    return metric


def delete_metric(db: Session, metric: SemanticMetric, *, is_owner: bool) -> None:
    _assert_can_mutate_certified(metric.certification_status, is_owner, f"metric '{metric.slug}'")
    db.delete(metric)
    db.commit()


# ── Certification ─────────────────────────────────────────────────────────────


def set_certification(
    db: Session,
    catalog: Catalog,
    kind: str,
    item_id: uuid.UUID,
    *,
    certify: bool,
    user_id: uuid.UUID | None,
) -> dict[str, Any]:
    """Certify or uncertify a table, column, term, relationship, or metric (owner-only)."""
    kind_norm = (kind or "").strip().lower().rstrip("s")
    now = datetime.now(UTC)
    new_status = "certified" if certify else "draft"

    if kind_norm == "table":
        tbl = (
            db.query(CatalogTable)
            .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
            .filter(CatalogSchema.catalog_id == catalog.id, CatalogTable.id == item_id)
            .first()
        )
        sem = (
            db.query(CatalogTableSemantics).filter(CatalogTableSemantics.id == item_id).first()
            if tbl is None
            else db.query(CatalogTableSemantics)
            .filter(CatalogTableSemantics.table_id == tbl.id)
            .first()
        )
        if tbl is None and sem is not None:
            tbl = (
                db.query(CatalogTable)
                .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
                .filter(CatalogSchema.catalog_id == catalog.id, CatalogTable.id == sem.table_id)
                .first()
            )
        if tbl is None:
            raise LookupError("Table not found in catalog")
        if sem is None:
            sem = CatalogTableSemantics(table_id=tbl.id, managed_by="ui")
            db.add(sem)
        sem.certification_status = new_status
        sem.certified_by = user_id if certify else None
        sem.certified_at = now if certify else None
        sem.updated_at = now
        db.commit()
        db.refresh(sem)
        return serialize_table_semantics(db, tbl, sem=sem)

    if kind_norm == "column":
        prof = (
            db.query(CatalogColumnProfile)
            .join(CatalogTable, CatalogColumnProfile.table_id == CatalogTable.id)
            .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
            .filter(CatalogSchema.catalog_id == catalog.id, CatalogColumnProfile.id == item_id)
            .first()
        )
        if prof is None:
            raise LookupError("Column profile not found in catalog")
        prof.certified = certify
        prof.updated_at = now
        db.commit()
        db.refresh(prof)
        return serialize_column_profile(prof)

    if kind_norm == "term":
        term = (
            db.query(SemanticTerm)
            .filter(SemanticTerm.catalog_id == catalog.id, SemanticTerm.id == item_id)
            .first()
        )
        if term is None:
            raise LookupError("Semantic term not found in catalog")
        term.certification_status = new_status
        term.certified_by = user_id if certify else None
        term.certified_at = now if certify else None
        term.updated_at = now
        db.commit()
        db.refresh(term)
        return serialize_term(term)

    if kind_norm == "relationship":
        rel = (
            db.query(SemanticRelationship)
            .filter(
                SemanticRelationship.catalog_id == catalog.id,
                SemanticRelationship.id == item_id,
            )
            .first()
        )
        if rel is None:
            raise LookupError("Semantic relationship not found in catalog")
        rel.certification_status = new_status
        rel.certified_by = user_id if certify else None
        rel.certified_at = now if certify else None
        rel.updated_at = now
        db.commit()
        db.refresh(rel)
        return serialize_relationship(rel)

    if kind_norm == "metric":
        metric = (
            db.query(SemanticMetric)
            .filter(SemanticMetric.catalog_id == catalog.id, SemanticMetric.id == item_id)
            .first()
        )
        if metric is None:
            raise LookupError("Semantic metric not found in catalog")
        metric.certification_status = new_status
        metric.certified_by = user_id if certify else None
        metric.certified_at = now if certify else None
        metric.updated_at = now
        db.commit()
        db.refresh(metric)
        return serialize_metric(metric)

    raise ValueError(f"Unsupported ontology kind '{kind}'")


# ── Schema Drift Hook ─────────────────────────────────────────────────────────


def mark_table_semantics_stale(db: Session, table: CatalogTable) -> dict[str, int]:
    """Flip certified semantics, relationships, and metrics depending on `table` to 'stale'.

    Never deletes or overwrites human-authored text or SQL.
    """
    now = datetime.now(UTC)
    counts = {"tables": 0, "relationships": 0, "metrics": 0}

    sem = (
        db.query(CatalogTableSemantics)
        .filter(
            CatalogTableSemantics.table_id == table.id,
            CatalogTableSemantics.certification_status == "certified",
        )
        .first()
    )
    if sem is not None:
        sem.certification_status = "stale"
        sem.updated_at = now
        counts["tables"] += 1

    rels = (
        db.query(SemanticRelationship)
        .filter(
            SemanticRelationship.certification_status == "certified",
            (SemanticRelationship.left_table_id == table.id)
            | (SemanticRelationship.right_table_id == table.id),
        )
        .all()
    )
    for r in rels:
        r.certification_status = "stale"
        r.updated_at = now
        counts["relationships"] += 1

    catalog_id = table.schema.catalog_id if table.schema else None
    metric_q = db.query(SemanticMetric).filter(SemanticMetric.certification_status == "certified")
    if catalog_id is not None:
        metric_q = metric_q.filter(SemanticMetric.catalog_id == catalog_id)
    tbl_slug_re = re.compile(rf"\b{re.escape(table.slug)}\b", re.IGNORECASE)
    for m in metric_q.all():
        if m.base_table_id == table.id or tbl_slug_re.search(m.sql_expression or ""):
            m.certification_status = "stale"
            m.updated_at = now
            counts["metrics"] += 1

    db.flush()
    return counts


# ── Full Ontology Payload, Search & Join Path Discovery ───────────────────────


def build_catalog_ontology_payload(db: Session, catalog: Catalog) -> dict[str, Any]:
    """Assemble full structured ontology payload for a catalog."""
    settings = get_or_create_settings(db, catalog)
    tables = (
        db.query(CatalogTable)
        .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
        .filter(CatalogSchema.catalog_id == catalog.id)
        .order_by(CatalogSchema.slug, CatalogTable.slug)
        .all()
    )
    table_ids = [t.id for t in tables]

    sem_by_tbl: dict[uuid.UUID, CatalogTableSemantics] = {}
    if table_ids:
        for s in (
            db.query(CatalogTableSemantics)
            .filter(CatalogTableSemantics.table_id.in_(table_ids))
            .all()
        ):
            sem_by_tbl[s.table_id] = s

    prof_by_tbl: dict[uuid.UUID, list[CatalogColumnProfile]] = {}
    if table_ids:
        for p in (
            db.query(CatalogColumnProfile)
            .filter(CatalogColumnProfile.table_id.in_(table_ids))
            .order_by(CatalogColumnProfile.column_name)
            .all()
        ):
            prof_by_tbl.setdefault(p.table_id, []).append(p)

    tables_out = [
        serialize_table_semantics(
            db, t, sem=sem_by_tbl.get(t.id), profiles=prof_by_tbl.get(t.id, [])
        )
        for t in tables
    ]
    terms = (
        db.query(SemanticTerm)
        .filter(SemanticTerm.catalog_id == catalog.id)
        .order_by(SemanticTerm.slug)
        .all()
    )
    rels = (
        db.query(SemanticRelationship)
        .filter(SemanticRelationship.catalog_id == catalog.id)
        .order_by(SemanticRelationship.created_at)
        .all()
    )
    metrics = (
        db.query(SemanticMetric)
        .filter(SemanticMetric.catalog_id == catalog.id)
        .order_by(SemanticMetric.slug)
        .all()
    )

    return {
        "catalog_id": str(catalog.id),
        "catalog_slug": catalog.slug,
        "catalog_name": catalog.name,
        "description": catalog.description,
        "settings": {
            "catalog_id": str(settings.catalog_id),
            "profiling_enabled": bool(settings.profiling_enabled),
            "auto_compile_enabled": bool(settings.auto_compile_enabled),
            "pii_column_patterns": list(settings.pii_column_patterns or []),
            "last_profiled_at": settings.last_profiled_at,
            "last_compiled_at": settings.last_compiled_at,
            "updated_at": settings.updated_at,
        },
        "tables": tables_out,
        "terms": [serialize_term(t) for t in terms],
        "relationships": [serialize_relationship(r) for r in rels],
        "metrics": [serialize_metric(m) for m in metrics],
    }


def search_ontology(
    db: Session,
    catalog: Catalog,
    query: str,
    *,
    kinds: list[str] | None = None,
    top_k: int = 10,
) -> list[OntologySearchResult]:
    """Hybrid metadata-embedding + synonym/substring search across terms, metrics, and tables."""
    q = (query or "").strip()
    allowed_kinds = {
        k.strip().lower().rstrip("s") for k in (kinds or ["term", "metric", "table"]) if k.strip()
    }
    if not allowed_kinds:
        allowed_kinds = {"term", "metric", "table"}

    query_vec, _ = embed_metadata_text(db, q, query=True) if q else (None, None)
    results: list[OntologySearchResult] = []

    if "term" in allowed_kinds:
        terms = db.query(SemanticTerm).filter(SemanticTerm.catalog_id == catalog.id).all()
        for t in terms:
            lex = _lexical_score(
                q,
                t.name,
                " ".join(t.synonyms or []),
                t.slug,
                t.description or "",
            )
            emb_score = (
                cosine_similarity(query_vec, t.embedding) if (query_vec and t.embedding) else 0.0
            )
            score = (
                max(lex, emb_score)
                if not query_vec
                else (0.55 * emb_score + 0.45 * lex if emb_score > 0 else lex)
            )
            if not q or score > 0.05:
                ser = serialize_term(t)
                # Attach distinct_values for mapped non-PII columns
                col_values: dict[str, list[Any]] = {}
                for m in t.mappings or []:
                    if m.column_name:
                        prof = (
                            db.query(CatalogColumnProfile)
                            .filter(
                                CatalogColumnProfile.table_id == m.table_id,
                                CatalogColumnProfile.column_name == m.column_name,
                            )
                            .first()
                        )
                        if prof and prof.semantic_role != "pii" and prof.distinct_values:
                            col_values[f"{table_fq_name(m.table)}.{m.column_name}"] = list(
                                prof.distinct_values[:20]
                            )
                ser["distinct_values"] = col_values
                results.append(
                    OntologySearchResult(
                        kind="term",
                        id=str(t.id),
                        name=t.name,
                        slug=t.slug,
                        description=t.description or "",
                        score=round(score if q else 1.0, 4),
                        certification_status=t.certification_status,
                        details=ser,
                    )
                )

    if "metric" in allowed_kinds:
        metrics = db.query(SemanticMetric).filter(SemanticMetric.catalog_id == catalog.id).all()
        for m in metrics:
            lex = _lexical_score(
                q,
                m.name,
                " ".join(m.tags or []),
                m.slug,
                m.description or "",
                m.sql_expression or "",
            )
            emb_score = (
                cosine_similarity(query_vec, m.embedding) if (query_vec and m.embedding) else 0.0
            )
            score = (
                max(lex, emb_score)
                if not query_vec
                else (0.55 * emb_score + 0.45 * lex if emb_score > 0 else lex)
            )
            if not q or score > 0.05:
                results.append(
                    OntologySearchResult(
                        kind="metric",
                        id=str(m.id),
                        name=m.name,
                        slug=m.slug,
                        description=m.description or "",
                        score=round(score if q else 1.0, 4),
                        certification_status=m.certification_status,
                        details=serialize_metric(m),
                    )
                )

    if "table" in allowed_kinds:
        tables = (
            db.query(CatalogTable)
            .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
            .filter(CatalogSchema.catalog_id == catalog.id)
            .all()
        )
        for tbl in tables:
            sem = (
                db.query(CatalogTableSemantics)
                .filter(CatalogTableSemantics.table_id == tbl.id)
                .first()
            )
            col_names = " ".join(
                str(c.get("name") or "") for c in (tbl.column_defs or []) if isinstance(c, dict)
            )
            rules_text = " ".join(sem.business_rules or []) if sem else ""
            lex = _lexical_score(
                q,
                tbl.name,
                table_fq_name(tbl),
                tbl.description or "",
                sem.grain if sem and sem.grain else "",
                rules_text,
                col_names,
            )
            if not q or lex > 0.05:
                results.append(
                    OntologySearchResult(
                        kind="table",
                        id=str(tbl.id),
                        name=tbl.name,
                        slug=table_fq_name(tbl),
                        description=tbl.description or "",
                        score=round(lex if q else 1.0, 4),
                        certification_status=sem.certification_status if sem else "draft",
                        details=serialize_table_semantics(db, tbl, sem=sem),
                    )
                )

    # Boost certified items slightly on ties
    cert_boost = {"certified": 0.02, "stale": 0.0, "draft": 0.0}
    results.sort(
        key=lambda r: (r.score + cert_boost.get(r.certification_status, 0.0), r.name),
        reverse=True,
    )
    return results[: max(1, min(top_k, 100))]


def find_join_path(
    db: Session,
    catalog: Catalog,
    table_names: list[str],
) -> dict[str, Any]:
    """Find shortest verified join path connecting 2+ tables in `catalog` using BFS."""
    idx = _catalog_table_index(db, catalog)
    resolved: list[CatalogTable] = []
    missing: list[str] = []
    for name in table_names:
        tbl = resolve_catalog_table(db, catalog, table_ref=name, index=idx)
        if tbl is None:
            missing.append(name)
        elif tbl.id not in {r.id for r in resolved}:
            resolved.append(tbl)

    if missing:
        return {
            "ok": False,
            "connected": False,
            "error": f"Unknown table(s) in catalog '{catalog.slug}': {', '.join(missing)}",
            "tables": [table_fq_name(t) for t in resolved],
            "hops": [],
            "join_clauses": [],
        }
    if len(resolved) < 2:
        return {
            "ok": True,
            "connected": True,
            "tables": [table_fq_name(t) for t in resolved],
            "hops": [],
            "join_clauses": [],
            "notes": ["Provide at least 2 tables to compute join paths."],
        }

    rels = (
        db.query(SemanticRelationship).filter(SemanticRelationship.catalog_id == catalog.id).all()
    )
    # Sort so BFS prefers certified + data-verified + default relationships first
    rels.sort(
        key=lambda r: (
            0 if r.certification_status == "certified" else 1,
            0 if r.verified_by_data else 1,
            0 if r.is_default else 1,
        )
    )

    adj: dict[uuid.UUID, list[tuple[uuid.UUID, SemanticRelationship, bool]]] = {}
    for rel in rels:
        adj.setdefault(rel.left_table_id, []).append((rel.right_table_id, rel, False))
        adj.setdefault(rel.right_table_id, []).append((rel.left_table_id, rel, True))

    def _bfs(
        start_id: uuid.UUID, goal_id: uuid.UUID
    ) -> list[tuple[SemanticRelationship, bool]] | None:
        if start_id == goal_id:
            return []
        queue: deque[tuple[uuid.UUID, list[tuple[SemanticRelationship, bool]]]] = deque(
            [(start_id, [])]
        )
        visited = {start_id}
        while queue:
            curr, path = queue.popleft()
            for nxt, rel, reversed_dir in adj.get(curr, []):
                if nxt in visited:
                    continue
                new_path = [*path, (rel, reversed_dir)]
                if nxt == goal_id:
                    return new_path
                visited.add(nxt)
                queue.append((nxt, new_path))
        return None

    # Connect all requested tables incrementally from resolved[0]
    connected_nodes = {resolved[0].id}
    ordered_edges: list[tuple[SemanticRelationship, bool]] = []
    seen_rel_ids: set[uuid.UUID] = set()
    disconnected: list[str] = []

    for target in resolved[1:]:
        if target.id in connected_nodes:
            continue
        best_path: list[tuple[SemanticRelationship, bool]] | None = None
        for src_id in list(connected_nodes):
            candidate = _bfs(src_id, target.id)
            if candidate is not None and (best_path is None or len(candidate) < len(best_path)):
                best_path = candidate
        if best_path is None:
            disconnected.append(table_fq_name(target))
            continue
        for rel, rev in best_path:
            if rel.id not in seen_rel_ids:
                seen_rel_ids.add(rel.id)
                ordered_edges.append((rel, rev))
            connected_nodes.add(rel.left_table_id)
            connected_nodes.add(rel.right_table_id)

    hops: list[dict[str, Any]] = []
    join_clauses: list[str] = []
    cardinality_notes: list[str] = []

    for rel, rev in ordered_edges:
        from_tbl = rel.right_table if rev else rel.left_table
        to_tbl = rel.left_table if rev else rel.right_table
        from_fq = table_fq_name(from_tbl)
        to_fq = table_fq_name(to_tbl)

        on_conds: list[str] = []
        for k in rel.join_keys or []:
            if k.get("expression"):
                on_conds.append(str(k["expression"]))
            else:
                l_col = k.get("left_column")
                r_col = k.get("right_column")
                if l_col and r_col:
                    if rev:
                        on_conds.append(f"{from_fq}.{r_col} = {to_fq}.{l_col}")
                    else:
                        on_conds.append(f"{from_fq}.{l_col} = {to_fq}.{r_col}")
        on_sql = " AND ".join(on_conds) if on_conds else "1=1"
        join_clauses.append(f"JOIN {to_fq} ON {on_sql}")

        eff_card = rel.cardinality
        if rev:
            if eff_card == "1:N":
                eff_card = "N:1"
            elif eff_card == "N:1":
                eff_card = "1:N"
        if eff_card in ("1:N", "M:N"):
            cardinality_notes.append(
                f"Caution: {from_fq} -> {to_fq} is {eff_card}; pre-aggregate {to_fq} before summing columns from {from_fq}."
            )

        hops.append(
            {
                "relationship_id": str(rel.id),
                "from_table": from_fq,
                "to_table": to_fq,
                "on": on_sql,
                "cardinality": eff_card,
                "verified_by_data": bool(rel.verified_by_data),
                "certification_status": rel.certification_status,
                "description": rel.description,
            }
        )

    return {
        "ok": True,
        "connected": len(disconnected) == 0,
        "disconnected_tables": disconnected,
        "tables": [table_fq_name(t) for t in resolved],
        "hops": hops,
        "join_clauses": join_clauses,
        "notes": cardinality_notes,
    }


# ── Import / Merge (Apache Ossie YAML, JSON, LAB Bundles) ─────────────────────


def _is_protected_certified(
    certification_status: str,
    item_managed_by: str,
    *,
    incoming_managed_by: str,
    force_overwrite_certified: bool,
) -> bool:
    """Protect UI-certified items unless explicitly forced or bundle-owned."""
    if force_overwrite_certified:
        return False
    if certification_status != "certified":
        return False
    if item_managed_by == "bundle" and incoming_managed_by == "bundle":
        return False
    return True


def import_ontology(
    db: Session,
    catalog: Catalog,
    content: str | dict[str, Any],
    *,
    fmt: str = "ossie",
    managed_by: str = "ui",
    replace: bool = False,
    force_overwrite_certified: bool = False,
    user_id: uuid.UUID | None = None,
    commit: bool = True,
) -> OntologyImportSummary:
    """Import an Apache Ossie YAML, JSON, or LAB Bundle ontology block into a catalog.

    - Defaults to non-destructive merge (`replace=False`).
    - Preserves UI-certified items unless `force_overwrite_certified=True` (recording them in
      `skipped_certified`).
    - Deterministically updates `managed_by='bundle'` items on bundle re-deploy.
    """
    parsed = ossie.parse_ossie_or_json(content, fmt=fmt)
    idx = _catalog_table_index(db, catalog)
    now = datetime.now(UTC)

    summary = OntologyImportSummary(
        catalog=catalog.slug,
        managed_by=managed_by,
        replace=replace,
        force_overwrite_certified=force_overwrite_certified,
    )

    seen_table_ids: set[uuid.UUID] = set()
    seen_term_slugs: set[str] = set()
    seen_rel_sigs: set[tuple[uuid.UUID, uuid.UUID, str]] = set()
    seen_metric_slugs: set[str] = set()

    # 1. Table semantics & column attributes
    for t_entry in parsed.get("tables") or []:
        tbl = resolve_catalog_table(
            db,
            catalog,
            schema_slug=t_entry.get("schema_slug"),
            table_slug=t_entry.get("table_slug"),
            index=idx,
        )
        if tbl is None:
            summary.warnings.append(
                f"Table '{t_entry.get('schema_slug') or ''}.{t_entry.get('table_slug') or ''}' not found in catalog '{catalog.slug}'"
            )
            continue
        seen_table_ids.add(tbl.id)
        sem = (
            db.query(CatalogTableSemantics).filter(CatalogTableSemantics.table_id == tbl.id).first()
        )
        if sem is not None and _is_protected_certified(
            sem.certification_status,
            sem.managed_by,
            incoming_managed_by=managed_by,
            force_overwrite_certified=force_overwrite_certified,
        ):
            summary.skipped_certified.append(f"table:{table_fq_name(tbl)}")
        else:
            if sem is None:
                sem = CatalogTableSemantics(table_id=tbl.id, managed_by=managed_by)
                db.add(sem)
            if t_entry.get("description") is not None:
                tbl.description = t_entry["description"]
            if t_entry.get("grain") is not None:
                sem.grain = t_entry["grain"]
            if t_entry.get("primary_keys"):
                sem.primary_keys = list(t_entry["primary_keys"])
            if t_entry.get("priority") is not None:
                sem.priority = max(1, min(3, int(t_entry["priority"])))
            sem.deprecated = bool(t_entry.get("deprecated", False))
            if t_entry.get("use_instead") is not None:
                sem.use_instead = t_entry["use_instead"]
            if t_entry.get("business_rules"):
                sem.business_rules = list(t_entry["business_rules"])
            if t_entry.get("example_queries"):
                sem.example_queries = list(t_entry["example_queries"])
            sem.managed_by = managed_by
            inc_status = t_entry.get("certification_status")
            if inc_status in _VALID_CERT_STATUSES:
                sem.certification_status = inc_status
                if inc_status == "certified":
                    sem.certified_by = user_id
                    sem.certified_at = now
            sem.updated_at = now
            db.flush()
            summary.tables_upserted += 1
            summary.imported_ids.append(f"table:{sem.id}")

        for c_entry in t_entry.get("columns") or []:
            c_name = c_entry["column_name"]
            prof = (
                db.query(CatalogColumnProfile)
                .filter(
                    CatalogColumnProfile.table_id == tbl.id,
                    CatalogColumnProfile.column_name == c_name,
                )
                .first()
            )
            if prof is not None and prof.certified and not force_overwrite_certified:
                summary.skipped_certified.append(f"column:{table_fq_name(tbl)}.{c_name}")
                continue
            if prof is None:
                prof = CatalogColumnProfile(table_id=tbl.id, column_name=c_name)
                db.add(prof)
            if c_entry.get("description") is not None:
                prof.description = c_entry["description"]
            if c_entry.get("unit") is not None:
                prof.unit = c_entry["unit"]
            role = c_entry.get("semantic_role")
            if role in _VALID_ROLES:
                prof.semantic_role = role
                if role == "pii":
                    prof.distinct_values = None
                    prof.sample_values = None
            if c_entry.get("certified") is not None:
                prof.certified = bool(c_entry["certified"])
            prof.updated_at = now
            db.flush()
            summary.columns_upserted += 1

    # 2. Terms
    term_source = (
        "bundle" if managed_by == "bundle" else ("ossie" if fmt in ("ossie", "yaml") else "manual")
    )
    for item in parsed.get("terms") or []:
        slug = slugify_name(item.get("slug") or item["name"])
        seen_term_slugs.add(slug)
        term = (
            db.query(SemanticTerm)
            .filter(SemanticTerm.catalog_id == catalog.id, SemanticTerm.slug == slug)
            .first()
        )
        if term is not None and _is_protected_certified(
            term.certification_status,
            term.managed_by,
            incoming_managed_by=managed_by,
            force_overwrite_certified=force_overwrite_certified,
        ):
            summary.skipped_certified.append(f"term:{slug}")
            continue
        if term is None:
            term = SemanticTerm(
                catalog_id=catalog.id,
                name=item["name"],
                slug=slug,
                source=term_source,
                managed_by=managed_by,
            )
            db.add(term)
        term.name = item["name"]
        term.description = item.get("description") or ""
        term.synonyms = list(item.get("synonyms") or [])
        term.managed_by = managed_by
        term.source = term_source
        inc_status = item.get("certification_status")
        if inc_status in _VALID_CERT_STATUSES:
            term.certification_status = inc_status
            if inc_status == "certified":
                term.certified_by = user_id
                term.certified_at = now
        vec, model_name = embed_metadata_text(db, _term_embed_text(term))
        if vec is not None:
            term.embedding = vec
            term.embedding_model = model_name
        term.updated_at = now
        db.flush()

        mappings_in = [TermMappingInput(**m) for m in (item.get("mappings") or [])]
        if mappings_in:
            summary.warnings.extend(_sync_term_mappings(db, catalog, term, mappings_in, idx))
        summary.terms_upserted += 1
        summary.imported_ids.append(f"term:{term.id}")

    # 3. Relationships
    existing_rels = (
        db.query(SemanticRelationship).filter(SemanticRelationship.catalog_id == catalog.id).all()
    )
    rel_by_sig: dict[tuple[uuid.UUID, uuid.UUID, str], SemanticRelationship] = {}
    for er in existing_rels:
        sig = (er.left_table_id, er.right_table_id, str(er.join_keys))
        rel_by_sig[sig] = er

    for item in parsed.get("relationships") or []:
        left_tbl = resolve_catalog_table(db, catalog, table_ref=item["left_table"], index=idx)
        right_tbl = resolve_catalog_table(db, catalog, table_ref=item["right_table"], index=idx)
        if left_tbl is None or right_tbl is None:
            summary.warnings.append(
                f"Relationship '{item['left_table']} -> {item['right_table']}': table not found"
            )
            continue
        try:
            norm_keys = _normalize_join_keys(item.get("join_keys") or [])
        except ValueError as exc:
            summary.warnings.append(str(exc))
            continue

        sig = (left_tbl.id, right_tbl.id, str(norm_keys))
        seen_rel_sigs.add(sig)
        rel = rel_by_sig.get(sig)
        if rel is not None and _is_protected_certified(
            rel.certification_status,
            rel.managed_by,
            incoming_managed_by=managed_by,
            force_overwrite_certified=force_overwrite_certified,
        ):
            summary.skipped_certified.append(
                f"relationship:{table_fq_name(left_tbl)}->{table_fq_name(right_tbl)}"
            )
            continue
        if rel is None:
            rel = SemanticRelationship(
                catalog_id=catalog.id,
                left_table_id=left_tbl.id,
                right_table_id=right_tbl.id,
                join_keys=norm_keys,
                managed_by=managed_by,
            )
            db.add(rel)
            rel_by_sig[sig] = rel
        card = item.get("cardinality") or "N:1"
        rel.cardinality = card if card in _VALID_CARDINALITIES else "N:1"
        rel.description = item.get("description")
        rel.verified_by_data = bool(item.get("verified_by_data", False))
        rel.is_default = bool(item.get("is_default", True))
        rel.managed_by = managed_by
        inc_status = item.get("certification_status")
        if inc_status in _VALID_CERT_STATUSES:
            rel.certification_status = inc_status
            if inc_status == "certified":
                rel.certified_by = user_id
                rel.certified_at = now
        rel.updated_at = now
        db.flush()
        summary.relationships_upserted += 1
        summary.imported_ids.append(f"relationship:{rel.id}")

    # 4. Metrics
    for item in parsed.get("metrics") or []:
        slug = slugify_name(item.get("slug") or item["name"])
        seen_metric_slugs.add(slug)
        try:
            sql_expr = validate_read_only_sql_expression(item["sql_expression"])
        except ValueError as exc:
            summary.warnings.append(f"Metric '{slug}': {exc}")
            continue
        metric = (
            db.query(SemanticMetric)
            .filter(SemanticMetric.catalog_id == catalog.id, SemanticMetric.slug == slug)
            .first()
        )
        if metric is not None and _is_protected_certified(
            metric.certification_status,
            metric.managed_by,
            incoming_managed_by=managed_by,
            force_overwrite_certified=force_overwrite_certified,
        ):
            summary.skipped_certified.append(f"metric:{slug}")
            continue
        base_tbl = (
            resolve_catalog_table(db, catalog, table_ref=item["base_table"], index=idx)
            if item.get("base_table")
            else None
        )
        if metric is None:
            metric = SemanticMetric(
                catalog_id=catalog.id,
                name=item["name"],
                slug=slug,
                sql_expression=sql_expr,
                managed_by=managed_by,
            )
            db.add(metric)
        metric.name = item["name"]
        metric.description = item.get("description") or ""
        metric.base_table_id = base_tbl.id if base_tbl else None
        metric.sql_expression = sql_expr
        metric.required_filters = list(item.get("required_filters") or [])
        metric.unit = item.get("unit")
        metric.tags = list(item.get("tags") or [])
        metric.example_sql = item.get("example_sql")
        metric.managed_by = managed_by
        inc_status = item.get("certification_status")
        if inc_status in _VALID_CERT_STATUSES:
            metric.certification_status = inc_status
            if inc_status == "certified":
                metric.certified_by = user_id
                metric.certified_at = now
        vec, model_name = embed_metadata_text(db, _metric_embed_text(metric))
        if vec is not None:
            metric.embedding = vec
            metric.embedding_model = model_name
        metric.updated_at = now
        db.flush()
        summary.metrics_upserted += 1
        summary.imported_ids.append(f"metric:{metric.id}")

    # 5. Optional destructive replace for non-protected omitted items
    if replace:
        for term in db.query(SemanticTerm).filter(SemanticTerm.catalog_id == catalog.id).all():
            if term.slug not in seen_term_slugs:
                if _is_protected_certified(
                    term.certification_status,
                    term.managed_by,
                    incoming_managed_by=managed_by,
                    force_overwrite_certified=force_overwrite_certified,
                ):
                    summary.skipped_certified.append(f"term:{term.slug}")
                else:
                    db.delete(term)

        for rel in (
            db.query(SemanticRelationship)
            .filter(SemanticRelationship.catalog_id == catalog.id)
            .all()
        ):
            sig = (rel.left_table_id, rel.right_table_id, str(rel.join_keys))
            if sig not in seen_rel_sigs:
                if _is_protected_certified(
                    rel.certification_status,
                    rel.managed_by,
                    incoming_managed_by=managed_by,
                    force_overwrite_certified=force_overwrite_certified,
                ):
                    summary.skipped_certified.append(
                        f"relationship:{table_fq_name(rel.left_table)}->{table_fq_name(rel.right_table)}"
                    )
                else:
                    db.delete(rel)

        for metric in (
            db.query(SemanticMetric).filter(SemanticMetric.catalog_id == catalog.id).all()
        ):
            if metric.slug not in seen_metric_slugs:
                if _is_protected_certified(
                    metric.certification_status,
                    metric.managed_by,
                    incoming_managed_by=managed_by,
                    force_overwrite_certified=force_overwrite_certified,
                ):
                    summary.skipped_certified.append(f"metric:{metric.slug}")
                else:
                    db.delete(metric)

    if commit:
        db.commit()
    else:
        db.flush()
    return summary
