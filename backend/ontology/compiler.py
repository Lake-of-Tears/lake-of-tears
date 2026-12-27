"""Opt-in LLM Semantic Auto-Compiler with DuckDB Data-Verified FK Discovery (#627)."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from typing import Any

from database import SessionLocal
from models import (
    Catalog,
    CatalogColumnProfile,
    CatalogSchema,
    CatalogTable,
    CatalogTableSemantics,
    SemanticMetric,
    SemanticRelationship,
    SemanticTerm,
    SemanticTermMapping,
)
from sqlalchemy.orm import Session
from table_scan import is_iceberg, table_scan_for

from . import profiler, service

logger = logging.getLogger("lake.backend.ontology.compiler")

DEFAULT_COMPILE_MAX_INFLIGHT = 3
DEFAULT_JOIN_PROBE_TIMEOUT_S = 10.0

_JOBS_LOCK = threading.Lock()
_COMPILE_JOBS: dict[str, dict[str, Any]] = {}


class CompilerProviderError(RuntimeError):
    """Raised when no usable AI provider is configured for auto-compilation."""


def _compile_max_inflight() -> int:
    raw = os.getenv("ONTOLOGY_COMPILE_MAX_INFLIGHT", "").strip()
    if raw:
        try:
            val = int(raw)
            if 1 <= val <= 16:
                return val
        except ValueError:
            pass
    return DEFAULT_COMPILE_MAX_INFLIGHT


def _require_ai_provider(db: Session | None) -> Any:
    try:
        from ai_providers.base import ProviderError
        from ai_providers.registry import get_active_provider

        return get_active_provider(db)
    except ProviderError as exc:
        raise CompilerProviderError(
            f"AI provider is not configured for ontology auto-compilation: {exc}. "
            "Configure a provider in Admin Settings -> AI Provider first."
        ) from exc
    except Exception as exc:
        raise CompilerProviderError(
            f"Unable to initialize AI provider for ontology auto-compilation: {exc}"
        ) from exc


def _parse_json_object(raw: str) -> dict[str, Any]:
    text = (raw or "").strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            return obj
    except Exception:
        match = re.search(r"\{.*\}", text, re.DOTALL)
        if match:
            try:
                obj = json.loads(match.group(0))
                if isinstance(obj, dict):
                    return obj
            except Exception:
                pass
    return {}


def _build_table_extraction_prompt(
    catalog_slug: str,
    table: CatalogTable,
    profiles: list[CatalogColumnProfile],
) -> str:
    prof_map = {p.column_name: p for p in profiles}
    col_lines: list[str] = []
    seen_cols: set[str] = set()

    for c in table.column_defs or []:
        if not isinstance(c, dict) or not c.get("name"):
            continue
        cname = str(c["name"])
        seen_cols.add(cname)
        prof = prof_map.get(cname)
        col_lines.append(_format_col_for_prompt(cname, str(c.get("type", "VARCHAR")), prof))

    for cname, prof in prof_map.items():
        if cname not in seen_cols:
            col_lines.append(_format_col_for_prompt(cname, "VARCHAR", prof))

    fq = service.table_fq_name(table)
    return (
        "You are a senior analytics engineer drafting semantic ontology metadata for a Lakehouse table.\n"
        f"Catalog: {catalog_slug}\n"
        f"Table: {fq}\n"
        f"Existing description: {table.description or '(none)'}\n"
        "Columns & PII-safe profiles:\n"
        + ("\n".join(col_lines) if col_lines else "- (no columns available)")
        + "\n\nRespond ONLY with valid JSON matching this exact schema:\n"
        "{\n"
        '  "description": "Concise business description of the table",\n'
        '  "grain": "one row per ...",\n'
        '  "primary_keys": ["col1"],\n'
        '  "business_rules": ["Optional rule"],\n'
        '  "columns": [{"column_name": "col", "description": "...", "unit": "USD", "semantic_role": "metric|dimension|date|key|text|pii"}],\n'
        '  "terms": [{"name": "Business Term", "description": "...", "synonyms": ["alias"], "column_name": "optional_col"}],\n'
        '  "metrics": [{"name": "Metric Name", "description": "...", "sql_expression": "SUM(col)", "required_filters": [], "unit": "USD", "tags": []}]\n'
        "}\n"
        "Rules: Never include PII sample values. Metric sql_expression MUST be a single read-only DuckDB aggregate or SELECT expression."
    )


def _format_col_for_prompt(name: str, dtype: str, prof: CatalogColumnProfile | None) -> str:
    parts = [f"- {name} ({dtype})"]
    if prof is not None:
        if prof.semantic_role == "pii":
            parts.append("[PII REDACTED]")
        else:
            if prof.semantic_role:
                parts.append(f"role={prof.semantic_role}")
            if prof.is_unique:
                parts.append("UNIQUE")
            if prof.distinct_ratio is not None:
                parts.append(f"distinct_ratio={prof.distinct_ratio:.2f}")
            if prof.null_rate is not None:
                parts.append(f"null_rate={prof.null_rate:.2f}")
            if prof.date_format:
                parts.append(f"date_format={prof.date_format}")
            if prof.distinct_values:
                vals = [str(v) for v in prof.distinct_values[:12]]
                parts.append(f"distinct_values={vals}")
            elif prof.sample_values:
                vals = [str(v) for v in prof.sample_values[:5]]
                parts.append(f"samples={vals}")
    return " ".join(parts)


def _verify_join_in_duckdb(
    left_table: CatalogTable,
    right_table: CatalogTable,
    left_col: str,
    right_col: str,
    timeout_s: float = DEFAULT_JOIN_PROBE_TIMEOUT_S,
) -> bool:
    """Data verification gate: probe DuckDB for >= 1 matching row on the candidate FK join."""
    try:
        left_scan = table_scan_for(left_table)
        right_scan = table_scan_for(right_table)
    except ValueError:
        return False

    q_l = '"' + left_col.replace('"', '""') + '"'
    q_r = '"' + right_col.replace('"', '""') + '"'

    con = None
    try:
        con = profiler._open_duckdb_connection(
            needs_iceberg=(is_iceberg(left_table) or is_iceberg(right_table))
        )
        # First attempt direct typed equality join (bounded)
        sql_direct = (
            f"SELECT 1 FROM (SELECT {q_l} FROM {left_scan} WHERE {q_l} IS NOT NULL LIMIT 5000) l "
            f"JOIN (SELECT {q_r} FROM {right_scan} WHERE {q_r} IS NOT NULL LIMIT 5000) r "
            f"ON l.{q_l} = r.{q_r} LIMIT 1"
        )
        try:
            rows = profiler._execute_with_timeout(con, sql_direct, timeout_s)
            if rows:
                return True
        except Exception:
            # Type mismatch fallback -> CAST both sides to VARCHAR
            sql_cast = (
                f"SELECT 1 FROM (SELECT CAST({q_l} AS VARCHAR) AS k FROM {left_scan} WHERE {q_l} IS NOT NULL LIMIT 5000) l "
                f"JOIN (SELECT CAST({q_r} AS VARCHAR) AS k FROM {right_scan} WHERE {q_r} IS NOT NULL LIMIT 5000) r "
                f"ON l.k = r.k LIMIT 1"
            )
            rows = profiler._execute_with_timeout(con, sql_cast, timeout_s)
            return bool(rows)
        return False
    except Exception as exc:
        logger.debug(
            "DuckDB FK verification failed for %s.%s = %s.%s: %s",
            left_table.slug,
            left_col,
            right_table.slug,
            right_col,
            exc,
        )
        return False
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass


def classify_cardinality(
    left_profile: CatalogColumnProfile | None,
    right_profile: CatalogColumnProfile | None,
) -> str:
    """Deterministically classify 1:1 / 1:N / N:1 / M:N from profiled uniqueness stats."""

    def _is_one(p: CatalogColumnProfile | None) -> bool:
        if p is None:
            return False
        if p.is_unique:
            return True
        return p.distinct_ratio is not None and float(p.distinct_ratio) >= 0.95

    left_one = _is_one(left_profile)
    right_one = _is_one(right_profile)
    if left_one and right_one:
        return "1:1"
    if left_one and not right_one:
        return "1:N"
    if not left_one and right_one:
        return "N:1"
    return "M:N"


def _propose_candidate_joins(
    provider: Any,
    catalog: Catalog,
    tables: list[CatalogTable],
    profiles_by_tbl: dict[uuid.UUID, dict[str, CatalogColumnProfile]],
) -> list[dict[str, Any]]:
    """Propose cross-table candidate joins using LLM + deterministic matching column names."""
    if len(tables) < 2:
        return []

    table_summaries: list[str] = []
    for t in tables:
        fq = service.table_fq_name(t)
        cols = [
            str(c.get("name"))
            for c in (t.column_defs or [])
            if isinstance(c, dict) and c.get("name")
        ]
        if not cols:
            cols = list((profiles_by_tbl.get(t.id) or {}).keys())
        table_summaries.append(f"- {fq}: {', '.join(cols)}")

    prompt = (
        f"You are analyzing join keys across tables in Lakehouse catalog '{catalog.slug}'.\n"
        "Tables and columns:\n"
        + "\n".join(table_summaries)
        + "\n\nPropose likely foreign-key join relationships between different tables.\n"
        "Respond ONLY with valid JSON:\n"
        '{"relationships": [{"left_table": "schema.table_a", "right_table": "schema.table_b", '
        '"left_column": "col_a", "right_column": "col_b", "description": "why they join"}]}'
    )
    candidates: list[dict[str, Any]] = []
    try:
        raw = provider.generate(prompt, temperature=0.1)
        parsed = _parse_json_object(raw)
        for item in parsed.get("relationships") or []:
            if isinstance(item, dict) and item.get("left_table") and item.get("right_table"):
                candidates.append(item)
    except Exception as exc:
        logger.warning("LLM FK proposal failed for catalog %s: %s", catalog.slug, exc)

    return candidates


def compile_catalog_sync(
    db: Session,
    catalog: Catalog,
    *,
    provider: Any | None = None,
    table_ids: list[uuid.UUID] | None = None,
    include_relationships: bool = True,
    job_record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run Pass 1 (per-table semantic extraction) + Pass 2 (data-verified FK discovery)."""
    active_provider = provider if provider is not None else _require_ai_provider(db)
    settings = service.get_or_create_settings(db, catalog)

    q = (
        db.query(CatalogTable)
        .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
        .filter(CatalogSchema.catalog_id == catalog.id)
        .order_by(CatalogSchema.slug, CatalogTable.slug)
    )
    if table_ids:
        q = q.filter(CatalogTable.id.in_(table_ids))
    all_tables = q.all()

    # Load existing semantics and profiles
    sem_by_tbl: dict[uuid.UUID, CatalogTableSemantics] = {
        s.table_id: s
        for s in db.query(CatalogTableSemantics)
        .filter(CatalogTableSemantics.table_id.in_([t.id for t in all_tables] or [uuid.uuid4()]))
        .all()
    }
    profiles_by_tbl: dict[uuid.UUID, dict[str, CatalogColumnProfile]] = {}
    for p in (
        db.query(CatalogColumnProfile)
        .filter(CatalogColumnProfile.table_id.in_([t.id for t in all_tables] or [uuid.uuid4()]))
        .all()
    ):
        profiles_by_tbl.setdefault(p.table_id, {})[p.column_name] = p

    # Filter strictly to uncertified tables for Pass 1
    target_tables = [
        t
        for t in all_tables
        if sem_by_tbl.get(t.id) is None or sem_by_tbl[t.id].certification_status != "certified"
    ]

    state = (
        job_record
        if job_record is not None
        else {
            "job_id": str(uuid.uuid4()),
            "catalog_id": str(catalog.id),
            "catalog_slug": catalog.slug,
            "status": "running",
            "tables_total": len(target_tables),
            "tables_done": 0,
            "tables_skipped_certified": len(all_tables) - len(target_tables),
            "terms_drafted": 0,
            "metrics_drafted": 0,
            "relationships_verified": 0,
            "relationships_rejected": 0,
            "warnings": [],
            "error": None,
            "started_at": datetime.now(UTC).isoformat(),
            "finished_at": None,
        }
    )
    state["tables_total"] = len(target_tables)
    state["tables_skipped_certified"] = len(all_tables) - len(target_tables)

    # Pass 1: Bounded concurrent LLM extraction across uncertified tables
    prompts: list[tuple[CatalogTable, str]] = [
        (
            t,
            _build_table_extraction_prompt(
                catalog.slug, t, list((profiles_by_tbl.get(t.id) or {}).values())
            ),
        )
        for t in target_tables
    ]

    extracted_by_id: dict[uuid.UUID, dict[str, Any]] = {}
    max_workers = max(1, min(_compile_max_inflight(), len(prompts) or 1))

    def _call_llm(t: CatalogTable, prompt: str) -> tuple[uuid.UUID, dict[str, Any], str | None]:
        try:
            raw = active_provider.generate(prompt, temperature=0.1)
            return t.id, _parse_json_object(raw), None
        except Exception as exc:
            return t.id, {}, f"LLM extraction failed for {service.table_fq_name(t)}: {exc}"

    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [pool.submit(_call_llm, t, p) for t, p in prompts]
        for fut in as_completed(futs):
            tid, parsed, err = fut.result()
            if err:
                logger.warning(err)
                state["warnings"].append(err)
            extracted_by_id[tid] = parsed

    now = datetime.now(UTC)

    # Persist Pass 1 results sequentially on the SQLAlchemy session (never clobbering certified)
    for tbl in target_tables:
        parsed = extracted_by_id.get(tbl.id) or {}
        sem = sem_by_tbl.get(tbl.id)
        if sem is not None and sem.certification_status == "certified":
            state["tables_done"] += 1
            continue

        if sem is None:
            sem = CatalogTableSemantics(
                table_id=tbl.id, managed_by="auto", certification_status="draft"
            )
            db.add(sem)
            sem_by_tbl[tbl.id] = sem

        if parsed.get("description") and not tbl.description:
            tbl.description = str(parsed["description"]).strip()
        if parsed.get("grain"):
            sem.grain = str(parsed["grain"]).strip()
        if isinstance(parsed.get("primary_keys"), list) and parsed["primary_keys"]:
            sem.primary_keys = [str(k).strip() for k in parsed["primary_keys"] if str(k).strip()]
        if isinstance(parsed.get("business_rules"), list) and parsed["business_rules"]:
            sem.business_rules = [
                str(r).strip() for r in parsed["business_rules"] if str(r).strip()
            ]
        sem.managed_by = "auto"
        sem.certification_status = "draft"
        sem.updated_at = now

        # Columns (respect certified columns & existing PII flags)
        tbl_profs = profiles_by_tbl.setdefault(tbl.id, {})
        for col_item in parsed.get("columns") or []:
            if not isinstance(col_item, dict) or not col_item.get("column_name"):
                continue
            cname = str(col_item["column_name"]).strip()
            prof = tbl_profs.get(cname)
            if prof is not None and prof.certified:
                continue
            if prof is None:
                prof = CatalogColumnProfile(table_id=tbl.id, column_name=cname)
                db.add(prof)
                tbl_profs[cname] = prof
            if col_item.get("description") and not prof.description:
                prof.description = str(col_item["description"]).strip()
            if col_item.get("unit") and not prof.unit:
                prof.unit = str(col_item["unit"]).strip()[:64]
            role = str(col_item.get("semantic_role") or "").strip().lower()
            # Never downgrade an existing PII classification
            if prof.semantic_role != "pii" and role in service._VALID_ROLES:
                prof.semantic_role = role
                if role == "pii":
                    prof.distinct_values = None
                    prof.sample_values = None
            prof.updated_at = now

        # Candidate Terms
        for term_item in parsed.get("terms") or []:
            if not isinstance(term_item, dict) or not term_item.get("name"):
                continue
            t_name = str(term_item["name"]).strip()
            t_slug = service.slugify_name(t_name)
            existing_term = (
                db.query(SemanticTerm)
                .filter(SemanticTerm.catalog_id == catalog.id, SemanticTerm.slug == t_slug)
                .first()
            )
            if existing_term is not None and existing_term.certification_status == "certified":
                continue
            if existing_term is None:
                term = SemanticTerm(
                    catalog_id=catalog.id,
                    name=t_name,
                    slug=t_slug,
                    description=str(term_item.get("description") or "").strip(),
                    synonyms=[
                        str(s).strip() for s in (term_item.get("synonyms") or []) if str(s).strip()
                    ],
                    source="auto",
                    managed_by="auto",
                    certification_status="draft",
                )
                try:
                    vecs = active_provider.embed_texts([service._term_embed_text(term)])
                    if vecs and vecs[0]:
                        term.embedding = [float(v) for v in vecs[0]]
                        term.embedding_model = active_provider.embedding_model
                except Exception:
                    pass
                db.add(term)
                db.flush()
                col_ref = str(term_item.get("column_name") or "").strip() or None
                db.add(SemanticTermMapping(term_id=term.id, table_id=tbl.id, column_name=col_ref))
                state["terms_drafted"] += 1

        # Starter Metrics (draft, validated read-only)
        for m_item in parsed.get("metrics") or []:
            if (
                not isinstance(m_item, dict)
                or not m_item.get("name")
                or not m_item.get("sql_expression")
            ):
                continue
            m_name = str(m_item["name"]).strip()
            m_slug = service.slugify_name(m_name)
            existing_m = (
                db.query(SemanticMetric)
                .filter(SemanticMetric.catalog_id == catalog.id, SemanticMetric.slug == m_slug)
                .first()
            )
            if existing_m is not None and existing_m.certification_status == "certified":
                continue
            try:
                sql_expr = service.validate_read_only_sql_expression(str(m_item["sql_expression"]))
            except ValueError as exc:
                state["warnings"].append(f"Rejected drafted metric '{m_name}': {exc}")
                continue
            if existing_m is None:
                metric = SemanticMetric(
                    catalog_id=catalog.id,
                    name=m_name,
                    slug=m_slug,
                    description=str(m_item.get("description") or "").strip(),
                    base_table_id=tbl.id,
                    sql_expression=sql_expr,
                    required_filters=[
                        str(f).strip()
                        for f in (m_item.get("required_filters") or [])
                        if str(f).strip()
                    ],
                    unit=str(m_item.get("unit")).strip()[:64] if m_item.get("unit") else None,
                    tags=[str(tg).strip() for tg in (m_item.get("tags") or []) if str(tg).strip()],
                    managed_by="auto",
                    certification_status="draft",
                )
                try:
                    vecs = active_provider.embed_texts([service._metric_embed_text(metric)])
                    if vecs and vecs[0]:
                        metric.embedding = [float(v) for v in vecs[0]]
                        metric.embedding_model = active_provider.embedding_model
                except Exception:
                    pass
                db.add(metric)
                state["metrics_drafted"] += 1

        state["tables_done"] += 1

    db.flush()

    # Pass 2: Cross-Table FK Discovery & DuckDB Data Verification Gate
    if include_relationships and len(all_tables) >= 2:
        idx = service._catalog_table_index(db, catalog)
        candidates = _propose_candidate_joins(active_provider, catalog, all_tables, profiles_by_tbl)
        existing_rels = (
            db.query(SemanticRelationship)
            .filter(SemanticRelationship.catalog_id == catalog.id)
            .all()
        )
        existing_pairs = {
            (r.left_table_id, r.right_table_id, str(r.join_keys)) for r in existing_rels
        }
        certified_pairs = {
            (r.left_table_id, r.right_table_id)
            for r in existing_rels
            if r.certification_status == "certified"
        }

        for cand in candidates:
            l_tbl = service.resolve_catalog_table(
                db, catalog, table_ref=str(cand.get("left_table") or ""), index=idx
            )
            r_tbl = service.resolve_catalog_table(
                db, catalog, table_ref=str(cand.get("right_table") or ""), index=idx
            )
            l_col = str(cand.get("left_column") or "").strip()
            r_col = str(cand.get("right_column") or "").strip()
            if not (l_tbl and r_tbl and l_col and r_col) or l_tbl.id == r_tbl.id:
                continue
            if (l_tbl.id, r_tbl.id) in certified_pairs or (r_tbl.id, l_tbl.id) in certified_pairs:
                continue

            join_keys = [{"left_column": l_col, "right_column": r_col}]
            sig = (l_tbl.id, r_tbl.id, str(join_keys))
            if sig in existing_pairs:
                continue

            # CRITICAL DATA VERIFICATION GATE: discard if DuckDB join probe matches 0 rows
            verified = _verify_join_in_duckdb(l_tbl, r_tbl, l_col, r_col)
            if not verified:
                state["relationships_rejected"] += 1
                logger.info(
                    "Rejected unverified FK candidate %s.%s = %s.%s (0 matched rows)",
                    service.table_fq_name(l_tbl),
                    l_col,
                    service.table_fq_name(r_tbl),
                    r_col,
                )
                continue

            l_prof = (profiles_by_tbl.get(l_tbl.id) or {}).get(l_col)
            r_prof = (profiles_by_tbl.get(r_tbl.id) or {}).get(r_col)
            cardinality = classify_cardinality(l_prof, r_prof)

            rel = SemanticRelationship(
                catalog_id=catalog.id,
                left_table_id=l_tbl.id,
                right_table_id=r_tbl.id,
                join_keys=join_keys,
                cardinality=cardinality,
                description=str(cand.get("description") or "").strip() or None,
                verified_by_data=True,
                is_default=True,
                managed_by="auto",
                certification_status="draft",
            )
            db.add(rel)
            existing_pairs.add(sig)
            state["relationships_verified"] += 1

    settings.last_compiled_at = now
    settings.updated_at = now
    db.commit()

    state["status"] = "completed"
    state["finished_at"] = datetime.now(UTC).isoformat()
    return state


def start_compile_job(
    db: Session,
    catalog: Catalog,
    *,
    table_ids: list[uuid.UUID] | None = None,
    include_relationships: bool = True,
    sync: bool = False,
) -> dict[str, Any]:
    """Validate AI provider availability and either run synchronously or launch a background job."""
    # Fail fast (503) if no AI provider is configured before accepting job
    provider = _require_ai_provider(db)

    job_id = str(uuid.uuid4())
    record: dict[str, Any] = {
        "job_id": job_id,
        "catalog_id": str(catalog.id),
        "catalog_slug": catalog.slug,
        "status": "running",
        "tables_total": 0,
        "tables_done": 0,
        "tables_skipped_certified": 0,
        "terms_drafted": 0,
        "metrics_drafted": 0,
        "relationships_verified": 0,
        "relationships_rejected": 0,
        "warnings": [],
        "error": None,
        "started_at": datetime.now(UTC).isoformat(),
        "finished_at": None,
    }
    with _JOBS_LOCK:
        _COMPILE_JOBS[job_id] = record

    if sync:
        try:
            compile_catalog_sync(
                db,
                catalog,
                provider=provider,
                table_ids=table_ids,
                include_relationships=include_relationships,
                job_record=record,
            )
        except Exception as exc:
            record["status"] = "failed"
            record["error"] = str(exc)
            record["finished_at"] = datetime.now(UTC).isoformat()
            logger.exception("Ontology sync compilation failed for %s", catalog.slug)
        return dict(record)

    catalog_id = catalog.id

    def _worker() -> None:
        bg_db = SessionLocal()
        try:
            bg_cat = bg_db.query(Catalog).filter(Catalog.id == catalog_id).first()
            if bg_cat is None:
                record["status"] = "failed"
                record["error"] = "Catalog not found"
                return
            compile_catalog_sync(
                bg_db,
                bg_cat,
                provider=provider,
                table_ids=table_ids,
                include_relationships=include_relationships,
                job_record=record,
            )
        except Exception as exc:
            record["status"] = "failed"
            record["error"] = str(exc)
            logger.exception("Ontology background compilation failed for %s", catalog_id)
        finally:
            if not record.get("finished_at"):
                record["finished_at"] = datetime.now(UTC).isoformat()
            bg_db.close()

    t = threading.Thread(target=_worker, name=f"lot-ont-compile-{job_id[:8]}", daemon=True)
    t.start()
    return dict(record)


def get_job(job_id: str, *, catalog_id: uuid.UUID | None = None) -> dict[str, Any] | None:
    with _JOBS_LOCK:
        rec = _COMPILE_JOBS.get(job_id)
        if rec is None:
            return None
        if catalog_id is not None and rec.get("catalog_id") != str(catalog_id):
            return None
        return dict(rec)
