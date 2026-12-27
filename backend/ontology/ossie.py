"""Bidirectional Apache Ossie YAML, LOT TOON, and JSON serializers for Catalog Ontologies."""

from __future__ import annotations

import json
from typing import Any

import yaml

try:
    from toon import dump_toon
except ImportError:
    try:
        from pipeline.shared.toon import dump_toon
    except ImportError:
        from ui.toon import dump_toon


OSSIE_VERSION = "1.0"


def _clean_str(val: Any) -> str:
    return str(val).strip() if val is not None else ""


def export_ossie_dict(ontology_payload: dict[str, Any]) -> dict[str, Any]:
    """Convert internal catalog ontology JSON payload into Apache Ossie YAML structure."""
    tables_out: list[dict[str, Any]] = []
    for tbl in ontology_payload.get("tables") or []:
        t_ref = (
            f"{tbl['schema_slug']}.{tbl['table_slug']}"
            if tbl.get("schema_slug")
            else tbl.get("table_slug") or ""
        )
        t_entry: dict[str, Any] = {
            "name": t_ref,
            "schema": tbl.get("schema_slug"),
            "table": tbl.get("table_slug"),
            "priority": tbl.get("priority", 2),
            "certification_status": tbl.get("certification_status", "draft"),
        }
        if tbl.get("description"):
            t_entry["description"] = tbl["description"]
        if tbl.get("grain"):
            t_entry["grain"] = tbl["grain"]
        if tbl.get("primary_keys"):
            t_entry["primary_keys"] = list(tbl["primary_keys"])
        if tbl.get("deprecated"):
            t_entry["deprecated"] = True
            if tbl.get("use_instead"):
                t_entry["use_instead"] = tbl["use_instead"]
        if tbl.get("business_rules"):
            t_entry["business_rules"] = list(tbl["business_rules"])
        if tbl.get("example_queries"):
            t_entry["example_queries"] = list(tbl["example_queries"])

        col_attrs: list[dict[str, Any]] = []
        for col in tbl.get("columns") or []:
            c_entry: dict[str, Any] = {"name": col["column_name"]}
            if col.get("description"):
                c_entry["description"] = col["description"]
            if col.get("unit"):
                c_entry["unit"] = col["unit"]
            if col.get("semantic_role"):
                c_entry["semantic_role"] = col["semantic_role"]
            if col.get("certified"):
                c_entry["certified"] = True
            if col.get("semantic_role") != "pii" and col.get("distinct_values"):
                c_entry["distinct_values"] = list(col["distinct_values"])
            col_attrs.append(c_entry)
        if col_attrs:
            t_entry["column_attributes"] = col_attrs
        tables_out.append(t_entry)

    terms_out: list[dict[str, Any]] = []
    for term in ontology_payload.get("terms") or []:
        mappings = [
            {
                "table": (
                    f"{m['schema_slug']}.{m['table_slug']}"
                    if m.get("schema_slug") and m.get("table_slug")
                    else m.get("table_slug") or str(m.get("table_id") or "")
                ),
                **({"column": m["column_name"]} if m.get("column_name") else {}),
            }
            for m in (term.get("mappings") or [])
        ]
        terms_out.append(
            {
                "name": term["name"],
                "slug": term["slug"],
                "description": term.get("description") or "",
                "synonyms": list(term.get("synonyms") or []),
                "certification_status": term.get("certification_status", "draft"),
                "mappings": mappings,
            }
        )

    rels_out: list[dict[str, Any]] = []
    for rel in ontology_payload.get("relationships") or []:
        rels_out.append(
            {
                "left_table": rel["left_table"],
                "right_table": rel["right_table"],
                "join_keys": list(rel.get("join_keys") or []),
                "cardinality": rel.get("cardinality", "N:1"),
                "description": rel.get("description") or "",
                "verified_by_data": bool(rel.get("verified_by_data", False)),
                "is_default": bool(rel.get("is_default", True)),
                "certification_status": rel.get("certification_status", "draft"),
            }
        )

    metrics_out: list[dict[str, Any]] = []
    for m in ontology_payload.get("metrics") or []:
        m_entry: dict[str, Any] = {
            "name": m["name"],
            "slug": m["slug"],
            "description": m.get("description") or "",
            "sql_expression": m["sql_expression"],
            "required_filters": list(m.get("required_filters") or []),
            "tags": list(m.get("tags") or []),
            "certification_status": m.get("certification_status", "draft"),
        }
        if m.get("base_table"):
            m_entry["base_table"] = m["base_table"]
        if m.get("unit"):
            m_entry["unit"] = m["unit"]
        if m.get("example_sql"):
            m_entry["example_sql"] = m["example_sql"]
        metrics_out.append(m_entry)

    return {
        "ossie_version": OSSIE_VERSION,
        "catalog": ontology_payload.get("catalog_slug") or ontology_payload.get("catalog") or "",
        "tables": tables_out,
        "terms": terms_out,
        "relationships": rels_out,
        "sql_attributes": metrics_out,
    }


def export_ossie_yaml(ontology_payload: dict[str, Any]) -> str:
    """Serialize a catalog ontology payload to Apache Ossie YAML."""
    doc = export_ossie_dict(ontology_payload)
    return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)


def parse_ossie_or_json(content: str | dict[str, Any], fmt: str = "ossie") -> dict[str, Any]:
    """Parse Apache Ossie YAML, generic YAML, or JSON into normalized ontology sections.

    Accepts both LOT native keys (`metrics`, `tables[].columns`, `terms`) and Apache Ossie /
    NVIDIA converter aliases (`sql_attributes`, `tables[].column_attributes`, `glossary_terms`,
    `entities`, `table_semantics`).
    """
    if isinstance(content, dict):
        raw = content
    else:
        text = str(content or "").strip()
        if not text:
            return {"tables": [], "terms": [], "relationships": [], "metrics": []}
        fmt_norm = (fmt or "ossie").strip().lower()
        if fmt_norm == "json":
            raw = json.loads(text)
        else:
            raw = yaml.safe_load(text)

    if not isinstance(raw, dict):
        raise ValueError("Ontology document must be a YAML/JSON mapping")

    # Normalize tables / table_semantics
    raw_tables = raw.get("tables")
    if raw_tables is None:
        raw_tables = raw.get("table_semantics") or []
    tables_norm: list[dict[str, Any]] = []
    if isinstance(raw_tables, dict):
        # Allow mapping style: {"schema.table": {...}}
        for k, v in raw_tables.items():
            if isinstance(v, dict):
                entry = dict(v)
                entry.setdefault("name", k)
                raw_tables_list_item = entry
                tables_norm.append(_normalize_table_entry(raw_tables_list_item))
    elif isinstance(raw_tables, list):
        for item in raw_tables:
            if isinstance(item, dict):
                tables_norm.append(_normalize_table_entry(item))

    # Normalize terms / glossary_terms / entities
    raw_terms = raw.get("terms")
    if raw_terms is None:
        raw_terms = raw.get("glossary_terms") or raw.get("entities") or []
    terms_norm: list[dict[str, Any]] = []
    for item in raw_terms if isinstance(raw_terms, list) else []:
        if not isinstance(item, dict):
            continue
        name = _clean_str(item.get("name") or item.get("term"))
        if not name:
            continue
        mappings_raw = item.get("mappings") or item.get("columns") or []
        mappings: list[dict[str, Any]] = []
        for m in mappings_raw if isinstance(mappings_raw, list) else []:
            if isinstance(m, dict):
                t_ref = _clean_str(m.get("table") or m.get("table_name"))
                c_ref = _clean_str(m.get("column") or m.get("column_name")) or None
                if t_ref or m.get("table_id"):
                    mappings.append(
                        {
                            "table_id": m.get("table_id"),
                            "table": t_ref or None,
                            "column_name": c_ref,
                        }
                    )
            elif isinstance(m, str) and m.strip():
                # Allow shorthand 'schema.table.column' or 'table.column'
                parts = [p.strip() for p in m.split(".") if p.strip()]
                if len(parts) >= 3:
                    mappings.append({"table": f"{parts[0]}.{parts[1]}", "column_name": parts[2]})
                elif len(parts) == 2:
                    mappings.append({"table": parts[0], "column_name": parts[1]})
                elif len(parts) == 1:
                    mappings.append({"table": parts[0], "column_name": None})
        terms_norm.append(
            {
                "name": name,
                "slug": _clean_str(item.get("slug")) or None,
                "description": _clean_str(item.get("description")),
                "synonyms": [
                    str(s).strip() for s in (item.get("synonyms") or []) if str(s).strip()
                ],
                "certification_status": _clean_str(item.get("certification_status")) or None,
                "mappings": mappings,
            }
        )

    # Normalize relationships / joins
    raw_rels = raw.get("relationships")
    if raw_rels is None:
        raw_rels = raw.get("joins") or []
    rels_norm: list[dict[str, Any]] = []
    for item in raw_rels if isinstance(raw_rels, list) else []:
        if not isinstance(item, dict):
            continue
        left_t = _clean_str(item.get("left_table") or item.get("from_table") or item.get("left"))
        right_t = _clean_str(item.get("right_table") or item.get("to_table") or item.get("right"))
        if not left_t or not right_t:
            continue
        keys = item.get("join_keys") or item.get("on") or []
        norm_keys: list[dict[str, Any]] = []
        if isinstance(keys, list):
            for k in keys:
                if isinstance(k, dict):
                    norm_keys.append(k)
                elif isinstance(k, str) and "=" in k:
                    l_col, r_col = k.split("=", 1)
                    norm_keys.append(
                        {
                            "left_column": l_col.strip().split(".")[-1],
                            "right_column": r_col.strip().split(".")[-1],
                        }
                    )
        rels_norm.append(
            {
                "left_table": left_t,
                "right_table": right_t,
                "join_keys": norm_keys,
                "cardinality": _clean_str(item.get("cardinality")) or "N:1",
                "description": _clean_str(item.get("description")) or None,
                "verified_by_data": bool(item.get("verified_by_data", False)),
                "is_default": bool(item.get("is_default", True)),
                "certification_status": _clean_str(item.get("certification_status")) or None,
            }
        )

    # Normalize metrics / sql_attributes
    raw_metrics = raw.get("metrics")
    if raw_metrics is None:
        raw_metrics = raw.get("sql_attributes") or []
    metrics_norm: list[dict[str, Any]] = []
    for item in raw_metrics if isinstance(raw_metrics, list) else []:
        if not isinstance(item, dict):
            continue
        name = _clean_str(item.get("name"))
        sql_expr = _clean_str(item.get("sql_expression") or item.get("sql") or item.get("formula"))
        if not name or not sql_expr:
            continue
        metrics_norm.append(
            {
                "name": name,
                "slug": _clean_str(item.get("slug")) or None,
                "description": _clean_str(item.get("description")),
                "base_table": _clean_str(item.get("base_table") or item.get("table")) or None,
                "sql_expression": sql_expr,
                "required_filters": [
                    str(f).strip() for f in (item.get("required_filters") or []) if str(f).strip()
                ],
                "unit": _clean_str(item.get("unit")) or None,
                "tags": [str(t).strip() for t in (item.get("tags") or []) if str(t).strip()],
                "example_sql": _clean_str(item.get("example_sql")) or None,
                "certification_status": _clean_str(item.get("certification_status")) or None,
            }
        )

    return {
        "catalog": _clean_str(raw.get("catalog")) or None,
        "tables": tables_norm,
        "terms": terms_norm,
        "relationships": rels_norm,
        "metrics": metrics_norm,
    }


def _normalize_table_entry(item: dict[str, Any]) -> dict[str, Any]:
    raw_name = _clean_str(item.get("name") or item.get("table"))
    schema_slug = _clean_str(item.get("schema") or item.get("schema_slug")) or None
    table_slug = _clean_str(item.get("table") or item.get("table_slug")) or None
    if raw_name and "." in raw_name:
        parts = raw_name.split(".")
        schema_slug = schema_slug or parts[-2].strip()
        table_slug = parts[-1].strip()
    elif raw_name and not table_slug:
        table_slug = raw_name

    cols_raw = item.get("columns")
    if cols_raw is None:
        cols_raw = item.get("column_attributes") or []
    cols_norm: list[dict[str, Any]] = []
    for c in cols_raw if isinstance(cols_raw, list) else []:
        if not isinstance(c, dict):
            continue
        c_name = _clean_str(c.get("column_name") or c.get("name"))
        if not c_name:
            continue
        cols_norm.append(
            {
                "column_name": c_name,
                "description": _clean_str(c.get("description")) or None,
                "unit": _clean_str(c.get("unit")) or None,
                "semantic_role": _clean_str(c.get("semantic_role")) or None,
                "certified": c.get("certified"),
            }
        )

    return {
        "schema_slug": schema_slug,
        "table_slug": table_slug,
        "description": _clean_str(item.get("description")) or None,
        "grain": _clean_str(item.get("grain")) or None,
        "primary_keys": [
            str(k).strip() for k in (item.get("primary_keys") or []) if str(k).strip()
        ],
        "priority": int(item.get("priority", 2)),
        "deprecated": bool(item.get("deprecated", False)),
        "use_instead": _clean_str(item.get("use_instead")) or None,
        "business_rules": [
            str(r).strip() for r in (item.get("business_rules") or []) if str(r).strip()
        ],
        "example_queries": list(item.get("example_queries") or []),
        "certification_status": _clean_str(item.get("certification_status")) or None,
        "columns": cols_norm,
    }


def export_ontology_toon(
    ontology_payload: dict[str, Any],
    *,
    max_distinct_values: int = 12,
) -> str:
    """Serialize a catalog ontology into compact, deterministic LOT TOON format for LLMs & MCP."""
    catalog_slug = ontology_payload.get("catalog_slug") or ontology_payload.get("catalog") or ""
    tables = list(ontology_payload.get("tables") or [])
    # Sort certified first, non-deprecated before deprecated, then priority asc, then name
    status_rank = {"certified": 0, "stale": 1, "draft": 2}
    tables.sort(
        key=lambda t: (
            1 if t.get("deprecated") else 0,
            status_rank.get(t.get("certification_status", "draft"), 2),
            int(t.get("priority", 2)),
            f"{t.get('schema_slug', '')}.{t.get('table_slug', '')}",
        )
    )

    toon_tables: list[dict[str, Any]] = []
    for t in tables:
        fq = (
            f"{t['schema_slug']}.{t['table_slug']}"
            if t.get("schema_slug")
            else str(t.get("table_slug") or "")
        )
        t_row: dict[str, Any] = {
            "table": fq,
            "status": t.get("certification_status", "draft"),
            "priority": int(t.get("priority", 2)),
        }
        if t.get("deprecated"):
            t_row["deprecated"] = True
            if t.get("use_instead"):
                t_row["use_instead"] = t["use_instead"]
        if t.get("grain"):
            t_row["grain"] = t["grain"]
        if t.get("primary_keys"):
            t_row["primary_keys"] = ", ".join(t["primary_keys"])
        if t.get("description"):
            t_row["description"] = t["description"]
        if t.get("business_rules"):
            t_row["business_rules"] = " | ".join(t["business_rules"])

        col_summaries: list[dict[str, Any]] = []
        for c in t.get("columns") or []:
            c_item: dict[str, Any] = {"name": c["column_name"]}
            if c.get("semantic_role"):
                c_item["role"] = c["semantic_role"]
            if c.get("unit"):
                c_item["unit"] = c["unit"]
            if c.get("is_unique"):
                c_item["unique"] = True
            if c.get("description"):
                c_item["desc"] = c["description"]
            if c.get("semantic_role") != "pii" and c.get("distinct_values"):
                vals = [str(v) for v in c["distinct_values"][:max_distinct_values]]
                c_item["values"] = ", ".join(vals)
            col_summaries.append(c_item)
        if col_summaries:
            t_row["columns"] = col_summaries
        toon_tables.append(t_row)

    toon_terms: list[dict[str, Any]] = []
    for term in sorted(
        ontology_payload.get("terms") or [],
        key=lambda x: (
            status_rank.get(x.get("certification_status", "draft"), 2),
            x.get("slug", ""),
        ),
    ):
        mapped = [
            (
                f"{m['schema_slug']}.{m['table_slug']}.{m['column_name']}"
                if m.get("column_name") and m.get("schema_slug")
                else f"{m['schema_slug']}.{m['table_slug']}"
                if m.get("schema_slug")
                else m.get("table_slug") or ""
            )
            for m in (term.get("mappings") or [])
        ]
        toon_terms.append(
            {
                "term": term["name"],
                "status": term.get("certification_status", "draft"),
                "synonyms": ", ".join(term.get("synonyms") or []),
                "maps_to": ", ".join(m for m in mapped if m),
                "description": term.get("description") or "",
            }
        )

    toon_rels: list[dict[str, Any]] = []
    for rel in sorted(
        ontology_payload.get("relationships") or [],
        key=lambda x: (
            status_rank.get(x.get("certification_status", "draft"), 2),
            0 if x.get("verified_by_data") else 1,
            x.get("left_table", ""),
            x.get("right_table", ""),
        ),
    ):
        on_parts = []
        for k in rel.get("join_keys") or []:
            if k.get("expression"):
                on_parts.append(str(k["expression"]))
            elif k.get("left_column") and k.get("right_column"):
                on_parts.append(f"{k['left_column']}={k['right_column']}")
        toon_rels.append(
            {
                "left": rel["left_table"],
                "right": rel["right_table"],
                "on": " AND ".join(on_parts),
                "cardinality": rel.get("cardinality", "N:1"),
                "verified": bool(rel.get("verified_by_data", False)),
                "status": rel.get("certification_status", "draft"),
            }
        )

    toon_metrics: list[dict[str, Any]] = []
    for m in sorted(
        ontology_payload.get("metrics") or [],
        key=lambda x: (
            status_rank.get(x.get("certification_status", "draft"), 2),
            x.get("slug", ""),
        ),
    ):
        toon_metrics.append(
            {
                "metric": m["name"],
                "slug": m["slug"],
                "status": m.get("certification_status", "draft"),
                "base_table": m.get("base_table") or "",
                "sql": m["sql_expression"],
                "required_filters": " AND ".join(m.get("required_filters") or []),
                "unit": m.get("unit") or "",
                "description": m.get("description") or "",
            }
        )

    data: dict[str, Any] = {"ontology_catalog": catalog_slug}
    if toon_tables:
        data["tables"] = toon_tables
    if toon_metrics:
        data["metrics"] = toon_metrics
    if toon_rels:
        data["relationships"] = toon_rels
    if toon_terms:
        data["terms"] = toon_terms
    return dump_toon(data)
