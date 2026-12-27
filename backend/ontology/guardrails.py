"""Deterministic sqlglot SQL Guardrails grounded in Catalog Ontology & Profiles (#628).

Provides four deterministic checks inspired by NVIDIA/auto-ontology:
1. Pre-execution catalog validation with fuzzy `Did you mean ...?` column & table suggestions.
2. Join-fanout detection over `SUM`/`AVG`/`COUNT` across `1:N` / `M:N` / non-unique joins
   (skipping already pre-aggregated CTEs/subqueries and `COUNT(DISTINCT ...)`).
3. Empty-result filter probing against profiled low-cardinality `distinct_values` (zero extra scan).
4. Lightweight post-execution numeric grounding check for Genie narratives.
"""

from __future__ import annotations

import difflib
import logging
import re
from typing import Any

import sqlglot
from sqlglot import exp

logger = logging.getLogger("lake.backend.ontology.guardrails")

_AGG_NODES = (exp.Sum, exp.Avg, exp.Count)
_DUCKDB_BINDER_COL_RE = re.compile(
    r'Referenced column "([^"]+)" not found|Column "([^"]+)" not found',
    re.IGNORECASE,
)
_DUCKDB_BINDER_TBL_RE = re.compile(
    r'Table with name ([^\s!"]+) does not exist|Catalog Error: Table with name "([^"]+)"',
    re.IGNORECASE,
)
_NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_])\$?(\d{1,3}(?:,\d{3})*(?:\.\d+)?|\d+(?:\.\d+)?)%?")


def _norm(name: str | None) -> str:
    return (name or "").strip().strip('"').lower()


def _safe_ident(name: str | None) -> str:
    slug = re.sub(r"[^A-Za-z0-9_]", "_", (name or "").strip())
    if not slug or slug[0].isdigit():
        slug = f"t_{slug}"
    return slug.lower()


def build_schema_index(
    catalogs: list[dict[str, Any]] | None,
    ontology_payloads: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build a fast lookup index of tables, columns, profiles, deprecation, and relationships."""
    tables: dict[str, dict[str, Any]] = {}  # canonical 'schema.table' -> metadata
    bare_to_canonical: dict[str, list[str]] = {}
    relationships: list[dict[str, Any]] = []

    # 1. Base tables & column_defs from workspace catalogs
    for cat in catalogs or []:
        cat_slug = _norm(cat.get("slug") or cat.get("name"))
        for sch in cat.get("schemas") or []:
            sch_slug = _safe_ident(sch.get("slug") or sch.get("name") or "default")
            for tbl in sch.get("tables") or []:
                tbl_slug = _safe_ident(tbl.get("slug") or tbl.get("name"))
                canon = f"{sch_slug}.{tbl_slug}"
                cols: dict[str, dict[str, Any]] = {}
                for c in tbl.get("column_defs") or []:
                    if isinstance(c, dict) and c.get("name"):
                        c_name = str(c["name"])
                        cols[c_name.lower()] = {
                            "name": c_name,
                            "type": c.get("type", "VARCHAR"),
                            "is_unique": False,
                            "distinct_ratio": None,
                            "distinct_values": None,
                            "semantic_role": None,
                        }
                entry = {
                    "canonical": canon,
                    "catalog": cat_slug,
                    "schema": sch_slug,
                    "table": tbl_slug,
                    "columns": cols,
                    "deprecated": False,
                    "use_instead": None,
                    "grain": None,
                    "primary_keys": [],
                }
                tables[canon] = entry
                bare_to_canonical.setdefault(tbl_slug, [])
                if canon not in bare_to_canonical[tbl_slug]:
                    bare_to_canonical[tbl_slug].append(canon)

        # Also harvest ontology payload if embedded on catalog dict
        if isinstance(cat.get("ontology"), dict):
            _merge_ontology_into_index(cat["ontology"], tables, bare_to_canonical, relationships)

    for ont in ontology_payloads or []:
        if isinstance(ont, dict):
            _merge_ontology_into_index(ont, tables, bare_to_canonical, relationships)

    return {
        "tables": tables,
        "bare_to_canonical": bare_to_canonical,
        "relationships": relationships,
    }


def _merge_ontology_into_index(
    ont: dict[str, Any],
    tables: dict[str, dict[str, Any]],
    bare_to_canonical: dict[str, list[str]],
    relationships: list[dict[str, Any]],
) -> None:
    for t in ont.get("tables") or []:
        sch = _safe_ident(t.get("schema_slug") or t.get("schema") or "")
        tbl = _safe_ident(t.get("table_slug") or t.get("table") or "")
        canon = f"{sch}.{tbl}" if sch else tbl
        if canon not in tables:
            # Resolve via bare name if possible
            cands = bare_to_canonical.get(tbl) or []
            canon = cands[0] if cands else canon
        entry = tables.setdefault(
            canon,
            {
                "canonical": canon,
                "catalog": _norm(ont.get("catalog_slug")),
                "schema": sch,
                "table": tbl,
                "columns": {},
                "deprecated": False,
                "use_instead": None,
                "grain": None,
                "primary_keys": [],
            },
        )
        entry["deprecated"] = bool(t.get("deprecated", entry["deprecated"]))
        if t.get("use_instead"):
            entry["use_instead"] = t["use_instead"]
        if t.get("grain"):
            entry["grain"] = t["grain"]
        if t.get("primary_keys"):
            entry["primary_keys"] = [str(k).lower() for k in t["primary_keys"]]
        if tbl:
            bare_to_canonical.setdefault(tbl, [])
            if canon not in bare_to_canonical[tbl]:
                bare_to_canonical[tbl].append(canon)

        for col in t.get("columns") or []:
            c_name = str(col.get("column_name") or col.get("name") or "").strip()
            if not c_name:
                continue
            cl = c_name.lower()
            c_meta = entry["columns"].setdefault(cl, {"name": c_name, "type": "VARCHAR"})
            c_meta["is_unique"] = bool(col.get("is_unique", False))
            c_meta["distinct_ratio"] = col.get("distinct_ratio")
            c_meta["semantic_role"] = col.get("semantic_role")
            if col.get("semantic_role") != "pii" and col.get("distinct_values"):
                c_meta["distinct_values"] = list(col["distinct_values"])
            else:
                c_meta["distinct_values"] = None

    for rel in ont.get("relationships") or []:
        if isinstance(rel, dict):
            relationships.append(rel)


def _resolve_table_canonical(
    table_node: exp.Table,
    schema_index: dict[str, Any],
) -> str | None:
    t_name = _norm(table_node.name)
    if not t_name:
        return None
    db_name = _norm(table_node.db)
    tables = schema_index["tables"]
    bare_map = schema_index["bare_to_canonical"]

    if db_name:
        cand = f"{_safe_ident(db_name)}.{_safe_ident(t_name)}"
        if cand in tables:
            return cand
    cands = bare_map.get(_safe_ident(t_name)) or []
    if cands:
        return cands[0]
    return None


def _is_file_or_function_table(table_node: exp.Table) -> bool:
    name = _norm(table_node.name)
    if not name:
        return True
    if (
        name.startswith("s3://")
        or name.startswith("file://")
        or "/" in name
        or name.endswith(".parquet")
    ):
        return True
    return False


def _cte_names_in_stmt(stmt: exp.Expression) -> set[str]:
    names: set[str] = set()
    for cte in stmt.find_all(exp.CTE):
        alias = cte.alias
        if alias:
            names.add(_norm(alias))
    return names


def _cte_is_aggregated(stmt: exp.Expression, cte_name: str) -> bool:
    target = _norm(cte_name)
    for cte in stmt.find_all(exp.CTE):
        if _norm(cte.alias) == target:
            sub = cte.this
            if isinstance(sub, exp.Select):
                if sub.args.get("group") is not None:
                    return True
                if any(isinstance(n, _AGG_NODES) for n in sub.expressions):
                    return True
                if sub.args.get("distinct") is not None:
                    return True
    return False


def _subquery_is_aggregated(sub: exp.Subquery) -> bool:
    inner = sub.this
    if isinstance(inner, exp.Select):
        if inner.args.get("group") is not None:
            return True
        if any(isinstance(n, _AGG_NODES) for n in inner.expressions):
            return True
        if inner.args.get("distinct") is not None:
            return True
    return False


# ── 1. Pre-Execution Catalog Validation + Fuzzy Typo Suggestions ──────────────


def validate_sql_against_catalog(
    sql: str,
    schema_index: dict[str, Any],
) -> dict[str, Any]:
    """Validate referenced tables and columns against authorized catalog metadata.

    Returns:
        {
            "ok": bool,
            "errors": [{code, table?, column?, suggestions, hint}],
            "warnings": [{code, table, use_instead?, message}],
        }
    """
    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []

    if not sql or not schema_index.get("tables"):
        return {"ok": True, "errors": errors, "warnings": warnings}

    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except Exception:
        return {"ok": True, "errors": errors, "warnings": warnings}

    all_tables = schema_index["tables"]
    all_table_names = sorted(set(all_tables.keys()) | set(schema_index["bare_to_canonical"].keys()))

    for stmt in statements:
        if not isinstance(stmt, exp.Select | exp.Union):
            continue
        cte_names = _cte_names_in_stmt(stmt)

        for select in stmt.find_all(exp.Select):
            # Map table alias -> canonical table name for this SELECT scope
            alias_to_canon: dict[str, str] = {}
            resolved_real_tables: list[str] = []
            has_derived_source = False

            sources: list[exp.Expression] = []
            from_clause = select.args.get("from_") or select.args.get("from")
            if from_clause is not None and from_clause.this is not None:
                sources.append(from_clause.this)
            for j in select.args.get("joins") or []:
                if j.this is not None:
                    sources.append(j.this)

            for src in sources:
                if isinstance(src, exp.Subquery):
                    has_derived_source = True
                    continue
                if not isinstance(src, exp.Table):
                    has_derived_source = True
                    continue
                if _is_file_or_function_table(src):
                    has_derived_source = True
                    continue

                raw_tbl = _norm(src.name)
                if raw_tbl in cte_names and not src.db:
                    has_derived_source = True
                    continue

                canon = _resolve_table_canonical(src, schema_index)
                if canon is None:
                    # Unknown table -> compute fuzzy suggestions
                    lookup = f"{_norm(src.db)}.{raw_tbl}" if src.db else raw_tbl
                    sugg = difflib.get_close_matches(lookup, all_table_names, n=3, cutoff=0.6)
                    if not sugg and src.db:
                        sugg = difflib.get_close_matches(raw_tbl, all_table_names, n=3, cutoff=0.6)
                    hint = (
                        f"Unknown table '{lookup}'. Did you mean {', '.join(sugg)}?"
                        if sugg
                        else f"Unknown table '{lookup}'."
                    )
                    errors.append(
                        {
                            "code": "unknown_table",
                            "table": lookup,
                            "suggestions": sugg,
                            "hint": hint,
                        }
                    )
                    continue

                resolved_real_tables.append(canon)
                alias_key = _norm(src.alias) if src.alias else _norm(src.name)
                alias_to_canon[alias_key] = canon
                alias_to_canon[_norm(src.name)] = canon
                alias_to_canon[canon] = canon

                # Deprecated table warning
                t_meta = all_tables[canon]
                if t_meta.get("deprecated"):
                    use_instead = t_meta.get("use_instead")
                    msg = (
                        f"Table '{canon}' is deprecated. Use '{use_instead}' instead."
                        if use_instead
                        else f"Table '{canon}' is deprecated."
                    )
                    warnings.append(
                        {
                            "code": "deprecated_table",
                            "table": canon,
                            "use_instead": use_instead,
                            "message": msg,
                        }
                    )

            if not resolved_real_tables:
                continue

            # Collect SELECT-defined aliases so ORDER BY / GROUP BY / HAVING can reference them
            select_aliases: set[str] = set()
            for proj in select.expressions:
                if isinstance(proj, exp.Alias) and proj.alias:
                    select_aliases.add(_norm(proj.alias))

            # Collect columns belonging directly to this SELECT (not nested subqueries)
            for col in select.find_all(exp.Column):
                if col.find_ancestor(exp.Select) is not select:
                    continue
                col_name = _norm(col.name)
                if not col_name or col_name == "*":
                    continue

                tbl_qual = _norm(col.table)
                if tbl_qual:
                    canon = alias_to_canon.get(tbl_qual)
                    if canon is None:
                        continue
                    known_cols = all_tables[canon]["columns"]
                    if not known_cols:
                        continue
                    if col_name not in known_cols:
                        valid_names = [m["name"] for m in known_cols.values()]
                        sugg = difflib.get_close_matches(col.name, valid_names, n=3, cutoff=0.6)
                        hint = (
                            f"Unknown column '{col.name}' on '{canon}'. Did you mean {', '.join(sugg)}?"
                            if sugg
                            else f"Unknown column '{col.name}' on '{canon}'."
                        )
                        errors.append(
                            {
                                "code": "unknown_column",
                                "table": canon,
                                "column": col.name,
                                "suggestions": sugg,
                                "hint": hint,
                            }
                        )
                elif not has_derived_source:
                    if col_name in select_aliases:
                        continue
                    # Check across all real tables in FROM/JOIN when every table has column_defs
                    if not all(all_tables[c]["columns"] for c in resolved_real_tables):
                        continue
                    union_cols: dict[str, str] = {}
                    for c in resolved_real_tables:
                        for k, m in all_tables[c]["columns"].items():
                            union_cols[k] = m["name"]
                    if col_name not in union_cols:
                        valid_names = list(union_cols.values())
                        sugg = difflib.get_close_matches(col.name, valid_names, n=3, cutoff=0.6)
                        target_lbl = (
                            resolved_real_tables[0]
                            if len(resolved_real_tables) == 1
                            else ", ".join(resolved_real_tables)
                        )
                        hint = (
                            f"Unknown column '{col.name}' in {target_lbl}. Did you mean {', '.join(sugg)}?"
                            if sugg
                            else f"Unknown column '{col.name}' in {target_lbl}."
                        )
                        errors.append(
                            {
                                "code": "unknown_column",
                                "table": target_lbl,
                                "column": col.name,
                                "suggestions": sugg,
                                "hint": hint,
                            }
                        )

    return {"ok": len(errors) == 0, "errors": errors, "warnings": warnings}


def suggest_for_duckdb_error(
    error_message: str,
    sql: str,
    schema_index: dict[str, Any],
) -> list[str]:
    """Extract unknown column/table from a DuckDB error and produce fuzzy suggestions."""
    hints: list[str] = []
    if not error_message or not schema_index.get("tables"):
        return hints

    val = validate_sql_against_catalog(sql, schema_index)
    for err in val.get("errors") or []:
        if err.get("hint"):
            hints.append(err["hint"])
    if hints:
        return hints

    all_cols: list[str] = []
    for meta in schema_index["tables"].values():
        all_cols.extend(m["name"] for m in meta["columns"].values())

    m_col = _DUCKDB_BINDER_COL_RE.search(error_message)
    if m_col:
        bad = m_col.group(1) or m_col.group(2)
        sugg = difflib.get_close_matches(bad, sorted(set(all_cols)), n=3, cutoff=0.6)
        if sugg:
            hints.append(f"Did you mean {', '.join(sugg)}?")

    m_tbl = _DUCKDB_BINDER_TBL_RE.search(error_message)
    if m_tbl:
        bad = m_tbl.group(1) or m_tbl.group(2)
        all_tbls = sorted(
            set(schema_index["tables"].keys()) | set(schema_index["bare_to_canonical"].keys())
        )
        sugg = difflib.get_close_matches(bad, all_tbls, n=3, cutoff=0.6)
        if sugg:
            hints.append(f"Did you mean table {', '.join(sugg)}?")

    return hints


# ── 2. Join-Fanout Guard ──────────────────────────────────────────────────────


def _lookup_relationship_cardinality(
    left_canon: str,
    right_canon: str,
    schema_index: dict[str, Any],
) -> str | None:
    """Return effective cardinality from `left_canon` -> `right_canon` if defined in ontology."""
    left_bare = left_canon.split(".")[-1]
    right_bare = right_canon.split(".")[-1]
    for rel in schema_index.get("relationships") or []:
        rl = _norm(rel.get("left_table"))
        rr = _norm(rel.get("right_table"))
        card = str(rel.get("cardinality") or "N:1").upper()
        if rl in (left_canon, left_bare) and rr in (right_canon, right_bare):
            return card
        if rl in (right_canon, right_bare) and rr in (left_canon, left_bare):
            if card == "1:N":
                return "N:1"
            if card == "N:1":
                return "1:N"
            return card
    return None


def _is_key_unique(
    table_canon: str,
    key_cols: list[str],
    schema_index: dict[str, Any],
) -> bool | None:
    """Return True if key columns are known unique (PK or profiled is_unique), False if known non-unique, None if unknown."""
    meta = schema_index["tables"].get(table_canon)
    if not meta or not key_cols:
        return None
    pks = set(meta.get("primary_keys") or [])
    key_set = {k.lower() for k in key_cols}
    if pks and pks.issubset(key_set):
        return True
    if len(key_cols) == 1:
        col_meta = meta["columns"].get(key_cols[0].lower())
        if col_meta:
            if col_meta.get("is_unique"):
                return True
            dr = col_meta.get("distinct_ratio")
            if dr is not None:
                return float(dr) >= 0.95
    return None


def detect_join_fanout(
    sql: str,
    schema_index: dict[str, Any],
) -> list[dict[str, Any]]:
    """Detect risky aggregation fanout (`SUM`/`AVG`/`COUNT`) over `1:N` / `M:N` joins.

    Skips pre-aggregated CTEs/subqueries and `COUNT(DISTINCT ...)`.
    """
    warnings: list[dict[str, Any]] = []
    if not sql or not schema_index.get("tables"):
        return warnings

    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except Exception:
        return warnings

    for stmt in statements:
        if not isinstance(stmt, exp.Select | exp.Union):
            continue
        cte_names = _cte_names_in_stmt(stmt)

        for select in stmt.find_all(exp.Select):
            joins = select.args.get("joins") or []
            if not joins:
                continue

            # Find fanout-sensitive aggregates directly in this SELECT
            sensitive_aggs: list[exp.Expression] = []
            for agg in select.find_all(*_AGG_NODES):
                if agg.find_ancestor(exp.Select) is not select:
                    continue
                if isinstance(agg, exp.Count) and isinstance(agg.this, exp.Distinct):
                    continue
                sensitive_aggs.append(agg)

            if not sensitive_aggs:
                continue

            # Build alias -> (canonical_or_none, is_preaggregated)
            alias_info: dict[str, tuple[str | None, bool]] = {}
            from_clause = select.args.get("from_") or select.args.get("from")
            base_alias: str | None = None
            base_canon: str | None = None

            def _register_source(src: exp.Expression) -> tuple[str | None, str | None, bool]:
                if isinstance(src, exp.Subquery):
                    al = _norm(src.alias) or "__sub"
                    preagg = _subquery_is_aggregated(src)
                    alias_info[al] = (None, preagg)
                    return al, None, preagg
                if isinstance(src, exp.Table):
                    raw_n = _norm(src.name)
                    al = _norm(src.alias) if src.alias else raw_n
                    if raw_n in cte_names and not src.db:
                        preagg = _cte_is_aggregated(stmt, raw_n)
                        alias_info[al] = (None, preagg)
                        return al, None, preagg
                    canon = _resolve_table_canonical(src, schema_index)
                    alias_info[al] = (canon, False)
                    alias_info[raw_n] = (canon, False)
                    if canon:
                        alias_info[canon] = (canon, False)
                    return al, canon, False
                return None, None, False

            if from_clause is not None and from_clause.this is not None:
                base_alias, base_canon, _ = _register_source(from_clause.this)

            join_pairs: list[tuple[str, str, list[str], list[str]]] = []
            for j in joins:
                if j.this is None:
                    continue
                j_alias, j_canon, j_preagg = _register_source(j.this)
                if j_preagg or j_canon is None or base_canon is None:
                    continue

                # Extract join key columns from ON clause
                left_keys: list[str] = []
                right_keys: list[str] = []
                on_expr = j.args.get("on")
                if on_expr is not None:
                    for eq in on_expr.find_all(exp.EQ):
                        if isinstance(eq.left, exp.Column) and isinstance(eq.right, exp.Column):
                            lt = _norm(eq.left.table)
                            rt = _norm(eq.right.table)
                            l_canon = alias_info.get(lt, (None, False))[0] if lt else base_canon
                            r_canon = alias_info.get(rt, (None, False))[0] if rt else j_canon
                            if l_canon == base_canon and r_canon == j_canon:
                                left_keys.append(eq.left.name)
                                right_keys.append(eq.right.name)
                            elif l_canon == j_canon and r_canon == base_canon:
                                left_keys.append(eq.right.name)
                                right_keys.append(eq.left.name)
                using_cols = j.args.get("using") or []
                for u in using_cols:
                    u_name = _norm(u.name)
                    if u_name:
                        left_keys.append(u_name)
                        right_keys.append(u_name)

                join_pairs.append((base_canon, j_canon, left_keys, right_keys))

            # Map aggregated columns back to their source table canonical name
            agg_tables: set[str] = set()
            for agg in sensitive_aggs:
                cols = list(agg.find_all(exp.Column))
                if not cols and isinstance(agg, exp.Count):
                    # COUNT(*) fans out on any 1:N / M:N join
                    if base_canon:
                        agg_tables.add(base_canon)
                for c in cols:
                    tq = _norm(c.table)
                    if tq and tq in alias_info and alias_info[tq][0]:
                        agg_tables.add(alias_info[tq][0])
                    else:
                        # Infer table from column ownership
                        cn = _norm(c.name)
                        owners = [
                            canon
                            for canon in {base_canon, *(p[1] for p in join_pairs)}
                            if canon
                            and cn in schema_index["tables"].get(canon, {}).get("columns", {})
                        ]
                        if len(owners) == 1:
                            agg_tables.add(owners[0])
                        elif base_canon:
                            agg_tables.add(base_canon)

            for left_c, right_c, l_keys, r_keys in join_pairs:
                card = _lookup_relationship_cardinality(left_c, right_c, schema_index)
                if card is None and l_keys and r_keys:
                    l_uniq = _is_key_unique(left_c, l_keys, schema_index)
                    r_uniq = _is_key_unique(right_c, r_keys, schema_index)
                    if l_uniq is True and r_uniq is False:
                        card = "1:N"
                    elif l_uniq is False and r_uniq is True:
                        card = "N:1"
                    elif l_uniq is False and r_uniq is False:
                        card = "M:N"
                    elif l_uniq is True and r_uniq is True:
                        card = "1:1"

                if card is None or card == "1:1":
                    continue

                keys_label = ", ".join(r_keys or l_keys) or "join_key"
                if card == "1:N" and left_c in agg_tables:
                    warnings.append(
                        {
                            "code": "join_fanout",
                            "table": left_c,
                            "joined_table": right_c,
                            "join_keys": l_keys or r_keys,
                            "cardinality": card,
                            "suggestion": (
                                f"Pre-aggregate {right_c} by {keys_label} in a CTE before joining to {left_c}."
                            ),
                        }
                    )
                elif card == "N:1" and right_c in agg_tables:
                    warnings.append(
                        {
                            "code": "join_fanout",
                            "table": right_c,
                            "joined_table": left_c,
                            "join_keys": r_keys or l_keys,
                            "cardinality": card,
                            "suggestion": (
                                f"Pre-aggregate {left_c} by {keys_label} in a CTE before joining to {right_c}."
                            ),
                        }
                    )
                elif card == "M:N" and (left_c in agg_tables or right_c in agg_tables):
                    agg_t = left_c if left_c in agg_tables else right_c
                    other_t = right_c if agg_t == left_c else left_c
                    warnings.append(
                        {
                            "code": "join_fanout",
                            "table": agg_t,
                            "joined_table": other_t,
                            "join_keys": l_keys or r_keys,
                            "cardinality": card,
                            "suggestion": (
                                f"M:N join detected between {left_c} and {right_c}; "
                                f"pre-aggregate {other_t} by {keys_label} in a CTE before joining to {agg_t}."
                            ),
                        }
                    )

    return warnings


# ── 3. Empty-Result Filter Probe ──────────────────────────────────────────────


def probe_empty_result_filters(
    sql: str,
    schema_index: dict[str, Any],
) -> list[dict[str, Any]]:
    """Inspect WHERE string equality / IN predicates on 0-row queries against profiled `distinct_values`.

    Zero extra database scan required when columns are profiled.
    """
    hints: list[dict[str, Any]] = []
    if not sql or not schema_index.get("tables"):
        return hints

    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except Exception:
        return hints

    all_tables = schema_index["tables"]

    for stmt in statements:
        if not isinstance(stmt, exp.Select | exp.Union):
            continue
        for select in stmt.find_all(exp.Select):
            where = select.args.get("where")
            if where is None:
                continue

            # Resolve tables in this SELECT
            alias_to_canon: dict[str, str] = {}
            select_tables: list[str] = []
            from_clause = select.args.get("from_") or select.args.get("from")
            sources: list[exp.Expression] = []
            if from_clause is not None and from_clause.this is not None:
                sources.append(from_clause.this)
            for j in select.args.get("joins") or []:
                if j.this is not None:
                    sources.append(j.this)

            for src in sources:
                if isinstance(src, exp.Table) and not _is_file_or_function_table(src):
                    canon = _resolve_table_canonical(src, schema_index)
                    if canon:
                        select_tables.append(canon)
                        al = _norm(src.alias) if src.alias else _norm(src.name)
                        alias_to_canon[al] = canon
                        alias_to_canon[_norm(src.name)] = canon

            if not select_tables:
                continue

            def _resolve_col_profile(
                col_node: exp.Column,
            ) -> tuple[str | None, dict[str, Any] | None]:
                cn = _norm(col_node.name)
                tq = _norm(col_node.table)
                if tq and tq in alias_to_canon:
                    canon = alias_to_canon[tq]
                    return canon, all_tables[canon]["columns"].get(cn)
                for canon in select_tables:
                    meta = all_tables[canon]["columns"].get(cn)
                    if meta and meta.get("distinct_values"):
                        return canon, meta
                return None, None

            def _check_literal(col_node: exp.Column, literal_val: str) -> None:
                canon, col_meta = _resolve_col_profile(col_node)
                if not canon or not col_meta:
                    return
                if col_meta.get("semantic_role") == "pii":
                    return
                avail = col_meta.get("distinct_values")
                if not avail:
                    return
                avail_strs = [str(v) for v in avail]
                if literal_val in avail_strs:
                    return
                # Compute case-insensitive + fuzzy matches
                lower_map = {v.lower(): v for v in avail_strs}
                closest: list[str] = []
                if literal_val.lower() in lower_map:
                    closest.append(lower_map[literal_val.lower()])
                else:
                    # Substring matches first, then difflib
                    sub = [v for v in avail_strs if literal_val.lower() in v.lower()]
                    fuzzy = difflib.get_close_matches(literal_val, avail_strs, n=3, cutoff=0.4)
                    for item in sub + fuzzy:
                        if item not in closest:
                            closest.append(item)
                hints.append(
                    {
                        "table": canon,
                        "column": col_meta["name"],
                        "requested_value": literal_val,
                        "available_values": avail_strs[:20],
                        "closest_matches": closest[:5],
                    }
                )

            # Check EQ: col = 'lit' or 'lit' = col
            for eq in where.find_all(exp.EQ):
                if (
                    isinstance(eq.left, exp.Column)
                    and isinstance(eq.right, exp.Literal)
                    and eq.right.is_string
                ):
                    _check_literal(eq.left, str(eq.right.this))
                elif (
                    isinstance(eq.right, exp.Column)
                    and isinstance(eq.left, exp.Literal)
                    and eq.left.is_string
                ):
                    _check_literal(eq.right, str(eq.left.this))

            # Check IN: col IN ('a', 'b')
            for in_expr in where.find_all(exp.In):
                if isinstance(in_expr.this, exp.Column):
                    for lit in in_expr.expressions or []:
                        if isinstance(lit, exp.Literal) and lit.is_string:
                            _check_literal(in_expr.this, str(lit.this))

    return hints


# ── 4. Lightweight Post-Execution Narrative Number Grounding ──────────────────


def check_narrative_number_grounding(
    answer: str,
    rows: list[list[Any]],
) -> tuple[bool, list[str]]:
    """Verify non-trivial numbers cited in Genie's answer align with returned rows/sums/counts.

    Narrow check designed for high precision (zero false positives on dates, ordinals, or rounded sums).
    """
    if not answer or not rows:
        return True, []

    grounded_vals: set[float] = {float(len(rows))}
    col_sums: dict[int, float] = {}
    col_counts: dict[int, int] = {}

    for row in rows:
        for idx, cell in enumerate(row):
            if isinstance(cell, bool):
                continue
            if isinstance(cell, int | float):
                val = float(cell)
                grounded_vals.add(val)
                grounded_vals.add(abs(val))
                col_sums[idx] = col_sums.get(idx, 0.0) + val
                col_counts[idx] = col_counts.get(idx, 0) + 1

    if len(grounded_vals) <= 1:
        # No numeric cells in query result
        return True, []

    for idx, total in col_sums.items():
        grounded_vals.add(total)
        grounded_vals.add(abs(total))
        cnt = col_counts.get(idx, 1)
        if cnt > 0:
            grounded_vals.add(total / cnt)

    # Also allow simple percentages derived from pairwise numeric cells (e.g. a/b * 100)
    base_nums = [v for v in list(grounded_vals)[:40] if abs(v) > 1e-9]
    pct_vals: set[float] = set()
    for a in base_nums:
        for b in base_nums:
            if b != 0:
                pct_vals.add(abs(a / b) * 100.0)
    all_allowed = grounded_vals | pct_vals

    cited_tokens = _NUMBER_RE.findall(answer)
    mismatches: list[str] = []
    for raw_tok in cited_tokens:
        try:
            num = float(raw_tok.replace(",", ""))
        except ValueError:
            continue
        # Ignore small integers (list numbering, ranks, counts <= 12) and calendar years (1900..2100)
        if abs(num) <= 12 or (1900 <= num <= 2100 and num.is_integer()):
            continue
        matched = any(abs(num - g) <= max(1.0, abs(g) * 0.02) for g in all_allowed)
        if not matched:
            mismatches.append(raw_tok)

    # Only flag gross contradiction when >= 2 large ungrounded figures (or the sole large figure) disagree
    if mismatches and len(cited_tokens) > 0:
        large_cited = [
            t
            for t in cited_tokens
            if abs(float(t.replace(",", ""))) > 12
            and not (
                1900 <= float(t.replace(",", "")) <= 2100 and float(t.replace(",", "")).is_integer()
            )
        ]
        if large_cited and len(mismatches) == len(large_cited):
            return False, mismatches
    return True, []
