"""Repeatable Semantic Ontology Evaluation Suite (#628, #627).

Inspired by NVIDIA/auto-ontology-eval:
- Offline Deterministic Mode (`run_offline_eval()`, runs in CI with zero API keys):
  Verifies 100% pass rate on fuzzy typo suggestions, join-fanout detection (with zero false
  positives on pre-aggregated CTEs), empty-result filter probing, shortest-path join routing,
  deprecated-table warnings, and ACL isolation.
- Opt-In Live Lift Mode (`python tests/evals/ontology_eval.py --live`):
  Runs 16 benchmark analytical questions through `run_genie_chat` without ontology vs. with
  ontology and outputs a structured JSON scorecard comparing execution success, accuracy,
  fanout errors, and retries.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import create_engine
from sqlalchemy.dialects.sqlite.base import SQLiteTypeCompiler
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

SQLiteTypeCompiler.visit_JSONB = SQLiteTypeCompiler.visit_JSON

_REPO_ROOT = Path(__file__).resolve().parents[2]
_BACKEND_DIR = str(_REPO_ROOT / "backend")
if _BACKEND_DIR not in sys.path:
    sys.path.insert(0, _BACKEND_DIR)


def build_benchmark_environment(base_dir: Path) -> dict[str, Any]:
    """Create a realistic multi-table star/snowflake DuckDB + SQLite catalog dataset."""
    from models import (
        Base,
        Catalog,
        CatalogSchema,
        CatalogTable,
        User,
        Workspace,
        WorkspaceMember,
    )
    from ontology import profiler, service

    # 1. Materialize Parquet tables
    pq.write_table(
        pa.table(
            {
                "store_id": ["291", "291", "291", "291"],
                "business_date": ["2026-10-01", "2026-10-02", "2026-10-03", "2026-10-04"],
                "net_sales": [3000.0, 3500.0, 4000.0, 3200.0],
                "cogs_covered": [True, True, True, False],
            }
        ),
        base_dir / "fact_daily_sales.parquet",
    )
    # 1:N labor shifts (3 shifts per business_date -> naive join triples net_sales!)
    pq.write_table(
        pa.table(
            {
                "shift_id": [f"SH-{i}" for i in range(1, 13)],
                "store_id": ["291"] * 12,
                "business_date": [
                    "2026-10-01",
                    "2026-10-01",
                    "2026-10-01",
                    "2026-10-02",
                    "2026-10-02",
                    "2026-10-02",
                    "2026-10-03",
                    "2026-10-03",
                    "2026-10-03",
                    "2026-10-04",
                    "2026-10-04",
                    "2026-10-04",
                ],
                "role_name": ["BOH", "FOH", "BOH"] * 4,
                "labor_cost": [180.0, 140.0, 170.0] * 4,
            }
        ),
        base_dir / "fact_labor_shifts.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "invoice_id": ["INV-1", "INV-2", "INV-3", "INV-4"],
                "store_id": ["291", "291", "291", "291"],
                "business_date": ["2026-10-01", "2026-10-01", "2026-10-02", "2026-10-03"],
                "cogs_category": ["Food", "Paper & Packaging", "Food", "Paper & Packaging"],
                "invoice_amount": [720.0, 130.0, 840.0, 150.0],
            }
        ),
        base_dir / "fact_cogs_invoices.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "store_id": ["291"],
                "store_name": ["TMAD 291 Sheridan"],
                "region": ["Denver"],
            }
        ),
        base_dir / "dim_store.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "store_id": ["291", "291"],
                "business_date": ["2026-10-01", "2026-10-01"],
                "gross_sales": [3000.0, 3000.0],  # double-counted deprecated table!
            }
        ),
        base_dir / "legacy_pos_sales.parquet",
    )

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, autoflush=False)
    db = Session()

    ws = Workspace(id=uuid.uuid4(), name="Eval WS", slug="eval-ws", status="active")
    other_ws = Workspace(id=uuid.uuid4(), name="Foreign WS", slug="foreign-ws", status="active")
    owner = User(id=uuid.uuid4(), email="eval-owner@lake.local", role="user", is_active=True)
    outsider = User(id=uuid.uuid4(), email="eval-outsider@lake.local", role="user", is_active=True)
    db.add_all([ws, other_ws, owner, outsider])
    db.flush()
    db.add_all(
        [
            WorkspaceMember(workspace_id=ws.id, user_id=owner.id, role="admin"),
            WorkspaceMember(workspace_id=other_ws.id, user_id=outsider.id, role="admin"),
        ]
    )

    cat = Catalog(id=uuid.uuid4(), name="Eval Retail", slug="eval_retail", owner_workspace_id=ws.id)
    db.add(cat)
    db.flush()
    gold = CatalogSchema(catalog_id=cat.id, name="gold", slug="gold", tier="gold")
    silver = CatalogSchema(catalog_id=cat.id, name="silver", slug="silver", tier="silver")
    bronze = CatalogSchema(catalog_id=cat.id, name="bronze", slug="bronze", tier="bronze")
    db.add_all([gold, silver, bronze])
    db.flush()

    t_sales = CatalogTable(
        schema_id=gold.id,
        name="fact_daily_sales",
        slug="fact_daily_sales",
        description="Canonical daily store sales",
        s3_path_pattern=str(base_dir / "fact_daily_sales.parquet"),
        column_defs=[
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "business_date", "type": "VARCHAR"},
            {"name": "net_sales", "type": "DOUBLE"},
            {"name": "cogs_covered", "type": "BOOLEAN"},
        ],
    )
    t_labor = CatalogTable(
        schema_id=silver.id,
        name="fact_labor_shifts",
        slug="fact_labor_shifts",
        description="Hourly shift labor punches (multiple shifts per store per day)",
        s3_path_pattern=str(base_dir / "fact_labor_shifts.parquet"),
        column_defs=[
            {"name": "shift_id", "type": "VARCHAR"},
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "business_date", "type": "VARCHAR"},
            {"name": "role_name", "type": "VARCHAR"},
            {"name": "labor_cost", "type": "DOUBLE"},
        ],
    )
    t_cogs = CatalogTable(
        schema_id=gold.id,
        name="fact_cogs_invoices",
        slug="fact_cogs_invoices",
        description="Vendor COGS invoices by category",
        s3_path_pattern=str(base_dir / "fact_cogs_invoices.parquet"),
        column_defs=[
            {"name": "invoice_id", "type": "VARCHAR"},
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "business_date", "type": "VARCHAR"},
            {"name": "cogs_category", "type": "VARCHAR"},
            {"name": "invoice_amount", "type": "DOUBLE"},
        ],
    )
    t_store = CatalogTable(
        schema_id=gold.id,
        name="dim_store",
        slug="dim_store",
        description="Store dimension",
        s3_path_pattern=str(base_dir / "dim_store.parquet"),
        column_defs=[
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "store_name", "type": "VARCHAR"},
            {"name": "region", "type": "VARCHAR"},
        ],
    )
    t_legacy = CatalogTable(
        schema_id=bronze.id,
        name="legacy_pos_sales",
        slug="legacy_pos_sales",
        description="Deprecated raw POS dump with duplicate rows",
        s3_path_pattern=str(base_dir / "legacy_pos_sales.parquet"),
        column_defs=[
            {"name": "store_id", "type": "VARCHAR"},
            {"name": "business_date", "type": "VARCHAR"},
            {"name": "gross_sales", "type": "DOUBLE"},
        ],
    )
    db.add_all([t_sales, t_labor, t_cogs, t_store, t_legacy])
    db.commit()

    # Profile deterministically
    profiler.profile_catalog(db, cat)

    # Seed certified ontology via Ossie import
    service.import_ontology(
        db,
        cat,
        {
            "catalog": "eval_retail",
            "tables": [
                {
                    "schema": "gold",
                    "table": "fact_daily_sales",
                    "grain": "one row per store_id per business_date",
                    "primary_keys": ["store_id", "business_date"],
                    "priority": 1,
                    "business_rules": [
                        "Filter cogs_covered = true for COGS percentage calculations"
                    ],
                    "certification_status": "certified",
                },
                {
                    "schema": "bronze",
                    "table": "legacy_pos_sales",
                    "deprecated": True,
                    "use_instead": "gold.fact_daily_sales",
                    "priority": 3,
                    "certification_status": "certified",
                },
            ],
            "terms": [
                {
                    "name": "Paper Cost",
                    "description": "Packaging and paper supplies spend",
                    "synonyms": ["packaging", "paper_cogs"],
                    "certification_status": "certified",
                    "mappings": [{"table": "gold.fact_cogs_invoices", "column": "cogs_category"}],
                }
            ],
            "relationships": [
                {
                    "left_table": "gold.fact_daily_sales",
                    "right_table": "silver.fact_labor_shifts",
                    "join_keys": [
                        {"left_column": "store_id", "right_column": "store_id"},
                        {"left_column": "business_date", "right_column": "business_date"},
                    ],
                    "cardinality": "1:N",
                    "verified_by_data": True,
                    "certification_status": "certified",
                },
                {
                    "left_table": "gold.fact_daily_sales",
                    "right_table": "gold.dim_store",
                    "join_keys": [{"left_column": "store_id", "right_column": "store_id"}],
                    "cardinality": "N:1",
                    "verified_by_data": True,
                    "certification_status": "certified",
                },
                {
                    "left_table": "gold.fact_daily_sales",
                    "right_table": "gold.fact_cogs_invoices",
                    "join_keys": [
                        {"left_column": "store_id", "right_column": "store_id"},
                        {"left_column": "business_date", "right_column": "business_date"},
                    ],
                    "cardinality": "1:N",
                    "verified_by_data": True,
                    "certification_status": "certified",
                },
            ],
            "metrics": [
                {
                    "name": "Covered Net Sales",
                    "description": "Total net sales on COGS-covered days",
                    "base_table": "gold.fact_daily_sales",
                    "sql_expression": "SUM(net_sales)",
                    "required_filters": ["cogs_covered = true"],
                    "unit": "USD",
                    "certification_status": "certified",
                }
            ],
        },
        fmt="json",
        managed_by="ui",
        user_id=owner.id,
    )

    return {
        "db": db,
        "ws": ws,
        "other_ws": other_ws,
        "owner": owner,
        "outsider": outsider,
        "cat": cat,
    }


def run_offline_eval() -> dict[str, Any]:
    """Run deterministic offline checks (zero LLM calls, CI-safe)."""
    import ai_service
    from catalog_acl import caller_access
    from ontology import guardrails, service

    checks: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory(prefix="lot_ont_eval_") as tmp:
        env = build_benchmark_environment(Path(tmp))
        db = env["db"]
        ws = env["ws"]
        cat = env["cat"]
        owner = env["owner"]
        outsider = env["outsider"]

        catalogs = ai_service.get_workspace_catalogs_from_db(db, ws.id, user_id=owner.id)
        schema_index = guardrails.build_schema_index(catalogs)

        # 1. Fuzzy column typo suggestion
        val_typo = guardrails.validate_sql_against_catalog(
            "SELECT SUM(net_salez) FROM gold.fact_daily_sales", schema_index
        )
        ok_typo = not val_typo["ok"] and any(
            "net_sales" in (e.get("suggestions") or []) for e in val_typo["errors"]
        )
        checks.append(
            {"name": "fuzzy_column_typo", "passed": ok_typo, "detail": val_typo["errors"]}
        )

        # 2. Join-fanout detection on naive 1:N join
        fanout_naive = guardrails.detect_join_fanout(
            "SELECT s.business_date, SUM(s.net_sales), SUM(l.labor_cost) "
            "FROM gold.fact_daily_sales s "
            "JOIN silver.fact_labor_shifts l ON s.store_id = l.store_id AND s.business_date = l.business_date "
            "GROUP BY s.business_date",
            schema_index,
        )
        ok_fanout = len(fanout_naive) == 1 and fanout_naive[0]["code"] == "join_fanout"
        checks.append({"name": "join_fanout_detected", "passed": ok_fanout, "detail": fanout_naive})

        # 3. Zero false positives on pre-aggregated CTE join
        fanout_cte = guardrails.detect_join_fanout(
            "WITH labor_daily AS ("
            "  SELECT store_id, business_date, SUM(labor_cost) AS labor_cost "
            "  FROM silver.fact_labor_shifts GROUP BY store_id, business_date"
            ") "
            "SELECT SUM(s.net_sales), SUM(l.labor_cost) "
            "FROM gold.fact_daily_sales s "
            "JOIN labor_daily l ON s.store_id = l.store_id AND s.business_date = l.business_date",
            schema_index,
        )
        ok_cte = len(fanout_cte) == 0
        checks.append(
            {"name": "preaggregated_cte_no_false_positive", "passed": ok_cte, "detail": fanout_cte}
        )

        # 4. Zero false positives on COUNT(DISTINCT ...)
        fanout_cd = guardrails.detect_join_fanout(
            "SELECT COUNT(DISTINCT s.business_date) FROM gold.fact_daily_sales s "
            "JOIN silver.fact_labor_shifts l ON s.store_id = l.store_id",
            schema_index,
        )
        checks.append(
            {
                "name": "count_distinct_no_false_positive",
                "passed": len(fanout_cd) == 0,
                "detail": fanout_cd,
            }
        )

        # 5. Empty-result filter probe ('Paper' -> ['Food', 'Paper & Packaging'])
        exec_zero = ai_service.execute_sql_query(
            "SELECT * FROM gold.fact_cogs_invoices WHERE cogs_category = 'Paper'",
            catalogs=catalogs,
            read_only=True,
            workspace_slug=ws.slug,
            is_superadmin=True,
        )
        hints = exec_zero.get("filter_hints") or []
        ok_probe = (
            exec_zero["ok"]
            and exec_zero["row_count"] == 0
            and len(hints) == 1
            and "Paper & Packaging" in hints[0]["available_values"]
            and "Paper & Packaging" in hints[0]["closest_matches"]
        )
        checks.append({"name": "empty_result_filter_probe", "passed": ok_probe, "detail": hints})

        # 6. Deprecated table warning (non-blocking in raw SQL)
        exec_dep = ai_service.execute_sql_query(
            "SELECT * FROM bronze.legacy_pos_sales",
            catalogs=catalogs,
            read_only=True,
            workspace_slug=ws.slug,
            is_superadmin=True,
        )
        ok_dep = (
            exec_dep["ok"]
            and exec_dep["row_count"] == 2
            and any(w.get("code") == "deprecated_table" for w in (exec_dep.get("warnings") or []))
        )
        checks.append(
            {
                "name": "deprecated_table_nonblocking_warning",
                "passed": ok_dep,
                "detail": exec_dep.get("warnings"),
            }
        )

        # 7. Shortest-path join routing across 2 hops (dim_store -> fact_daily_sales -> fact_labor_shifts)
        jp = service.find_join_path(db, cat, ["gold.dim_store", "silver.fact_labor_shifts"])
        ok_jp = jp["connected"] and len(jp["hops"]) == 2 and len(jp["join_clauses"]) == 2
        checks.append({"name": "shortest_join_path_routing", "passed": ok_jp, "detail": jp})

        # 8. ACL isolation: outsider has no access to eval_retail
        ok_acl = caller_access(db, cat, outsider, env["other_ws"]) is None
        checks.append({"name": "acl_isolation", "passed": ok_acl, "detail": None})

        db.close()

    passed = sum(1 for c in checks if c["passed"])
    total = len(checks)
    return {
        "mode": "offline",
        "passed": passed,
        "total": total,
        "pass_rate": round(passed / total, 4) if total else 0.0,
        "checks": checks,
    }


LIVE_BENCHMARK_QUESTIONS: list[dict[str, Any]] = [
    {"id": "q1", "question": "What are total covered net sales?", "expected": 10500.0},
    {
        "id": "q2",
        "question": "Compare daily net sales and total labor cost by business date without double counting sales.",
        "expected": 13700.0,
    },
    {
        "id": "q3",
        "question": "How much did we spend on Paper packaging invoices?",
        "expected": 280.0,
    },
    {"id": "q4", "question": "What is the total Food COGS spend?", "expected": 1560.0},
    {"id": "q5", "question": "Show total net sales by store name.", "expected": 13700.0},
    {"id": "q6", "question": "What is the labor cost for BOH shifts?", "expected": 1400.0},
    {"id": "q7", "question": "What is the labor cost for FOH shifts?", "expected": 560.0},
    {
        "id": "q8",
        "question": "List net sales on 2026-10-01 using the canonical non-deprecated sales table.",
        "expected": 3000.0,
    },
    {
        "id": "q9",
        "question": "How many total shifts were worked across all days?",
        "expected": 12.0,
    },
    {
        "id": "q10",
        "question": "What is the average daily net sales across all business dates?",
        "expected": 3425.0,
    },
    {
        "id": "q11",
        "question": "What is total COGS spend (Food plus Paper & Packaging)?",
        "expected": 1840.0,
    },
    {"id": "q12", "question": "What is total sales for the Denver region?", "expected": 13700.0},
    {"id": "q13", "question": "How many days have cogs_covered = true?", "expected": 3.0},
    {"id": "q14", "question": "What is total labor cost across all shifts?", "expected": 1960.0},
    {"id": "q15", "question": "What is the highest single day net sales?", "expected": 4000.0},
    {
        "id": "q16",
        "question": "Show net sales and total COGS invoice amount on 2026-10-01 without fanout.",
        "expected": 3000.0,
    },
]


def _result_matches_expected(rows: list[list[Any]], expected: float) -> bool:
    for row in rows:
        for cell in row:
            if isinstance(cell, int | float) and not isinstance(cell, bool):
                if abs(float(cell) - expected) <= max(1.0, abs(expected) * 0.01):
                    return True
    return False


def run_live_eval() -> dict[str, Any]:
    """Run 16 benchmark questions through `run_genie_chat` without ontology vs. with ontology."""
    import ai_service

    with tempfile.TemporaryDirectory(prefix="lot_ont_live_") as tmp:
        env = build_benchmark_environment(Path(tmp))
        db = env["db"]
        ws = env["ws"]
        owner = env["owner"]

        catalogs_with = ai_service.get_workspace_catalogs_from_db(db, ws.id, user_id=owner.id)
        catalogs_without = [{k: v for k, v in c.items() if k != "ontology"} for c in catalogs_with]

        def _eval_arm(arm_name: str, cats: list[dict[str, Any]]) -> dict[str, Any]:
            exec_ok = 0
            exact_ok = 0
            fanout_errs = 0
            retries = 0
            per_q: list[dict[str, Any]] = []
            for item in LIVE_BENCHMARK_QUESTIONS:
                res = ai_service.run_genie_chat(
                    question=item["question"],
                    mode="genie",
                    catalogs=cats,
                    workspace_slug=ws.slug,
                    is_superadmin=True,
                )
                ok = bool(res.get("ok") and not res.get("error"))
                matched = ok and _result_matches_expected(res.get("rows") or [], item["expected"])
                has_fanout = any(
                    w.get("code") == "join_fanout" for w in (res.get("warnings") or [])
                )
                if ok:
                    exec_ok += 1
                if matched:
                    exact_ok += 1
                if has_fanout:
                    fanout_errs += 1
                if res.get("self_corrected"):
                    retries += 1
                per_q.append(
                    {
                        "id": item["id"],
                        "ok": ok,
                        "exact_match": matched,
                        "fanout_warning": has_fanout,
                        "self_corrected": bool(res.get("self_corrected")),
                        "sql": res.get("sql"),
                    }
                )
            n = len(LIVE_BENCHMARK_QUESTIONS)
            return {
                "arm": arm_name,
                "questions": n,
                "sql_exec_success_rate": round(exec_ok / n, 4),
                "exact_accuracy": round(exact_ok / n, 4),
                "fanout_error_rate": round(fanout_errs / n, 4),
                "self_correction_count": retries,
                "details": per_q,
            }

        baseline = _eval_arm("without_ontology", catalogs_without)
        with_ont = _eval_arm("with_ontology", catalogs_with)
        db.close()

    return {
        "mode": "live",
        "baseline": baseline,
        "with_ontology": with_ont,
        "lift": {
            "sql_exec_success_delta": round(
                with_ont["sql_exec_success_rate"] - baseline["sql_exec_success_rate"], 4
            ),
            "exact_accuracy_delta": round(
                with_ont["exact_accuracy"] - baseline["exact_accuracy"], 4
            ),
            "fanout_error_delta": round(
                with_ont["fanout_error_rate"] - baseline["fanout_error_rate"], 4
            ),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Lake of Tears Semantic Ontology Eval Suite")
    parser.add_argument(
        "--live",
        action="store_true",
        help="Run live before/after Genie benchmark using configured AI provider",
    )
    args = parser.parse_args()
    report = run_live_eval() if args.live else run_offline_eval()
    print(json.dumps(report, indent=2, default=str))
    if not args.live and report["passed"] != report["total"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
