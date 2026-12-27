"""Phase 3 tests for SQL Guardrails, Ontology-Grounded Genie, MCP Tools & Eval Suite (#628)."""

from __future__ import annotations

import importlib.util
import json
import sys
from datetime import timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

_REPO_ROOT = Path(__file__).resolve().parent.parent
backend_dir = str(_REPO_ROOT / "backend")
if backend_dir not in sys.path:
    sys.path.insert(0, backend_dir)

import ai_service  # noqa: E402
import auth  # noqa: E402
import database  # noqa: E402
from evals.ontology_eval import build_benchmark_environment, run_offline_eval  # noqa: E402
from ontology import guardrails  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "backend_main_ontology_p3", _REPO_ROOT / "backend" / "main.py"
)
backend_main = importlib.util.module_from_spec(_spec)
sys.modules["backend_main_ontology_p3"] = backend_main
_spec.loader.exec_module(backend_main)

client = TestClient(backend_main.app)


def test_offline_ontology_eval_suite_passes_100_percent():
    report = run_offline_eval()
    assert report["total"] >= 8
    failed = [c for c in report["checks"] if not c["passed"]]
    assert failed == [], f"Failed offline eval checks: {failed}"
    assert report["pass_rate"] == 1.0


def test_genie_auto_repairs_fanout_and_empty_filter(tmp_path, monkeypatch):
    env = build_benchmark_environment(tmp_path)
    db = env["db"]
    ws = env["ws"]
    owner = env["owner"]
    catalogs = ai_service.get_workspace_catalogs_from_db(db, ws.id, user_id=owner.id)

    # Verify TOON ontology context is injected into prompt context
    ctx_str = ai_service.build_schema_prompt_context(catalogs, question="paper cost")
    assert "Certified Catalog Ontology" in ctx_str
    assert "Paper & Packaging" in ctx_str
    assert "cogs_covered = true" in ctx_str
    assert "legacy_pos_sales" in ctx_str

    # 1. Genie bounces back ONCE on 1:N join-fanout and executes repaired CTE query
    calls: list[str] = []

    def _fake_llm_fanout(prompt, model=None, api_key=None):
        calls.append(prompt)
        if len(calls) == 1:
            # Naive fanout query
            return json.dumps(
                {
                    "sql": (
                        "SELECT SUM(s.net_sales) AS sales, SUM(l.labor_cost) AS labor "
                        "FROM gold.fact_daily_sales s "
                        "JOIN silver.fact_labor_shifts l "
                        "ON s.store_id = l.store_id AND s.business_date = l.business_date"
                    ),
                    "tables_used": ["fact_daily_sales", "fact_labor_shifts"],
                }
            )
        if len(calls) == 2:
            # Repair call triggered by join_fanout hint
            assert "Pre-aggregate" in prompt
            return json.dumps(
                {
                    "fixed_sql": (
                        "WITH labor_daily AS ("
                        "  SELECT store_id, business_date, SUM(labor_cost) AS labor_cost "
                        "  FROM silver.fact_labor_shifts GROUP BY store_id, business_date"
                        ") "
                        "SELECT SUM(s.net_sales) AS sales, SUM(l.labor_cost) AS labor "
                        "FROM gold.fact_daily_sales s "
                        "JOIN labor_daily l "
                        "ON s.store_id = l.store_id AND s.business_date = l.business_date"
                    ),
                    "explanation": "Pre-aggregated labor shifts per day before joining.",
                }
            )
        return "Total net sales are $13,700 and total labor cost is $1,960."

    monkeypatch.setattr(ai_service, "_resolve_api_key", lambda k=None: "test-key")
    monkeypatch.setattr(ai_service, "_call_gemini_text", _fake_llm_fanout)

    res = ai_service.run_genie_chat(
        question="Total net sales and labor cost",
        catalogs=catalogs,
        workspace_slug=ws.slug,
        is_superadmin=True,
    )
    assert res["ok"] is True
    assert res["self_corrected"] is True
    assert res["rows"] == [[13700.0, 1960.0]]
    assert res["warnings"] == []

    # 2. Genie bounces back ONCE on 0-row empty-result filter mismatch ('Paper' -> 'Paper & Packaging')
    calls2: list[str] = []

    def _fake_llm_filter(prompt, model=None, api_key=None):
        calls2.append(prompt)
        if len(calls2) == 1:
            return json.dumps(
                {
                    "sql": "SELECT invoice_id, invoice_amount FROM gold.fact_cogs_invoices WHERE cogs_category = 'Paper'",
                    "tables_used": ["fact_cogs_invoices"],
                }
            )
        if len(calls2) == 2:
            assert "Paper & Packaging" in prompt
            return json.dumps(
                {
                    "fixed_sql": "SELECT invoice_id, invoice_amount FROM gold.fact_cogs_invoices WHERE cogs_category = 'Paper & Packaging'",
                    "explanation": "Corrected category filter value.",
                }
            )
        return "There are 2 Paper & Packaging invoices totaling $280."

    monkeypatch.setattr(ai_service, "_call_gemini_text", _fake_llm_filter)
    res2 = ai_service.run_genie_chat(
        question="Show Paper invoices",
        catalogs=catalogs,
        workspace_slug=ws.slug,
        is_superadmin=True,
    )
    assert res2["ok"] is True
    assert res2["self_corrected"] is True
    assert res2["row_count"] == 2
    db.close()


def test_narrative_number_grounding_check():
    rows = [[13700.0, 1960.0]]
    ok_good, _ = guardrails.check_narrative_number_grounding(
        "Total sales reached $13,700 with labor cost of $1,960 (14.3%).", rows
    )
    assert ok_good is True

    ok_bad, mismatches = guardrails.check_narrative_number_grounding(
        "Total sales reached $999,999 with labor cost of $888,888.", rows
    )
    assert ok_bad is False
    assert len(mismatches) == 2


def test_mcp_ontology_tools_and_acl_isolation(tmp_path):
    env = build_benchmark_environment(tmp_path)
    db = env["db"]
    owner = env["owner"]
    outsider = env["outsider"]

    def _get_db():
        try:
            yield db
        finally:
            pass

    backend_main.app.dependency_overrides[database.get_db] = _get_db
    try:
        owner_sess = auth.create_user_session(db, owner, timedelta(hours=1))
        owner_tok = auth.create_token({"sub": str(owner.id)}, session_id=owner_sess.id)
        h_owner = {"Authorization": f"Bearer {owner_tok}"}

        out_sess = auth.create_user_session(db, outsider, timedelta(hours=1))
        out_tok = auth.create_token({"sub": str(outsider.id)}, session_id=out_sess.id)
        h_out = {"Authorization": f"Bearer {out_tok}"}

        # 1. tools/list exposes all 3 new ontology tools
        r_list = client.post(
            "/api/mcp",
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
            headers=h_owner,
        )
        assert r_list.status_code == 200
        tool_names = {t["name"] for t in r_list.json()["result"]["tools"]}
        assert {
            "get_catalog_ontology",
            "search_semantic_terms",
            "get_join_paths",
            "describe_table",
            "query_datalake_sql",
        }.issubset(tool_names)

        # 2. get_catalog_ontology (TOON)
        r_ont = client.post(
            "/api/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "get_catalog_ontology",
                    "arguments": {"catalog": "eval_retail", "format": "toon"},
                },
            },
            headers=h_owner,
        )
        sc_ont = r_ont.json()["result"]["structuredContent"]
        assert sc_ont["ok"] is True
        assert "ontology_catalog: eval_retail" in sc_ont["toon"]
        assert "Covered Net Sales" in sc_ont["toon"]

        # Outsider gets forbidden on get_catalog_ontology
        r_out = client.post(
            "/api/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "get_catalog_ontology",
                    "arguments": {"catalog": "eval_retail"},
                },
            },
            headers=h_out,
        )
        assert r_out.json()["result"]["isError"] is True
        assert r_out.json()["result"]["structuredContent"]["status_code"] == 403

        # 3. search_semantic_terms
        r_search = client.post(
            "/api/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "search_semantic_terms",
                    "arguments": {"query": "packaging", "catalog": "eval_retail"},
                },
            },
            headers=h_owner,
        )
        sc_search = r_search.json()["result"]["structuredContent"]
        assert sc_search["ok"] is True
        assert sc_search["count"] >= 1
        assert sc_search["results"][0]["slug"] == "paper_cost"

        # 4. get_join_paths
        r_jp = client.post(
            "/api/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "get_join_paths",
                    "arguments": {
                        "catalog": "eval_retail",
                        "tables": ["gold.dim_store", "silver.fact_labor_shifts"],
                    },
                },
            },
            headers=h_owner,
        )
        sc_jp = r_jp.json()["result"]["structuredContent"]
        assert sc_jp["ok"] is True
        assert sc_jp["connected"] is True
        assert len(sc_jp["hops"]) == 2

        # 5. Upgraded describe_table includes grain, primary_keys, distinct_values, metrics, relationships
        r_desc = client.post(
            "/api/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "describe_table",
                    "arguments": {
                        "catalog": "eval_retail",
                        "schema": "gold",
                        "table": "fact_daily_sales",
                    },
                },
            },
            headers=h_owner,
        )
        sc_desc = r_desc.json()["result"]["structuredContent"]
        assert sc_desc["ok"] is True
        assert sc_desc["grain"] == "one row per store_id per business_date"
        assert sc_desc["primary_keys"] == ["store_id", "business_date"]
        assert len(sc_desc["semantic_metrics"]) == 1
        assert len(sc_desc["semantic_relationships"]) == 3

        # 6. Raw SQL via query_datalake_sql NEVER blocks valid SQL, returns rows + warnings
        r_sql = client.post(
            "/api/mcp",
            json={
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "query_datalake_sql",
                    "arguments": {
                        "sql": (
                            "SELECT SUM(s.net_sales), SUM(l.labor_cost) "
                            "FROM gold.fact_daily_sales s "
                            "JOIN silver.fact_labor_shifts l "
                            "ON s.store_id = l.store_id AND s.business_date = l.business_date"
                        )
                    },
                },
            },
            headers=h_owner,
        )
        sc_sql = r_sql.json()["result"]["structuredContent"]
        assert sc_sql["ok"] is True
        assert sc_sql["row_count"] == 1
        assert any(w["code"] == "join_fanout" for w in sc_sql["warnings"])
    finally:
        backend_main.app.dependency_overrides.pop(database.get_db, None)
        db.close()
