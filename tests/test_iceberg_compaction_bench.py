"""Smoke test for scripts/bench_iceberg_compaction.py (#592): ~20 files, in-process catalog."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import auth
from iceberg_testkit import client, iceberg_env  # noqa: F401

_PATH = Path(__file__).parents[1] / "scripts" / "bench_iceberg_compaction.py"
_spec = importlib.util.spec_from_file_location("bench_iceberg_compaction", _PATH)
bench = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bench)

IDENT = ("main_lake", "bronze", "bench_tbl")


def _internal_compactor():
    """Compact through the same internal endpoints the nightly DAG uses."""
    headers = {"X-Internal-Secret": auth.SECRET_KEY}

    def compact():
        tables = client.get("/api/internal/iceberg/maintenance/tables", headers=headers).json()
        entry = next(t for t in tables["tables"] if t["table"] == IDENT[2])
        resp = client.post(
            f"/api/internal/iceberg/maintenance/tables/{entry['table_id']}/run",
            headers=headers,
            json={"dry_run": False},
        )
        assert resp.status_code == 200, resp.text
        return resp.json()["steps"]["compact"]

    return compact


def test_benchmark_smoke_shows_fewer_files_and_requests_after_compaction(env):
    rest = env["rest"](env["writer"])
    report = bench.run_benchmark(
        rest, IDENT, _internal_compactor(), files=20, rows_per_file=50, repeats=2
    )
    before, after, summary = report["before"], report["after"], report["summary"]

    assert before["data_files"] >= 20
    assert after["data_files"] < before["data_files"]
    assert summary["files_reduction_pct"] > 0
    assert summary["rows_preserved"] is True
    assert after["full_scan"]["file_opens_per_scan"] < before["full_scan"]["file_opens_per_scan"]
    assert summary["full_scan_requests_reduction_pct"] > 0
    assert report["compaction"]["files_rewritten"] >= 1


def test_report_renders_markdown_and_is_json_serializable(env):
    rest = env["rest"](env["writer"])
    report = bench.run_benchmark(
        rest, IDENT, _internal_compactor(), files=20, rows_per_file=20, repeats=1
    )
    json.dumps(report)
    md = bench.render_markdown(report)
    assert "| Data files |" in md
    assert "File opens" in md
    assert "Rows preserved: **True**" in md
