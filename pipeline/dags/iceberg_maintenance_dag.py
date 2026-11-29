"""Nightly maintenance for Iceberg tables: compaction, snapshot expiry and orphan cleanup.

The work itself lives in the backend (``iceberg_maintenance.run_table_maintenance``) so that it
honours each table's policy and runs with catalog credentials. This DAG only schedules it: it asks
the backend for every Iceberg table, then triggers one maintenance run per table through the
internal API. A failing table never stops the others; the run fails at the end with a per-table
error list so it is visible in Airflow.
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

BACKEND_URL = os.getenv("BACKEND_URL", "http://lake-of-tears-backend:8000")
INTERNAL_PREFIX = "/api/internal/iceberg/maintenance"
DEFAULT_MAX_PARALLEL = 4
# Compaction rewrites data files, so a single table can legitimately take a long time.
RUN_TIMEOUT_SECONDS = 3600
LIST_TIMEOUT_SECONDS = 60
RUN_ATTEMPTS = 3
RETRY_BACKOFF_SECONDS = 5.0

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


class MaintenanceError(RuntimeError):
    """The backend refused or failed an internal maintenance request."""


def _secret() -> str:
    secret = os.getenv("AUTH_SECRET_KEY") or os.getenv("SECRET_KEY")
    if not secret:
        raise MaintenanceError(
            "AUTH_SECRET_KEY is not set in the Airflow worker; it is required to call the "
            "backend internal maintenance API."
        )
    return secret


def _request(method: str, path: str, body: dict[str, Any] | None, timeout: int) -> dict[str, Any]:
    url = f"{BACKEND_URL.rstrip('/')}{INTERNAL_PREFIX}{path}"
    req = urllib.request.Request(  # noqa: S310 - fixed internal backend URL
        url,
        method=method,
        data=json.dumps(body).encode("utf-8") if body is not None else None,
        headers={"Content-Type": "application/json", "X-Internal-Secret": _secret()},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # nosec B310  # noqa: S310
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            detail = json.loads(exc.read().decode("utf-8")).get("detail", "")
        except Exception:
            detail = ""
        raise MaintenanceError(
            f"{method} {path} returned {exc.code}: {detail or exc.reason}"
        ) from exc
    except urllib.error.URLError as exc:
        raise MaintenanceError(f"backend unreachable at {url}: {exc.reason}") from exc


def select_tables(
    tables: list[dict[str, Any]], workspace: str | None = None
) -> list[dict[str, Any]]:
    """Keep only tables whose policy is enabled, optionally limited to one workspace slug."""
    wanted = (workspace or "").strip().lower()
    return [
        t
        for t in tables
        if t.get("enabled", True)
        and (not wanted or str(t.get("workspace") or "").lower() == wanted)
    ]


def summarize_report(report: dict[str, Any]) -> dict[str, Any]:
    """Flatten one table's maintenance report into the numbers worth logging."""
    steps = report.get("steps") or {}
    compact = steps.get("compact") or {}
    expire = steps.get("expire_snapshots") or {}
    orphans = steps.get("remove_orphan_files") or {}
    return {
        "status": report.get("status", "ok"),
        "files_before": compact.get("files_before", 0),
        "files_rewritten": compact.get("files_rewritten", 0),
        "bytes_before": compact.get("bytes_before", 0),
        "snapshots_expired": expire.get("snapshots_expired", 0),
        "orphan_files": orphans.get("orphan_files", 0),
        "files_deleted": expire.get("files_deleted", 0) + orphans.get("files_deleted", 0),
        "step_errors": {
            n: s["error"] for n, s in steps.items() if isinstance(s, dict) and "error" in s
        },
    }


def maintain_table(table: dict[str, Any], dry_run: bool = False, sleep=None) -> dict[str, Any]:
    """Run maintenance for one table, retrying transient failures. Never raises."""
    import time

    pause = sleep or time.sleep
    label = ".".join(str(table.get(k) or "?") for k in ("workspace", "catalog", "schema", "table"))
    last_error = ""
    for attempt in range(1, RUN_ATTEMPTS + 1):
        try:
            report = _request(
                "POST",
                f"/tables/{table['table_id']}/run",
                {"dry_run": dry_run},
                RUN_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            last_error = str(exc)
            if attempt < RUN_ATTEMPTS:
                pause(RETRY_BACKOFF_SECONDS * attempt)
            continue
        summary = summarize_report(report)
        # The backend answers 200 even when a step failed; surface that as a failure.
        failed = summary["status"] == "error"
        return {
            "table": label,
            "ok": not failed,
            "skipped": summary["status"] == "skipped",
            "error": "; ".join(f"{k}: {v}" for k, v in summary["step_errors"].items()) or None,
            **summary,
        }
    return {"table": label, "ok": False, "skipped": False, "error": last_error}


def run_iceberg_maintenance(**context: Any) -> list[dict[str, Any]]:
    params = (context.get("params") or {}) if context else {}
    dry_run = bool(params.get("dry_run", False))
    workspace = params.get("workspace") or None
    max_parallel = max(1, int(params.get("max_parallel") or DEFAULT_MAX_PARALLEL))

    listing = _request("GET", "/tables", None, LIST_TIMEOUT_SECONDS)
    tables = select_tables(listing.get("tables") or [], workspace)
    print(
        f"Iceberg maintenance: {len(tables)} enabled table(s)"
        f"{' in workspace ' + workspace if workspace else ''}{' [dry run]' if dry_run else ''}"
    )

    with ThreadPoolExecutor(max_workers=max_parallel) as pool:
        results = list(pool.map(lambda t: maintain_table(t, dry_run=dry_run), tables))

    for r in results:
        if r["ok"]:
            print(
                f"  OK   {r['table']}: files {r.get('files_before', 0)} -> "
                f"rewrote {r.get('files_rewritten', 0)}, expired {r.get('snapshots_expired', 0)} "
                f"snapshot(s), removed {r.get('files_deleted', 0)} file(s)"
            )
        else:
            print(f"  FAIL {r['table']}: {r.get('error')}")

    failures = [r for r in results if not r["ok"]]
    if failures:
        names = ", ".join(r["table"] for r in failures)
        raise MaintenanceError(f"{len(failures)} of {len(results)} table(s) failed: {names}")
    return results


with DAG(
    dag_id="iceberg_table_maintenance",
    default_args=default_args,
    description="Nightly Iceberg maintenance: compact small files, expire snapshots, clean orphans",
    schedule_interval="0 3 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"dry_run": False, "workspace": "", "max_parallel": DEFAULT_MAX_PARALLEL},
    tags=["iceberg", "maintenance"],
) as dag:
    PythonOperator(
        task_id="run_iceberg_maintenance",
        python_callable=run_iceberg_maintenance,
    )
