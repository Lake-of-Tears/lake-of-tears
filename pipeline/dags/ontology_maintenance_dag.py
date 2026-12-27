"""Nightly Semantic Ontology maintenance: deterministic data profiling + opt-in auto-compilation.

Follows the same internal-API pattern as ``iceberg_maintenance_dag.py``:
1. Queries ``GET /api/internal/ontology/catalogs`` with ``X-Internal-Secret``.
2. Runs ``POST /api/internal/ontology/catalogs/{id}/profile`` sequentially for every catalog
   where ``profiling_enabled == True`` (respecting backend RSS & timeout caps).
3. Optionally runs ``POST /api/internal/ontology/catalogs/{id}/compile`` only for catalogs
   where ``auto_compile_enabled == True`` (opt-in, never overwrites certified items).
"""

from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

BACKEND_URL = os.getenv("BACKEND_URL", "http://lake-of-tears-backend:8000")
INTERNAL_PREFIX = "/api/internal/ontology"
ONTOLOGY_PROFILE_SCHEDULE = os.getenv("ONTOLOGY_PROFILE_SCHEDULE", "0 3 * * *")
LIST_TIMEOUT_SECONDS = 60
PROFILE_TIMEOUT_SECONDS = 1800
COMPILE_TIMEOUT_SECONDS = 1800

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


class OntologyMaintenanceError(RuntimeError):
    """Raised when the backend refuses or fails an internal ontology maintenance call."""


def _secret() -> str:
    secret = os.getenv("AUTH_SECRET_KEY") or os.getenv("SECRET_KEY")
    if not secret:
        raise OntologyMaintenanceError(
            "AUTH_SECRET_KEY is not set in the Airflow worker; required for internal ontology API."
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
        raise OntologyMaintenanceError(
            f"{method} {path} returned {exc.code}: {detail or exc.reason}"
        ) from exc
    except urllib.error.URLError as exc:
        raise OntologyMaintenanceError(f"backend unreachable at {url}: {exc.reason}") from exc


def select_catalogs(
    catalogs: list[dict[str, Any]],
    workspace: str | None = None,
) -> list[dict[str, Any]]:
    wanted = (workspace or "").strip().lower()
    return [
        c
        for c in catalogs
        if c.get("profiling_enabled", True)
        and (not wanted or str(c.get("workspace") or "").lower() == wanted)
    ]


def run_ontology_maintenance(**context: Any) -> list[dict[str, Any]]:
    params = (context.get("params") or {}) if context else {}
    dry_run = bool(params.get("dry_run", False))
    workspace = params.get("workspace") or None

    listing = _request("GET", "/catalogs", None, LIST_TIMEOUT_SECONDS)
    catalogs = select_catalogs(listing.get("catalogs") or [], workspace=workspace)
    print(
        f"Ontology maintenance: {len(catalogs)} enabled catalog(s)"
        f"{' in workspace ' + workspace if workspace else ''}{' [dry run]' if dry_run else ''}"
    )

    results: list[dict[str, Any]] = []
    failures: list[str] = []

    for cat in catalogs:
        cid = cat["catalog_id"]
        slug = cat.get("catalog_slug") or cid
        try:
            prof = _request(
                "POST",
                f"/catalogs/{cid}/profile",
                {"dry_run": dry_run},
                PROFILE_TIMEOUT_SECONDS,
            )
            print(
                f"  PROFILE {slug}: {prof.get('tables_profiled', 0)}/{prof.get('tables_total', 0)} "
                f"tables, {prof.get('columns_profiled', 0)} cols, "
                f"{prof.get('pii_columns_redacted', 0)} PII redacted"
            )
            entry: dict[str, Any] = {"catalog": slug, "ok": True, "profile": prof}

            if not dry_run and cat.get("auto_compile_enabled"):
                comp = _request(
                    "POST",
                    f"/catalogs/{cid}/compile",
                    {"include_relationships": True, "sync": True},
                    COMPILE_TIMEOUT_SECONDS,
                )
                print(f"  COMPILE {slug}: status={comp.get('status')}")
                entry["compile"] = comp

            results.append(entry)
        except Exception as exc:
            print(f"  FAIL    {slug}: {exc}")
            failures.append(slug)
            results.append({"catalog": slug, "ok": False, "error": str(exc)})

    if failures:
        raise OntologyMaintenanceError(
            f"{len(failures)} of {len(results)} catalog(s) failed ontology maintenance: "
            + ", ".join(failures)
        )
    return results


with DAG(
    dag_id="ontology_maintenance",
    default_args=default_args,
    description="Nightly deterministic DuckDB column profiling and opt-in ontology auto-compilation",
    schedule_interval=ONTOLOGY_PROFILE_SCHEDULE,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={"dry_run": False, "workspace": ""},
    tags=["ontology", "catalog", "maintenance"],
) as dag:
    PythonOperator(
        task_id="run_ontology_maintenance",
        python_callable=run_ontology_maintenance,
    )
