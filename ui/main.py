import asyncio
import json
import logging
import math
import os
import re
import time
import urllib.parse
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import jwt
import websockets
from dotenv import load_dotenv
from fastapi import (
    FastAPI,
    File,
    Form,
    HTTPException,
    Query,
    Request,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.responses import (
    HTMLResponse,
    JSONResponse,
    RedirectResponse,
    Response,
    StreamingResponse,
)
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.concurrency import run_in_threadpool
from starlette.middleware.base import BaseHTTPMiddleware

try:
    from ui import (
        ai_gateway_client,
        duckdb_ai,
        duckdb_pool,
        ingest_service,
        notebook_proxy,
        sql_guardrails,
        table_scan,
    )
except ImportError:
    import ai_gateway_client
    import duckdb_ai
    import duckdb_pool
    import ingest_service
    import notebook_proxy
    import sql_guardrails
    import table_scan

try:
    from pipeline.shared.connector_registry import registry as connector_registry
except ImportError:
    try:
        from ui.connector_registry import registry as connector_registry
    except ImportError:
        try:
            from connector_registry import registry as connector_registry
        except ImportError:
            import sys

            sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
            from pipeline.shared.connector_registry import registry as connector_registry

try:
    from pipeline.shared.toon_catalog import toon_to_table_spec
except ImportError:
    try:
        from toon_catalog import toon_to_table_spec
    except ImportError:
        from ui.toon_catalog import toon_to_table_spec

logger = logging.getLogger("lake.ui")

_env_path = Path(__file__).parent.parent / ".env"
load_dotenv(_env_path)

AUTH_SECRET_KEY = os.getenv("AUTH_SECRET_KEY", "dev-secret-please-change-in-production")
AUTH_ENABLED = os.getenv("AUTH_ENABLED", "true").lower() == "true"
AUTH_REGISTRATION_ENABLED = os.getenv("AUTH_REGISTRATION_ENABLED", "true").lower() not in (
    "false",
    "0",
    "no",
    "off",
)
BACKEND_URL = os.getenv("BACKEND_URL", "http://backend:8000")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "datalake")
SUPERSET_URL = os.getenv("SUPERSET_URL", "http://localhost:8088")
JUPYTER_TOKEN = os.getenv("JUPYTER_TOKEN", "")

app = FastAPI(title="Lake of Tears")
templates = Jinja2Templates(directory=Path(__file__).parent / "templates")
_SCHEMA_TIER_ORDER = {"bronze": 1, "silver": 2, "gold": 3}


def _safe_identifier(name: str | None) -> str:
    slug = re.sub(r"[^A-Za-z0-9_]", "_", (name or "").strip())
    if not slug or slug[0].isdigit():
        slug = f"t_{slug}"
    return slug


def _sort_schemas(schemas: Any) -> list[dict[str, Any]]:
    if not isinstance(schemas, list):
        return []

    def _key(s: Any) -> tuple[int, str]:
        tier = (
            getattr(s, "tier", None)
            or (s.get("tier") if isinstance(s, dict) else None)
            or getattr(s, "slug", None)
            or (s.get("slug") if isinstance(s, dict) else None)
            or ""
        ).lower()
        name = (
            getattr(s, "name", None)
            or (s.get("name") if isinstance(s, dict) else None)
            or getattr(s, "slug", None)
            or (s.get("slug") if isinstance(s, dict) else None)
            or ""
        ).lower()
        return (_SCHEMA_TIER_ORDER.get(tier, 99), name)

    return sorted(schemas, key=_key)


# Catalog slugs use hyphens but the DuckDB views use underscores; templates show the SQL name.
templates.env.filters["sql_ident"] = duckdb_ai._safe_identifier
templates.env.filters["sort_schemas"] = _sort_schemas
app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")

_PUBLIC_PREFIXES = (
    "/login",
    "/logout",
    "/api/",
    "/v1/",
    "/health",
    "/static/",
    "/favicon.ico",
    "/workspace/search",
    "/catalog/preview",
)
_WORKSPACE_COOKIE = "lake_workspace_id"

_SESSION_CONFIG_CACHE: dict | None = None
_SESSION_CONFIG_FETCHED_AT: float = 0.0
_SESSION_CONFIG_TTL = 60.0  # seconds


def _get_gemini_default_model() -> str:
    """Chat model of the active AI provider (from the backend gateway), else the built-in default."""
    return ai_gateway_client.chat_model() or duckdb_ai.DEFAULT_GEMINI_MODEL


duckdb_ai.set_default_model_provider(_get_gemini_default_model)


def _get_ai_access() -> str:
    """Non-empty when an AI provider is configured in the Admin Panel, else an empty string.

    The UI holds no credentials: requests go through the backend AI gateway, so this is only an
    availability check (the value is a placeholder, never a key).
    """
    return "gateway" if ai_gateway_client.is_configured() else ""


def _ai_client(api_key: str | None = None) -> ai_gateway_client.GatewayClient:
    return ai_gateway_client.GatewayClient()


def _get_session_config() -> dict:
    global _SESSION_CONFIG_CACHE, _SESSION_CONFIG_FETCHED_AT
    now = time.monotonic()
    if (
        _SESSION_CONFIG_CACHE is not None
        and isinstance(_SESSION_CONFIG_CACHE, dict)
        and now - _SESSION_CONFIG_FETCHED_AT < _SESSION_CONFIG_TTL
    ):
        return _SESSION_CONFIG_CACHE
    try:
        with httpx.Client(timeout=3) as client:
            resp = client.get(f"{BACKEND_URL}/api/admin/settings/public")
        if resp.status_code == 200:
            data = resp.json()
            if isinstance(data, dict) and not hasattr(data, "_mock_name"):
                _SESSION_CONFIG_CACHE = data
                _SESSION_CONFIG_FETCHED_AT = now
                return _SESSION_CONFIG_CACHE
    except Exception:
        pass
    return {"session_inactivity_timeout_minutes": 60, "session_max_hours": 24}


def _invalidate_session_config_cache() -> None:
    global _SESSION_CONFIG_CACHE, _SESSION_CONFIG_FETCHED_AT
    _SESSION_CONFIG_CACHE = None
    _SESSION_CONFIG_FETCHED_AT = 0.0


def _fetch_workspaces(token: str) -> list[dict] | None:
    try:
        with httpx.Client(timeout=3) as client:
            resp = client.get(
                f"{BACKEND_URL}/api/workspaces",
                headers={"Authorization": f"Bearer {token}"},
            )
        if resp.status_code == 200:
            return resp.json()
        if resp.status_code == 401:
            return None
    except Exception:
        pass
    return []


class AuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        # Defaults
        request.state.user = None
        request.state.workspace = None
        request.state.workspaces = []
        request.state.has_shared_access = False
        request.state.session_config = {
            "session_inactivity_timeout_minutes": 60,
            "session_max_hours": 24,
        }

        if not AUTH_ENABLED:
            return await call_next(request)

        path = request.url.path
        is_public = any(path == p or path.startswith(p) for p in _PUBLIC_PREFIXES)

        token = request.cookies.get("lake_token")
        if not token:
            if is_public:
                return await call_next(request)
            return RedirectResponse(url=f"/login?next={request.url}", status_code=302)

        try:
            payload = jwt.decode(token, AUTH_SECRET_KEY, algorithms=["HS256"])
            request.state.user = payload
        except jwt.ExpiredSignatureError:
            if is_public:
                return await call_next(request)
            return RedirectResponse(url="/login?error=expired", status_code=302)
        except jwt.InvalidTokenError:
            if is_public:
                return await call_next(request)
            return RedirectResponse(url="/login?error=invalid", status_code=302)

        # Inject session config for the idle-timeout JS in base.html
        import asyncio

        loop = asyncio.get_event_loop()
        session_cfg = await loop.run_in_executor(None, _get_session_config)
        workspaces = await loop.run_in_executor(None, _fetch_workspaces, token)
        if workspaces is None:
            if is_public:
                return await call_next(request)
            resp = RedirectResponse(url="/login?reason=session_expired", status_code=302)
            resp.delete_cookie("lake_token")
            resp.delete_cookie(_WORKSPACE_COOKIE)
            return resp

        request.state.session_config = session_cfg
        request.state.workspaces = workspaces

        active_id = request.cookies.get(_WORKSPACE_COOKIE, "")
        active = next((w for w in workspaces if str(w["id"]) == active_id), None)
        if not active and workspaces:
            active = workspaces[0]
        request.state.workspace = active
        request.state.has_shared_access = bool(
            any(w.get("is_shared") for w in workspaces)
            or (active and active.get("has_shared_catalogs"))
        )

        response = await call_next(request)
        if active and (not active_id or active_id != str(active["id"])):
            response.set_cookie(
                _WORKSPACE_COOKIE,
                str(active["id"]),
                max_age=30 * 24 * 3600,
                samesite="lax",
            )
        return response


app.add_middleware(AuthMiddleware)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _s3_client():
    from botocore.config import Config

    clean_endpoint, use_ssl = duckdb_pool.parse_s3_endpoint_and_ssl(MINIO_ENDPOINT)
    scheme = "https" if use_ssl else "http"
    return boto3.client(
        "s3",
        endpoint_url=f"{scheme}://{clean_endpoint}",
        aws_access_key_id=MINIO_ACCESS_KEY or "minioadmin",
        aws_secret_access_key=MINIO_SECRET_KEY or "minioadmin",
        region_name=os.getenv("AWS_REGION", os.getenv("MINIO_REGION", "us-east-1")),
        config=Config(connect_timeout=2, read_timeout=3, retries={"max_attempts": 1}),
    )


def _human_size(num_bytes: int) -> str:
    if num_bytes == 0:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB"]
    exp = min(int(math.log(num_bytes, 1024)), len(units) - 1)
    return f"{num_bytes / (1024**exp):.1f} {units[exp]}"


def _fetch_bucket_stats(request: Request, workspace_slug: str | None) -> dict[str, Any]:
    """Workspace storage stats from the backend's cached summary (never scans S3 here)."""
    token = _get_request_token(request)
    ws = getattr(request.state, "workspace", None) or {}
    data = _backend_get(
        "/api/v1/storage/stats",
        token or "",
        workspace_id=str(ws["id"]) if ws.get("id") else None,
        workspace_slug=workspace_slug,
    )
    if isinstance(data, dict):
        return data
    return {"ok": False, "error": "Storage stats unavailable", "sources": []}


def _get_catalog_data() -> dict[str, Any]:
    try:
        s3 = _s3_client()
        paginator = s3.get_paginator("list_objects_v2")
        groups: dict[str, dict] = {}

        for page in paginator.paginate(Bucket=MINIO_BUCKET):
            for obj in page.get("Contents", []):
                key: str = obj["Key"]
                parts = key.split("/")
                group_key = f"{parts[0]}/{parts[1]}" if len(parts) >= 2 else parts[0]

                if group_key not in groups:
                    groups[group_key] = {
                        "prefix": group_key,
                        "objects": 0,
                        "size": 0,
                        "last_modified": None,
                    }
                groups[group_key]["objects"] += 1
                groups[group_key]["size"] += obj["Size"]
                lm = obj["LastModified"]
                if (
                    groups[group_key]["last_modified"] is None
                    or lm > groups[group_key]["last_modified"]
                ):
                    groups[group_key]["last_modified"] = lm

        rows = []
        for g in sorted(groups.values(), key=lambda x: x["prefix"]):
            lm = g["last_modified"]
            rows.append(
                {
                    "prefix": g["prefix"],
                    "objects": g["objects"],
                    "size": _human_size(g["size"]),
                    "last_modified": lm.strftime("%Y-%m-%d %H:%M UTC") if lm else "—",
                    "s3_path": f"s3://{MINIO_BUCKET}/{g['prefix']}/**/*.parquet",
                }
            )
        return {"ok": True, "rows": rows}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def _duckdb_connection(
    load_vss: bool = False,
    register_ai: bool = True,
    max_ai_rows: int = 50,
    ai_state: dict[str, int] | None = None,
):
    config = duckdb_pool.get_s3_duckdb_config(
        endpoint=MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
    )
    con = duckdb.connect(config=config)
    duckdb_pool.load_duckdb_extensions(con, load_vss=load_vss)
    if register_ai:
        duckdb_ai.register_ai_functions(
            con,
            api_key=_get_ai_access,
            max_rows=max_ai_rows,
            state=ai_state,
            client_factory=_ai_client,
        )
    return con


duckdb_pool_instance = duckdb_pool.DuckDBConnectionPool(
    max_size=int(os.getenv("DUCKDB_POOL_SIZE", "4")),
    connection_factory=lambda: _duckdb_connection(load_vss=True, register_ai=False),
)


def _run_query(
    sql: str,
    catalogs: list[dict[str, Any]] | None = None,
    read_only: bool = True,
    max_ai_rows: int = 50,
    cancel: Any = None,
    workspace_slug: str | None = None,
    is_superadmin: bool = False,
) -> dict[str, Any]:
    try:
        # Iceberg time travel clauses become references to snapshot-pinned views
        sql, time_travel_views = table_scan.rewrite_time_travel(sql, catalogs)
    except ValueError as tt_exc:
        return {
            "ok": False,
            "error": str(tt_exc),
            "columns": [],
            "rows": [],
            "row_count": 0,
            "execution_ms": 0.0,
        }

    if read_only:
        allowed, reason = duckdb_ai.is_read_only_sql(sql)
        if not allowed:
            classified = duckdb_pool.classify_query_error(
                Exception(reason),
                sql=sql,
                endpoint=MINIO_ENDPOINT,
                bucket=MINIO_BUCKET,
            )
            return {"ok": False, "error": reason, "error_info": classified}

    if not is_superadmin:
        if sql_guardrails.is_write_sql(sql):
            allowed, reason = sql_guardrails.validate_statement_guardrails(
                sql=sql,
                workspace_slug=workspace_slug or "default",
                catalogs=catalogs,
                is_superadmin=is_superadmin,
                bucket=MINIO_BUCKET,
            )
        else:
            allowed, reason = sql_guardrails.validate_sql_s3_paths(
                sql=sql,
                workspace_slug=workspace_slug or "default",
                catalogs=catalogs,
                is_superadmin=is_superadmin,
                bucket=MINIO_BUCKET,
            )
        if not allowed:
            return {
                "ok": False,
                "error": reason,
                "error_code": 403,
                "columns": [],
                "rows": [],
                "row_count": 0,
                "execution_ms": 0.0,
            }

    sql = duckdb_ai.strip_catalog_qualifiers(sql, catalogs)
    ai_state = {"rows_processed": 0, "ai_calls": 0}
    start_ts = time.perf_counter()
    try:
        with duckdb_pool_instance.acquire(sql=sql) as con:
            if cancel is not None:
                cancel.attach(con)
                cancel.check()
            registered_views = duckdb_ai.register_catalog_views(con, catalogs)
            table_scan.apply_time_travel_views(con, time_travel_views)
            duckdb_ai.register_ai_functions(
                con,
                api_key=_get_ai_access,
                max_rows=max_ai_rows,
                state=ai_state,
                client_factory=_ai_client,
            )
            if not read_only and sql_guardrails.is_write_sql(sql):
                import sqlglot
                from sqlglot import exp

                clean_sql = re.sub(r"--.*?$", "", sql, flags=re.MULTILINE)
                clean_sql = re.sub(r"/\*.*?\*/", "", clean_sql, flags=re.DOTALL).strip()
                try:
                    stmt = sqlglot.parse_one(clean_sql, read="duckdb")
                    tbl = stmt.find(exp.Table)
                    if tbl and tbl.name:
                        sch = tbl.db or "default"
                        con.execute(f'CREATE SCHEMA IF NOT EXISTS "{sch}"')
                        con.execute(f'DROP VIEW IF EXISTS "{sch}"."{tbl.name}"')
                        con.execute(f'DROP VIEW IF EXISTS "{tbl.name}"')
                except Exception:
                    pass

            try:
                rel = con.execute(sql)
            except Exception as ddl_exc:
                if (
                    not read_only
                    and "drop table" in sql.lower()
                    and any(k in str(ddl_exc).lower() for k in ("does not exist", "type view"))
                ):
                    rel = None
                else:
                    raise

            if rel is not None and rel.description:
                columns = [desc[0] for desc in rel.description]
                rows = rel.fetchall()
                if columns in (["Count"], ["Success"]) and (
                    not rows or rows == [(0,)] or rows == [(True,)]
                ):
                    columns = []
                    rows = []
            else:
                columns = []
                rows = []
            elapsed_ms = round((time.perf_counter() - start_ts) * 1000.0, 2)
            return {
                "ok": True,
                "columns": columns,
                "rows": rows,
                "row_count": len(rows),
                "execution_ms": elapsed_ms,
                "ai_calls_made": ai_state.get("ai_calls", 0),
                "registered_views": registered_views,
            }
    except Exception as exc:
        if cancel is not None and cancel.cancelled:
            raise duckdb_ai.GenieCancelled() from exc
        classified = duckdb_pool.classify_query_error(
            exc,
            sql=sql,
            endpoint=MINIO_ENDPOINT,
            bucket=MINIO_BUCKET,
        )
        return {"ok": False, "error": str(exc), "error_info": classified}
    finally:
        if cancel is not None:
            cancel.detach()


def _execute_sql_with_guardrails(
    request: Request,
    sql: str,
    catalogs: list[dict[str, Any]] | None = None,
    max_ai_rows: int = 50,
) -> dict[str, Any]:
    ws = getattr(request.state, "workspace", None)
    header_ws = str(request.headers.get("X-Workspace-Slug") or "").strip()
    query_ws = str(request.query_params.get("workspace_slug") or "").strip()
    ws_slug = (
        (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None))
        or header_ws
        or query_ws
        or "default"
    )
    user = getattr(request.state, "user", None)
    is_superadmin = (
        user.get("role") == "superadmin"
        if isinstance(user, dict)
        else getattr(user, "role", None) == "superadmin"
    )
    user_ws_role = (
        (ws.get("role") if isinstance(ws, dict) else getattr(ws, "role", None))
        if ws
        else ("superadmin" if is_superadmin else None)
    )
    is_write = sql_guardrails.is_write_sql(sql)
    is_write_allowed = is_superadmin or user_ws_role in ("write", "admin", "owner", "superadmin")

    # 1. Reject write statements from users without write privileges
    if is_write and not is_write_allowed:
        return {
            "ok": False,
            "error": "Policy Block: Query Blocked by Read-Only Policy. Only read-only queries (SELECT, WITH, DESCRIBE, SUMMARIZE, SHOW, EXPLAIN, VALUES) are permitted. Write, admin, or owner role is required for DDL/DML statements.",
            "error_info": {
                "error_type": "READ_ONLY",
                "title": "Policy Block: Write Access Required",
                "message": "Only users with write, admin, or owner privileges can execute DDL/DML statements like CREATE TABLE, DROP, or INSERT.",
            },
            "columns": [],
            "rows": [],
            "row_count": 0,
            "execution_ms": 0.0,
        }

    # 2. For write statements with valid permissions, execute via backend Statement Execution API for S3 export & CatalogTable persistence
    if is_write:
        token = request.cookies.get("lake_token") or ""
        if not token and request.headers.get("Authorization", "").startswith("Bearer "):
            token = request.headers.get("Authorization", "").split(" ", 1)[1].strip()

        if token:
            try:
                headers = {
                    "Authorization": f"Bearer {token}",
                    "X-Workspace-Slug": ws_slug,
                }
                payload = {
                    "statement": sql,
                    "format": "JSON_ARRAY",
                }
                with httpx.Client(timeout=60.0) as client:
                    resp = client.post(
                        f"{BACKEND_URL}/api/sql/statements",
                        headers=headers,
                        json=payload,
                    )
                if resp.status_code == 200:
                    data = resp.json()
                    status_obj = data.get("status") or {}
                    if status_obj.get("state") == "SUCCEEDED":
                        manifest = data.get("manifest") or {}
                        cols = [
                            c["name"] for c in (manifest.get("schema") or {}).get("columns") or []
                        ]
                        result_obj = data.get("result") or {}
                        rows = result_obj.get("data_array") or []
                        return {
                            "ok": True,
                            "columns": cols,
                            "rows": rows,
                            "row_count": manifest.get("total_row_count", len(rows)),
                            "execution_ms": data.get("execution_ms", 0.0),
                            "statement_id": data.get("statement_id"),
                        }
                    else:
                        err_msg = (status_obj.get("error") or {}).get(
                            "message"
                        ) or "Statement execution failed."
                        return {
                            "ok": False,
                            "error": err_msg,
                            "error_code": 400,
                            "error_info": {"title": "Execution Error", "message": err_msg},
                            "columns": [],
                            "rows": [],
                            "row_count": 0,
                            "execution_ms": data.get("execution_ms", 0.0),
                        }
                elif resp.status_code in (400, 403, 404, 422):
                    detail = ""
                    try:
                        detail = resp.json().get("detail")
                    except Exception:
                        detail = resp.text
                    return {
                        "ok": False,
                        "error": detail or f"Statement execution error ({resp.status_code})",
                        "error_code": resp.status_code,
                        "error_info": {
                            "error_type": "READ_ONLY" if resp.status_code == 403 else "SQL",
                            "title": "Policy Block"
                            if resp.status_code == 403
                            else "Statement Execution Error",
                            "message": detail,
                        },
                        "columns": [],
                        "rows": [],
                        "row_count": 0,
                        "execution_ms": 0.0,
                    }
            except Exception as exc:
                logger.warning(
                    "Backend /api/sql/statements call failed, falling back to local DuckDB execution: %s",
                    exc,
                )

    # 3. Read statements (or local fallback): execute via DuckDB runner
    return _run_query(
        sql,
        catalogs=catalogs,
        read_only=(not is_write),
        max_ai_rows=max_ai_rows,
        workspace_slug=ws_slug,
        is_superadmin=is_superadmin,
    )


def _ai_query(
    question: str,
    workspace_slug: str = "default",
    catalogs: list[dict[str, Any]] | None = None,
    allowed_patterns: list[str] | None = None,
) -> dict[str, Any]:
    if not _get_ai_access():
        return {"ok": False, "error": duckdb_ai.GEMINI_KEY_NOT_CONFIGURED_MSG}
    try:
        client = _ai_client()

        # The active provider decides the embedding model and dimension; only stored vectors made
        # by the same model (and of the same length) are compared.
        embed_resp = client.models.embed_content(
            contents=question, config={"task_type": "RETRIEVAL_QUERY"}
        )
        q_vec = embed_resp.embeddings[0].values

        clean_ws = _safe_identifier(workspace_slug) if workspace_slug else "default"
        active_pattern = f"s3://{MINIO_BUCKET}/workspaces/{clean_ws}/embeddings/**/*.parquet"
        patterns: list[str] = [active_pattern]

        if catalogs:
            for cat in catalogs:
                for sch in cat.get("schemas") or []:
                    for tbl in sch.get("tables") or []:
                        vec_cfg = tbl.get("vector_index") or {}
                        if isinstance(vec_cfg, dict):
                            vpath = (vec_cfg.get("s3_vector_path") or "").strip()
                            if vpath and vpath not in patterns:
                                patterns.append(vpath)
        if allowed_patterns:
            for pat in allowed_patterns:
                if pat and "embeddings" in pat and pat not in patterns:
                    patterns.append(pat)

        con = _duckdb_connection()
        try:
            valid_patterns: list[str] = []
            for pat in patterns:
                try:
                    con.execute(
                        "SELECT 1 FROM read_parquet(?, union_by_name = true) LIMIT 0", [pat]
                    )
                    valid_patterns.append(pat)
                except Exception as exc:
                    if "No files found that match the pattern" in str(exc) or "Cannot glob" in str(
                        exc
                    ):
                        continue
                    pass

            if not valid_patterns:
                rows = []
            else:
                target_pattern: Any = (
                    valid_patterns if len(valid_patterns) > 1 else valid_patterns[0]
                )
                columns = {
                    d[0]
                    for d in con.execute(
                        "SELECT * FROM read_parquet(?, union_by_name = true) LIMIT 0",
                        [target_pattern],
                    ).description
                }
                has_model = "model" in columns
                params = [q_vec, target_pattern] + ([embed_resp.model] if has_model else []) + [5]
                rows = con.execute(
                    ai_gateway_client.vector_search_sql(embed_resp.dimension, has_model), params
                ).fetchall()
        finally:
            con.close()

        context_snippets = [
            {
                "source": r[0],
                "ingested_at": str(r[1]),
                "summary": r[2],
                "score": round(float(r[3]), 4),
            }
            for r in rows
        ]
        if context_snippets:
            context_text = "\n\n".join(
                f"[{s['source']} @ {s['ingested_at']} (score={s['score']})]:\n{s['summary']}"
                for s in context_snippets
            )
            prompt = (
                "You are an analyst for a business datalakehouse called Lake of Tears. "
                "Answer the following question using the context snippets below. "
                "Be concise and cite which data sources support your answer.\n\n"
                f"Question: {question}\n\nContext:\n{context_text}"
            )
        else:
            prompt = (
                "You are an analyst for a business datalakehouse called Lake of Tears. "
                f"Note: No semantic vector embeddings were found in s3://datalake/workspaces/{clean_ws}/embeddings/**/*.parquet for this query. "
                "Answer the user's question clearly and let them know that semantic embeddings have not yet been generated "
                "for this dataset.\n\n"
                f"Question: {question}"
            )

        answer = client.models.generate_content(contents=prompt).text

        return {"ok": True, "answer": answer, "snippets": context_snippets}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

EXAMPLE_QUERIES = [
    {
        "label": "Recent Stripe charges",
        "sql": "SELECT * FROM read_parquet('s3://datalake/raw/stripe_charges/**/*.parquet') ORDER BY created_at DESC LIMIT 20",
    },
    {
        "label": "Top Shopify products by revenue",
        "sql": "SELECT title, sum(quantity) AS units, round(sum(price_usd * quantity), 2) AS revenue FROM read_parquet('s3://datalake/raw/shopify_line_items/**/*.parquet') GROUP BY title ORDER BY revenue DESC LIMIT 20",
    },
    {
        "label": "Open HubSpot pipeline by stage",
        "sql": "SELECT stage, count(*) AS deals, round(sum(amount_usd), 2) AS value FROM read_parquet('s3://datalake/raw/hubspot_deals/**/*.parquet') WHERE stage NOT IN ('closedwon','closedlost') GROUP BY stage ORDER BY value DESC",
    },
    {
        "label": "Embedding count by source",
        "sql": "SELECT source, COUNT(*) AS cnt FROM read_parquet('s3://datalake/workspaces/default/embeddings/**/*.parquet') GROUP BY source ORDER BY cnt DESC",
    },
    {
        "label": "✨ AI Sentiment (ai_query)",
        "sql": "SELECT id, amount_usd, description, ai_query('gemini-2.5-flash', 'Classify payment risk in one word: ' || description) AS risk_label FROM read_parquet('s3://datalake/raw/stripe_charges/**/*.parquet') LIMIT 10",
    },
    {
        "label": "✨ AI Summarize (ai_summarize)",
        "sql": "SELECT source, ingested_at, ai_summarize(content) AS executive_brief FROM read_parquet('s3://datalake/workspaces/default/embeddings/**/*.parquet') LIMIT 5",
    },
    {
        "label": "✨ AI Classify (ai_classify)",
        "sql": "SELECT deal_name, stage, amount_usd, ai_classify(stage, ['early_stage', 'late_stage', 'closed']) AS funnel_bucket FROM read_parquet('s3://datalake/raw/hubspot_deals/**/*.parquet') LIMIT 10",
    },
    {
        "label": "✨ AI Extract JSON (ai_extract)",
        "sql": "SELECT source, ai_extract(content, ['metric', 'value', 'status']) AS structured_json FROM read_parquet('s3://datalake/workspaces/default/embeddings/**/*.parquet') LIMIT 5",
    },
]

EXAMPLE_QUESTIONS = [
    "What was our revenue trend over the last 30 days?",
    "Which Shopify products are selling the most this quarter?",
    "Are there any unusual spikes in Stripe refunds?",
    "What is the current state of our sales pipeline in HubSpot?",
]


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    reason = request.query_params.get("reason")
    if AUTH_ENABLED and not request.query_params.get("reset_token") and not reason:
        token = request.cookies.get("lake_token")
        if token:
            try:
                jwt.decode(token, AUTH_SECRET_KEY, algorithms=["HS256"])
                return RedirectResponse(url="/", status_code=302)
            except jwt.InvalidTokenError:
                pass

    bootstrap_active = False
    registration_enabled = AUTH_REGISTRATION_ENABLED
    try:
        cfg = await _backend_get_async("/api/auth/config", "")
        if isinstance(cfg, dict):
            bootstrap_active = bool(cfg.get("bootstrap_active", False))
            registration_enabled = bool(cfg.get("registration_enabled", registration_enabled))
    except Exception:
        pass

    resp = templates.TemplateResponse(
        request=request,
        name="login.html",
        context={
            "request": request,
            "registration_enabled": registration_enabled,
            "bootstrap_active": bootstrap_active,
            "reason_code": reason,
        },
    )
    if reason:
        resp.delete_cookie("lake_token")
        resp.delete_cookie(_WORKSPACE_COOKIE)
        resp.delete_cookie("lake_workspace")
    return resp


@app.get("/logout")
@app.post("/logout")
async def logout(request: Request):
    token = request.cookies.get("lake_token")
    if token:
        try:
            _backend_post("/api/auth/logout", token, {})
        except Exception:
            pass
    reason = request.query_params.get("reason")
    target = f"/login?reason={reason}" if reason else "/login"
    resp = RedirectResponse(url=target, status_code=302)
    resp.delete_cookie("lake_token")
    resp.delete_cookie(_WORKSPACE_COOKIE)
    resp.delete_cookie("lake_workspace")
    return resp


@app.post("/api/auth/logout")
async def ui_api_auth_logout(request: Request):
    token = request.cookies.get("lake_token")
    if not token:
        auth_header = request.headers.get("authorization", "")
        if auth_header.startswith("Bearer "):
            token = auth_header[7:]
    if token:
        try:
            _backend_post("/api/auth/logout", token, {})
        except Exception:
            pass
    resp = JSONResponse({"ok": True})
    resp.delete_cookie("lake_token")
    resp.delete_cookie(_WORKSPACE_COOKIE)
    resp.delete_cookie("lake_workspace")
    return resp


@app.post("/api/auth/refresh")
async def ui_api_auth_refresh(request: Request):
    token = request.cookies.get("lake_token")
    if not token:
        auth_header = request.headers.get("authorization", "")
        if auth_header.startswith("Bearer "):
            token = auth_header[7:]
    if not token:
        raise HTTPException(status_code=401, detail="Not authenticated")
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/auth/refresh",
                headers={"Authorization": f"Bearer {token}"},
                cookies={"lake_token": token},
            )
        if resp.status_code == 200:
            res = JSONResponse(resp.json(), status_code=200)
            new_cookie = resp.cookies.get("lake_token")
            if new_cookie:
                res.set_cookie(
                    "lake_token",
                    new_cookie,
                    httponly=True,
                    samesite="lax",
                )
            return res
        detail = "Session refresh failed"
        try:
            detail = resp.json().get("detail", detail)
        except Exception:
            pass
        raise HTTPException(status_code=resp.status_code, detail=detail)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    # Stats and pipeline health load asynchronously (/api/v1/storage/stats, /api/pipelines).
    return templates.TemplateResponse(
        request=request,
        name="home.html",
        context={"request": request, "page": "home"},
    )


@app.get("/catalog", response_class=HTMLResponse)
async def catalog(request: Request):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    catalogs = []
    trash_count = 0
    if token and ws and isinstance(ws, dict) and ws.get("id"):
        ws_id_str = str(ws["id"])
        catalogs = (
            _backend_get(
                f"/api/workspaces/{ws['id']}/catalogs",
                token,
                workspace_id=ws_id_str,
            )
            or []
        )
        try:
            trash_items = _backend_get(
                "/api/catalog/trash",
                token,
                workspace_id=ws_id_str,
            )
            if isinstance(trash_items, list):
                trash_count = len(trash_items)
        except Exception:
            trash_count = 0
    owned_catalogs = []
    ws_id = str(ws["id"]) if ws and isinstance(ws, dict) and ws.get("id") else None
    if isinstance(catalogs, list):
        for cat in catalogs:
            if isinstance(cat, dict):
                if "schemas" in cat and isinstance(cat["schemas"], list):
                    cat["schemas"] = _sort_schemas(cat["schemas"])
                if (
                    ws_id
                    and cat.get("owner_workspace_id")
                    and str(cat.get("owner_workspace_id")) != ws_id
                    and cat.get("my_access") != "owner"
                ):
                    continue
                owned_catalogs.append(cat)
    if ws_id and token:
        try:
            user_prefs = _backend_get(
                f"/api/workspaces/{ws_id}/user-preferences/catalog-order",
                token,
                workspace_id=ws_id,
            )
            native_order = (
                (user_prefs.get("native_catalog_order") or [])
                if isinstance(user_prefs, dict)
                else []
            )
            if native_order:
                native_pos = {cat_id: idx for idx, cat_id in enumerate(native_order)}
                owned_catalogs.sort(
                    key=lambda c: (
                        native_pos.get(str(c.get("id")), float("inf")),
                        c.get("created_at") or "",
                    )
                )
        except Exception:
            pass
    shared_workspaces_catalogs = _resolve_ui_shared_catalogs(request)
    error = request.query_params.get("error")
    ai_info = ai_gateway_client.provider_info()
    has_ai = bool(
        ai_info
        and ai_info.get("provider")
        and str(ai_info.get("provider")).lower() not in ("none", "", "null")
    )
    return templates.TemplateResponse(
        request=request,
        name="catalog.html",
        context={
            "request": request,
            "catalogs": owned_catalogs,
            "shared_workspaces_catalogs": shared_workspaces_catalogs,
            "page": "catalog",
            "error": error,
            "ai_info": ai_info,
            "has_ai": has_ai,
            "trash_count": trash_count,
        },
    )


def _json_safe(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, int | float | bool | str):
        return val
    if isinstance(val, list | tuple):
        return [_json_safe(x) for x in val]
    if isinstance(val, dict):
        return {k: _json_safe(v) for k, v in val.items()}
    return str(val)


@app.get("/catalog/preview")
@app.get("/api/catalog/preview")
async def api_catalog_preview(
    request: Request,
    view: str = Query(..., description="DuckDB view name (e.g. bronze.tmdb_trending)"),
    limit: int = Query(15, ge=1, le=100),
):
    token = request.cookies.get("lake_token")
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)

    clean_view = view.strip()
    if not re.match(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$", clean_view):
        return JSONResponse({"ok": False, "error": "Invalid view identifier"}, status_code=400)

    catalogs = _resolve_ui_catalogs(request)
    ws = getattr(request.state, "workspace", None)
    req_ws = str(
        request.query_params.get("workspace_slug") or request.headers.get("X-Workspace-Slug") or ""
    ).strip()
    ws_slug = (
        (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None))
        or req_ws
        or "default"
    )
    user = getattr(request.state, "user", None)
    is_superadmin = (
        user.get("role") == "superadmin"
        if isinstance(user, dict)
        else getattr(user, "role", None) == "superadmin"
    )
    sql = f"SELECT * FROM {clean_view} LIMIT {limit}"
    result = _run_query(
        sql,
        catalogs=catalogs,
        read_only=True,
        workspace_slug=ws_slug,
        is_superadmin=is_superadmin,
    )
    if result.get("ok"):
        safe_rows = [[_json_safe(c) for c in r] for r in result.get("rows", [])]
        return JSONResponse(
            {
                "ok": True,
                "columns": result.get("columns", []),
                "rows": safe_rows,
                "row_count": result.get("row_count", 0),
                "execution_ms": result.get("execution_ms", 0),
            }
        )
    return JSONResponse(
        {
            "ok": False,
            "error": result.get("error", "Failed to query preview"),
        }
    )


@app.post("/catalog/vector-sync")
async def catalog_vector_sync(request: Request):
    token = request.cookies.get("lake_token")
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)

    try:
        data = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "Invalid JSON body"}, status_code=400)

    catalog_id = data.get("catalog_id")
    schema_id = data.get("schema_id")
    table_id = data.get("table_id")
    source_col = data.get("source_column")
    format_template = data.get("format_template")
    chunking = data.get("chunking")
    chunk_size = data.get("chunk_size")
    chunk_overlap = data.get("chunk_overlap")

    if not catalog_id or not schema_id or not table_id:
        return JSONResponse(
            {"ok": False, "error": "Missing catalog_id, schema_id, or table_id"},
            status_code=400,
        )

    ws = getattr(request.state, "workspace", None)
    effective_workspace_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
        or data.get("workspace_id")
    )
    effective_workspace_slug = (
        (ws.get("slug") if ws and isinstance(ws, dict) else None)
        or request.cookies.get("lake_workspace_slug")
        or data.get("workspace_slug")
    )

    force = bool(data.get("force", False))
    force_query = "?force=true" if force else ""

    if source_col is not None or chunking is not None:
        patch_payload = {
            "vector_index": {
                "enabled": True,
                "source_column": source_col or "overview",
                "format_template": format_template or "",
                "chunking": (chunking or "recursive").strip().lower(),
                "chunk_size": int(chunk_size) if chunk_size else 512,
                "chunk_overlap": int(chunk_overlap) if chunk_overlap is not None else 64,
            }
        }
        _backend_patch(
            f"/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}",
            token or "",
            patch_payload,
            workspace_id=effective_workspace_id,
            workspace_slug=effective_workspace_slug,
        )

    sync_res, err = _backend_post_with_error(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}/vector-index/sync{force_query}",
        token or "",
        {},
        workspace_id=effective_workspace_id,
        workspace_slug=effective_workspace_slug,
        timeout=180.0,
    )
    if err:
        status_code = 409 if "already in progress" in (err or "").lower() else 500
        return JSONResponse(
            {"ok": False, "error": err, "conflict": status_code == 409}, status_code=status_code
        )
    return JSONResponse({"ok": True, "table": sync_res}, status_code=202)


@app.get("/catalog/table-status")
async def catalog_table_status(
    request: Request,
    catalog_id: str,
    schema_id: str,
    table_id: str,
):
    token = request.cookies.get("lake_token")
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)

    ws = getattr(request.state, "workspace", None)
    effective_workspace_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    effective_workspace_slug = (
        ws.get("slug") if ws and isinstance(ws, dict) else None
    ) or request.cookies.get("lake_workspace_slug")

    tbl_data = await _backend_get_async(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}",
        token or "",
        workspace_id=effective_workspace_id,
        workspace_slug=effective_workspace_slug,
    )
    if not tbl_data or not isinstance(tbl_data, dict):
        return JSONResponse(
            {"ok": False, "error": "Failed to fetch table details"}, status_code=404
        )
    return JSONResponse({"ok": True, "table": tbl_data})


@app.patch("/catalog/{catalog_id}/schemas/{schema_id}/tables/{table_id}")
@app.patch("/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}")
@app.patch("/api/catalog/{catalog_id}/schemas/{schema_id}/tables/{table_id}")
async def catalog_update_table_metadata(
    request: Request,
    catalog_id: str,
    schema_id: str,
    table_id: str,
):
    """Persist table description and column descriptions (e.g. from Enrich with AI)."""
    token = request.cookies.get("lake_token")
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    try:
        data = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "Invalid JSON body"}, status_code=400)

    payload = {k: data[k] for k in ("description", "column_defs") if data.get(k) is not None}
    if not payload:
        return JSONResponse({"ok": False, "error": "Nothing to update"}, status_code=400)

    ws = getattr(request.state, "workspace", None)
    workspace_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    workspace_slug = (
        ws.get("slug") if ws and isinstance(ws, dict) else None
    ) or request.cookies.get("lake_workspace_slug")

    try:
        async with httpx.AsyncClient(timeout=15) as client:
            resp = await client.patch(
                f"{BACKEND_URL}/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}",
                json=payload,
                headers=_build_backend_headers(token or "", workspace_id, workspace_slug),
            )
    except Exception as exc:
        return JSONResponse({"ok": False, "error": f"Backend unreachable: {exc}"}, status_code=502)
    if resp.status_code != 200:
        try:
            detail = resp.json().get("detail") or resp.text
        except Exception:
            detail = resp.text
        return JSONResponse({"ok": False, "error": detail}, status_code=resp.status_code)
    return JSONResponse({"ok": True, "table": resp.json()})


# ── Catalog Schema & Table Deletion, Dependencies, and Trash Recovery ────────


@app.get("/api/catalogs/{catalog_id}/schemas/{schema_id}/dependencies")
@app.get("/api/catalog/{catalog_id}/schemas/{schema_id}/dependencies")
async def ui_get_schema_dependencies(request: Request, catalog_id: str, schema_id: str):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    data = await _backend_get_async(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}/dependencies",
        token or "",
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if data is None:
        return JSONResponse({"ok": False, "error": "Failed fetching dependencies"}, status_code=500)
    return JSONResponse(data)


@app.get("/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}/dependencies")
@app.get("/api/catalog/{catalog_id}/schemas/{schema_id}/tables/{table_id}/dependencies")
async def ui_get_table_dependencies(
    request: Request, catalog_id: str, schema_id: str, table_id: str
):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    data = await _backend_get_async(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}/dependencies",
        token or "",
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if data is None:
        return JSONResponse({"ok": False, "error": "Failed fetching dependencies"}, status_code=500)
    return JSONResponse(data)


@app.delete("/api/catalogs/{catalog_id}/schemas/{schema_id}")
@app.delete("/api/catalog/{catalog_id}/schemas/{schema_id}")
async def ui_delete_schema(
    request: Request,
    catalog_id: str,
    schema_id: str,
    cascade: bool = Query(False),
):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    res, err = _backend_delete_with_error(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}?cascade={'true' if cascade else 'false'}",
        token or "",
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if err:
        return JSONResponse({"ok": False, "error": err}, status_code=400)
    return JSONResponse(res or {"ok": True})


@app.delete("/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}")
@app.delete("/api/catalog/{catalog_id}/schemas/{schema_id}/tables/{table_id}")
async def ui_delete_table(request: Request, catalog_id: str, schema_id: str, table_id: str):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    res, err = _backend_delete_with_error(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}",
        token or "",
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if err:
        return JSONResponse({"ok": False, "error": err}, status_code=400)
    return JSONResponse(res or {"ok": True})


@app.get("/api/catalog/trash")
@app.get("/api/catalogs/trash")
async def ui_get_catalog_trash(request: Request):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    data = await _backend_get_async(
        "/api/catalog/trash",
        token or "",
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    return JSONResponse(data or [])


@app.post("/api/catalog/trash/{asset_id}/restore")
@app.post("/api/catalogs/trash/{asset_id}/restore")
async def ui_restore_catalog_asset(request: Request, asset_id: str):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    try:
        body = await request.json()
    except Exception:
        body = {}

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/catalog/trash/{asset_id}/restore",
                json=body,
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        try:
            data = resp.json()
        except Exception:
            data = {"detail": resp.text}

        if resp.status_code == 409:
            err_msg = ""
            if isinstance(data, dict):
                err_msg = str(data.get("detail") or data.get("error") or "")
            return JSONResponse(
                {
                    "ok": False,
                    "conflict": True,
                    "error": err_msg or "An asset with this name already exists",
                    "asset_id": asset_id,
                },
                status_code=409,
            )

        if resp.status_code >= 400:
            err_msg = ""
            if isinstance(data, dict):
                err_msg = str(data.get("detail") or data.get("error") or "")
            return JSONResponse(
                {"ok": False, "error": err_msg or "Failed to restore asset"},
                status_code=resp.status_code,
            )

        return JSONResponse(data if isinstance(data, dict) else {"ok": True})
    except Exception as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=500)


@app.post("/api/catalog/trash/{asset_id}/purge")
@app.post("/api/catalogs/trash/{asset_id}/purge")
async def ui_purge_catalog_asset(request: Request, asset_id: str):
    token = request.cookies.get("lake_token")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    res, err = _backend_post_with_error(
        f"/api/catalog/trash/{asset_id}/purge",
        token or "",
        {},
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if err:
        return JSONResponse({"ok": False, "error": err}, status_code=400)
    return JSONResponse(res or {"ok": True})


@app.patch("/api/catalogs/{catalog_id}")
@app.patch("/api/catalog/{catalog_id}")
async def ui_patch_catalog(request: Request, catalog_id: str):
    token = request.cookies.get("lake_token")
    if not token:
        raise HTTPException(401, "Not authenticated")
    ws = request.state.workspace
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    try:
        body = await request.json()
    except Exception:
        body = {}
    res, err = _backend_patch_with_error(
        f"/api/catalogs/{catalog_id}",
        token,
        body,
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if err:
        return JSONResponse({"ok": False, "error": err}, status_code=400)
    return JSONResponse(res or {"ok": True})


@app.api_route(
    "/api/catalogs/{catalog_slug}/ontology",
    methods=["GET", "POST", "PUT", "DELETE"],
)
@app.api_route(
    "/api/catalogs/{catalog_slug}/ontology/{subpath:path}",
    methods=["GET", "POST", "PUT", "DELETE"],
)
async def ui_proxy_catalog_ontology(
    request: Request,
    catalog_slug: str,
    subpath: str = "",
):
    """Forward Catalog Semantic & Ontology API requests to backend with auth and workspace context."""
    token = request.cookies.get("lake_token")
    auth_header = request.headers.get("authorization")
    if not token and not auth_header:
        raise HTTPException(401, "Not authenticated")

    ws = getattr(request.state, "workspace", None)
    ws_id = (
        request.headers.get("x-workspace-id")
        or (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (
        request.headers.get("x-workspace-slug")
        or (ws.get("slug") if ws and isinstance(ws, dict) else None)
        or request.cookies.get("lake_workspace_slug")
    )

    headers: dict[str, str] = {}
    if auth_header:
        headers["Authorization"] = auth_header
    elif token:
        headers["Authorization"] = f"Bearer {token}"
    if ws_id:
        headers["X-Workspace-Id"] = str(ws_id)
    if ws_slug:
        headers["X-Workspace-Slug"] = str(ws_slug)
    content_type = request.headers.get("content-type")
    if content_type:
        headers["Content-Type"] = content_type

    tail = f"/{subpath.lstrip('/')}" if subpath else ""
    qs = str(request.url.query)
    url = f"{BACKEND_URL}/api/catalogs/{catalog_slug}/ontology{tail}" + (f"?{qs}" if qs else "")
    body = await request.body()

    async with httpx.AsyncClient(timeout=120.0) as client:
        resp = await client.request(
            request.method,
            url,
            headers=headers,
            content=body if body else None,
        )

    out_headers: dict[str, str] = {}
    if "content-disposition" in resp.headers:
        out_headers["Content-Disposition"] = resp.headers["content-disposition"]
    return Response(
        content=resp.content,
        status_code=resp.status_code,
        media_type=resp.headers.get("content-type", "application/json"),
        headers=out_headers,
    )


@app.put("/api/workspaces/{workspace_id}/user-preferences/catalog-order")
async def ui_put_catalog_order_preference(request: Request, workspace_id: str):
    token = request.cookies.get("lake_token")
    if not token:
        raise HTTPException(401, "Not authenticated")
    ws = request.state.workspace
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    try:
        body = await request.json()
    except Exception:
        body = {}
    status_code, resp_body = _backend_put(
        f"/api/workspaces/{workspace_id}/user-preferences/catalog-order",
        token,
        body,
        workspace_id=workspace_id,
        workspace_slug=ws_slug,
    )
    if status_code >= 400:
        err_msg = (
            resp_body.get("detail", "Failed to update catalog order preference")
            if isinstance(resp_body, dict)
            else str(resp_body)
        )
        return JSONResponse({"ok": False, "error": err_msg}, status_code=status_code)
    return JSONResponse(resp_body if isinstance(resp_body, dict) else {"ok": True})


@app.get("/api/workspaces/{workspace_id}/user-preferences/catalog-order")
async def ui_get_catalog_order_preference(request: Request, workspace_id: str):
    token = request.cookies.get("lake_token")
    if not token:
        raise HTTPException(401, "Not authenticated")
    ws = request.state.workspace
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    res = _backend_get(
        f"/api/workspaces/{workspace_id}/user-preferences/catalog-order",
        token,
        workspace_id=workspace_id,
        workspace_slug=ws_slug,
    )
    return JSONResponse(res or {"native_catalog_order": [], "shared_catalog_order": []})


@app.post("/catalog/create")
async def catalog_create(
    request: Request,
    name: str = Form(...),
    description: str = Form(""),
    workspace_id: str = Form(""),
):
    token = request.cookies.get("lake_token")
    if not token:
        return RedirectResponse(url="/login?reason=session_expired", status_code=302)

    # Prefer the live session workspace over the form field — the form value is
    # baked in at page-render time and can be stale (cached page, back-nav, etc.).
    ws = request.state.workspace
    effective_workspace_id = (str(ws["id"]) if ws else None) or workspace_id or None
    if not effective_workspace_id:
        err = "No active workspace selected. Please select a workspace first."
        return RedirectResponse(
            url=f"/catalog?error={urllib.parse.quote_plus(err)}",
            status_code=302,
        )

    name_clean = name.strip()
    if not name_clean:
        err = "Catalog name cannot be empty."
        return RedirectResponse(
            url=f"/catalog?error={urllib.parse.quote_plus(err)}",
            status_code=302,
        )

    _, error = _backend_post_with_error(
        "/api/catalogs",
        token,
        {
            "name": name_clean,
            "description": description.strip() if description else None,
            "workspace_id": effective_workspace_id,
        },
        workspace_id=effective_workspace_id,
    )
    if error:
        return RedirectResponse(
            url=f"/catalog?error={urllib.parse.quote_plus(error)}",
            status_code=302,
        )
    return RedirectResponse(url="/catalog", status_code=302)


@app.post("/catalog/refresh-schema/{table_id}")
async def catalog_refresh_schema(request: Request, table_id: str):
    # placeholder — schema refresh is triggered via the nightly DAG or manually
    return RedirectResponse(url="/catalog", status_code=302)


@app.get("/storage", response_class=HTMLResponse)
async def storage(request: Request):
    user = getattr(request.state, "user", None) or {}
    ws = getattr(request.state, "workspace", None) or {}
    # Stats are loaded asynchronously by the page via /api/v1/storage/stats (cached
    # server-side) so the render never waits on a full bucket scan.
    is_superadmin = user.get("role") in ("superadmin", "admin")
    user_role = (
        user.get("role") if is_superadmin else (ws.get("my_role") or ws.get("role") or "read")
    )
    can_delete = is_superadmin or user_role in ("admin", "write", "editor")
    all_ws = getattr(request.state, "workspaces", None) or []
    current_ws_id = str(ws.get("id")) if ws and ws.get("id") else None
    shared_workspaces = [
        w for w in all_ws if w.get("is_shared") and str(w.get("id")) != current_ws_id
    ]
    return templates.TemplateResponse(
        request=request,
        name="storage.html",
        context={
            "request": request,
            "page": "storage",
            "minio_bucket": MINIO_BUCKET,
            "is_superadmin": is_superadmin,
            "user_role": user_role,
            "can_delete": can_delete,
            "shared_workspaces": shared_workspaces,
        },
    )


def _resolve_ui_catalogs(request: Request) -> list[dict[str, Any]]:
    token = request.cookies.get("lake_token")
    ws = getattr(request.state, "workspace", None)
    ws_id = None
    if ws and isinstance(ws, dict) and ws.get("id"):
        ws_id = str(ws["id"])
    elif token:
        ws_cookie = request.cookies.get(_WORKSPACE_COOKIE)
        ws_header = request.headers.get("X-Workspace-Id") or request.query_params.get(
            "workspace_id"
        )
        ws_id = ws_cookie or ws_header

    catalogs: list[dict[str, Any]] = []
    if token and ws_id:
        res = _backend_get(
            f"/api/workspaces/{ws_id}/catalogs",
            token,
            workspace_id=str(ws_id),
        )
        if isinstance(res, list):
            catalogs = res
    owned_catalogs: list[dict[str, Any]] = []
    for cat in catalogs:
        if isinstance(cat, dict):
            if "schemas" in cat and isinstance(cat["schemas"], list):
                cat["schemas"] = _sort_schemas(cat["schemas"])
            if (
                ws_id
                and cat.get("owner_workspace_id")
                and str(cat.get("owner_workspace_id")) != str(ws_id)
                and cat.get("my_access") != "owner"
            ):
                continue
            owned_catalogs.append(cat)
    return owned_catalogs


def _resolve_ui_shared_catalogs(request: Request) -> list[dict[str, Any]]:
    token = request.cookies.get("lake_token")
    if not token:
        return []
    workspaces = getattr(request.state, "workspaces", None) or []
    current_ws = getattr(request.state, "workspace", None) or {}
    current_ws_id = str(current_ws.get("id")) if current_ws.get("id") else None

    groups: dict[str, dict[str, Any]] = {}

    # 1. Catalogs shared directly into current workspace via CatalogAccess
    if current_ws_id:
        res = _backend_get(
            f"/api/workspaces/{current_ws_id}/catalogs",
            token,
            workspace_id=current_ws_id,
        )
        if isinstance(res, list):
            for cat in res:
                if (
                    isinstance(cat, dict)
                    and cat.get("owner_workspace_id")
                    and str(cat.get("owner_workspace_id")) != current_ws_id
                    and cat.get("my_access") != "owner"
                ):
                    owner_id = str(cat["owner_workspace_id"])
                    owner_name = cat.get("owner_workspace_name") or "External Workspace"
                    owner_slug = cat.get("owner_workspace_slug") or owner_name.lower()
                    if owner_id not in groups:
                        groups[owner_id] = {
                            "workspace": {
                                "id": owner_id,
                                "name": owner_name,
                                "slug": owner_slug,
                                "is_shared": True,
                            },
                            "catalogs": [],
                        }
                    cat_copy = dict(cat)
                    cat_copy["is_shared"] = True
                    cat_copy["source_workspace_id"] = owner_id
                    cat_copy["source_workspace_name"] = owner_name
                    cat_copy["source_workspace_slug"] = owner_slug
                    if "schemas" in cat_copy and isinstance(cat_copy["schemas"], list):
                        cat_copy["schemas"] = _sort_schemas(cat_copy["schemas"])
                    groups[owner_id]["catalogs"].append(cat_copy)

    # 2. Catalogs from approved shared workspaces via WorkspaceShare
    shared_workspaces = [
        w for w in workspaces if w.get("is_shared") and str(w.get("id")) != current_ws_id
    ]
    for ws in shared_workspaces:
        ws_id = str(ws["id"])
        if ws_id not in groups:
            groups[ws_id] = {
                "workspace": ws,
                "catalogs": [],
            }
        res = _backend_get(
            f"/api/workspaces/{ws_id}/catalogs",
            token,
            workspace_id=ws_id,
        )
        cats = res if isinstance(res, list) else []
        for cat in cats:
            if isinstance(cat, dict):
                if any(str(c.get("id")) == str(cat.get("id")) for c in groups[ws_id]["catalogs"]):
                    continue
                cat_copy = dict(cat)
                cat_copy["is_shared"] = True
                cat_copy["source_workspace_id"] = ws["id"]
                cat_copy["source_workspace_name"] = ws["name"]
                cat_copy["source_workspace_slug"] = ws["slug"]
                if "schemas" in cat_copy and isinstance(cat_copy["schemas"], list):
                    cat_copy["schemas"] = _sort_schemas(cat_copy["schemas"])
                groups[ws_id]["catalogs"].append(cat_copy)

    if current_ws_id and token:
        try:
            user_prefs = _backend_get(
                f"/api/workspaces/{current_ws_id}/user-preferences/catalog-order",
                token,
                workspace_id=current_ws_id,
            )
            shared_order = (
                (user_prefs.get("shared_catalog_order") or [])
                if isinstance(user_prefs, dict)
                else []
            )
            if shared_order:
                shared_pos = {cat_id: idx for idx, cat_id in enumerate(shared_order)}
                for grp in groups.values():
                    grp["catalogs"].sort(
                        key=lambda c: (
                            shared_pos.get(str(c.get("id")), float("inf")),
                            c.get("name") or "",
                        )
                    )
        except Exception:
            pass

    return list(groups.values())


def _resolve_ui_all_catalogs(request: Request) -> list[dict[str, Any]]:
    owned = _resolve_ui_catalogs(request)
    shared_groups = _resolve_ui_shared_catalogs(request)
    combined = list(owned or [])
    seen_ids = {str(c.get("id")) for c in combined if c.get("id")}
    for group in shared_groups or []:
        for sc in group.get("catalogs") or []:
            sc_id = str(sc.get("id")) if sc.get("id") else None
            if sc_id and sc_id not in seen_ids:
                seen_ids.add(sc_id)
                combined.append(sc)
    return combined


@app.get("/sql", response_class=HTMLResponse)
async def sql_get(request: Request):
    query_sql = request.query_params.get("q") or request.query_params.get("sql")
    selected_sql = query_sql if query_sql else EXAMPLE_QUERIES[0]["sql"]
    catalogs = _resolve_ui_catalogs(request)
    shared_workspaces_catalogs = _resolve_ui_shared_catalogs(request)
    ai_info = ai_gateway_client.provider_info()
    return templates.TemplateResponse(
        request=request,
        name="sql.html",
        context={
            "request": request,
            "page": "sql",
            "result": None,
            "sql": selected_sql,
            "example_queries": EXAMPLE_QUERIES,
            "catalogs": catalogs,
            "shared_workspaces_catalogs": shared_workspaces_catalogs,
            "default_datasets": duckdb_ai.get_default_datasets(MINIO_BUCKET),
            "sql_ai_functions": duckdb_ai.SQL_AI_FUNCTIONS,
            "ai_info": ai_info,
        },
    )


@app.post("/sql", response_class=HTMLResponse)
async def sql_post(request: Request, sql: str = Form(...)):
    all_catalogs = _resolve_ui_all_catalogs(request)
    result = _execute_sql_with_guardrails(
        request=request,
        sql=sql,
        catalogs=all_catalogs,
    )
    catalogs = _resolve_ui_catalogs(request)
    shared_workspaces_catalogs = _resolve_ui_shared_catalogs(request)
    ai_info = ai_gateway_client.provider_info()
    return templates.TemplateResponse(
        request=request,
        name="sql.html",
        context={
            "request": request,
            "page": "sql",
            "result": result,
            "sql": sql,
            "example_queries": EXAMPLE_QUERIES,
            "catalogs": catalogs,
            "shared_workspaces_catalogs": shared_workspaces_catalogs,
            "default_datasets": duckdb_ai.get_default_datasets(MINIO_BUCKET),
            "sql_ai_functions": duckdb_ai.SQL_AI_FUNCTIONS,
            "ai_info": ai_info,
        },
    )


@app.get("/dashboards", response_class=HTMLResponse)
async def dashboards(request: Request):
    ws = getattr(request.state, "workspace", None)
    user = getattr(request.state, "user", None)
    user_role = user.get("role") if user else "user"
    my_role = (ws.get("my_role") if ws else None) or user_role
    return templates.TemplateResponse(
        request=request,
        name="dashboards.html",
        context={
            "request": request,
            "page": "dashboards",
            "workspace": ws,
            "user": user,
            "my_role": my_role,
            "superset_url": SUPERSET_URL,
        },
    )


@app.get("/dashboards/{dashboard_id}", response_class=HTMLResponse)
async def dashboard_view(request: Request, dashboard_id: str):
    ws = getattr(request.state, "workspace", None)
    user = getattr(request.state, "user", None)
    user_role = user.get("role") if user else "user"
    my_role = (ws.get("my_role") if ws else None) or user_role
    return templates.TemplateResponse(
        request=request,
        name="dashboard_view.html",
        context={
            "request": request,
            "page": "dashboards",
            "dashboard_id": dashboard_id,
            "workspace": ws,
            "user": user,
            "my_role": my_role,
            "superset_url": SUPERSET_URL,
        },
    )


def _build_lakeset_proxy_headers(request: Request) -> dict[str, str]:
    """Construct signed zero-login Lakeset proxy headers from the authenticated LakeUI session."""
    import hashlib
    import hmac

    user = getattr(request.state, "user", None) or {}
    ws = getattr(request.state, "workspace", None) or {}
    email = str(user.get("email") or user.get("sub") or "admin@lake.local").strip()
    display_name = str(user.get("display_name") or user.get("name") or email.split("@")[0]).strip()
    global_role = str(user.get("role") or "user").strip().lower()
    ws_role = str(ws.get("my_role") or global_role or "viewer").strip().lower()
    effective_role = "superadmin" if global_role == "superadmin" else ws_role
    ws_slug = str(ws.get("slug") or "default").strip()
    secret = os.getenv("LAKESET_PROXY_SECRET") or AUTH_SECRET_KEY
    msg = f"{email.lower()}|{effective_role.lower()}|{ws_slug.lower()}".encode()
    sig = hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return {
        "X-Lakeset-User-Email": email,
        "X-Lakeset-User-Name": display_name,
        "X-Lakeset-User-Role": effective_role,
        "X-Lakeset-Workspace": ws_slug,
        "X-Lakeset-Proxy-Secret": secret,
        "X-Lakeset-Signature": sig,
    }


@app.get("/lakeset", response_class=HTMLResponse)
async def lakeset_studio(request: Request):
    ws = getattr(request.state, "workspace", None)
    user = getattr(request.state, "user", None)
    user_role = user.get("role") if user else "user"
    my_role = (ws.get("my_role") if ws else None) or user_role
    return templates.TemplateResponse(
        request=request,
        name="lakeset.html",
        context={
            "request": request,
            "page": "lakeset",
            "workspace": ws,
            "user": user,
            "my_role": my_role,
            "superset_url": SUPERSET_URL,
        },
    )


def _render_lakeset_embedded_studio_html(
    path: str,
    query_params: Any,
    email: str,
    role: str,
    ws_slug: str,
) -> str:
    """Render an interactive zero-login Lakeset Studio canvas (Explore, SQL Lab, or Dashboards)."""
    import html as html_lib
    import json as json_lib

    clean_path = (path or "").strip("/")
    dataset = str(query_params.get("dataset") or "").strip()
    initial_sql = str(query_params.get("sql") or "").strip()
    mode = "explore"
    if "sqllab" in clean_path.lower():
        mode = "sqllab"
    elif "welcome" in clean_path.lower() or "dashboard" in clean_path.lower():
        mode = "dashboards"

    cfg_json = json_lib.dumps(
        {
            "mode": mode,
            "path": clean_path,
            "dataset": dataset,
            "initialSql": initial_sql,
            "email": email,
            "role": role,
            "workspace": ws_slug,
        }
    )
    safe_email = html_lib.escape(email)
    safe_role = html_lib.escape(role)
    safe_ws = html_lib.escape(ws_slug)
    safe_path = html_lib.escape(clean_path or "studio")

    return f"""<!DOCTYPE html>
<html lang="en" class="dark">
<head>
  <meta charset="utf-8">
  <title>Lakeset Embedded Studio · {safe_path}</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <script src="https://cdn.jsdelivr.net/npm/echarts@5.5.0/dist/echarts.min.js"></script>
  <style>
    body {{ margin: 0; background: #0b0f17; color: #e5e7eb; font-family: ui-sans-serif, system-ui, -apple-system, sans-serif; }}
  </style>
</head>
<body class="min-h-screen flex flex-col bg-[#0b0f17] text-gray-100">
  <!-- Zero-Login Header Banner -->
  <header class="px-5 py-3 border-b border-gray-800 bg-gray-900/80 flex flex-wrap items-center justify-between gap-3">
    <div class="flex items-center gap-3">
      <span class="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full text-[11px] font-mono bg-emerald-500/15 text-emerald-400 border border-emerald-500/30">
        <span class="w-1.5 h-1.5 rounded-full bg-emerald-400"></span>
        Zero-Login SSO Authenticated
      </span>
      <span class="text-xs font-semibold text-gray-200">Lakeset Embedded BI Canvas ({safe_path})</span>
      <span class="text-[11px] font-mono text-gray-400 hidden sm:inline">User: {safe_email} ({safe_role}) · Workspace: {safe_ws}</span>
    </div>
    <div class="flex items-center gap-2">
      <span class="text-[11px] font-mono text-blue-400 bg-blue-500/10 border border-blue-500/20 px-2.5 py-0.5 rounded">
        Engine: Lake of Tears DuckDB Lakehouse (httpfs + MinIO S3)
      </span>
      <a href="/lakeset" target="_top" class="text-xs px-3 py-1 rounded bg-gray-800 hover:bg-gray-700 text-gray-200 border border-gray-700 transition">
        &larr; Back to Lakeset Studio
      </a>
    </div>
  </header>

  <!-- Interactive Workspace Body -->
  <main class="flex-1 p-5 max-w-7xl w-full mx-auto flex flex-col gap-4">
    <!-- Controls Bar -->
    <div id="studio-controls" class="bg-gray-900/90 border border-gray-800 rounded-xl p-4 flex flex-wrap items-end gap-3">
      <div class="flex-1 min-w-[220px]">
        <label class="block text-[11px] font-medium text-gray-400 mb-1">Governed Dataset</label>
        <select id="ds-select" class="w-full bg-gray-950 border border-gray-800 rounded-lg px-3 py-1.5 text-xs text-gray-100 font-mono"></select>
      </div>
      <div id="viz-type-wrap">
        <label class="block text-[11px] font-medium text-gray-400 mb-1">Chart Type</label>
        <select id="viz-type" class="bg-gray-950 border border-gray-800 rounded-lg px-3 py-1.5 text-xs text-gray-100">
          <option value="bar">Bar Chart</option>
          <option value="line">Line Chart</option>
          <option value="area">Area Chart</option>
          <option value="pie">Donut / Pie</option>
          <option value="table">Data Table Only</option>
        </select>
      </div>
      <div id="dim-wrap">
        <label class="block text-[11px] font-medium text-gray-400 mb-1">Dimension (X / Group)</label>
        <input id="dim-input" type="text" class="bg-gray-950 border border-gray-800 rounded-lg px-3 py-1.5 text-xs text-gray-100 font-mono w-36" placeholder="category" />
      </div>
      <div id="metric-wrap">
        <label class="block text-[11px] font-medium text-gray-400 mb-1">Metric Column</label>
        <input id="metric-input" type="text" class="bg-gray-950 border border-gray-800 rounded-lg px-3 py-1.5 text-xs text-gray-100 font-mono w-36" placeholder="value" />
      </div>
      <div id="agg-wrap">
        <label class="block text-[11px] font-medium text-gray-400 mb-1">Aggregation</label>
        <select id="agg-select" class="bg-gray-950 border border-gray-800 rounded-lg px-2.5 py-1.5 text-xs text-gray-100 font-mono">
          <option value="COUNT">COUNT</option>
          <option value="SUM" selected>SUM</option>
          <option value="AVG">AVG</option>
          <option value="MAX">MAX</option>
          <option value="MIN">MIN</option>
        </select>
      </div>
      <button id="btn-run" onclick="runStudioQuery()" class="px-4 py-1.5 rounded-lg bg-blue-600 hover:bg-blue-500 text-white text-xs font-semibold transition">
        Run DuckDB Query
      </button>
    </div>

    <!-- SQL Editor Box -->
    <div class="bg-gray-900/90 border border-gray-800 rounded-xl p-3.5">
      <div class="flex items-center justify-between mb-1.5">
        <span class="text-[10px] uppercase tracking-wider font-semibold text-gray-400">DuckDB Lakehouse SQL Query</span>
        <span id="status-pill" class="text-[11px] font-mono text-emerald-400">Ready</span>
      </div>
      <textarea id="sql-editor" rows="2" class="w-full bg-gray-950 border border-gray-800 rounded-lg p-2.5 text-xs font-mono text-emerald-300 focus:outline-none focus:border-blue-500" placeholder="Optional custom DuckDB SQL (leave blank to auto-synthesize from Dimension & Metric)..."></textarea>
      <div class="mt-1.5 text-[11px] font-mono text-gray-400 truncate" id="executed-sql-bar"></div>
    </div>

    <!-- Split Visualization & Data Table Grid -->
    <div class="grid grid-cols-1 lg:grid-cols-12 gap-4 flex-1">
      <div id="chart-panel" class="lg:col-span-7 bg-gray-900/90 border border-gray-800 rounded-xl p-4 flex flex-col min-h-[360px]">
        <div class="flex items-center justify-between mb-2">
          <h4 class="text-xs font-semibold text-gray-200" id="chart-title">Interactive Visualization</h4>
          <span class="text-[11px] font-mono text-gray-400" id="row-count-badge">0 rows</span>
        </div>
        <div id="echarts-canvas" class="w-full flex-1 min-h-[320px]"></div>
      </div>

      <div id="table-panel" class="lg:col-span-5 bg-gray-900/90 border border-gray-800 rounded-xl p-4 flex flex-col min-h-[360px]">
        <h4 class="text-xs font-semibold text-gray-200 mb-2">Query Result Rows</h4>
        <div class="overflow-auto flex-1 max-h-[340px] border border-gray-800 rounded-lg">
          <table class="w-full text-xs text-left text-gray-300">
            <thead id="result-thead" class="bg-gray-950 text-[11px] uppercase text-gray-400 sticky top-0"></thead>
            <tbody id="result-tbody" class="divide-y divide-gray-800 font-mono text-[11px]"></tbody>
          </table>
        </div>
      </div>
    </div>
  </main>

  <script>
    const STUDIO_CFG = {cfg_json};
    let datasetsList = [];
    let chartInstance = null;

    function pickDefaultColumns(ds) {{
      const cols = (ds && ds.columns) || [];
      if (!cols.length) return {{ dim: 'category', metric: 'count' }};
      const preferredDims = ['journal', 'category', 'overall_status', 'study_type', 'article_type', 'grade', 'purpose', 'loan_status', 'source', 'event_type', 'severity', 'status', 'tier', 'pub_year', 'year'];
      const colMap = {{}};
      cols.forEach(c => {{ colMap[(c.column_name || '').toLowerCase()] = c.column_name; }});
      let chosenDim = null;
      for (const p of preferredDims) {{
        if (colMap[p]) {{ chosenDim = colMap[p]; break; }}
      }}
      const numCol = cols.find(c => {{
        const t = (c.type || '').toUpperCase();
        const n = (c.column_name || '').toLowerCase();
        if (n.endsWith('_id') || n === 'id' || n === 'pmid' || n === 'nct_id' || n === 'year' || n === 'pub_year') return false;
        return /INT|DOUBLE|FLOAT|DECIMAL|NUMERIC|BIGINT|REAL/.test(t);
      }});
      if (!chosenDim) {{
        const nonNum = cols.find(c => c !== numCol) || cols[0];
        chosenDim = nonNum ? nonNum.column_name : 'category';
      }}
      return {{
        dim: chosenDim,
        metric: numCol ? numCol.column_name : 'count',
        agg: numCol ? 'SUM' : 'COUNT'
      }};
    }}

    async function initStudio() {{
      if (STUDIO_CFG.initialSql) {{
        document.getElementById('sql-editor').value = STUDIO_CFG.initialSql;
      }}
      if (STUDIO_CFG.mode === 'sqllab') {{
        document.getElementById('sql-editor').rows = 4;
      }}
      try {{
        const resp = await fetch(`/api/lakeset/datasets?workspace_slug=${{encodeURIComponent(STUDIO_CFG.workspace)}}`, {{ credentials: 'include' }});
        if (resp.ok) {{
          const data = await resp.json();
          datasetsList = data.datasets || [];
        }}
      }} catch (e) {{}}

      const sel = document.getElementById('ds-select');
      if (datasetsList.length === 0 && STUDIO_CFG.dataset) {{
        datasetsList = [{{ full_name: STUDIO_CFG.dataset, table_name: STUDIO_CFG.dataset, columns: [] }}];
      }}
      sel.innerHTML = datasetsList.map(d => {{
        const fn = d.full_name || d.qualified_name || `${{d.catalog_slug || d.catalog_name}}.${{d.schema_slug || d.schema_name}}.${{d.table_name}}`;
        return `<option value="${{fn}}">${{fn}} (${{(d.columns || []).length}} cols)</option>`;
      }}).join('');

      let matched = null;
      if (STUDIO_CFG.dataset) {{
        const targetLower = STUDIO_CFG.dataset.toLowerCase();
        matched = datasetsList.find(d =>
          (d.full_name || '').toLowerCase() === targetLower ||
          (d.table_name || '').toLowerCase() === targetLower ||
          (d.sql_view || '').toLowerCase() === targetLower
        );
      }}
      if (!matched && datasetsList.length > 0) {{
        matched = datasetsList[0];
      }}
      if (matched) {{
        const fn = matched.full_name || matched.qualified_name;
        sel.value = fn;
        const defs = pickDefaultColumns(matched);
        document.getElementById('dim-input').value = defs.dim;
        document.getElementById('metric-input').value = defs.metric;
        document.getElementById('agg-select').value = defs.agg;
      }}

      sel.addEventListener('change', () => {{
        const m = datasetsList.find(d => (d.full_name || d.qualified_name) === sel.value);
        if (m) {{
          const defs = pickDefaultColumns(m);
          document.getElementById('dim-input').value = defs.dim;
          document.getElementById('metric-input').value = defs.metric;
          document.getElementById('agg-select').value = defs.agg;
        }}
        runStudioQuery();
      }});
      document.getElementById('viz-type').addEventListener('change', () => runStudioQuery());

      await runStudioQuery();
    }}

    async function runStudioQuery() {{
      const statusEl = document.getElementById('status-pill');
      statusEl.textContent = 'Running DuckDB query...';
      const dataset = document.getElementById('ds-select').value || STUDIO_CFG.dataset || 'default.telemetry.events';
      const vizType = document.getElementById('viz-type').value || 'bar';
      const dimension = document.getElementById('dim-input').value || '';
      const metric = document.getElementById('metric-input').value || 'count';
      const agg = document.getElementById('agg-select').value || 'COUNT';
      const customSql = document.getElementById('sql-editor').value.trim();

      try {{
        const resp = await fetch(`/api/lakeset/explore-data?workspace_slug=${{encodeURIComponent(STUDIO_CFG.workspace)}}`, {{
          method: 'POST',
          credentials: 'include',
          headers: {{ 'Content-Type': 'application/json' }},
          body: JSON.stringify({{
            dataset: dataset,
            chart_type: vizType === 'table' ? 'bar' : vizType,
            dimension: dimension || null,
            metric: metric || 'count',
            metric_agg: agg.toLowerCase(),
            sql: customSql || null
          }})
        }});
        const res = await resp.json();
        statusEl.textContent = 'Live · DuckDB S3';
        document.getElementById('executed-sql-bar').textContent = 'Executed SQL: ' + (res.sql || '');
        document.getElementById('chart-title').textContent = `${{res.dataset || dataset}} (${{vizType.toUpperCase()}})`;
        if (res.dimension) document.getElementById('dim-input').value = res.dimension;
        if (res.metric) document.getElementById('metric-input').value = res.metric;

        const chartData = res.data || {{}};
        let rows = [];
        if (Array.isArray(chartData.categories) && Array.isArray(chartData.series) && chartData.series.length > 0) {{
          const vals = chartData.series[0].data || [];
          rows = chartData.categories.map((cat, idx) => ({{
            label: String(cat),
            value: Number(vals[idx] ?? 0)
          }}));
        }} else if (Array.isArray(chartData.series)) {{
          rows = chartData.series.map(item => ({{
            label: String(item.name ?? 'Group'),
            value: Number(item.value ?? 0)
          }}));
        }} else if (chartData.value !== undefined) {{
          rows = [{{ label: res.metric || metric || 'KPI', value: Number(String(chartData.value).replace(/,/g, '')) || 0 }}];
        }}

        document.getElementById('row-count-badge').textContent = `${{rows.length}} rows`;
        renderTable(rows, res.dimension || dimension || 'Category', `${{agg}}(${{res.metric || metric}})`);
        renderChart(vizType, rows);
      }} catch (err) {{
        statusEl.textContent = 'Query Error';
      }}
    }}

    function renderTable(rows, dimHeader, metricHeader) {{
      const thead = document.getElementById('result-thead');
      const tbody = document.getElementById('result-tbody');
      thead.innerHTML = `<tr><th class="px-3 py-2">${{dimHeader}}</th><th class="px-3 py-2 text-right">${{metricHeader}}</th></tr>`;
      if (!rows.length) {{
        tbody.innerHTML = '<tr><td colspan="2" class="px-3 py-6 text-center text-gray-500">No rows returned</td></tr>';
        return;
      }}
      tbody.innerHTML = rows.map(r => `
        <tr class="hover:bg-white/[0.02]">
          <td class="px-3 py-1.5 text-gray-200">${{r.label}}</td>
          <td class="px-3 py-1.5 text-right text-blue-400">${{Number(r.value || 0).toLocaleString()}}</td>
        </tr>
      `).join('');
    }}

    function renderChart(vizType, rows) {{
      const el = document.getElementById('echarts-canvas');
      if (!el || typeof echarts === 'undefined') return;
      const existing = echarts.getInstanceByDom(el);
      if (existing) existing.dispose();
      chartInstance = echarts.init(el);

      const labels = rows.map(r => r.label);
      const values = rows.map(r => r.value);

      if (vizType === 'pie') {{
        chartInstance.setOption({{
          backgroundColor: 'transparent',
          tooltip: {{ trigger: 'item' }},
          series: [{{
            type: 'pie',
            radius: ['42%', '72%'],
            data: rows.map(r => ({{ name: r.label, value: r.value }}))
          }}]
        }});
        return;
      }}

      chartInstance.setOption({{
        backgroundColor: 'transparent',
        tooltip: {{ trigger: 'axis' }},
        grid: {{ left: '5%', right: '4%', top: '10%', bottom: '14%', containLabel: true }},
        xAxis: {{ type: 'category', data: labels, axisLabel: {{ color: '#9ca3af', fontSize: 11, rotate: labels.length > 6 ? 20 : 0 }} }},
        yAxis: {{ type: 'value', axisLabel: {{ color: '#9ca3af', fontSize: 11 }}, splitLine: {{ lineStyle: {{ color: 'rgba(255,255,255,0.06)' }} }} }},
        series: [{{
          type: vizType === 'area' ? 'line' : (vizType === 'table' ? 'bar' : vizType),
          smooth: true,
          areaStyle: vizType === 'area' ? {{ opacity: 0.25 }} : undefined,
          itemStyle: {{ color: '#3b82f6', borderRadius: vizType === 'bar' ? [4, 4, 0, 0] : 0 }},
          data: values
        }}]
      }});
    }}

    window.addEventListener('resize', () => {{ if (chartInstance) chartInstance.resize(); }});
    document.addEventListener('DOMContentLoaded', initStudio);
  </script>
</body>
</html>"""


@app.api_route(
    "/lakeset/proxy/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"],
)
async def lakeset_reverse_proxy(request: Request, path: str):
    """Zero-login reverse auth proxy into Lakeset / Apache Superset with signed `X-Lakeset-User-*` headers."""
    proxy_headers = _build_lakeset_proxy_headers(request)
    email = proxy_headers["X-Lakeset-User-Email"]
    role = proxy_headers["X-Lakeset-User-Role"]
    ws_slug = proxy_headers["X-Lakeset-Workspace"]

    # Interactive embedded studio views (Explore, SQL Lab, Welcome/Dashboards) render self-contained
    # DuckDB + ECharts BI studio when accessed via /lakeset/proxy/... unless raw API proxy is requested
    clean_path = (path or "").strip("/").lower()
    if (
        request.method == "GET"
        and not os.getenv("SUPERSET_INTERNAL_URL")
        and (
            clean_path.startswith("superset/explore")
            or clean_path.startswith("sqllab")
            or clean_path.startswith("superset/welcome")
        )
    ):
        html = _render_lakeset_embedded_studio_html(
            path=path,
            query_params=request.query_params,
            email=email,
            role=role,
            ws_slug=ws_slug,
        )
        return HTMLResponse(
            content=html,
            status_code=200,
            headers={"X-Lakeset-Zero-Login": "active"},
        )

    upstream_base = (
        os.getenv("SUPERSET_INTERNAL_URL") or SUPERSET_URL or "http://superset:8088"
    ).rstrip("/")
    query_str = request.url.query
    target_url = f"{upstream_base}/{path.lstrip('/')}"
    if query_str:
        target_url = f"{target_url}?{query_str}"

    forward_headers = {
        k: v
        for k, v in request.headers.items()
        for _ in [1]
        if k.lower() not in ("host", "content-length", "connection")
    }
    forward_headers.update(proxy_headers)

    try:
        body = await request.body()
        async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
            resp = await client.request(
                method=request.method,
                url=target_url,
                headers=forward_headers,
                content=body if body else None,
            )
            excluded = {
                "content-encoding",
                "transfer-encoding",
                "content-length",
                "x-frame-options",
                "content-security-policy",
            }
            resp_headers = {k: v for k, v in resp.headers.items() if k.lower() not in excluded}
            resp_headers["X-Lakeset-Zero-Login"] = "active"
            return Response(
                content=resp.content,
                status_code=resp.status_code,
                headers=resp_headers,
                media_type=resp.headers.get("content-type"),
            )
    except Exception:
        html = _render_lakeset_embedded_studio_html(
            path=path,
            query_params=request.query_params,
            email=email,
            role=role,
            ws_slug=ws_slug,
        )
        return HTMLResponse(
            content=html,
            status_code=200,
            headers={"X-Lakeset-Zero-Login": "active"},
        )


@app.get("/pipelines", response_class=HTMLResponse)
async def pipelines(request: Request):
    ws = request.state.workspace
    user = request.state.user
    user_role = user.get("role") if user else "user"
    my_role = (ws.get("my_role") if ws else None) or user_role
    all_ws = getattr(request.state, "workspaces", None) or []
    current_ws_id = str(ws.get("id")) if ws and ws.get("id") else None
    shared_workspaces = [
        w for w in all_ws if w.get("is_shared") and str(w.get("id")) != current_ws_id
    ]
    return templates.TemplateResponse(
        request=request,
        name="pipelines.html",
        context={
            "request": request,
            "page": "pipelines",
            "workspace": ws,
            "shared_workspaces": shared_workspaces,
            "user": user,
            "my_role": my_role,
        },
    )


@app.get("/bundles", response_class=HTMLResponse)
async def bundles(request: Request):
    ws = request.state.workspace
    user = request.state.user
    user_role = user.get("role") if user else "user"
    my_role = (ws.get("my_role") if ws else None) or user_role
    all_ws = getattr(request.state, "workspaces", None) or []
    current_ws_id = str(ws.get("id")) if ws and ws.get("id") else None
    shared_workspaces = [
        w for w in all_ws if w.get("is_shared") and str(w.get("id")) != current_ws_id
    ]
    return templates.TemplateResponse(
        request=request,
        name="bundles.html",
        context={
            "request": request,
            "page": "bundles",
            "workspace": ws,
            "shared_workspaces": shared_workspaces,
            "user": user,
            "my_role": my_role,
        },
    )


@app.get("/notebooks", response_class=HTMLResponse)
async def notebooks(request: Request):
    ws = request.state.workspace
    user = request.state.user
    user_role = user.get("role") if user else "user"
    my_role = (ws.get("my_role") if ws else None) or user_role
    all_ws = getattr(request.state, "workspaces", None) or []
    current_ws_id = str(ws.get("id")) if ws and ws.get("id") else None
    shared_workspaces = [
        w for w in all_ws if w.get("is_shared") and str(w.get("id")) != current_ws_id
    ]
    return templates.TemplateResponse(
        request=request,
        name="notebooks.html",
        context={
            "request": request,
            "page": "notebooks",
            "workspace": ws,
            "shared_workspaces": shared_workspaces,
            "my_role": my_role,
            "user": user,
        },
    )


def _get_workspace_connectors(workspace_slug: str | None, stats: dict[str, Any]) -> dict[str, Any]:
    return connector_registry.resolve_workspace_feeds(workspace_slug, stats)


@app.get("/ingest", response_class=HTMLResponse)
async def ingest(request: Request):
    user = getattr(request.state, "user", None) or {}
    ws = getattr(request.state, "workspace", None) or {}
    slug = ws.get("slug")
    catalogs = _resolve_ui_catalogs(request)
    stats = _fetch_bucket_stats(request, slug)
    catalogs = _resolve_ui_catalogs(request)
    feeds_data = _get_workspace_connectors(workspace_slug=slug, stats=stats)
    active_feeds = feeds_data["active_feeds"]
    community_connectors = feeds_data["community_connectors"]
    categories = feeds_data["categories"]
    category_counts = feeds_data.get("category_counts", {})

    all_ws = getattr(request.state, "workspaces", None) or []
    current_ws_id = str(ws.get("id")) if ws and ws.get("id") else None
    shared_workspaces = [
        w for w in all_ws if w.get("is_shared") and str(w.get("id")) != current_ws_id
    ]
    is_superadmin = user.get("role") in ("superadmin", "admin")
    my_role = user.get("role") if is_superadmin else (ws.get("my_role") or ws.get("role") or "read")

    return templates.TemplateResponse(
        request=request,
        name="ingest.html",
        context={
            "request": request,
            "stats": stats,
            "active_feeds": active_feeds,
            "community_connectors": community_connectors,
            "categories": categories,
            "category_counts": category_counts,
            "connectors": active_feeds if active_feeds else community_connectors,
            "catalogs": catalogs,
            "page": "ingest",
            "workspace": ws,
            "shared_workspaces": shared_workspaces,
            "my_role": my_role,
            "user": user,
        },
    )


@app.post("/api/ingest/preview-file")
@app.post("/ingest/preview-file")
@app.post("/api/catalog/preview-file")
@app.post("/catalog/preview-file")
async def api_ingest_preview_file(
    request: Request,
    file: UploadFile = File(...),
):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)

    try:
        content = await file.read()
        res = ingest_service.preview_uploaded_file(content, file.filename or "data.csv")
        return JSONResponse(res, status_code=200 if res.get("ok") else 400)
    except Exception as exc:
        logger.error("Failed to preview file: %s", exc)
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=500)


@app.post("/api/ingest/create-table-from-file")
@app.post("/ingest/create-table-from-file")
@app.post("/api/catalog/create-table-from-file")
@app.post("/catalog/create-table-from-file")
async def api_ingest_create_table_from_file(
    request: Request,
    file: UploadFile = File(...),
    catalog_id: str = Form(...),
    schema_id: str = Form(...),
    schema_name: str | None = Form(None),
    table_name: str = Form(...),
    format: str | None = Form(None),
    mode: str = Form("create_new"),
    description: str | None = Form(None),
    columns_json: str | None = Form(None),
):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)

    user = getattr(request.state, "user", None) or {}
    ws = getattr(request.state, "workspace", None) or {}
    ws_slug = (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None)) or "default"
    ws_id = str(ws.get("id")) if isinstance(ws, dict) and ws.get("id") else None

    is_superadmin = user.get("role") in ("superadmin", "admin")
    my_role = user.get("role") if is_superadmin else (ws.get("my_role") or ws.get("role") or "read")
    if my_role not in ("admin", "write", "superadmin", "owner"):
        return JSONResponse(
            {
                "ok": False,
                "error": "Write or Admin workspace permissions required to create tables",
            },
            status_code=403,
        )

    filename = file.filename or "upload"
    clean_table_name = ingest_service.slugify(table_name)
    if not clean_table_name:
        return JSONResponse({"ok": False, "error": "Invalid table name"}, status_code=400)

    column_overrides = None
    if columns_json:
        try:
            parsed = json.loads(columns_json)
            if isinstance(parsed, list) and parsed:
                column_overrides = parsed
        except Exception:
            pass

    try:
        content = await file.read()
        parquet_path, columns, row_count = ingest_service.convert_to_parquet_file(
            content, filename, column_overrides=column_overrides
        )
    except Exception as exc:
        return JSONResponse(
            {"ok": False, "error": f"File conversion failed: {exc}"}, status_code=400
        )

    try:
        catalogs = _resolve_ui_catalogs(request)
        target_catalog = next((c for c in catalogs if str(c.get("id")) == str(catalog_id)), None)
        if not target_catalog:
            return JSONResponse(
                {"ok": False, "error": "Target catalog not found or access denied"}, status_code=404
            )

        cat_slug = target_catalog.get("slug") or target_catalog.get("name") or "default"

        actual_schema_id = schema_id
        target_schema = None
        if schema_id == "new":
            if not schema_name or not schema_name.strip():
                return JSONResponse(
                    {"ok": False, "error": "Schema name required for new schema"}, status_code=400
                )
            clean_schema_name = ingest_service.slugify(schema_name)
            created_schema = _backend_post(
                f"/api/catalogs/{catalog_id}/schemas",
                token,
                {
                    "name": clean_schema_name,
                    "description": "Schema created via Add Data wizard",
                },
                workspace_id=ws_id,
                workspace_slug=ws_slug,
            )
            if not created_schema or not created_schema.get("id"):
                return JSONResponse(
                    {"ok": False, "error": "Failed to create new schema"}, status_code=500
                )
            actual_schema_id = str(created_schema["id"])
            target_schema = created_schema
        else:
            target_schema = next(
                (
                    s
                    for s in target_catalog.get("schemas", [])
                    if str(s.get("id")) == str(schema_id)
                ),
                None,
            )
            if not target_schema:
                return JSONResponse(
                    {"ok": False, "error": "Target schema not found"}, status_code=404
                )

        sch_slug = target_schema.get("slug") or target_schema.get("name") or "bronze"

        existing_table = next(
            (
                t
                for t in target_schema.get("tables", [])
                if t.get("slug") == clean_table_name or t.get("name") == clean_table_name
            ),
            None,
        )

        if existing_table and mode == "create_new":
            return JSONResponse(
                {
                    "ok": False,
                    "error": f"Table '{clean_table_name}' already exists in schema '{sch_slug}'. Choose a different name or select 'Append / Overwrite' mode.",
                },
                status_code=409,
            )

        s3_key, s3_path_pattern = ingest_service.build_managed_hive_path(
            workspace_slug=ws_slug,
            catalog_slug=cat_slug,
            schema_slug=sch_slug,
            table_slug=clean_table_name,
            mode=mode,
        )

        s3 = _s3_client()
        s3.upload_file(parquet_path, MINIO_BUCKET, s3_key)

        table_id = None
        if existing_table:
            table_id = str(existing_table["id"])
            _backend_patch(
                f"/api/catalogs/{catalog_id}/schemas/{actual_schema_id}/tables/{table_id}",
                token,
                {
                    "s3_path_pattern": s3_path_pattern,
                    "column_defs": columns,
                    "description": description or existing_table.get("description"),
                },
                workspace_id=ws_id,
                workspace_slug=ws_slug,
            )
        else:
            table_payload = {
                "name": clean_table_name,
                "description": description or f"Managed table ingested from {filename}",
                "s3_path_pattern": s3_path_pattern,
                "column_defs": columns,
            }
            if format:
                table_payload["format"] = format
            res_table = _backend_post(
                f"/api/catalogs/{catalog_id}/schemas/{actual_schema_id}/tables",
                token,
                table_payload,
                workspace_id=ws_id,
                workspace_slug=ws_slug,
            )
            if not res_table or not res_table.get("id"):
                return JSONResponse(
                    {"ok": False, "error": "Failed to register table metadata"}, status_code=500
                )
            table_id = str(res_table["id"])

        try:
            with duckdb_pool_instance.acquire() as con:
                con.execute(f'CREATE SCHEMA IF NOT EXISTS "{sch_slug}"')
                con.execute(
                    f'CREATE OR REPLACE VIEW "{sch_slug}"."{clean_table_name}" AS '
                    f"SELECT * FROM read_parquet('{s3_path_pattern}')"
                )
        except Exception as v_exc:
            logger.warning(
                "Could not register local DuckDB view for %s.%s: %s",
                sch_slug,
                clean_table_name,
                v_exc,
            )

        return JSONResponse(
            {
                "ok": True,
                "table_id": table_id,
                "catalog_slug": cat_slug,
                "schema_slug": sch_slug,
                "table_name": clean_table_name,
                "s3_path_pattern": s3_path_pattern,
                "columns": columns,
                "row_count": row_count,
                "sql_view": f"{sch_slug}.{clean_table_name}",
                "sql_url": f'/sql?query=SELECT * FROM "{sch_slug}"."{clean_table_name}" LIMIT 10',
                "catalog_url": f"/catalog#{cat_slug}",
            }
        )
    finally:
        if os.path.exists(parquet_path):
            try:
                os.remove(parquet_path)
            except OSError:
                pass


@app.post("/api/catalog/{catalog_id}/schemas")
async def api_catalog_create_schema(request: Request, catalog_id: str):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    ws = getattr(request.state, "workspace", None) or {}
    ws_slug = (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None)) or "default"
    ws_id = str(ws.get("id")) if isinstance(ws, dict) and ws.get("id") else None

    body = await request.json()
    name = (body.get("name") or "").strip()
    if not name:
        return JSONResponse({"ok": False, "error": "Schema name is required"}, status_code=400)
    description = body.get("description")

    res = _backend_post(
        f"/api/catalogs/{catalog_id}/schemas",
        token,
        {"name": name, "description": description},
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if not res or not res.get("id"):
        err_msg = "Failed to create schema"
        if isinstance(res, dict) and res.get("detail"):
            err_msg = res["detail"]
        return JSONResponse({"ok": False, "error": err_msg}, status_code=400)
    return JSONResponse({"ok": True, "schema": res})


@app.post("/api/catalog/create-table-from-toon")
@app.post("/catalog/create-table-from-toon")
async def api_catalog_create_table_from_toon(
    request: Request,
    catalog_id: str = Form(...),
    schema_id: str = Form(...),
    table_name: str = Form(...),
    description: str | None = Form(None),
    toon: str | None = Form(None),
    columns_json: str | None = Form(None),
):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)

    user = getattr(request.state, "user", None) or {}
    ws = getattr(request.state, "workspace", None) or {}
    ws_slug = (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None)) or "default"
    ws_id = str(ws.get("id")) if isinstance(ws, dict) and ws.get("id") else None

    is_superadmin = user.get("role") in ("superadmin", "admin")
    my_role = user.get("role") if is_superadmin else (ws.get("my_role") or ws.get("role") or "read")
    if my_role not in ("admin", "write", "superadmin", "owner"):
        return JSONResponse(
            {
                "ok": False,
                "error": "Write or Admin workspace permissions required to create tables",
            },
            status_code=403,
        )

    clean_table_name = ingest_service.slugify(table_name)
    if not clean_table_name:
        return JSONResponse({"ok": False, "error": "Invalid table name"}, status_code=400)

    # Resolve columns
    columns: list[dict[str, Any]] = []
    if columns_json:
        try:
            parsed = json.loads(columns_json)
            if isinstance(parsed, list):
                columns = parsed
        except Exception:
            pass

    if not columns and toon:
        spec = toon_to_table_spec(toon)
        columns = spec.get("columns", [])
        if not description and spec.get("description"):
            description = spec["description"]

    if not columns:
        columns = [
            {"name": "id", "type": "VARCHAR", "description": "Primary key", "nullable": False},
            {
                "name": "created_at",
                "type": "TIMESTAMP",
                "description": "Creation timestamp",
                "nullable": True,
            },
        ]

    # Verify target catalog and schema
    catalogs = _resolve_ui_catalogs(request)
    target_catalog = next((c for c in catalogs if str(c.get("id")) == str(catalog_id)), None)
    if not target_catalog:
        return JSONResponse(
            {"ok": False, "error": "Target catalog not found or access denied"}, status_code=404
        )

    cat_slug = target_catalog.get("slug") or target_catalog.get("name") or "default"
    target_schema = next(
        (s for s in target_catalog.get("schemas", []) if str(s.get("id")) == str(schema_id)),
        None,
    )
    if not target_schema:
        return JSONResponse({"ok": False, "error": "Target schema not found"}, status_code=404)

    sch_slug = target_schema.get("slug") or target_schema.get("name") or "bronze"

    # Build Hive path
    s3_key, s3_path_pattern = ingest_service.build_managed_hive_path(
        workspace_slug=ws_slug,
        catalog_slug=cat_slug,
        schema_slug=sch_slug,
        table_slug=clean_table_name,
        mode="create_new",
    )

    parquet_path = ingest_service.create_empty_parquet_file(columns)
    try:
        s3 = _s3_client()
        s3.upload_file(parquet_path, MINIO_BUCKET, s3_key)
    finally:
        if os.path.exists(parquet_path):
            try:
                os.remove(parquet_path)
            except OSError:
                pass

    # Register table in catalog backend
    res_table = _backend_post(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}/tables",
        token,
        {
            "name": clean_table_name,
            "description": description or f"Managed table {clean_table_name}",
            "s3_path_pattern": s3_path_pattern,
            "column_defs": columns,
        },
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if not res_table or not res_table.get("id"):
        return JSONResponse(
            {"ok": False, "error": "Failed to register table metadata"}, status_code=500
        )

    table_id = str(res_table["id"])

    # Register DuckDB view
    try:
        with duckdb_pool_instance.acquire() as con:
            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{sch_slug}"')
            con.execute(
                f'CREATE OR REPLACE VIEW "{sch_slug}"."{clean_table_name}" AS '
                f"SELECT * FROM read_parquet('{s3_path_pattern}')"
            )
    except Exception as v_exc:
        logger.warning(
            "Could not register local DuckDB view for %s.%s: %s", sch_slug, clean_table_name, v_exc
        )

    return JSONResponse(
        {
            "ok": True,
            "table_id": table_id,
            "catalog_slug": cat_slug,
            "schema_slug": sch_slug,
            "table_name": clean_table_name,
            "s3_path_pattern": s3_path_pattern,
            "columns": columns,
            "row_count": 0,
            "sql_view": f"{sch_slug}.{clean_table_name}",
            "sql_url": f'/sql?query=SELECT * FROM "{sch_slug}"."{clean_table_name}" LIMIT 10',
            "catalog_url": f"/catalog#{cat_slug}",
        }
    )


@app.post("/api/catalog/ai/prompt-to-table")
async def api_catalog_ai_prompt_to_table(request: Request):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    body = await request.json()
    res = _backend_post("/api/ai/table-from-prompt", token, body)
    if not res:
        try:
            import ai_service

            res = ai_service.generate_table_from_prompt(
                prompt=body.get("prompt", ""),
                catalog=body.get("catalog"),
                schema=body.get("schema"),
                model=body.get("model"),
            )
        except Exception as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=500)
    return JSONResponse(res)


@app.post("/api/catalog/ai/generate-description")
@app.post("/api/ai/generate-description")
@app.post("/api/catalog/ai/enrich-table")
@app.post("/api/ai/enrich-table")
async def api_catalog_ai_generate_description(request: Request):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    try:
        body = await request.json()
    except Exception:
        body = {}
    ws = getattr(request.state, "workspace", None)
    ws_id = (
        (str(ws["id"]) if ws and isinstance(ws, dict) and "id" in ws else None)
        or request.cookies.get("lake_workspace_id")
        or request.cookies.get("lake_active_workspace")
    )
    ws_slug = (ws.get("slug") if ws and isinstance(ws, dict) else None) or request.cookies.get(
        "lake_workspace_slug"
    )
    if not body.get("name") and body.get("table_name"):
        body["name"] = body["table_name"]

    res, err = _backend_post_with_error(
        "/api/ai/generate-description",
        token,
        body,
        workspace_id=ws_id,
        workspace_slug=ws_slug,
        timeout=30.0,
    )
    if not res:
        try:
            import ai_service

            res = ai_service.generate_semantic_description(
                asset_type=body.get("asset_type", "table"),
                name=body.get("name") or body.get("table_name", ""),
                catalog_name=body.get("catalog_name"),
                schema_name=body.get("schema_name"),
                columns=body.get("columns"),
                model=body.get("model"),
                sample_rows=body.get("sample_rows"),
            )
        except Exception as exc:
            return JSONResponse({"ok": False, "error": err or str(exc)}, status_code=500)
    return JSONResponse(res)


@app.get("/api/catalog/{catalog_id}/schemas/{schema_id}/toon")
async def api_catalog_schema_toon(request: Request, catalog_id: str, schema_id: str):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    res = _backend_get(f"/api/catalogs/{catalog_id}/schemas/{schema_id}/toon", token)
    if not res:
        return JSONResponse({"ok": False, "error": "Failed to fetch schema TOON"}, status_code=404)
    return JSONResponse(res)


@app.get("/api/catalog/{catalog_id}/schemas/{schema_id}/tables/{table_id}/toon")
async def api_catalog_table_toon(request: Request, catalog_id: str, schema_id: str, table_id: str):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    res = _backend_get(
        f"/api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}/toon", token
    )
    if not res:
        return JSONResponse({"ok": False, "error": "Failed to fetch table TOON"}, status_code=404)
    return JSONResponse(res)


@app.post("/api/ingest/register-s3-path")
async def api_ingest_register_s3_path(request: Request):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)

    user = getattr(request.state, "user", None) or {}
    ws = getattr(request.state, "workspace", None) or {}
    ws_slug = (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None)) or "default"
    ws_id = str(ws.get("id")) if isinstance(ws, dict) and ws.get("id") else None

    is_superadmin = user.get("role") in ("superadmin", "admin")
    my_role = user.get("role") if is_superadmin else (ws.get("my_role") or ws.get("role") or "read")
    if my_role not in ("admin", "write", "superadmin", "owner"):
        return JSONResponse(
            {
                "ok": False,
                "error": "Write or Admin workspace permissions required to register tables",
            },
            status_code=403,
        )

    try:
        data = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "Invalid JSON body"}, status_code=400)

    raw_path = (data.get("s3_path") or "").strip()
    catalog_id = data.get("catalog_id")
    schema_id = data.get("schema_id")
    schema_name = data.get("schema_name")
    table_name = (data.get("table_name") or "").strip()
    description = data.get("description")

    if not raw_path or not catalog_id or not schema_id or not table_name:
        return JSONResponse(
            {"ok": False, "error": "s3_path, catalog_id, schema_id, and table_name are required"},
            status_code=400,
        )

    try:
        jailed_s3 = ingest_service.validate_and_jail_s3_path(raw_path, ws_slug, bucket=MINIO_BUCKET)
    except ValueError as val_err:
        return JSONResponse({"ok": False, "error": str(val_err)}, status_code=400)

    try:
        with duckdb_pool_instance.acquire() as con:
            columns = ingest_service.inspect_s3_parquet_path(jailed_s3, con=con)
    except Exception as exc:
        return JSONResponse(
            {
                "ok": False,
                "error": f"Failed to inspect Parquet schema at '{jailed_s3}': {exc}. Ensure the path contains valid Parquet files.",
            },
            status_code=400,
        )

    clean_table_name = ingest_service.slugify(table_name)
    catalogs = _resolve_ui_catalogs(request)
    target_catalog = next((c for c in catalogs if str(c.get("id")) == str(catalog_id)), None)
    if not target_catalog:
        return JSONResponse({"ok": False, "error": "Catalog not found"}, status_code=404)

    cat_slug = target_catalog.get("slug") or target_catalog.get("name") or "default"
    actual_schema_id = schema_id
    target_schema = None

    if schema_id == "new":
        if not schema_name or not schema_name.strip():
            return JSONResponse(
                {"ok": False, "error": "Schema name required for new schema"}, status_code=400
            )
        clean_schema_name = ingest_service.slugify(schema_name)
        created_schema = _backend_post(
            f"/api/catalogs/{catalog_id}/schemas",
            token,
            {"name": clean_schema_name, "description": "Created via Add Data hub"},
            workspace_id=ws_id,
            workspace_slug=ws_slug,
        )
        if not created_schema or not created_schema.get("id"):
            return JSONResponse(
                {"ok": False, "error": "Failed to create new schema"}, status_code=500
            )
        actual_schema_id = str(created_schema["id"])
        target_schema = created_schema
    else:
        target_schema = next(
            (s for s in target_catalog.get("schemas", []) if str(s.get("id")) == str(schema_id)),
            None,
        )
        if not target_schema:
            return JSONResponse({"ok": False, "error": "Target schema not found"}, status_code=404)

    sch_slug = target_schema.get("slug") or target_schema.get("name") or "bronze"

    res_table = _backend_post(
        f"/api/catalogs/{catalog_id}/schemas/{actual_schema_id}/tables",
        token,
        {
            "name": clean_table_name,
            "description": description or f"Registered from {jailed_s3}",
            "s3_path_pattern": jailed_s3,
            "column_defs": columns,
        },
        workspace_id=ws_id,
        workspace_slug=ws_slug,
    )
    if not res_table or not res_table.get("id"):
        return JSONResponse(
            {"ok": False, "error": "Failed to register table metadata"}, status_code=500
        )

    table_id = str(res_table["id"])

    try:
        with duckdb_pool_instance.acquire() as con:
            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{sch_slug}"')
            con.execute(
                f'CREATE OR REPLACE VIEW "{sch_slug}"."{clean_table_name}" AS '
                f"SELECT * FROM read_parquet('{jailed_s3}')"
            )
    except Exception as v_exc:
        logger.warning("Could not register local DuckDB view: %s", v_exc)

    return JSONResponse(
        {
            "ok": True,
            "table_id": table_id,
            "catalog_slug": cat_slug,
            "schema_slug": sch_slug,
            "table_name": clean_table_name,
            "s3_path_pattern": jailed_s3,
            "columns": columns,
            "sql_view": f"{sch_slug}.{clean_table_name}",
            "sql_url": f'/sql?query=SELECT * FROM "{sch_slug}"."{clean_table_name}" LIMIT 10',
            "catalog_url": f"/catalog#{cat_slug}",
        }
    )


@app.get("/api/ingest/connectors")
async def api_ingest_connectors(request: Request):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    ws = getattr(request.state, "workspace", None) or {}
    slug = ws.get("slug")
    stats = _fetch_bucket_stats(request, slug)
    feeds_data = _get_workspace_connectors(workspace_slug=slug, stats=stats)
    return JSONResponse(
        {
            "ok": True,
            "active_feeds": feeds_data["active_feeds"],
            "community_connectors": feeds_data["community_connectors"],
            "categories": feeds_data["categories"],
            "category_counts": feeds_data.get("category_counts", {}),
            "connectors": feeds_data["community_connectors"],
        }
    )


@app.get("/ai", response_class=HTMLResponse)
async def ai_get(request: Request):
    catalogs = _resolve_ui_catalogs(request)
    ws = getattr(request.state, "workspace", None)
    return templates.TemplateResponse(
        request=request,
        name="ai.html",
        context={
            "request": request,
            "page": "ai",
            "result": None,
            "question": "",
            "example_questions": EXAMPLE_QUESTIONS,
            "catalogs": catalogs,
            "default_datasets": duckdb_ai.get_default_datasets(MINIO_BUCKET),
            "sql_ai_functions": duckdb_ai.SQL_AI_FUNCTIONS,
            "workspace": ws,
        },
    )


@app.post("/ai", response_class=HTMLResponse)
async def ai_post(request: Request, question: str = Form(...)):
    ws = getattr(request.state, "workspace", None)
    ws_slug = (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None)) or "default"
    catalogs = _resolve_ui_catalogs(request)
    shared_workspaces_catalogs = _resolve_ui_shared_catalogs(request)
    all_catalogs = list(catalogs or [])
    for group in shared_workspaces_catalogs or []:
        all_catalogs.extend(group.get("catalogs") or [])
    result = _ai_query(question, workspace_slug=ws_slug, catalogs=all_catalogs)
    return templates.TemplateResponse(
        request=request,
        name="ai.html",
        context={
            "request": request,
            "page": "ai",
            "result": result,
            "question": question,
            "example_questions": EXAMPLE_QUESTIONS,
            "catalogs": catalogs,
            "default_datasets": duckdb_ai.get_default_datasets(MINIO_BUCKET),
            "sql_ai_functions": duckdb_ai.SQL_AI_FUNCTIONS,
            "workspace": ws,
        },
    )


@app.get("/anomalies", response_class=HTMLResponse)
async def anomalies(request: Request):
    ws = getattr(request.state, "workspace", None)
    return templates.TemplateResponse(
        request=request,
        name="anomalies.html",
        context={"request": request, "page": "anomalies", "workspace": ws},
    )


@app.post("/anomalies/scan", response_class=HTMLResponse)
async def anomalies_scan(
    request: Request, source: str = Form(""), contamination: float = Form(0.05)
):
    token = request.cookies.get("lake_token")
    ws = getattr(request.state, "workspace", None)
    result = None
    error = None
    if ws and token:
        ws_id = str(ws.get("id"))
        payload = {"source": source.strip() or None, "contamination": contamination}
        res = _backend_post(f"/api/workspaces/{ws_id}/anomalies/detect", token, json=payload)
        if isinstance(res, dict) and res.get("ok"):
            result = res.get("summary")
        else:
            error = res.get("error") if isinstance(res, dict) else "Scan failed"
    return templates.TemplateResponse(
        request=request,
        name="anomalies.html",
        context={
            "request": request,
            "page": "anomalies",
            "workspace": ws,
            "result": result,
            "error": error,
            "source": source,
        },
    )


@app.get("/workspace/switch/{workspace_id}")
async def switch_workspace(workspace_id: str, request: Request):
    referer = request.headers.get("referer", "/")
    resp = RedirectResponse(url=referer, status_code=302)
    resp.set_cookie(_WORKSPACE_COOKIE, workspace_id, max_age=30 * 24 * 3600, samesite="lax")
    return resp


def _build_backend_headers(
    token: str,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {token}"}
    if workspace_id:
        headers["X-Workspace-Id"] = str(workspace_id)
    if workspace_slug:
        headers["X-Workspace-Slug"] = str(workspace_slug)
    return headers


def _backend_get(
    path: str,
    token: str,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
) -> dict | list | None:
    try:
        with httpx.Client(timeout=5) as client:
            resp = client.get(
                f"{BACKEND_URL}{path}",
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
            )
        if resp.status_code == 200:
            return resp.json()
    except Exception:
        pass
    return None


async def _backend_get_async(
    path: str,
    token: str,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
) -> dict | list | None:
    try:
        async with httpx.AsyncClient(timeout=5) as client:
            resp = await client.get(
                f"{BACKEND_URL}{path}",
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
            )
        if resp.status_code == 200:
            return resp.json()
    except Exception:
        pass
    return None


def _backend_post_with_error(
    path: str,
    token: str,
    json: dict,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
    timeout: float = 5.0,
) -> tuple[dict | None, str | None]:
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.post(
                f"{BACKEND_URL}{path}",
                json=json,
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
            )
        if resp.status_code in (200, 201, 202):
            return resp.json(), None

        try:
            err_data = resp.json()
            if isinstance(err_data, dict) and "detail" in err_data:
                detail = err_data["detail"]
                if isinstance(detail, list):
                    messages = [
                        item.get("msg", str(item)) if isinstance(item, dict) else str(item)
                        for item in detail
                    ]
                    return None, "; ".join(messages)
                return None, str(detail)
        except Exception:
            pass

        if resp.text.strip():
            return None, resp.text.strip()
        return None, f"Request failed with status {resp.status_code}"
    except httpx.TimeoutException:
        return None, "Backend request timed out"
    except Exception:
        return None, "Backend service unreachable"


def _backend_post(
    path: str,
    token: str,
    json: dict,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
) -> dict | None:
    data, _ = _backend_post_with_error(path, token, json, workspace_id, workspace_slug)
    return data


def _backend_patch_with_error(
    path: str,
    token: str,
    json: dict,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
    timeout: float = 5.0,
) -> tuple[dict | None, str | None]:
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.patch(
                f"{BACKEND_URL}{path}",
                json=json,
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
            )
        if resp.status_code in (200, 201, 202):
            return resp.json(), None
        try:
            err_data = resp.json()
            if isinstance(err_data, dict) and "detail" in err_data:
                detail = err_data["detail"]
                if isinstance(detail, list):
                    messages = [
                        item.get("msg", str(item)) if isinstance(item, dict) else str(item)
                        for item in detail
                    ]
                    return None, "; ".join(messages)
                return None, str(detail)
        except Exception:
            pass
        if resp.text.strip():
            return None, resp.text.strip()
        return None, f"Request failed with status {resp.status_code}"
    except httpx.TimeoutException:
        return None, "Backend request timed out"
    except Exception:
        return None, "Backend service unreachable"


def _backend_patch(
    path: str,
    token: str,
    json: dict,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
) -> dict | None:
    try:
        with httpx.Client(timeout=5) as client:
            resp = client.patch(
                f"{BACKEND_URL}{path}",
                json=json,
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
            )
        if resp.status_code == 200:
            return resp.json()
    except Exception:
        pass
    return None


def _backend_delete(
    path: str,
    token: str,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
) -> bool:
    try:
        with httpx.Client(timeout=5) as client:
            resp = client.delete(
                f"{BACKEND_URL}{path}",
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
            )
        return resp.status_code in (200, 204)
    except Exception:
        pass
    return False


def _backend_delete_with_error(
    path: str,
    token: str,
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
    timeout: float = 5.0,
) -> tuple[dict | None, str | None]:
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.delete(
                f"{BACKEND_URL}{path}",
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
            )
        if resp.status_code in (200, 204):
            try:
                return resp.json(), None
            except Exception:
                return {"status": "ok"}, None
        try:
            err = resp.json().get("detail")
            return None, str(err or resp.text)
        except Exception:
            return None, resp.text or f"Error {resp.status_code}"
    except Exception as exc:
        return None, str(exc)


# ── Settings: Account ─────────────────────────────────────────────────────


@app.get("/settings/account", response_class=HTMLResponse)
async def settings_account_get(request: Request):
    token = request.cookies.get("lake_token")
    profile = _backend_get("/api/auth/me", token) if token else None
    sessions = _backend_get("/api/auth/sessions", token) if token else []
    tokens = _backend_get("/api/auth/tokens?include_revoked=true", token) if token else []
    workspaces = _backend_get("/api/workspaces", token) if token else []
    saved = request.query_params.get("saved")
    password_saved = request.query_params.get("password_saved")
    password_error = request.query_params.get("password_error")
    token_error = request.query_params.get("token_error")
    new_token_secret = request.query_params.get("new_token")
    new_token_name = request.query_params.get("token_name")
    return templates.TemplateResponse(
        request=request,
        name="settings/account.html",
        context={
            "request": request,
            "page": "settings_account",
            "saved": saved,
            "password_saved": password_saved,
            "password_error": password_error,
            "token_error": token_error,
            "new_token_secret": new_token_secret,
            "new_token_name": new_token_name,
            "profile": profile,
            "sessions": sessions or [],
            "tokens": tokens or [],
            "workspaces": workspaces or [],
        },
    )


@app.post("/settings/account", response_class=HTMLResponse)
async def settings_account_post(request: Request, display_name: str = Form(...)):
    token = request.cookies.get("lake_token")
    if token:
        _backend_patch("/api/auth/me", token, {"display_name": display_name})
    return RedirectResponse(url="/settings/account?saved=1", status_code=302)


@app.post("/settings/account/password", response_class=HTMLResponse)
async def settings_account_password_post(
    request: Request,
    current_password: str = Form(...),
    new_password: str = Form(...),
    confirm_password: str = Form(...),
):
    token = request.cookies.get("lake_token")
    if not token:
        return RedirectResponse(url="/login", status_code=302)

    if new_password != confirm_password:
        err = urllib.parse.quote_plus("New passwords do not match.")
        return RedirectResponse(url=f"/settings/account?password_error={err}", status_code=302)

    if len(new_password) < 8:
        err = urllib.parse.quote_plus("New password must be at least 8 characters long.")
        return RedirectResponse(url=f"/settings/account?password_error={err}", status_code=302)

    data, err = _backend_post_with_error(
        "/api/auth/change-password",
        token,
        {"current_password": current_password, "new_password": new_password},
    )

    if err:
        return RedirectResponse(
            url=f"/settings/account?password_error={urllib.parse.quote_plus(err)}",
            status_code=302,
        )

    resp = RedirectResponse(url="/settings/account?password_saved=1", status_code=302)
    if data and isinstance(data, dict) and data.get("token"):
        new_token = data["token"]
        try:
            payload = jwt.decode(new_token, AUTH_SECRET_KEY, algorithms=["HS256"])
            exp = payload.get("exp")
            max_age = int(exp - time.time()) if exp else None
        except Exception:
            max_age = None
        resp.set_cookie("lake_token", new_token, max_age=max_age, httponly=True, samesite="lax")
    return resp


@app.post("/settings/account/sessions/{session_id}/revoke")
async def settings_account_session_revoke_post(request: Request, session_id: str):
    token = request.cookies.get("lake_token")
    if token:
        _backend_delete(f"/api/auth/sessions/{session_id}", token)
    return RedirectResponse(url="/settings/account?saved=revoked", status_code=302)


@app.post("/settings/account/sessions/revoke-others")
async def settings_account_session_revoke_others_post(request: Request):
    token = request.cookies.get("lake_token")
    if token:
        _backend_post("/api/auth/sessions/revoke-others", token, {})
    return RedirectResponse(url="/settings/account?saved=revoked_others", status_code=302)


# ── Settings: Personal Access Tokens ──────────────────────────────────────


@app.post("/settings/account/tokens")
async def settings_account_tokens_post(
    request: Request,
    name: str = Form(...),
    lifetime_days: str = Form("30"),
    workspace_ids: list[str] = Form(default=[]),
    workspace_id: str = Form(""),
    workspace_access_json: str = Form(""),
    scopes: list[str] = Form(default=[]),
):
    token = request.cookies.get("lake_token")
    if not token:
        return RedirectResponse(url="/login", status_code=302)

    try:
        days = int(lifetime_days) if lifetime_days and lifetime_days != "never" else None
    except ValueError:
        days = 30

    import json

    ws_access = {}
    if workspace_access_json and workspace_access_json.strip():
        try:
            ws_access = json.loads(workspace_access_json)
        except Exception:
            ws_access = {}

    selected_wids = [w.strip() for w in workspace_ids if w and w.strip()]
    if not selected_wids and workspace_id and workspace_id.strip():
        selected_wids = [workspace_id.strip()]

    if not selected_wids and ws_access:
        selected_wids = list(ws_access.keys())

    if not ws_access and selected_wids:
        ws_access = {wid: "read" for wid in selected_wids}

    if not selected_wids:
        return RedirectResponse(
            url="/settings/account?token_error="
            + urllib.parse.quote_plus("You must explicitly grant access to at least one workspace.")
            + "#tokens",
            status_code=302,
        )

    if not scopes and ws_access:
        derived_scopes = set()
        for r in ws_access.values():
            if r == "read":
                derived_scopes.add("read")
            elif r == "write":
                derived_scopes.update(["read", "write"])
            elif r == "admin":
                derived_scopes.update(["read", "write", "admin"])
        scopes = sorted(derived_scopes)

    if not scopes:
        return RedirectResponse(
            url="/settings/account?token_error="
            + urllib.parse.quote_plus("You must explicitly select at least one permission scope.")
            + "#tokens",
            status_code=302,
        )

    payload = {
        "name": name,
        "lifetime_days": days,
        "workspace_ids": selected_wids,
        "workspace_access": ws_access,
        "scopes": scopes,
    }
    data, err = _backend_post_with_error("/api/auth/tokens", token, payload)
    if err:
        return RedirectResponse(
            url=f"/settings/account?token_error={urllib.parse.quote_plus(err)}#tokens",
            status_code=302,
        )
    return RedirectResponse(
        url=f"/settings/account?saved=token_created&new_token={urllib.parse.quote_plus(data['token'])}&token_name={urllib.parse.quote_plus(data['name'])}#tokens",
        status_code=302,
    )


@app.post("/settings/account/tokens/{token_id}/revoke")
async def settings_account_token_revoke_post(request: Request, token_id: str):
    token = request.cookies.get("lake_token")
    if token:
        _backend_delete(f"/api/auth/tokens/{token_id}", token)
    return RedirectResponse(url="/settings/account?saved=token_revoked#tokens", status_code=302)


@app.post("/api/auth/tokens")
async def ui_api_auth_tokens_create(request: Request):
    token = request.cookies.get("lake_token")
    if not token:
        raise HTTPException(401, "Not authenticated")
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(400, "Invalid JSON")
    data, err = _backend_post_with_error("/api/auth/tokens", token, body)
    if err:
        raise HTTPException(400, err)
    return data


@app.get("/api/auth/tokens")
async def ui_api_auth_tokens_list(request: Request, include_revoked: bool = False):
    token = request.cookies.get("lake_token")
    if not token:
        raise HTTPException(401, "Not authenticated")
    return (
        _backend_get(f"/api/auth/tokens?include_revoked={str(include_revoked).lower()}", token)
        or []
    )


@app.delete("/api/auth/tokens/{token_id}")
async def ui_api_auth_tokens_delete(request: Request, token_id: str):
    token = request.cookies.get("lake_token")
    if not token:
        raise HTTPException(401, "Not authenticated")
    ok = _backend_delete(f"/api/auth/tokens/{token_id}", token)
    if not ok:
        raise HTTPException(404, "Token not found or already revoked")
    return {"ok": True, "revoked_id": token_id}


# ── Settings: Workspace ───────────────────────────────────────────────────


@app.get("/settings/workspace", response_class=HTMLResponse)
async def settings_workspace_get(request: Request):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    members = []
    catalog_settings = {"owned": [], "shared": [], "shared_with_others": []}
    error = request.query_params.get("error")
    saved = request.query_params.get("saved")
    inbound_requests = []
    secret_scopes = []
    if ws and token:
        members = _backend_get(f"/api/workspaces/{ws['id']}/members", token) or []
        catalog_settings = (
            _backend_get(f"/api/workspaces/{ws['id']}/settings/catalogs", token) or catalog_settings
        )
        inbound_requests = (
            _backend_get(f"/api/workspaces/{ws['id']}/access/requests/inbound", token) or []
        )
        secret_scopes = (
            _backend_get(
                f"/api/v1/workspaces/{ws['id']}/secrets/scopes", token, workspace_id=ws["id"]
            )
            or []
        )
    return templates.TemplateResponse(
        request=request,
        name="settings/workspace.html",
        context={
            "request": request,
            "page": "settings_workspace",
            "members": members,
            "workspace": ws,
            "catalog_settings": catalog_settings,
            "inbound_requests": inbound_requests,
            "secret_scopes": secret_scopes,
            "secret_error": request.query_params.get("secret_error"),
            "error": error,
            "catalog_error": request.query_params.get("catalog_error"),
            "saved": saved,
        },
    )


@app.post("/settings/workspace/rename")
async def settings_workspace_rename(
    request: Request,
    name: str = Form(...),
    description: str = Form(""),
):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if ws and token:
        _backend_patch(
            f"/api/workspaces/{ws['id']}", token, {"name": name, "description": description}
        )
    return RedirectResponse(url="/settings/workspace?saved=1", status_code=302)


@app.get("/api/workspaces/{workspace_id}/candidate-members")
async def api_workspace_candidate_members(
    request: Request,
    workspace_id: str,
    q: str = "",
    limit: int = 20,
):
    token = request.cookies.get("lake_token")
    if not token:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    from urllib.parse import quote

    query_str = f"?limit={limit}"
    if q:
        query_str += f"&q={quote(q)}"
    result = await _backend_get_async(
        f"/api/workspaces/{workspace_id}/candidate-members{query_str}", token
    )
    if result is None:
        return JSONResponse([], status_code=200)
    return JSONResponse(result)


@app.post("/settings/workspace/members/add")
async def settings_workspace_add_member(
    request: Request,
    email: str = Form(...),
    role: str = Form("user"),
):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if ws and token:
        result = _backend_post(
            f"/api/workspaces/{ws['id']}/members",
            token,
            {"email": email, "role": role},
        )
        if result is None:
            return RedirectResponse(
                url="/settings/workspace?error=member_not_found", status_code=302
            )
    return RedirectResponse(url="/settings/workspace?saved=1", status_code=302)


@app.post("/settings/workspace/members/{user_id}/remove")
async def settings_workspace_remove_member(request: Request, user_id: str):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if ws and token:
        _backend_delete(f"/api/workspaces/{ws['id']}/members/{user_id}", token)
    return RedirectResponse(url="/settings/workspace", status_code=302)


@app.post("/settings/workspace/members/{user_id}/role")
async def settings_workspace_member_role(
    request: Request,
    user_id: str,
    role: str = Form(...),
):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if ws and token:
        _backend_patch(f"/api/workspaces/{ws['id']}/members/{user_id}", token, {"role": role})
    return RedirectResponse(url="/settings/workspace", status_code=302)


@app.delete("/api/workspaces/{workspace_id}/shares")
async def ui_disconnect_workspace_share(workspace_id: str, request: Request):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    active_ws = getattr(request.state, "workspace", None) or {}
    active_ws_id = (
        str(active_ws.get("id")) if isinstance(active_ws, dict) and active_ws.get("id") else ""
    )
    if active_ws_id:
        headers["X-Workspace-Id"] = active_ws_id
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.delete(
                f"{BACKEND_URL}/api/workspaces/{workspace_id}/shares",
                headers=headers,
                cookies=request.cookies,
            )
            if resp.status_code == 204:
                return Response(status_code=204)
            return JSONResponse(resp.json() if resp.content else {}, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.get("/api/workspaces/{workspace_id}/webhook-secret")
@app.get("/api/v1/workspaces/{workspace_id}/webhook-secret")
async def ui_get_workspace_webhook_secret(workspace_id: str, request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/workspaces/{workspace_id}/webhook-secret",
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json() if resp.content else {}, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/api/workspaces/{workspace_id}/webhook-secret/regenerate")
@app.post("/api/v1/workspaces/{workspace_id}/webhook-secret/regenerate")
async def ui_regenerate_workspace_webhook_secret(workspace_id: str, request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/workspaces/{workspace_id}/webhook-secret/regenerate",
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json() if resp.content else {}, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


# ── Settings: Workspace Secret Scopes & Keys ─────────────────────────────


@app.post("/settings/workspace/secrets/scopes/create")
async def settings_workspace_secret_scope_create(
    request: Request,
    name: str = Form(...),
    backend_type: str = Form("internal"),
):
    ws = request.state.workspace
    token = _get_request_token(request)
    if not ws or not token:
        return RedirectResponse(url="/settings/workspace", status_code=302)
    payload = {"name": name.strip(), "backend_type": backend_type.strip()}
    res, err = _backend_post_with_error(
        f"/api/v1/workspaces/{ws['id']}/secrets/scopes",
        token,
        payload,
        workspace_id=str(ws["id"]),
    )
    if err:
        msg = urllib.parse.quote(err)
        return RedirectResponse(
            url=f"/settings/workspace?secret_error={msg}#secret-scopes", status_code=302
        )
    return RedirectResponse(
        url="/settings/workspace?saved=scope_created#secret-scopes", status_code=302
    )


@app.post("/settings/workspace/secrets/scopes/{scope_id}/delete")
async def settings_workspace_secret_scope_delete(request: Request, scope_id: str):
    ws = request.state.workspace
    token = _get_request_token(request)
    if ws and token:
        _backend_delete(
            f"/api/v1/workspaces/{ws['id']}/secrets/scopes/{scope_id}",
            token,
            workspace_id=str(ws["id"]),
        )
    return RedirectResponse(
        url="/settings/workspace?saved=scope_deleted#secret-scopes", status_code=302
    )


@app.get("/api/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/keys")
async def api_workspace_secret_keys_list(
    request: Request, workspace_id: str, scope_identifier: str
):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    keys = _backend_get(
        f"/api/v1/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/keys",
        token or "",
        workspace_id=workspace_id,
    )
    return JSONResponse(keys if keys is not None else [])


@app.post("/api/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/keys")
async def api_workspace_secret_key_put(request: Request, workspace_id: str, scope_identifier: str):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    try:
        body = await request.json()
    except Exception:
        body = {}
    key = str(body.get("key") or "").strip()
    value = str(body.get("value") or "")
    if not key:
        return JSONResponse({"detail": "Secret key name is required"}, status_code=400)
    data, err = _backend_post_with_error(
        f"/api/v1/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/keys",
        token or "",
        {"key": key, "value": value},
        workspace_id=workspace_id,
    )
    if err:
        return JSONResponse({"detail": err}, status_code=400)
    return JSONResponse(data or {"status": "ok"})


@app.delete("/api/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/keys/{key}")
async def api_workspace_secret_key_delete(
    request: Request, workspace_id: str, scope_identifier: str, key: str
):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    ok = _backend_delete(
        f"/api/v1/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/keys/{key}",
        token or "",
        workspace_id=workspace_id,
    )
    return JSONResponse({"status": "deleted" if ok else "failed"})


@app.get("/api/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/acls")
async def api_workspace_secret_acls_list(
    request: Request, workspace_id: str, scope_identifier: str
):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    acls = _backend_get(
        f"/api/v1/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/acls",
        token or "",
        workspace_id=workspace_id,
    )
    return JSONResponse(acls if acls is not None else [])


@app.post("/api/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/acls")
async def api_workspace_secret_acl_set(request: Request, workspace_id: str, scope_identifier: str):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    try:
        body = await request.json()
    except Exception:
        body = {}
    p_type = str(body.get("principal_type") or "user").strip()
    p_id = str(body.get("principal_id") or "").strip()
    perm = str(body.get("permission") or "READ").strip().upper()
    if not p_id:
        return JSONResponse({"detail": "Principal ID is required"}, status_code=400)
    data, err = _backend_post_with_error(
        f"/api/v1/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/acls",
        token or "",
        {"principal_type": p_type, "principal_id": p_id, "permission": perm},
        workspace_id=workspace_id,
    )
    if err:
        return JSONResponse({"detail": err}, status_code=400)
    return JSONResponse(data or {"status": "ok"})


@app.delete("/api/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/acls/{acl_id}")
async def api_workspace_secret_acl_delete(
    request: Request, workspace_id: str, scope_identifier: str, acl_id: str
):
    token = _get_request_token(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    ok = _backend_delete(
        f"/api/v1/workspaces/{workspace_id}/secrets/scopes/{scope_identifier}/acls/{acl_id}",
        token or "",
        workspace_id=workspace_id,
    )
    return JSONResponse({"status": "deleted" if ok else "failed"})


# ── Settings: Admin ───────────────────────────────────────────────────────


@app.get("/settings/admin", response_class=HTMLResponse)
async def settings_admin_get(request: Request):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    users_list = _backend_get("/api/users", token) or []
    all_ws = _backend_get("/api/admin/workspaces", token) or []
    invitations_list = _backend_get("/api/admin/invitations", token) or []
    active_sessions = _backend_get("/api/admin/sessions", token) or []
    admin_settings = _backend_get("/api/admin/settings", token) or {
        "catalog_soft_delete_days": 30,
        "workspace_inactive_grace_period_days": 30,
        "session_inactivity_timeout_minutes": 60,
        "session_max_hours": 24,
        "gemini_api_key_configured": False,
        "gemini_api_key_masked": None,
        "gemini_default_model": duckdb_ai.DEFAULT_GEMINI_MODEL,
    }
    vault_providers = _backend_get("/api/admin/vault-providers", token) or []
    all_scopes = _backend_get("/api/admin/vault-providers/scopes", token) or []
    services_overview = _backend_get("/api/admin/services", token) or {
        "services": [],
        "cluster_connected": False,
        "total_services": 0,
        "healthy_count": 0,
    }
    return templates.TemplateResponse(
        request=request,
        name="settings/admin.html",
        context={
            "request": request,
            "page": "settings_admin",
            "users": users_list,
            "workspaces": all_ws,
            "invitations": invitations_list,
            "active_sessions": active_sessions,
            "invite_error": request.query_params.get("invite_error"),
            "admin_settings": admin_settings,
            "auth_overview": _backend_get("/api/admin/auth-overview", token),
            "ai_provider": _backend_get("/api/admin/ai-provider", token),
            "ai_error": request.query_params.get("ai_error"),
            "vault_providers": vault_providers,
            "all_scopes": all_scopes,
            "vault_error": request.query_params.get("vault_error"),
            "services_overview": services_overview,
            "backup_status": _backend_get("/api/admin/backups/status", token)
            or {
                "state": "not_configured",
                "state_message": "Offsite backups are not configured.",
                "destination_summary": "",
                "config": {
                    "enabled": False,
                    "provider": "s3",
                    "schedule": "0 4 * * *",
                    "retention_days": 30,
                    "include": ["postgres", "datalake", "workspaces"],
                    "destination": {},
                },
                "history": [],
            },
            "saved": request.query_params.get("saved"),
            "settings_error": request.query_params.get("settings_error"),
        },
    )


@app.post("/settings/admin/users/{user_id}/role")
async def settings_admin_user_role(
    request: Request,
    user_id: str,
    role: str = Form(...),
):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    _backend_patch(f"/api/users/{user_id}", token, {"role": role})
    return RedirectResponse(url="/settings/admin?saved=1", status_code=302)


@app.post("/settings/admin/users/{user_id}/toggle")
async def settings_admin_user_toggle(request: Request, user_id: str):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    # fetch current state then toggle
    users_list = _backend_get("/api/users", token) or []
    target = next((u for u in users_list if str(u["id"]) == user_id), None)
    if target:
        _backend_patch(f"/api/users/{user_id}", token, {"is_active": not target["is_active"]})
    return RedirectResponse(url="/settings/admin", status_code=302)


@app.post("/settings/admin/workspaces/create")
async def settings_admin_create_workspace(
    request: Request,
    name: str = Form(...),
    description: str = Form(""),
):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    _backend_post("/api/workspaces", token, {"name": name, "description": description})
    return RedirectResponse(url="/settings/admin?saved=1", status_code=302)


@app.post("/settings/admin/catalog-settings")
async def settings_admin_catalog_settings(
    request: Request,
    catalog_soft_delete_days: int = Form(...),
):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    res, err = _backend_patch_with_error(
        "/api/admin/settings", token, {"catalog_soft_delete_days": catalog_soft_delete_days}
    )
    if err:
        return RedirectResponse(
            url=f"/settings/admin?settings_error={urllib.parse.quote(err)}#platform",
            status_code=302,
        )
    return RedirectResponse(url="/settings/admin?saved=1#platform", status_code=302)


@app.post("/settings/admin/workspace-settings")
async def settings_admin_workspace_settings(
    request: Request,
    workspace_inactive_grace_period_days: int = Form(...),
):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    res, err = _backend_patch_with_error(
        "/api/admin/settings",
        token,
        {"workspace_inactive_grace_period_days": workspace_inactive_grace_period_days},
    )
    if err:
        return RedirectResponse(
            url=f"/settings/admin?settings_error={urllib.parse.quote(err)}#platform",
            status_code=302,
        )
    return RedirectResponse(url="/settings/admin?saved=1#platform", status_code=302)


@app.post("/settings/admin/session-settings")
async def settings_admin_session_settings(
    request: Request,
    session_inactivity_timeout_minutes: int = Form(...),
    session_max_hours: int = Form(...),
):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    res, err = _backend_patch_with_error(
        "/api/admin/settings",
        token,
        {
            "session_inactivity_timeout_minutes": session_inactivity_timeout_minutes,
            "session_max_hours": session_max_hours,
        },
    )
    if err:
        return RedirectResponse(
            url=f"/settings/admin?settings_error={urllib.parse.quote(err)}#platform",
            status_code=302,
        )
    _invalidate_session_config_cache()
    return RedirectResponse(url="/settings/admin?saved=session_saved#platform", status_code=302)


@app.post("/settings/admin/sessions/{session_id}/revoke")
async def settings_admin_session_revoke(request: Request, session_id: str):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    if token:
        _backend_delete(f"/api/admin/sessions/{session_id}", token)
    return RedirectResponse(url="/settings/admin?saved=session_revoked", status_code=302)


def _backend_put(
    path: str,
    token: str,
    payload: dict[str, Any],
    workspace_id: str | None = None,
    workspace_slug: str | None = None,
) -> tuple[int, Any]:
    try:
        with httpx.Client(timeout=15) as client:
            resp = client.put(
                f"{BACKEND_URL}{path}",
                headers=_build_backend_headers(token, workspace_id, workspace_slug),
                json=payload,
            )
        try:
            return resp.status_code, resp.json()
        except Exception:
            return resp.status_code, {"detail": resp.text}
    except Exception as exc:
        return 502, {"detail": f"Could not reach the backend: {exc}"}


@app.post("/settings/admin/ai-provider")
async def settings_admin_ai_provider(request: Request):
    """Save the selected AI provider's settings. Secret values are encrypted by the backend."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    form = await request.form()
    provider = str(form.get("provider") or "")
    if form.get("action") == "clear-secret":
        payload = {
            "provider": provider,
            "config": {str(form.get("secret_field") or ""): None},
            "activate": False,
        }
    else:
        prefix = f"cfg__{provider}__"
        config = {k[len(prefix) :]: str(v) for k, v in form.multi_items() if k.startswith(prefix)}
        payload = {"provider": provider, "config": config, "activate": True}
    status_code, data = _backend_put("/api/admin/ai-provider", token or "", payload)
    ai_gateway_client.clear_cache()
    duckdb_ai.clear_ai_cache()
    if status_code == 200:
        return RedirectResponse(url="/settings/admin?saved=1#ai-settings", status_code=302)
    detail = data.get("detail") if isinstance(data, dict) else str(data)
    message = urllib.parse.quote(str(detail or f"Backend error ({status_code})"))
    return RedirectResponse(url=f"/settings/admin?ai_error={message}#ai-settings", status_code=302)


@app.post("/settings/admin/ai-provider/test")
async def settings_admin_ai_provider_test(request: Request):
    """Try the provider with the entered (unsaved) settings and report latency and models."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse(
            {"ok": False, "message": "Superadmin access required."}, status_code=403
        )
    token = request.cookies.get("lake_token")
    try:
        body = await request.json()
    except Exception:
        body = {}
    payload = {"provider": body.get("provider") or None, "config": body.get("config") or {}}
    try:
        with httpx.Client(timeout=60) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/admin/ai-provider/test",
                headers={"Authorization": f"Bearer {token}"} if token else {},
                json=payload,
            )
        if resp.status_code == 200:
            return JSONResponse(resp.json())
        try:
            detail = resp.json().get("detail") or resp.text
        except Exception:
            detail = resp.text
        return JSONResponse({"ok": False, "message": str(detail)}, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"ok": False, "message": f"Connection error: {exc}"}, status_code=502)


@app.post("/settings/admin/ai-provider/discover-models")
async def settings_admin_ai_provider_discover_models(request: Request):
    """Discover available models for a provider using entered or stored configuration."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse(
            {"ok": False, "message": "Superadmin access required."}, status_code=403
        )
    token = request.cookies.get("lake_token")
    try:
        body = await request.json()
    except Exception:
        body = {}
    payload = {"provider": body.get("provider") or None, "config": body.get("config") or {}}
    try:
        with httpx.Client(timeout=60) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/admin/ai-provider/discover-models",
                headers={"Authorization": f"Bearer {token}"} if token else {},
                json=payload,
            )
        if resp.status_code == 200:
            return JSONResponse(resp.json())
        try:
            detail = resp.json().get("detail") or resp.text
        except Exception:
            detail = resp.text
        return JSONResponse(
            {"ok": False, "models": {"chat": [], "embedding": []}, "message": str(detail)},
            status_code=resp.status_code,
        )
    except Exception as exc:
        return JSONResponse(
            {
                "ok": False,
                "models": {"chat": [], "embedding": []},
                "message": f"Connection error: {exc}",
            },
            status_code=502,
        )


@app.post("/settings/admin/ai-provider/dismiss-deprecation-warning")
async def settings_admin_ai_provider_dismiss_warning(request: Request):
    """Dismiss the deprecation warning banner."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse(
            {"ok": False, "message": "Superadmin access required."}, status_code=403
        )
    token = request.cookies.get("lake_token")
    try:
        with httpx.Client(timeout=10) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/admin/ai-provider/dismiss-deprecation-warning",
                headers={"Authorization": f"Bearer {token}"} if token else {},
            )
        if resp.status_code == 200:
            return JSONResponse(resp.json())
        return JSONResponse({"ok": False}, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"ok": False, "message": str(exc)}, status_code=502)


@app.post("/settings/admin/vault-providers/{provider}")
async def settings_admin_vault_provider_save(request: Request, provider: str):
    """Save vault configuration for a provider (e.g. azure_keyvault, aws_secrets_manager)."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    form = await request.form()
    prefix = f"cfg__{provider}__"
    config = {
        k[len(prefix) :]: str(v).strip() for k, v in form.multi_items() if k.startswith(prefix)
    }
    if not config:
        config = {
            str(k): str(v).strip()
            for k, v in form.multi_items()
            if k not in ("enabled", "lake_token") and not str(k).startswith("_")
        }
    payload = {"config": config}
    status_code, data = _backend_put(f"/api/admin/vault-providers/{provider}", token or "", payload)
    if status_code in (200, 201):
        return RedirectResponse(url="/settings/admin?saved=vault#vault-settings", status_code=302)
    detail = data.get("detail") if isinstance(data, dict) else str(data)
    message = urllib.parse.quote(str(detail or f"Backend error ({status_code})"))
    return RedirectResponse(
        url=f"/settings/admin?vault_error={message}#vault-settings", status_code=302
    )


@app.post("/settings/admin/vault-providers/{provider}/test")
async def settings_admin_vault_provider_test(request: Request, provider: str):
    """Test connectivity to an external cloud vault with entered (or stored) credentials."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse(
            {"success": False, "message": "Superadmin access required."}, status_code=403
        )
    token = request.cookies.get("lake_token")
    try:
        body = await request.json()
    except Exception:
        body = {}
    payload = {"config": body.get("config") or {}}
    try:
        with httpx.Client(timeout=30) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/admin/vault-providers/{provider}/test",
                headers={"Authorization": f"Bearer {token}"} if token else {},
                json=payload,
            )
        if resp.status_code == 200:
            return JSONResponse(resp.json())
        try:
            detail = resp.json().get("detail") or resp.text
        except Exception:
            detail = resp.text
        return JSONResponse(
            {"success": False, "message": str(detail)}, status_code=resp.status_code
        )
    except Exception as exc:
        return JSONResponse(
            {"success": False, "message": f"Connection error: {exc}"}, status_code=502
        )


@app.get("/settings/admin/backups/status")
async def settings_admin_backups_status(request: Request):
    """Proxy endpoint to retrieve pluggable backup status & config."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        with httpx.Client(timeout=15) as client:
            resp = client.get(f"{BACKEND_URL}/api/admin/backups/status", headers=headers)
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.put("/settings/admin/backups/config")
async def settings_admin_backups_save(request: Request):
    """Proxy endpoint to save pluggable backup configuration."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    try:
        with httpx.Client(timeout=30) as client:
            resp = client.put(f"{BACKEND_URL}/api/admin/backups/config", headers=headers, json=body)
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/settings/admin/backups/test")
async def settings_admin_backups_test(request: Request):
    """Proxy endpoint to test backup destination connectivity."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    try:
        with httpx.Client(timeout=30) as client:
            resp = client.post(f"{BACKEND_URL}/api/admin/backups/test", headers=headers, json=body)
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"ok": False, "message": str(exc)}, status_code=502)


@app.post("/settings/admin/backups/run")
async def settings_admin_backups_run(request: Request):
    """Proxy endpoint to trigger an immediate on-demand backup Job."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        with httpx.Client(timeout=30) as client:
            resp = client.post(f"{BACKEND_URL}/api/admin/backups/run", headers=headers)
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.get("/settings/admin/services")
async def settings_admin_services_list(request: Request):
    """Proxy endpoint to retrieve platform services status."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        with httpx.Client(timeout=10) as client:
            resp = client.get(f"{BACKEND_URL}/api/admin/services", headers=headers)
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse(
            {"error": str(exc), "services": [], "cluster_connected": False}, status_code=502
        )


@app.post("/settings/admin/services/{service_name}/restart")
async def settings_admin_service_restart(request: Request, service_name: str):
    """Proxy endpoint to restart a platform service."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        with httpx.Client(timeout=20) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/admin/services/{service_name}/restart", headers=headers
            )
            try:
                data = resp.json()
            except Exception:
                data = {"detail": resp.text}
            return JSONResponse(data, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/settings/admin/services/{service_name}/stop")
async def settings_admin_service_stop(request: Request, service_name: str):
    """Proxy endpoint to stop a platform service."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        with httpx.Client(timeout=20) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/admin/services/{service_name}/stop", headers=headers
            )
            try:
                data = resp.json()
            except Exception:
                data = {"detail": resp.text}
            return JSONResponse(data, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/settings/admin/services/{service_name}/start")
async def settings_admin_service_start(request: Request, service_name: str):
    """Proxy endpoint to start a platform service."""
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return JSONResponse({"error": "Superadmin access required"}, status_code=403)
    token = request.cookies.get("lake_token")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        with httpx.Client(timeout=20) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/admin/services/{service_name}/start", headers=headers
            )
            try:
                data = resp.json()
            except Exception:
                data = {"detail": resp.text}
            return JSONResponse(data, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/settings/admin/workspaces/{workspace_id}/mark-inactive")
async def settings_admin_workspace_mark_inactive(request: Request, workspace_id: str):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    with httpx.Client(timeout=10) as client:
        client.request(
            "DELETE",
            f"{BACKEND_URL}/api/admin/workspaces/{workspace_id}",
            json={"mode": "soft"},
            headers={"Authorization": f"Bearer {token}"},
        )
    return RedirectResponse(url="/settings/admin?saved=1", status_code=302)


@app.post("/settings/admin/workspaces/{workspace_id}/restore")
async def settings_admin_workspace_restore(request: Request, workspace_id: str):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    _backend_post(f"/api/admin/workspaces/{workspace_id}/restore", token, {})
    return RedirectResponse(url="/settings/admin?saved=1", status_code=302)


@app.post("/settings/admin/workspaces/{workspace_id}/delete")
async def settings_admin_workspace_delete(
    request: Request,
    workspace_id: str,
    confirm_name: str = Form(...),
):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    with httpx.Client(timeout=10) as client:
        client.request(
            "DELETE",
            f"{BACKEND_URL}/api/admin/workspaces/{workspace_id}",
            json={"mode": "hard", "confirm_name": confirm_name},
            headers={"Authorization": f"Bearer {token}"},
        )
    return RedirectResponse(url="/settings/admin?saved=1", status_code=302)


@app.post("/settings/admin/invitations")
async def settings_admin_create_invitation(
    request: Request,
    email: str = Form(...),
    role: str = Form("user"),
    default_role: str = Form("read"),
):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")

    assigned_role = role.strip()
    if assigned_role == "superadmin":
        default_role = "admin"

    workspace_access = {"default": default_role}
    form_data = await request.form()
    for key, val in form_data.items():
        if key.startswith("ws_role_"):
            ws_slug = key[len("ws_role_") :]
            if val and str(val) != "none":
                workspace_access[ws_slug] = "admin" if assigned_role == "superadmin" else str(val)

    payload = {
        "email": email.strip(),
        "role": assigned_role,
        "workspace_access": workspace_access,
    }
    data, err = _backend_post_with_error("/api/admin/invitations", token or "", payload)
    if err:
        err_quoted = urllib.parse.quote(str(err))
        return RedirectResponse(
            url=f"/settings/admin?invite_error={err_quoted}#invitations", status_code=302
        )
    return RedirectResponse(url="/settings/admin?saved=1#invitations", status_code=302)


@app.post("/settings/admin/invitations/{invitation_id}/revoke")
async def settings_admin_revoke_invitation(request: Request, invitation_id: str):
    user = request.state.user
    if not user or user.get("role") != "superadmin":
        return RedirectResponse(url="/", status_code=302)
    token = request.cookies.get("lake_token")
    _backend_delete(f"/api/admin/invitations/{invitation_id}", token or "")
    return RedirectResponse(url="/settings/admin?saved=1#invitations", status_code=302)


# ── Settings: Workspace catalog management ────────────────────────────────


@app.post("/settings/workspace/catalogs/{catalog_id}/delete")
async def settings_catalog_soft_delete(request: Request, catalog_id: str):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if ws and token:
        _backend_delete(f"/api/catalogs/{catalog_id}", token, workspace_id=str(ws["id"]))
    return RedirectResponse(url="/settings/workspace?tab=catalogs", status_code=302)


@app.post("/settings/workspace/catalogs/{catalog_id}/reactivate")
async def settings_catalog_reactivate(request: Request, catalog_id: str):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if token and ws:
        _backend_post(
            f"/api/catalogs/{catalog_id}/reactivate", token, {}, workspace_id=str(ws["id"])
        )
    return RedirectResponse(url="/settings/workspace?tab=catalogs", status_code=302)


@app.post("/settings/workspace/catalogs/{catalog_id}/purge")
async def settings_catalog_purge(
    request: Request,
    catalog_id: str,
    confirm_name: str = Form(...),
):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    error = None
    if token and ws:
        result = _backend_post(
            f"/api/catalogs/{catalog_id}/purge",
            token,
            {"confirm_name": confirm_name},
            workspace_id=str(ws["id"]),
        )
        if result is None:
            error = "purge_failed"
    if error:
        return RedirectResponse(
            url="/settings/workspace?tab=catalogs&error=purge_failed", status_code=302
        )
    return RedirectResponse(url="/settings/workspace?tab=catalogs", status_code=302)


@app.post("/settings/workspace/catalogs/{catalog_id}/remove-shared")
async def settings_catalog_remove_shared(request: Request, catalog_id: str):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if ws and token:
        _backend_delete(
            f"/api/workspaces/{ws['id']}/catalogs/{catalog_id}/shared",
            token,
            workspace_id=str(ws["id"]),
        )
    return RedirectResponse(
        url="/settings/workspace?tab=shared_with_me&saved=removed", status_code=302
    )


@app.post("/settings/workspace/catalogs/create")
async def settings_catalog_create(
    request: Request,
    name: str = Form(...),
    description: str = Form(""),
):
    token = request.cookies.get("lake_token")
    if not token:
        return RedirectResponse(url="/login?reason=session_expired", status_code=302)
    ws = request.state.workspace
    base = "/settings/workspace?tab=catalogs"
    if not ws:
        err = "No active workspace selected."
        return RedirectResponse(
            url=f"{base}&catalog_error={urllib.parse.quote_plus(err)}", status_code=302
        )
    name_clean = name.strip()
    if not name_clean:
        err = "Catalog name cannot be empty."
        return RedirectResponse(
            url=f"{base}&catalog_error={urllib.parse.quote_plus(err)}", status_code=302
        )
    ws_id = str(ws["id"])
    _, error = _backend_post_with_error(
        "/api/catalogs",
        token,
        {
            "name": name_clean,
            "description": description.strip() or None,
            "workspace_id": ws_id,
        },
        workspace_id=ws_id,
    )
    if error:
        return RedirectResponse(
            url=f"{base}&catalog_error={urllib.parse.quote_plus(error)}", status_code=302
        )
    return RedirectResponse(url=f"{base}&saved=catalog_created", status_code=302)


@app.post("/settings/workspace/catalogs/{catalog_id}/access/{access_id}/approve")
async def settings_catalog_approve_access(request: Request, catalog_id: str, access_id: str):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if token and ws:
        _backend_patch(
            f"/api/catalogs/{catalog_id}/access/{access_id}",
            token,
            {"status": "approved"},
            workspace_id=str(ws["id"]),
        )
    return RedirectResponse(
        url="/settings/workspace?tab=shared_with_others&saved=approved", status_code=302
    )


@app.post("/settings/workspace/catalogs/{catalog_id}/access/{access_id}/reject")
async def settings_catalog_reject_access(request: Request, catalog_id: str, access_id: str):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if token and ws:
        _backend_patch(
            f"/api/catalogs/{catalog_id}/access/{access_id}",
            token,
            {"status": "rejected"},
            workspace_id=str(ws["id"]),
        )
    return RedirectResponse(
        url="/settings/workspace?tab=shared_with_others&saved=rejected", status_code=302
    )


@app.post("/settings/workspace/catalogs/{catalog_id}/access/{access_id}/revoke")
async def settings_catalog_revoke_access(request: Request, catalog_id: str, access_id: str):
    ws = request.state.workspace
    token = request.cookies.get("lake_token")
    if token and ws:
        _backend_delete(
            f"/api/catalogs/{catalog_id}/access/{access_id}",
            token,
            workspace_id=str(ws["id"]),
        )
    return RedirectResponse(
        url="/settings/workspace?tab=shared_with_others&saved=revoked", status_code=302
    )


# ── Catalog directory & access request (browser-side fetch proxies) ───────


@app.get("/api/catalogs/directory")
async def api_catalog_directory(request: Request, workspace_id: str = ""):
    token = request.cookies.get("lake_token")
    if not token:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)
    result = _backend_get(f"/api/catalogs/directory?workspace_id={workspace_id}", token)
    if result is None:
        return JSONResponse({"detail": "Failed to fetch directory"}, status_code=500)
    return JSONResponse(result)


@app.post("/api/catalogs/{catalog_id}/access/request")
async def api_catalog_access_request(request: Request, catalog_id: str):
    token = request.cookies.get("lake_token")
    if not token:
        return JSONResponse({"ok": False, "error": "Not authenticated"}, status_code=401)
    try:
        body = await request.json()
    except Exception:
        body = {}
    try:
        with httpx.Client(timeout=5) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/catalogs/{catalog_id}/access/request",
                json=body,
                headers={"Authorization": f"Bearer {token}"},
            )
        if resp.status_code in (200, 201):
            return JSONResponse({"ok": True})
        ct = resp.headers.get("content-type", "")
        detail = (
            resp.json().get("detail", "Request failed")
            if "application/json" in ct
            else "Request failed"
        )
        return JSONResponse({"ok": False, "error": detail}, status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=500)


# ── Native Notebooks API & WebSocket Proxy ────────────────────────────────


def _get_notebook_auth_and_workspace(
    request: Request, require_write: bool = False
) -> tuple[dict[str, Any], dict[str, Any]] | JSONResponse:
    token = request.cookies.get("lake_token")
    if not token and request.headers.get("Authorization", "").startswith("Bearer "):
        token = request.headers.get("Authorization", "").split(" ", 1)[1]

    if not token:
        if not AUTH_ENABLED:
            user = {"sub": "dev@lake.local", "role": "superadmin"}
            ws = {"id": "default", "slug": "default", "name": "Default", "my_role": "admin"}
            return user, ws
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    try:
        user = jwt.decode(token, AUTH_SECRET_KEY, algorithms=["HS256"])
    except Exception:
        return JSONResponse({"detail": "Invalid or expired token"}, status_code=401)

    workspaces = _fetch_workspaces(token) or []
    req_ws = (
        request.query_params.get("workspace")
        or request.query_params.get("workspace_id")
        or request.query_params.get("workspace_slug")
        or request.headers.get("X-Workspace-Id")
        or request.headers.get("X-Workspace-Slug")
    )
    active = None
    if req_ws:
        active = next(
            (
                w
                for w in workspaces
                if str(w.get("id")) == str(req_ws) or w.get("slug") == str(req_ws)
            ),
            None,
        )
    if not active:
        active_id = request.cookies.get(_WORKSPACE_COOKIE, "")
        active = next((w for w in workspaces if str(w["id"]) == active_id), None)
    if not active and workspaces:
        active = workspaces[0]
    if not active:
        active = {
            "id": "default",
            "slug": "default",
            "name": "Default",
            "my_role": user.get("role", "member"),
        }

    user_role = user.get("role")
    ws_role = active.get("my_role") or user_role

    if require_write:
        if user_role != "superadmin" and ws_role in ("read", "viewer"):
            role_label = "viewer" if ws_role == "viewer" else "read"
            return JSONResponse(
                {
                    "detail": f"Workspace {role_label} role is read-only. Cannot modify or execute notebooks."
                },
                status_code=403,
            )

    return user, active


def _get_request_token(request: Request) -> str | None:
    tok = request.cookies.get("lake_token")
    if not tok and request.headers.get("Authorization", "").startswith("Bearer "):
        tok = request.headers.get("Authorization", "").split(" ", 1)[1]
    return tok


@app.get("/api/notebooks")
@app.get("/notebooks/api")
async def api_list_notebooks(request: Request, subpath: str = ""):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=False)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    res = await notebook_proxy.list_workspace_notebooks(ws["slug"], subpath, auth_token=token)
    return JSONResponse(res)


@app.post("/api/notebooks")
@app.post("/notebooks/api")
async def api_create_notebook(request: Request):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    item_type = body.get("type", "notebook")
    name = body.get("name")
    folder = body.get("folder") or body.get("folder_path") or ""
    if item_type == "directory":
        target = f"{folder}/{name}" if folder and name else (name or "new_folder")
        status_code, data = await notebook_proxy.create_folder(ws["slug"], target, auth_token=token)
    else:
        status_code, data = await notebook_proxy.create_notebook(
            ws["slug"], folder, name, auth_token=token
        )
    return JSONResponse(data, status_code=status_code)


@app.post("/api/notebooks/sessions")
@app.post("/notebooks/api/sessions")
async def api_create_session(request: Request):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    path = body.get("path", "")
    kernel_name = body.get("kernel_name", "python3")
    status_code, data = await notebook_proxy.get_or_create_session(
        ws["slug"], path, kernel_name, auth_token=token
    )
    return JSONResponse(data, status_code=status_code)


@app.post("/api/notebooks/kernels/{kernel_id}/interrupt")
@app.post("/notebooks/api/kernels/{kernel_id}/interrupt")
async def api_interrupt_kernel(request: Request, kernel_id: str):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    token = _get_request_token(request)
    status_code, data = await notebook_proxy.interrupt_kernel(kernel_id, auth_token=token)
    return JSONResponse(data, status_code=status_code)


@app.post("/api/notebooks/kernels/{kernel_id}/restart")
@app.post("/notebooks/api/kernels/{kernel_id}/restart")
async def api_restart_kernel(request: Request, kernel_id: str):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    token = _get_request_token(request)
    status_code, data = await notebook_proxy.restart_kernel(kernel_id, auth_token=token)
    return JSONResponse(data, status_code=status_code)


@app.post("/api/notebooks/run-pipeline")
@app.post("/notebooks/api/run-pipeline")
async def api_run_pipeline(request: Request):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    user, ws = auth_res
    try:
        body = await request.json()
    except Exception:
        body = {}
    path = body.get("path", "")
    params = body.get("parameters", {})
    user_email = user.get("sub", user.get("email", "system"))
    status_code, data = await notebook_proxy.trigger_airflow_notebook_run(
        ws["slug"], path, params, user_email
    )
    if status_code >= 400 and isinstance(data, dict) and "error" not in data:
        data["error"] = data.get("detail") or data.get("title") or f"Airflow error ({status_code})"
    return JSONResponse(data, status_code=status_code)


@app.get("/api/notebooks/runs")
@app.get("/notebooks/api/runs")
async def api_notebook_runs(request: Request, path: str = ""):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=False)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    runs = notebook_proxy.list_archived_runs(ws["slug"], path)
    return JSONResponse({"runs": runs, "workspace": ws["slug"], "notebook": path})


@app.get("/api/notebooks/directories")
@app.get("/notebooks/api/directories")
async def api_list_directories(request: Request):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=False)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    folders = await notebook_proxy.list_workspace_folders(ws["slug"], auth_token=token)
    return JSONResponse({"directories": folders, "workspace": ws["slug"]})


@app.get("/api/notebooks/search")
@app.get("/notebooks/api/search")
async def api_search_notebooks(request: Request, q: str = "", subpath: str = ""):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=False)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    try:
        clean_subpath = notebook_proxy.sanitize_notebook_path(subpath) if subpath else ""
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    items = await notebook_proxy.search_workspace_items(ws["slug"], query=q, subpath=clean_subpath)
    return JSONResponse(
        {
            "items": items,
            "query": q,
            "subpath": clean_subpath,
            "workspace": ws["slug"],
        }
    )


def _catalog_url(catalog_id, schema_id=None, table_id=None) -> str:
    """Catalog Explorer deep link, shared by workspace search/manifest and bundle detail."""
    url = f"/catalog?catalog_id={catalog_id}"
    if schema_id:
        url += f"&schema_id={schema_id}"
        if table_id:
            url += f"&table_id={table_id}"
    return url


def _pipeline_url(dag_id) -> str:
    return f"/pipelines?open={urllib.parse.quote(str(dag_id))}"


def _dashboard_url(dashboard_id) -> str:
    return f"/dashboards/{urllib.parse.quote(str(dashboard_id))}"


def _bundle_resource_url(res: dict) -> str | None:
    """Deep link for a bundle ``resources_detail`` entry; None when missing or not linkable."""
    if res.get("missing"):
        return None
    kind = res.get("kind")
    if kind in ("catalog", "schema", "table", "vector_index"):
        if not res.get("catalog_id"):
            return None
        return _catalog_url(res["catalog_id"], res.get("schema_id"), res.get("table_id"))
    if kind == "pipeline":
        return _pipeline_url(res["id"])
    if kind == "dashboard":
        return _dashboard_url(res["id"])
    return None  # artifacts: the Storage page has no path deep link


@app.get("/workspace/manifest")
@app.get("/api/workspace/manifest")
async def api_workspace_manifest(request: Request):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=False)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    user, ws = auth_res
    token = request.cookies.get("lake_token") or ""
    ws_slug = ws.get("slug") or "default"
    ws_id = ws.get("id") or "default"

    # Parallel data fetch using asyncio.gather
    async def _fetch_catalogs():
        if not token:
            return []
        data = None
        effective_ws_id = str(ws_id) if ws_id and ws_id != "default" else None
        if effective_ws_id:
            data = await _backend_get_async(
                f"/api/workspaces/{effective_ws_id}/catalog-manifest",
                token,
            )
            if data is None:
                data = await _backend_get_async(
                    f"/api/workspaces/{effective_ws_id}/catalogs",
                    token,
                )
        if data is None and ws_slug:
            cat_query = f"?workspace_slug={urllib.parse.quote(ws_slug)}"
            data = await _backend_get_async(
                f"/api/catalogs/catalog-manifest{cat_query}",
                token,
            )
            if data is None:
                data = await _backend_get_async(
                    f"/api/catalogs/manifest{cat_query}",
                    token,
                )
            if data is None:
                data = await _backend_get_async(
                    f"/api/catalogs{cat_query}",
                    token,
                )
        return data or []

    async def _fetch_pipelines():
        if not token:
            return []
        pipe_params = f"?workspace_slug={urllib.parse.quote(ws_slug)}" if ws_slug else ""
        pipe_data = await _backend_get_async(f"/api/v1/pipelines{pipe_params}", token)
        if pipe_data and isinstance(pipe_data, dict):
            return pipe_data.get("pipelines", [])
        if isinstance(pipe_data, list):
            return pipe_data
        return []

    async def _fetch_notebooks():
        fs_items = notebook_proxy.scan_workspace_filesystem(ws_slug)
        if fs_items is not None:
            return fs_items
        return await notebook_proxy.search_workspace_items(ws_slug, query="", subpath="")

    async def _fetch_bundles():
        if not token:
            return []
        effective_ws_id = str(ws_id) if ws_id and ws_id != "default" else None
        data = await _backend_get_async(
            f"/api/bundles?workspace_slug={urllib.parse.quote(ws_slug)}",
            token,
            workspace_id=effective_ws_id,
            workspace_slug=ws_slug,
        )
        if data and isinstance(data, dict):
            return data.get("bundles", [])
        if isinstance(data, list):
            return data
        return []

    async def _fetch_lakeset():
        if not token:
            return []
        effective_ws_id = str(ws_id) if ws_id and ws_id != "default" else None
        data = await _backend_get_async(
            f"/api/v1/lakeset/datasets?workspace_slug={urllib.parse.quote(ws_slug)}"
            if ws_slug
            else "/api/v1/lakeset/datasets",
            token,
            workspace_id=effective_ws_id,
            workspace_slug=ws_slug,
        )
        if data and isinstance(data, dict):
            return data.get("datasets", [])
        if isinstance(data, list):
            return data
        return []

    catalogs_raw, pipelines_raw, nb_items, bundles_raw, lakeset_raw = await asyncio.gather(
        _fetch_catalogs(),
        _fetch_pipelines(),
        _fetch_notebooks(),
        _fetch_bundles(),
        _fetch_lakeset(),
        return_exceptions=True,
    )

    if isinstance(catalogs_raw, Exception):
        logger.warning("Error fetching catalogs for manifest: %s", catalogs_raw)
        catalogs_raw = []
    if isinstance(pipelines_raw, Exception):
        logger.warning("Error fetching pipelines for manifest: %s", pipelines_raw)
        pipelines_raw = []
    if isinstance(nb_items, Exception):
        logger.warning("Error fetching notebooks for manifest: %s", nb_items)
        nb_items = []
    if isinstance(bundles_raw, Exception):
        logger.warning("Error fetching bundles for manifest: %s", bundles_raw)
        bundles_raw = []
    if isinstance(lakeset_raw, Exception):
        logger.warning("Error fetching lakeset datasets for manifest: %s", lakeset_raw)
        lakeset_raw = []

    items: list[dict[str, Any]] = []
    seen_lakeset_datasets: set[str] = set()

    # 1. Process Notebooks and Folders
    for item in nb_items:
        is_dir = item.get("type") == "directory"
        parent = item.get("parent_dir", "")
        location_desc = f"/{parent}" if parent else "Workspace Root"
        if is_dir:
            items.append(
                {
                    "category": "Folders",
                    "title": item["name"],
                    "subtitle": f"Folder in {location_desc}",
                    "url": f"/notebooks?folder={urllib.parse.quote(item['path'])}",
                    "type": "folder",
                    "path": item["path"],
                }
            )
        else:
            items.append(
                {
                    "category": "Notebooks",
                    "title": item["name"],
                    "subtitle": f"Notebook in {location_desc}",
                    "url": f"/notebooks?path={urllib.parse.quote(item['path'])}",
                    "type": "notebook",
                    "path": item["path"],
                }
            )

    # 2. Process Catalogs, Schemas, Tables & Lakeset Datasets
    for cat in catalogs_raw:
        cat_id = cat.get("id", "")
        cat_name = cat.get("name", "")
        cat_slug = cat.get("slug", "")
        cat_ident = duckdb_ai._safe_identifier(cat_slug or cat_name).lower()
        cat_desc = cat.get("description") or "Data Catalog"
        items.append(
            {
                "category": "Catalog",
                "title": cat_name,
                "subtitle": cat_desc,
                "url": _catalog_url(cat_id),
                "type": "catalog",
                "catalog_id": str(cat_id),
                "path": cat_slug or cat_name,
            }
        )

        for schema in cat.get("schemas") or []:
            sch_id = schema.get("id", "")
            sch_name = schema.get("name", "")
            sch_slug = schema.get("slug", "")
            tables = schema.get("tables") or []
            tier_label = f"{schema.get('tier').capitalize()} tier • " if schema.get("tier") else ""
            table_count_label = f"{len(tables)} table{'s' if len(tables) != 1 else ''}"

            items.append(
                {
                    "category": "Schemas",
                    "title": sch_name or sch_slug,
                    "subtitle": f"Schema in {cat_name} • {tier_label}{table_count_label}",
                    "url": _catalog_url(cat_id, sch_id),
                    "type": "schema",
                    "catalog_id": str(cat_id),
                    "schema_id": str(sch_id),
                    "path": f"{cat_slug}.{sch_slug}",
                }
            )

            for table in tables:
                tbl_id = table.get("id", "")
                tbl_name = table.get("name", "")
                tbl_slug = table.get("slug", "")
                tbl_desc = table.get("description") or ""
                sql_sch = duckdb_ai._safe_identifier(sch_slug or sch_name)
                sql_tbl = duckdb_ai._safe_identifier(tbl_slug or tbl_name)
                cols = table.get("columns") or []
                if not cols and "column_defs" in table:
                    cols = [
                        c.get("name")
                        for c in (table.get("column_defs") or [])
                        if isinstance(c, dict) and c.get("name")
                    ]

                sub = f"Table in {cat_name}.{sql_sch} • {len(cols)} cols"
                if tbl_desc:
                    sub += f" • {tbl_desc}"

                items.append(
                    {
                        "category": "Tables",
                        "title": tbl_name or sql_tbl,
                        "subtitle": sub,
                        "url": _catalog_url(cat_id, sch_id, tbl_id),
                        "type": "table",
                        "catalog_id": str(cat_id),
                        "schema_id": str(sch_id),
                        "table_id": str(tbl_id),
                        "table_ident": sql_tbl,
                        "path": f"{sql_sch}.{sql_tbl}",
                        "columns": cols,
                    }
                )

                full_ds = f"{cat_ident}.{sql_sch.lower()}.{sql_tbl.lower()}"
                if full_ds not in seen_lakeset_datasets:
                    seen_lakeset_datasets.add(full_ds)
                    lakeset_sub = f"Lakeset Chart Builder • {full_ds} • {len(cols)} cols"
                    if tbl_desc:
                        lakeset_sub += f" • {tbl_desc}"
                    items.append(
                        {
                            "category": "Lakeset",
                            "title": tbl_name or sql_tbl,
                            "subtitle": lakeset_sub,
                            "url": f"/lakeset?mode=explore&dataset={urllib.parse.quote(full_ds, safe='.')}",
                            "type": "lakeset",
                            "dataset": full_ds,
                            "catalog_id": str(cat_id),
                            "schema_id": str(sch_id),
                            "table_id": str(tbl_id),
                            "table_ident": sql_tbl,
                            "path": full_ds,
                            "columns": cols,
                        }
                    )

    # 2b. Process additional Lakeset datasets if returned directly by /api/v1/lakeset/datasets
    if isinstance(lakeset_raw, list):
        for ds in lakeset_raw:
            if not isinstance(ds, dict):
                continue
            full_ds = str(ds.get("full_name") or "").strip()
            if not full_ds or full_ds in seen_lakeset_datasets:
                continue
            seen_lakeset_datasets.add(full_ds)
            ds_title = ds.get("display_name") or ds.get("table_name") or full_ds
            ds_desc = ds.get("description") or ""
            raw_cols = ds.get("columns") or []
            col_names = [
                c.get("column_name") or c.get("name") if isinstance(c, dict) else str(c)
                for c in raw_cols
                if c
            ]
            explore_url = (
                ds.get("explore_url")
                or f"/lakeset?mode=explore&dataset={urllib.parse.quote(full_ds, safe='.')}"
            )
            lakeset_sub = f"Lakeset Chart Builder • {full_ds} • {len(col_names)} cols"
            if ds_desc:
                lakeset_sub += f" • {ds_desc}"
            items.append(
                {
                    "category": "Lakeset",
                    "title": ds_title,
                    "subtitle": lakeset_sub,
                    "url": explore_url,
                    "type": "lakeset",
                    "dataset": full_ds,
                    "catalog_id": str(ds.get("catalog_id", "")),
                    "schema_id": str(ds.get("schema_id", "")),
                    "table_id": str(ds.get("id", "")),
                    "table_ident": ds.get("table_name") or full_ds.split(".")[-1],
                    "path": full_ds,
                    "columns": col_names,
                }
            )

    # 3. Pipelines
    if not pipelines_raw:
        pipelines_raw = [
            {
                "dag_id": "daily_ingest",
                "name": "daily_ingest",
                "desc": "Scheduled ingestion & normalization",
            },
            {"dag_id": "ecommerce_sync", "name": "ecommerce_sync", "desc": "Shopify & Stripe sync"},
        ]

    for pipe in pipelines_raw:
        dag_id = pipe.get("dag_id") or pipe.get("name", "")
        pipe_name = (
            pipe.get("display_label") or pipe.get("pipeline_name") or pipe.get("name") or dag_id
        )
        pipe_desc = pipe.get("description") or pipe.get("desc") or f"Pipeline {dag_id}"
        items.append(
            {
                "category": "Pipelines",
                "title": pipe_name,
                "subtitle": pipe_desc,
                "url": _pipeline_url(dag_id),
                "type": "pipeline",
                "dag_id": dag_id,
                "path": dag_id,
            }
        )

    # 4. Lake Asset Bundles (LABs)
    for b in bundles_raw:
        b_id = str(b.get("id", ""))
        b_name = b.get("bundle_name", "")
        b_target = b.get("target") or "dev"
        b_version = b.get("version") or "0.1.0"
        res_map = b.get("resources_map") or {}
        res_count = b.get("resources_count") or sum(
            len(v) for k, v in res_map.items() if not k.startswith("created_")
        )
        b_desc = b.get("description")
        sub = f"Asset Bundle ({b_target}) • v{b_version} • {res_count} resources"
        if b_desc:
            sub = f"Asset Bundle ({b_target}) • v{b_version} • {b_desc}"

        items.append(
            {
                "category": "Asset Bundles",
                "title": b_name,
                "subtitle": sub,
                "url": f"/bundles?open={urllib.parse.quote(b_id)}",
                "type": "bundle",
                "bundle_id": b_id,
                "bundle_name": b_name,
                "target": b_target,
                "path": b_name,
            }
        )

    # 6. Application Navigation Pages
    nav_pages = [
        {"title": "Dashboard", "subtitle": "System overview & metrics", "url": "/"},
        {"title": "Catalog", "subtitle": "Datasets & schemas", "url": "/catalog"},
        {
            "title": "Asset Bundles",
            "subtitle": "Declarative Lake Asset Bundles (LABs)",
            "url": "/bundles",
        },
        {"title": "Storage", "subtitle": "Lake storage buckets & objects", "url": "/storage"},
        {"title": "SQL Editor", "subtitle": "DuckDB SQL queries", "url": "/sql"},
        {"title": "Visualizations", "subtitle": "Apache Superset dashboards", "url": "/dashboards"},
        {
            "title": "Lakeset",
            "subtitle": "Zero-login Lakeset BI Studio & Chart Builder",
            "url": "/lakeset",
        },
        {"title": "Pipelines", "subtitle": "Apache Airflow DAGs", "url": "/pipelines"},
        {
            "title": "Add Data",
            "subtitle": "Data ingestion launchpad & connectors",
            "url": "/ingest",
        },
        {"title": "AI Query", "subtitle": "Gemini natural language SQL", "url": "/ai"},
        {
            "title": "Anomaly Detection",
            "subtitle": "Data drift & anomaly detection",
            "url": "/anomalies",
        },
        {"title": "Notebooks", "subtitle": "Interactive Jupyter notebooks", "url": "/notebooks"},
        {
            "title": "Workspace Settings",
            "subtitle": "Manage workspace members & catalogs",
            "url": "/settings/workspace",
        },
        {
            "title": "Account Settings",
            "subtitle": "Profile & credentials",
            "url": "/settings/account",
        },
    ]
    for page in nav_pages:
        items.append(
            {
                "category": "Navigation",
                "title": page["title"],
                "subtitle": page["subtitle"],
                "url": page["url"],
                "type": "page",
                "path": page["url"],
            }
        )

    return JSONResponse(
        {
            "workspace": ws_slug,
            "version": 1,
            "count": len(items),
            "items": items,
        }
    )


@app.get("/workspace/search")
@app.get("/api/workspace/search")
async def api_workspace_search(request: Request, q: str = ""):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=False)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    user, ws = auth_res
    token = request.cookies.get("lake_token") or ""
    query = q.strip().lower()

    results: list[dict[str, Any]] = []

    # 1. Notebooks and Folders (from Jupyter workspace)
    try:
        nb_items = await notebook_proxy.search_workspace_items(ws["slug"], query=query, subpath="")
        for item in nb_items:
            is_dir = item.get("type") == "directory"
            parent = item.get("parent_dir", "")
            location_desc = f"/{parent}" if parent else "Workspace Root"
            if is_dir:
                results.append(
                    {
                        "category": "Folders",
                        "title": item["name"],
                        "subtitle": f"Folder in {location_desc}",
                        "url": f"/notebooks?folder={urllib.parse.quote(item['path'])}",
                        "type": "folder",
                        "path": item["path"],
                    }
                )
            else:
                results.append(
                    {
                        "category": "Notebooks",
                        "title": item["name"],
                        "subtitle": f"Notebook in {location_desc}",
                        "url": f"/notebooks?path={urllib.parse.quote(item['path'])}",
                        "type": "notebook",
                        "path": item["path"],
                    }
                )
    except Exception as exc:
        logger.warning("Error searching notebooks in workspace search: %s", exc)

    # 2. Catalogs, Schemas & Tables
    try:
        catalogs = []
        if token and ws and isinstance(ws, dict) and ws.get("id") and ws.get("id") != "default":
            catalogs = (
                _backend_get(
                    f"/api/workspaces/{ws['id']}/catalogs",
                    token,
                    workspace_id=str(ws["id"]),
                )
                or []
            )
        elif token and ws and isinstance(ws, dict) and ws.get("slug"):
            catalogs = (
                _backend_get(
                    "/api/catalogs",
                    token,
                    workspace_id=str(ws.get("id")) if ws.get("id") else None,
                    workspace_slug=ws.get("slug"),
                )
                or []
            )
        seen_lakeset_datasets: set[str] = set()
        lakeset_query = query
        is_lakeset_prefix = False
        if query.startswith("$"):
            is_lakeset_prefix = True
            lakeset_query = query[1:].strip()
        elif query.startswith("l:"):
            is_lakeset_prefix = True
            lakeset_query = query[2:].strip()
        elif query.startswith("lakeset:"):
            is_lakeset_prefix = True
            lakeset_query = query[8:].strip()

        for cat in catalogs:
            cat_id = cat.get("id", "")
            cat_name = cat.get("name", "")
            cat_slug = cat.get("slug", "")
            cat_ident = duckdb_ai._safe_identifier(cat_slug or cat_name).lower()
            cat_desc = cat.get("description") or "Data Catalog"
            if not is_lakeset_prefix and (
                not query
                or query in cat_name.lower()
                or query in cat_slug.lower()
                or query in cat_desc.lower()
            ):
                results.append(
                    {
                        "category": "Catalog",
                        "title": cat_name,
                        "subtitle": cat_desc,
                        "url": _catalog_url(cat_id),
                        "type": "catalog",
                        "catalog_id": str(cat_id),
                        "path": cat_name,
                    }
                )

            for schema in cat.get("schemas") or []:
                sch_id = schema.get("id", "")
                sch_name = schema.get("name", "")
                sch_slug = schema.get("slug", "")
                sch_desc = schema.get("description") or ""
                sch_tier = (schema.get("tier") or "").lower()
                tables = schema.get("tables") or []

                schema_matches = not is_lakeset_prefix and (
                    not query
                    or query in sch_name.lower()
                    or query in sch_slug.lower()
                    or query in sch_desc.lower()
                    or query in sch_tier
                )

                if schema_matches:
                    tier_label = (
                        f"{schema.get('tier').capitalize()} tier • " if schema.get("tier") else ""
                    )
                    table_count_label = f"{len(tables)} table{'s' if len(tables) != 1 else ''}"
                    results.append(
                        {
                            "category": "Schemas",
                            "title": sch_name or sch_slug,
                            "subtitle": f"Schema in {cat_name} • {tier_label}{table_count_label}",
                            "url": _catalog_url(cat_id, sch_id),
                            "type": "schema",
                            "catalog_id": str(cat_id),
                            "schema_id": str(sch_id),
                            "path": f"{cat_slug}.{sch_slug}",
                        }
                    )

                for table in tables:
                    tbl_id = table.get("id", "")
                    tbl_name = table.get("name", "")
                    tbl_slug = table.get("slug", "")
                    tbl_desc = table.get("description") or ""
                    tbl_s3 = table.get("s3_path_pattern") or ""
                    cols = table.get("column_defs") or table.get("columns") or []
                    sql_sch = duckdb_ai._safe_identifier(sch_slug or sch_name)
                    sql_tbl = duckdb_ai._safe_identifier(tbl_slug or tbl_name)
                    full_ds = f"{cat_ident}.{sql_sch.lower()}.{sql_tbl.lower()}"
                    view_ident = f"{sql_sch.lower()}.{sql_tbl.lower()}"

                    eff_q = lakeset_query if is_lakeset_prefix else query
                    direct_match = (
                        not eff_q
                        or eff_q in tbl_name.lower()
                        or eff_q in tbl_slug.lower()
                        or eff_q in full_ds
                        or eff_q in view_ident
                        or eff_q in tbl_desc.lower()
                        or eff_q in tbl_s3.lower()
                    )

                    col_match = None
                    if not direct_match and eff_q:
                        for col in cols:
                            col_name_val = (
                                col.get("name") or col.get("column_name")
                                if isinstance(col, dict)
                                else str(col)
                            )
                            if col_name_val and eff_q in str(col_name_val).lower():
                                col_match = str(col_name_val)
                                break

                    if not is_lakeset_prefix and (direct_match or col_match):
                        if col_match:
                            sub = f"Table in {cat_name}.{sql_sch} • Matched column: {col_match} • {len(cols)} cols"
                        elif tbl_desc:
                            sub = f"Table in {cat_name}.{sql_sch} • {len(cols)} cols • {tbl_desc}"
                        else:
                            sub = f"Table in {cat_name}.{sql_sch} • {len(cols)} cols"

                        results.append(
                            {
                                "category": "Tables",
                                "title": tbl_name or sql_tbl,
                                "subtitle": sub,
                                "url": _catalog_url(cat_id, sch_id, tbl_id),
                                "type": "table",
                                "catalog_id": str(cat_id),
                                "schema_id": str(sch_id),
                                "table_id": str(tbl_id),
                                "table_ident": sql_tbl,
                                "path": f"{sql_sch}.{sql_tbl}",
                            }
                        )

                    lakeset_keyword_match = bool(query and query in "lakeset chart builder explore")
                    if direct_match or col_match or lakeset_keyword_match:
                        if full_ds not in seen_lakeset_datasets:
                            seen_lakeset_datasets.add(full_ds)
                            if col_match:
                                lakeset_sub = f"Lakeset Chart Builder • {full_ds} • Matched column: {col_match} • {len(cols)} cols"
                            elif tbl_desc:
                                lakeset_sub = f"Lakeset Chart Builder • {full_ds} • {len(cols)} cols • {tbl_desc}"
                            else:
                                lakeset_sub = (
                                    f"Lakeset Chart Builder • {full_ds} • {len(cols)} cols"
                                )

                            results.append(
                                {
                                    "category": "Lakeset",
                                    "title": tbl_name or sql_tbl,
                                    "subtitle": lakeset_sub,
                                    "url": f"/lakeset?mode=explore&dataset={urllib.parse.quote(full_ds, safe='.')}",
                                    "type": "lakeset",
                                    "dataset": full_ds,
                                    "catalog_id": str(cat_id),
                                    "schema_id": str(sch_id),
                                    "table_id": str(tbl_id),
                                    "table_ident": sql_tbl,
                                    "path": full_ds,
                                }
                            )

        # 2b. Direct Lakeset datasets from /api/v1/lakeset/datasets (if not already added from catalogs)
        if token:
            ws_id_val = ws.get("id") if ws else None
            eff_ws_id = str(ws_id_val) if ws_id_val and ws_id_val != "default" else None
            ws_slug_val = ws.get("slug") if ws else None
            lakeset_data = _backend_get(
                f"/api/v1/lakeset/datasets?workspace_slug={urllib.parse.quote(ws_slug_val)}"
                if ws_slug_val
                else "/api/v1/lakeset/datasets",
                token,
                workspace_id=eff_ws_id,
                workspace_slug=ws_slug_val,
            )
            lakeset_list = []
            if lakeset_data and isinstance(lakeset_data, dict):
                lakeset_list = lakeset_data.get("datasets", [])
            elif isinstance(lakeset_data, list):
                lakeset_list = lakeset_data

            eff_q = lakeset_query if is_lakeset_prefix else query
            for ds in lakeset_list:
                if not isinstance(ds, dict) or not ds.get("full_name"):
                    continue
                full_ds = str(ds.get("full_name")).strip()
                if full_ds in seen_lakeset_datasets:
                    continue
                ds_title = str(ds.get("display_name") or ds.get("table_name") or full_ds)
                ds_tbl = str(ds.get("table_name") or full_ds.split(".")[-1])
                ds_view = str(ds.get("sql_view") or "")
                ds_desc = str(ds.get("description") or "")
                raw_cols = ds.get("columns") or []
                direct_ds_match = (
                    not eff_q
                    or eff_q in ds_title.lower()
                    or eff_q in ds_tbl.lower()
                    or eff_q in full_ds.lower()
                    or eff_q in ds_view.lower()
                    or eff_q in ds_desc.lower()
                    or eff_q in "lakeset chart builder explore"
                )
                ds_col_match = None
                if not direct_ds_match and eff_q:
                    for col in raw_cols:
                        c_name = (
                            col.get("column_name") or col.get("name")
                            if isinstance(col, dict)
                            else str(col)
                        )
                        if c_name and eff_q in str(c_name).lower():
                            ds_col_match = str(c_name)
                            break
                if direct_ds_match or ds_col_match:
                    seen_lakeset_datasets.add(full_ds)
                    if ds_col_match:
                        lakeset_sub = f"Lakeset Chart Builder • {full_ds} • Matched column: {ds_col_match} • {len(raw_cols)} cols"
                    elif ds_desc:
                        lakeset_sub = (
                            f"Lakeset Chart Builder • {full_ds} • {len(raw_cols)} cols • {ds_desc}"
                        )
                    else:
                        lakeset_sub = f"Lakeset Chart Builder • {full_ds} • {len(raw_cols)} cols"
                    explore_url = (
                        ds.get("explore_url")
                        or f"/lakeset?mode=explore&dataset={urllib.parse.quote(full_ds, safe='.')}"
                    )
                    results.append(
                        {
                            "category": "Lakeset",
                            "title": ds_title,
                            "subtitle": lakeset_sub,
                            "url": explore_url,
                            "type": "lakeset",
                            "dataset": full_ds,
                            "catalog_id": str(ds.get("catalog_id", "")),
                            "schema_id": str(ds.get("schema_id", "")),
                            "table_id": str(ds.get("id", "")),
                            "table_ident": ds_tbl,
                            "path": full_ds,
                        }
                    )
    except Exception as exc:
        logger.warning("Error searching catalog in workspace search: %s", exc)

    # 3. Pipelines (Airflow DAGs)
    pipelines_list = []
    try:
        if token:
            ws_id = ws.get("id") if ws else None
            ws_slug = ws.get("slug") if ws else None
            pipe_params = f"?workspace_slug={urllib.parse.quote(ws_slug)}" if ws_slug else ""
            pipe_data = _backend_get(
                f"/api/v1/pipelines{pipe_params}",
                token,
                workspace_id=ws_id,
                workspace_slug=ws_slug,
            )
            if pipe_data and isinstance(pipe_data, dict):
                pipelines_list = pipe_data.get("pipelines", [])
            elif isinstance(pipe_data, list):
                pipelines_list = pipe_data
    except Exception as exc:
        logger.warning("Error searching pipelines in workspace search: %s", exc)

    if not pipelines_list:
        pipelines_list = [
            {
                "dag_id": "daily_ingest",
                "name": "daily_ingest",
                "desc": "Scheduled ingestion & normalization",
            },
            {"dag_id": "ecommerce_sync", "name": "ecommerce_sync", "desc": "Shopify & Stripe sync"},
        ]

    for pipe in pipelines_list:
        dag_id = pipe.get("dag_id") or pipe.get("name", "")
        pipe_name = (
            pipe.get("display_label") or pipe.get("pipeline_name") or pipe.get("name") or dag_id
        )
        pipe_desc = pipe.get("description") or pipe.get("desc") or f"Pipeline {dag_id}"
        if (
            not query
            or query in pipe_name.lower()
            or query in pipe_desc.lower()
            or query in dag_id.lower()
        ):
            results.append(
                {
                    "category": "Pipelines",
                    "title": pipe_name,
                    "subtitle": pipe_desc,
                    "url": _pipeline_url(dag_id),
                    "type": "pipeline",
                    "dag_id": dag_id,
                    "path": dag_id,
                }
            )

    # 4. Lake Asset Bundles (LABs)
    try:
        if token:
            ws_id = ws.get("id") if ws else None
            effective_ws_id = str(ws_id) if ws_id and ws_id != "default" else None
            ws_slug = ws.get("slug") if ws else None
            bundles_data = _backend_get(
                f"/api/bundles?workspace_slug={urllib.parse.quote(ws_slug)}"
                if ws_slug
                else "/api/bundles",
                token,
                workspace_id=effective_ws_id,
                workspace_slug=ws_slug,
            )
            bundles_list = []
            if bundles_data and isinstance(bundles_data, dict):
                bundles_list = bundles_data.get("bundles", [])
            elif isinstance(bundles_data, list):
                bundles_list = bundles_data

            for b in bundles_list:
                b_id = str(b.get("id", ""))
                b_name = b.get("bundle_name", "")
                b_target = b.get("target") or "dev"
                b_version = b.get("version") or "0.1.0"
                b_status = b.get("status") or "active"
                b_desc = b.get("description") or ""
                res_map = b.get("resources_map") or {}
                res_count = b.get("resources_count") or sum(
                    len(v) for k, v in res_map.items() if not k.startswith("created_")
                )

                direct_match = (
                    not query
                    or query in b_name.lower()
                    or query in b_name.replace("-", "_").lower()
                    or query in b_name.replace("_", "-").lower()
                    or query in b_desc.lower()
                    or query in b_target.lower()
                    or query in b_status.lower()
                )

                res_match = None
                if not direct_match and query and res_map:
                    for res_type, r_items in res_map.items():
                        if isinstance(r_items, list):
                            for r_item in r_items:
                                r_str = str(
                                    r_item.get("name") if isinstance(r_item, dict) else r_item
                                ).lower()
                                if query in r_str:
                                    res_match = f"{res_type}: {r_str}"
                                    break
                            if res_match:
                                break

                if direct_match or res_match:
                    sub = f"Asset Bundle ({b_target}) • v{b_version} • {res_count} resources"
                    if res_match:
                        sub = f"Asset Bundle ({b_target}) • Matched {res_match} • {res_count} resources"
                    elif b_desc:
                        sub = f"Asset Bundle ({b_target}) • v{b_version} • {b_desc}"

                    results.append(
                        {
                            "category": "Asset Bundles",
                            "title": b_name,
                            "subtitle": sub,
                            "url": f"/bundles?open={urllib.parse.quote(b_id)}",
                            "type": "bundle",
                            "bundle_id": b_id,
                            "bundle_name": b_name,
                            "path": b_name,
                        }
                    )
    except Exception as exc:
        logger.warning("Error searching bundles in workspace search: %s", exc)

    # 6. Application Pages
    nav_pages = [
        {"title": "Dashboard", "subtitle": "System overview & metrics", "url": "/"},
        {"title": "Catalog", "subtitle": "Datasets & schemas", "url": "/catalog"},
        {
            "title": "Asset Bundles",
            "subtitle": "Declarative Lake Asset Bundles (LABs)",
            "url": "/bundles",
        },
        {"title": "Storage", "subtitle": "Lake storage buckets & objects", "url": "/storage"},
        {"title": "SQL Editor", "subtitle": "DuckDB SQL queries", "url": "/sql"},
        {"title": "Visualizations", "subtitle": "Apache Superset dashboards", "url": "/dashboards"},
        {
            "title": "Lakeset",
            "subtitle": "Zero-login Lakeset BI Studio & Chart Builder",
            "url": "/lakeset",
        },
        {"title": "Pipelines", "subtitle": "Apache Airflow DAGs", "url": "/pipelines"},
        {
            "title": "Add Data",
            "subtitle": "Data ingestion launchpad & connectors",
            "url": "/ingest",
        },
        {"title": "AI Query", "subtitle": "Gemini natural language SQL", "url": "/ai"},
        {
            "title": "Anomaly Detection",
            "subtitle": "Data drift & anomaly detection",
            "url": "/anomalies",
        },
        {"title": "Notebooks", "subtitle": "Interactive Jupyter notebooks", "url": "/notebooks"},
        {
            "title": "Workspace Settings",
            "subtitle": "Manage workspace members & catalogs",
            "url": "/settings/workspace",
        },
        {
            "title": "Account Settings",
            "subtitle": "Profile & credentials",
            "url": "/settings/account",
        },
    ]
    for page in nav_pages:
        if not query or query in page["title"].lower() or query in page["subtitle"].lower():
            results.append(
                {
                    "category": "Navigation",
                    "title": page["title"],
                    "subtitle": page["subtitle"],
                    "url": page["url"],
                    "type": "page",
                    "path": page["url"],
                }
            )

    return JSONResponse(
        {
            "query": q,
            "workspace": ws["slug"],
            "count": len(results),
            "results": results[:60],
        }
    )


@app.get("/api/notebooks/{path:path}")
@app.get("/notebooks/api/{path:path}")
async def api_get_notebook(request: Request, path: str, download: bool = False):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=False)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    try:
        clean_path = notebook_proxy.sanitize_notebook_path(path)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    status_code, data = await notebook_proxy.get_notebook(ws["slug"], clean_path, auth_token=token)
    if status_code != 200:
        return JSONResponse(data, status_code=status_code)

    if download:
        filename = clean_path.split("/")[-1]
        if not filename.endswith(".ipynb"):
            filename = f"{filename}.ipynb"
        content = data.get("content", data)
        return Response(
            content=json.dumps(content, indent=2),
            media_type="application/x-ipynb+json",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    return JSONResponse(data, status_code=status_code)


@app.put("/api/notebooks/{path:path}")
@app.put("/notebooks/api/{path:path}")
async def api_save_notebook(request: Request, path: str):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    try:
        clean_path = notebook_proxy.sanitize_notebook_path(path)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400)
    status_code, data = await notebook_proxy.save_notebook(
        ws["slug"], clean_path, body, auth_token=token
    )
    return JSONResponse(data, status_code=status_code)


@app.delete("/api/notebooks/{path:path}")
@app.delete("/notebooks/api/{path:path}")
async def api_delete_notebook(request: Request, path: str):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    try:
        clean_path = notebook_proxy.sanitize_notebook_path(path)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    status_code, data = await notebook_proxy.delete_item(ws["slug"], clean_path, auth_token=token)
    return JSONResponse(data, status_code=status_code)


@app.patch("/api/notebooks/{path:path}")
@app.patch("/notebooks/api/{path:path}")
async def api_rename_notebook(request: Request, path: str):
    auth_res = _get_notebook_auth_and_workspace(request, require_write=True)
    if isinstance(auth_res, JSONResponse):
        return auth_res
    _, ws = auth_res
    token = _get_request_token(request)
    try:
        clean_path = notebook_proxy.sanitize_notebook_path(path)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    try:
        body = await request.json()
    except Exception:
        body = {}
    new_path = body.get("new_path")
    if not new_path:
        return JSONResponse({"error": "new_path is required"}, status_code=400)
    try:
        clean_new_path = notebook_proxy.sanitize_notebook_path(new_path)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    status_code, data = await notebook_proxy.rename_item(
        ws["slug"], clean_path, clean_new_path, auth_token=token
    )
    return JSONResponse(data, status_code=status_code)


@app.websocket("/api/notebooks/kernels/{kernel_id}/channels")
@app.websocket("/notebooks/api/kernels/{kernel_id}/channels")
async def websocket_kernel_proxy(websocket: WebSocket, kernel_id: str):
    await websocket.accept()

    token = websocket.cookies.get("lake_token") or websocket.query_params.get("token")
    if not token and AUTH_ENABLED:
        await websocket.send_json(
            {
                "msg_type": "error",
                "content": {"ename": "AuthError", "evalue": "Authentication required"},
            }
        )
        await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
        return

    if AUTH_ENABLED and token:
        try:
            user = jwt.decode(token, AUTH_SECRET_KEY, algorithms=["HS256"])
        except Exception:
            await websocket.send_json(
                {
                    "msg_type": "error",
                    "content": {"ename": "AuthError", "evalue": "Invalid or expired token"},
                }
            )
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
            return

        workspaces = _fetch_workspaces(token) or []
        active_id = websocket.cookies.get(_WORKSPACE_COOKIE, "")
        active = next((w for w in workspaces if str(w["id"]) == active_id), None)
        if not active and workspaces:
            active = workspaces[0]

        user_role = user.get("role")
        ws_role = (active.get("my_role") if active else None) or user_role
        if user_role != "superadmin" and ws_role in ("read", "viewer"):
            role_label = "Viewer" if ws_role == "viewer" else "Read"
            await websocket.send_json(
                {
                    "msg_type": "error",
                    "content": {
                        "ename": "PermissionError",
                        "evalue": f"{role_label} role cannot execute cells",
                    },
                }
            )
            await websocket.close(code=status.WS_1008_POLICY_VIOLATION)
            return

    # Forward to Jupyter Server WebSocket
    api_base = notebook_proxy.get_jupyter_api_base()
    ws_base = api_base.replace("http://", "ws://").replace("https://", "wss://")
    upstream_url = f"{ws_base}/api/kernels/{kernel_id}/channels"
    if notebook_proxy.JUPYTER_TOKEN:
        upstream_url += f"?token={notebook_proxy.JUPYTER_TOKEN}"

    try:
        async with websockets.connect(upstream_url, proxy=None) as upstream:

            async def client_to_upstream():
                try:
                    while True:
                        msg = await websocket.receive_text()
                        await upstream.send(msg)
                except (WebSocketDisconnect, asyncio.CancelledError):
                    pass
                except Exception as exc:
                    logger.debug("Client to upstream error: %s", exc)

            async def upstream_to_client():
                try:
                    while True:
                        msg = await upstream.recv()
                        if isinstance(msg, bytes):
                            await websocket.send_bytes(msg)
                        else:
                            await websocket.send_text(msg)
                except (WebSocketDisconnect, asyncio.CancelledError):
                    pass
                except Exception as exc:
                    logger.debug("Upstream to client error: %s", exc)

            tasks = [
                asyncio.create_task(client_to_upstream()),
                asyncio.create_task(upstream_to_client()),
            ]
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
    except Exception as exc:
        logger.warning("Upstream WebSocket connection error: %s", exc)
        try:
            await websocket.send_json(
                {
                    "msg_type": "error",
                    "content": {
                        "ename": "ConnectionError",
                        "evalue": f"Cannot connect to kernel: {exc}",
                    },
                }
            )
            await websocket.close(code=status.WS_1011_INTERNAL_ERROR)
        except Exception:
            pass


@app.get("/health")
async def health():
    return {"status": "ok"}


# Legacy redirects
@app.get("/dashboard", response_class=RedirectResponse)
async def redirect_dashboard():
    return RedirectResponse(url="/", status_code=301)


@app.get("/browse", response_class=RedirectResponse)
async def redirect_browse():
    return RedirectResponse(url="/catalog", status_code=301)


@app.get("/query", response_class=RedirectResponse)
async def redirect_query():
    return RedirectResponse(url="/sql", status_code=301)


# ── Pipelines API Proxy ───────────────────────────────────────────────────────


@app.get("/api/pipelines")
@app.get("/api/v1/pipelines")
async def ui_list_pipelines(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]
    if request.query_params.get("workspace_slug"):
        params["workspace_slug"] = request.query_params["workspace_slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        logger.error("Failed to proxy pipelines list to backend: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/pipelines/schedule-notebook")
@app.post("/api/v1/pipelines/schedule-notebook")
async def ui_schedule_notebook(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    body = await request.json()
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/pipelines/schedule-notebook",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.delete("/api/pipelines/schedule-notebook/{dag_id}")
@app.delete("/api/v1/pipelines/schedule-notebook/{dag_id}")
@app.delete("/api/pipelines/{dag_id}")
@app.delete("/api/v1/pipelines/{dag_id}")
async def ui_delete_pipeline(request: Request, dag_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.delete(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


ui_delete_schedule_notebook = ui_delete_pipeline


@app.get("/api/pipelines/timeline")
@app.get("/api/v1/pipelines/timeline")
async def ui_get_pipelines_timeline(
    request: Request,
    date: str | None = None,
    tz: str = "UTC",
):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {"tz": tz}
    if date:
        params["date"] = date
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]
    if request.query_params.get("workspace_slug"):
        params["workspace_slug"] = request.query_params["workspace_slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines/timeline",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        logger.error("Failed to proxy pipelines timeline to backend: %s", exc)
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/pipelines/{dag_id}/settings")
@app.get("/api/v1/pipelines/{dag_id}/settings")
async def ui_get_pipeline_settings(request: Request, dag_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/settings",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.patch("/api/pipelines/{dag_id}/settings")
@app.patch("/api/v1/pipelines/{dag_id}/settings")
async def ui_patch_pipeline_settings(request: Request, dag_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.patch(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/settings",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.patch("/api/pipelines/{dag_id}/schedule")
@app.patch("/api/v1/pipelines/{dag_id}/schedule")
async def ui_patch_pipeline_schedule(request: Request, dag_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.patch(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/schedule",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/pipelines/{dag_id}")
@app.get("/api/v1/pipelines/{dag_id}")
async def ui_get_pipeline(request: Request, dag_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]
    if request.query_params.get("workspace_slug"):
        params["workspace_slug"] = request.query_params["workspace_slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.patch("/api/pipelines/{dag_id}")
@app.patch("/api/v1/pipelines/{dag_id}")
async def ui_patch_pipeline(request: Request, dag_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    body = await request.json()
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.patch(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/pipelines/{dag_id}/trigger")
@app.post("/api/v1/pipelines/{dag_id}/trigger")
async def ui_trigger_pipeline(request: Request, dag_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        body = await request.json()
    except Exception:
        body = {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/trigger",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.api_route("/api/pipelines/{workspace_slug}/{dag_id}/webhook", methods=["GET", "POST"])
@app.api_route("/api/v1/pipelines/{workspace_slug}/{dag_id}/webhook", methods=["GET", "POST"])
@app.api_route("/api/pipelines/{dag_id}/webhook", methods=["GET", "POST"])
@app.api_route("/api/v1/pipelines/{dag_id}/webhook", methods=["GET", "POST"])
async def ui_pipeline_webhook(request: Request, dag_id: str, workspace_slug: str | None = None):
    ws = getattr(request.state, "workspace", None)
    slug = workspace_slug or (ws.get("slug") if ws else None)
    target_path = (
        f"/api/v1/pipelines/{slug}/{dag_id}/webhook"
        if slug
        else f"/api/v1/pipelines/{dag_id}/webhook"
    )

    fwd_headers = {
        k: v for k, v in request.headers.items() if k.lower() not in ("host", "content-length")
    }
    raw_body = await request.body()
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.request(
                method=request.method,
                url=f"{BACKEND_URL}{target_path}",
                params=dict(request.query_params),
                content=raw_body,
                headers=fwd_headers,
                cookies=request.cookies,
            )
            content_type = resp.headers.get("content-type", "")
            if "text/plain" in content_type:
                return Response(
                    content=resp.text, media_type="text/plain", status_code=resp.status_code
                )
            try:
                return JSONResponse(resp.json(), status_code=resp.status_code)
            except Exception:
                return Response(
                    content=resp.content, media_type=content_type, status_code=resp.status_code
                )
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/pipelines/{dag_id}/runs")
@app.get("/api/v1/pipelines/{dag_id}/runs")
async def ui_get_pipeline_runs(request: Request, dag_id: str, limit: int = 25):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {"limit": limit}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/runs",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/pipelines/{dag_id}/runs/{run_id}")
@app.get("/api/v1/pipelines/{dag_id}/runs/{run_id}")
async def ui_get_pipeline_run(request: Request, dag_id: str, run_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/runs/{run_id}",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/pipelines/{dag_id}/runs/{run_id}/tasks")
@app.get("/api/v1/pipelines/{dag_id}/runs/{run_id}/tasks")
async def ui_get_pipeline_tasks(request: Request, dag_id: str, run_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/runs/{run_id}/tasks",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/pipelines/{dag_id}/runs/{run_id}/tasks/{task_id}/logs")
@app.get("/api/v1/pipelines/{dag_id}/runs/{run_id}/tasks/{task_id}/logs")
async def ui_get_pipeline_task_logs(
    request: Request, dag_id: str, run_id: str, task_id: str, try_number: int | None = None
):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]
    if try_number is not None:
        params["try_number"] = try_number

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/runs/{run_id}/tasks/{task_id}/logs",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/pipelines/{dag_id}/runs/{run_id}/cancel")
@app.post("/api/v1/pipelines/{dag_id}/runs/{run_id}/cancel")
async def ui_cancel_pipeline_run(request: Request, dag_id: str, run_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/pipelines/{dag_id}/runs/{run_id}/cancel",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


# ── Storage API Proxy Endpoints ───────────────────────────────────────────────


@app.get("/api/storage/stats")
@app.get("/api/v1/storage/stats")
async def ui_get_storage_stats(request: Request, refresh: bool = False):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params: dict[str, Any] = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]
    if refresh:
        params["refresh"] = "true"

    try:
        # A cold or forced refresh scans the whole bucket, so allow more than the default.
        async with httpx.AsyncClient(timeout=60.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/storage/stats",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/storage/browse")
@app.get("/api/v1/storage/browse")
async def ui_browse_storage(
    request: Request,
    prefix: str = "",
    limit: int = 100,
    continuation_token: str | None = None,
):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {"prefix": prefix, "limit": limit}
    if continuation_token:
        params["continuation_token"] = continuation_token
    if request.query_params.get("workspace_slug"):
        params["workspace_slug"] = request.query_params["workspace_slug"]
    elif request.query_params.get("workspace_id"):
        params["workspace_id"] = request.query_params["workspace_id"]
    elif ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/storage/browse",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/storage/objects/{key:path}/metadata")
@app.get("/api/v1/storage/objects/{key:path}/metadata")
async def ui_get_object_metadata(request: Request, key: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if request.query_params.get("workspace_slug"):
        params["workspace_slug"] = request.query_params["workspace_slug"]
    elif request.query_params.get("workspace_id"):
        params["workspace_id"] = request.query_params["workspace_id"]
    elif ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/storage/objects/{key}/metadata",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/storage/objects/{key:path}/download")
@app.get("/api/v1/storage/objects/{key:path}/download")
async def ui_get_object_download(request: Request, key: str, expires_in: int = 3600):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {"expires_in": expires_in}
    if request.query_params.get("workspace_slug"):
        params["workspace_slug"] = request.query_params["workspace_slug"]
    elif request.query_params.get("workspace_id"):
        params["workspace_id"] = request.query_params["workspace_id"]
    elif ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/storage/objects/{key}/download",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/storage/objects/{key:path}/stream")
@app.get("/api/v1/storage/objects/{key:path}/stream")
async def ui_stream_object(request: Request, key: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if request.query_params.get("workspace_slug"):
        params["workspace_slug"] = request.query_params["workspace_slug"]
    elif request.query_params.get("workspace_id"):
        params["workspace_id"] = request.query_params["workspace_id"]
    elif ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    client = httpx.AsyncClient(timeout=60.0)
    try:
        req = client.build_request(
            "GET",
            f"{BACKEND_URL}/api/v1/storage/objects/{key}/stream",
            headers=headers,
            params=params,
            cookies=request.cookies,
        )
        resp = await client.send(req, stream=True)

        async def _body_stream():
            try:
                async for chunk in resp.aiter_bytes():
                    yield chunk
            finally:
                await resp.aclose()
                await client.aclose()

        resp_headers = {
            "Content-Type": resp.headers.get("content-type", "application/octet-stream"),
        }
        if "content-disposition" in resp.headers:
            resp_headers["Content-Disposition"] = resp.headers["content-disposition"]
        if "content-length" in resp.headers:
            resp_headers["Content-Length"] = resp.headers["content-length"]

        return StreamingResponse(
            _body_stream(),
            status_code=resp.status_code,
            headers=resp_headers,
        )
    except Exception as exc:
        await client.aclose()
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.delete("/api/storage/objects/{key:path}")
@app.delete("/api/v1/storage/objects/{key:path}")
async def ui_delete_object(request: Request, key: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.delete(
                f"{BACKEND_URL}/api/v1/storage/objects/{key}",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/storage/upload")
@app.post("/api/v1/storage/upload")
async def ui_upload_object(
    request: Request,
    file: UploadFile = File(...),
    prefix: str = Form(""),
):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        content = await file.read()
        files = {"file": (file.filename, content, file.content_type or "application/octet-stream")}
        data = {"prefix": prefix}
        async with httpx.AsyncClient(timeout=60.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/storage/upload",
                headers=headers,
                params=params,
                files=files,
                data=data,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/storage/objects/{key:path}/upload-url")
@app.post("/api/v1/storage/objects/{key:path}/upload-url")
async def ui_get_upload_url(
    request: Request,
    key: str,
    content_type: str = Query("application/octet-stream"),
    expires_in: int = 3600,
):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {"content_type": content_type, "expires_in": expires_in}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/storage/objects/{key}/upload-url",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


# ── Dashboard API Proxy Endpoints ─────────────────────────────────────────────


@app.get("/api/dashboards/stats")
@app.get("/api/v1/dashboards/stats")
async def ui_get_dashboard_stats(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/dashboards/stats",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/dashboards/datasets")
@app.get("/api/v1/dashboards/datasets")
async def ui_get_dashboard_datasets(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/dashboards/datasets",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/dashboards")
@app.get("/api/v1/dashboards")
async def ui_list_dashboards(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/dashboards",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/dashboards")
@app.post("/api/v1/dashboards")
async def ui_create_dashboard(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        body = await request.json()
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/dashboards",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/dashboards/{dashboard_id}")
@app.get("/api/v1/dashboards/{dashboard_id}")
async def ui_get_dashboard(request: Request, dashboard_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/dashboards/{dashboard_id}",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.patch("/api/dashboards/{dashboard_id}")
@app.patch("/api/v1/dashboards/{dashboard_id}")
async def ui_patch_dashboard(request: Request, dashboard_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        body = await request.json()
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.patch(
                f"{BACKEND_URL}/api/v1/dashboards/{dashboard_id}",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/dashboards/{dashboard_id}/widgets")
@app.post("/api/v1/dashboards/{dashboard_id}/widgets")
async def ui_add_widget(request: Request, dashboard_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        body = await request.json()
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/dashboards/{dashboard_id}/widgets",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.patch("/api/dashboards/{dashboard_id}/widgets/{widget_id}")
@app.patch("/api/v1/dashboards/{dashboard_id}/widgets/{widget_id}")
async def ui_update_widget(request: Request, dashboard_id: str, widget_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        body = await request.json()
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.patch(
                f"{BACKEND_URL}/api/v1/dashboards/{dashboard_id}/widgets/{widget_id}",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.delete("/api/dashboards/{dashboard_id}/widgets/{widget_id}")
@app.delete("/api/v1/dashboards/{dashboard_id}/widgets/{widget_id}")
async def ui_delete_widget(request: Request, dashboard_id: str, widget_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.delete(
                f"{BACKEND_URL}/api/v1/dashboards/{dashboard_id}/widgets/{widget_id}",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/dashboards/{dashboard_id}/widgets/{widget_id}/data")
@app.get("/api/v1/dashboards/{dashboard_id}/widgets/{widget_id}/data")
async def ui_get_widget_data(
    request: Request, dashboard_id: str, widget_id: str, time_range: str | None = None
):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]
    if time_range:
        params["time_range"] = time_range

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/dashboards/{dashboard_id}/widgets/{widget_id}/data",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.delete("/api/dashboards/{dashboard_id}")
@app.delete("/api/v1/dashboards/{dashboard_id}")
async def ui_delete_dashboard(request: Request, dashboard_id: str):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = {}
    if ws and ws.get("slug"):
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.delete(
                f"{BACKEND_URL}/api/v1/dashboards/{dashboard_id}",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


# ── Lakeset BI Studio API Proxy Endpoints ─────────────────────────────────────


@app.get("/api/lakeset/status")
@app.get("/api/v1/lakeset/status")
async def ui_lakeset_status(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = dict(request.query_params)
    if ws and ws.get("slug") and "workspace_slug" not in params:
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/lakeset/status",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.get("/api/lakeset/datasets")
@app.get("/api/v1/lakeset/datasets")
async def ui_lakeset_datasets(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = dict(request.query_params)
    if ws and ws.get("slug") and "workspace_slug" not in params:
        params["workspace_slug"] = ws["slug"]

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/lakeset/datasets",
                headers=headers,
                params=params,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/lakeset/sync")
@app.post("/api/v1/lakeset/sync")
async def ui_lakeset_sync(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = dict(request.query_params)
    if ws and ws.get("slug") and "workspace_slug" not in params:
        params["workspace_slug"] = ws["slug"]

    try:
        body = await request.json()
    except Exception:
        body = {}

    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/lakeset/sync",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/lakeset/guest-token")
@app.post("/api/v1/lakeset/guest-token")
async def ui_lakeset_guest_token(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = dict(request.query_params)
    if ws and ws.get("slug") and "workspace_slug" not in params:
        params["workspace_slug"] = ws["slug"]

    try:
        body = await request.json()
    except Exception:
        body = {}

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/lakeset/guest-token",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


@app.post("/api/lakeset/explore-data")
@app.post("/api/v1/lakeset/explore-data")
async def ui_lakeset_explore_data(request: Request):
    token = _get_request_token(request)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    ws = getattr(request.state, "workspace", None)
    params = dict(request.query_params)
    if ws and ws.get("slug") and "workspace_slug" not in params:
        params["workspace_slug"] = ws["slug"]

    try:
        body = await request.json()
    except Exception:
        body = {}

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/lakeset/explore-data",
                headers=headers,
                params=params,
                json=body,
                cookies=request.cookies,
            )
            return JSONResponse(resp.json(), status_code=resp.status_code)
    except Exception as exc:
        return JSONResponse({"error": str(exc)}, status_code=502)


# ── Native AI Query, SQL AI Assistant & Genie Conversational Agent APIs ───────


def _ui_genie_chat(
    question: str,
    mode: str = "genie",
    history: list[dict[str, Any]] | None = None,
    catalogs: list[dict[str, Any]] | None = None,
    model: str | None = None,
    cancel: Any = None,
    workspace_slug: str | None = None,
    is_superadmin: bool = False,
    progress_callback: Any = None,
) -> dict[str, Any]:
    """Execute Genie conversational data analyst loop in Lake UI."""

    def _check_cancelled() -> None:
        if cancel is not None:
            cancel.check()

    def _report(stage: str, label: str, status: str = "running", **extra: Any) -> None:
        if progress_callback is not None:
            try:
                progress_callback({"stage": stage, "label": label, "status": status, **extra})
            except Exception:
                pass

    active_key = _get_ai_access()
    if not active_key:
        return {"ok": False, "mode": mode, "error": duckdb_ai.GEMINI_KEY_NOT_CONFIGURED_MSG}

    _check_cancelled()
    if mode == "rag":
        t0 = time.time()
        _report("rag_search", "Retrieving workspace semantic embeddings...", "running")
        rag_res = _ai_query(
            question,
            workspace_slug=workspace_slug or "default",
            catalogs=catalogs,
        )
        _check_cancelled()
        if not rag_res.get("ok"):
            _report("rag_search", f"Semantic search failed: {rag_res.get('error')}", "error")
            return {"ok": False, "mode": "rag", "error": rag_res.get("error")}
        rag_ms = int((time.time() - t0) * 1000)
        _report(
            "rag_search",
            f"Retrieved {len(rag_res.get('snippets', []))} semantic snippet(s)",
            "done",
            duration_ms=rag_ms,
        )
        return {
            "ok": True,
            "mode": "rag",
            "answer": rag_res.get("answer", ""),
            "sql": None,
            "self_corrected": False,
            "initial_error": None,
            "columns": [],
            "rows": [],
            "row_count": 0,
            "execution_ms": 0.0,
            "chart_config": None,
            "snippets": rag_res.get("snippets", []),
            "tables_used": [],
            "error": None,
        }

    history_lines: list[str] = []
    for turn in (history or [])[-6:]:
        role = turn.get("role", "user")
        content = turn.get("content", "")
        turn_sql = turn.get("sql")
        if turn_sql:
            history_lines.append(f"{role.upper()}: {content}\nSQL: {turn_sql}")
        else:
            history_lines.append(f"{role.upper()}: {content}")
    history_ctx = (
        "\n### Prior Conversation Turns\n" + "\n".join(history_lines) + "\n"
        if history_lines
        else ""
    )

    t_schema = time.time()
    _report("schema", "Inspecting workspace catalog schemas...", "running")
    schema_ctx = duckdb_ai.build_schema_prompt_context(catalogs, bucket=MINIO_BUCKET)
    schema_ms = int((time.time() - t_schema) * 1000)
    _report("schema", "Inspected workspace catalog schemas", "done", duration_ms=schema_ms)

    synth_prompt = (
        "You are the Lake of Tears Genie Data Analyst, an autonomous conversational SQL agent.\n"
        "Given the workspace catalog schema, conversation history, and the user's question, "
        "write a single read-only DuckDB SELECT query to answer the question.\n"
        "Rules:\n"
        "1. Only generate read-only SELECT / WITH queries (never DROP/INSERT/UPDATE/DELETE).\n"
        "2. Always include a LIMIT (e.g. LIMIT 50) unless aggregating to a small summary table.\n"
        "3. You may use DuckDB SQL AI functions (`ai_query`, `ai_summarize`, `ai_classify`, `ai_extract`) when appropriate.\n\n"
        f"{schema_ctx}\n"
        f"{history_ctx}\n"
        f"User Question: {question}\n\n"
        "Respond ONLY with a valid JSON object matching this exact schema:\n"
        '{"sql": "SELECT ...", "tables_used": ["stripe_charges"], "reasoning": "Brief plan"}'
    )

    def _client_factory(api_key: str):
        return _ai_client(api_key)

    t_sql = time.time()
    _report("sql_gen", "Synthesizing DuckDB SQL query...", "running")
    try:
        raw_plan = duckdb_ai.call_gemini_text(
            synth_prompt,
            model=model,
            api_key=active_key,
            client_factory=_client_factory,
        )
        parsed_plan = duckdb_ai._parse_json_response(raw_plan)
        generated_sql = duckdb_ai._strip_code_fences(
            str(parsed_plan.get("sql") or raw_plan)
        ).strip()
        tables_used = [str(t) for t in (parsed_plan.get("tables_used") or []) if t]
        sql_ms = int((time.time() - t_sql) * 1000)
        _report(
            "sql_gen",
            f"Synthesized DuckDB SQL ({len(tables_used)} tables referenced)",
            "done",
            duration_ms=sql_ms,
            sql=generated_sql,
        )
    except Exception as exc:
        _report("sql_gen", f"Failed to synthesize SQL: {exc}", "error")
        return {"ok": False, "mode": mode, "error": f"Failed to synthesize SQL: {exc}"}

    _check_cancelled()
    t_exec = time.time()
    _report("sql_exec", "Executing query against DuckDB...", "running")
    exec_res = _run_query(
        generated_sql,
        catalogs=catalogs,
        read_only=True,
        cancel=cancel,
        workspace_slug=workspace_slug,
        is_superadmin=is_superadmin,
    )
    self_corrected = False
    initial_error: str | None = None
    exec_ms = int((time.time() - t_exec) * 1000)

    if not exec_res["ok"] and exec_res.get("error"):
        initial_error = exec_res["error"]
        _report("sql_exec", f"Query returned error: {initial_error}", "error", duration_ms=exec_ms)
        _check_cancelled()
        t_fix = time.time()
        _report("sql_fix", "Self-correcting SQL query syntax...", "running")
        fix_res = duckdb_ai.fix_sql_query(
            sql=generated_sql,
            error_message=initial_error or "",
            catalogs=catalogs,
            model=model,
            api_key=active_key,
            bucket=MINIO_BUCKET,
            client_factory=_client_factory,
        )
        if fix_res.get("ok") and fix_res.get("fixed_sql"):
            candidate_sql = fix_res["fixed_sql"]
            _check_cancelled()
            retry_res = _run_query(
                candidate_sql,
                catalogs=catalogs,
                read_only=True,
                cancel=cancel,
                workspace_slug=workspace_slug,
                is_superadmin=is_superadmin,
            )
            fix_ms = int((time.time() - t_fix) * 1000)
            if retry_res["ok"]:
                generated_sql = candidate_sql
                exec_res = retry_res
                self_corrected = True
                _report(
                    "sql_fix",
                    "Successfully auto-corrected SQL query",
                    "done",
                    duration_ms=fix_ms,
                    sql=candidate_sql,
                )
            else:
                _report(
                    "sql_fix",
                    "Self-correction candidate failed to execute",
                    "error",
                    duration_ms=fix_ms,
                )
        else:
            _report("sql_fix", "Could not generate fix for SQL error", "error")
    else:
        _report(
            "sql_exec",
            f"DuckDB query executed ({exec_res.get('row_count', 0)} row{'s' if exec_res.get('row_count', 0) != 1 else ''})",
            "done",
            duration_ms=exec_ms,
        )

    snippets: list[dict[str, Any]] = []
    _check_cancelled()
    if mode == "hybrid" or not exec_res["ok"]:
        t_rag = time.time()
        _report("rag_context", "Retrieving semantic search context...", "running")
        rag_res = _ai_query(
            question,
            workspace_slug=workspace_slug or "default",
            catalogs=catalogs,
        )
        _check_cancelled()
        if rag_res.get("ok"):
            snippets = rag_res.get("snippets", [])
        rag_ms = int((time.time() - t_rag) * 1000)
        _report(
            "rag_context",
            f"Retrieved {len(snippets)} semantic snippet(s)",
            "done",
            duration_ms=rag_ms,
        )

    columns = exec_res.get("columns", [])
    raw_rows = exec_res.get("rows", [])
    rows = [[duckdb_ai.serialize_cell(c) for c in r] for r in raw_rows]
    row_count = exec_res.get("row_count", 0)
    execution_ms = exec_res.get("execution_ms", 0.0)
    chart_config = (
        duckdb_ai.infer_chart_config(columns, rows, question=question) if exec_res["ok"] else None
    )

    if exec_res["ok"]:
        insight_prompt = (
            "You are the Lake of Tears Genie Data Analyst.\n"
            "Provide a clear, concise, data-driven answer to the user's question based on the executed DuckDB query results.\n"
            "Highlight key numbers, trends, or top items.\n\n"
            f"Question: {question}\n"
            f"Executed SQL:\n```sql\n{generated_sql}\n```\n"
            f"Columns: {columns}\n"
            f"Sample Rows ({row_count} total): {rows[:20]}\n"
        )
        if snippets:
            snippet_text = "\n".join(f"- [{s['source']}]: {s['summary']}" for s in snippets[:3])
            insight_prompt += f"\nAdditional Semantic Context:\n{snippet_text}\n"
    else:
        if snippets:
            snippet_text = "\n".join(f"- [{s['source']}]: {s['summary']}" for s in snippets)
            insight_prompt = (
                "You are the Lake of Tears Genie Data Analyst.\n"
                "The live SQL query could not be executed against the current S3 Parquet files "
                f"({exec_res.get('error')}), so answer using these semantic search snippets and explain the SQL query you synthesized:\n\n"
                f"Question: {question}\nSnippets:\n{snippet_text}"
            )
        else:
            return {
                "ok": True,
                "mode": mode,
                "answer": (
                    f"I synthesized a DuckDB query for your question, but execution returned an error: "
                    f"`{exec_res.get('error')}`. You can open the query in the SQL Editor to inspect or adjust the S3 path."
                ),
                "sql": generated_sql,
                "self_corrected": self_corrected,
                "initial_error": initial_error,
                "columns": [],
                "rows": [],
                "row_count": 0,
                "execution_ms": execution_ms,
                "chart_config": None,
                "snippets": [],
                "tables_used": tables_used,
                "error": exec_res.get("error"),
            }

    _check_cancelled()
    t_ins = time.time()
    _report("insight", "Formulating data insights...", "running")
    try:
        answer = duckdb_ai.call_gemini_text(
            insight_prompt,
            model=model,
            api_key=active_key,
            client_factory=_client_factory,
        )
        ins_ms = int((time.time() - t_ins) * 1000)
        _report("insight", "Formulated data insights", "done", duration_ms=ins_ms)
    except Exception as exc:
        answer = f"Query returned {row_count} rows. (Narrative synthesis error: {exc})"
        _report("insight", f"Narrative synthesis fallback: {exc}", "error")
    _check_cancelled()

    return {
        "ok": True,
        "mode": mode,
        "answer": answer,
        "sql": generated_sql,
        "self_corrected": self_corrected,
        "initial_error": initial_error,
        "columns": columns,
        "rows": rows,
        "row_count": row_count,
        "execution_ms": execution_ms,
        "chart_config": chart_config,
        "snippets": snippets,
        "tables_used": tables_used,
        "error": None,
    }


@app.get("/api/ai/context")
@app.get("/api/v1/ai/context")
async def ui_ai_context(request: Request):
    catalogs = _resolve_ui_catalogs(request)
    ws = getattr(request.state, "workspace", None) or {}
    return JSONResponse(
        {
            "ok": True,
            "workspace_id": str(ws.get("id", "")),
            "workspace_slug": ws.get("slug", "default"),
            "workspace_name": ws.get("name", "Default"),
            "catalogs": catalogs,
            "default_datasets": duckdb_ai.get_default_datasets(MINIO_BUCKET),
            "sql_ai_functions": duckdb_ai.SQL_AI_FUNCTIONS,
        }
    )


@app.post("/api/ai/sql/execute")
@app.post("/api/v1/ai/sql/execute")
async def ui_ai_sql_execute(request: Request):
    body = await request.json()
    sql = str(body.get("sql") or "")
    max_ai_rows = int(body.get("max_ai_rows", 50))
    catalogs = _resolve_ui_all_catalogs(request)
    res = _execute_sql_with_guardrails(
        request=request,
        sql=sql,
        catalogs=catalogs,
        max_ai_rows=max_ai_rows,
    )
    if res.get("ok"):
        res["rows"] = [[duckdb_ai.serialize_cell(c) for c in r] for r in res.get("rows", [])]
    if not res.get("ok") and res.get("error_code") == 403:
        return JSONResponse(res, status_code=403)
    return JSONResponse(res)


@app.post("/api/ai/sql/generate")
@app.post("/api/v1/ai/sql/generate")
async def ui_ai_sql_generate(request: Request):
    body = await request.json()
    prompt = str(body.get("prompt") or "")
    current_sql = body.get("current_sql")
    model = str(body["model"]) if body.get("model") else None
    catalogs = _resolve_ui_all_catalogs(request)
    res = duckdb_ai.generate_sql_from_prompt(
        prompt=prompt,
        catalogs=catalogs,
        current_sql=current_sql,
        model=model,
        api_key=_get_ai_access(),
        bucket=MINIO_BUCKET,
        client_factory=_ai_client,
    )
    return JSONResponse(res)


@app.post("/api/ai/sql/fix")
@app.post("/api/v1/ai/sql/fix")
async def ui_ai_sql_fix(request: Request):
    body = await request.json()
    sql = str(body.get("sql") or "")
    error_msg = str(body.get("error") or "")
    model = str(body["model"]) if body.get("model") else None
    catalogs = _resolve_ui_all_catalogs(request)
    res = duckdb_ai.fix_sql_query(
        sql=sql,
        error_message=error_msg,
        catalogs=catalogs,
        model=model,
        api_key=_get_ai_access(),
        bucket=MINIO_BUCKET,
        client_factory=_ai_client,
    )
    return JSONResponse(res)


@app.post("/api/ai/sql/explain")
@app.post("/api/v1/ai/sql/explain")
async def ui_ai_sql_explain(request: Request):
    body = await request.json()
    sql = str(body.get("sql") or "")
    model = str(body["model"]) if body.get("model") else None
    catalogs = _resolve_ui_all_catalogs(request)
    res = duckdb_ai.explain_sql_query(
        sql=sql,
        catalogs=catalogs,
        model=model,
        api_key=_get_ai_access(),
        bucket=MINIO_BUCKET,
        client_factory=_ai_client,
    )
    return JSONResponse(res)


_GENIE_CANCEL_TOKENS: dict[str, tuple[str, Any]] = {}


def _request_user_id(request: Request) -> str:
    """Identify the caller from the session cookie (/api/ paths bypass AuthMiddleware)."""
    token = request.cookies.get("lake_token")
    if not token:
        return ""
    try:
        payload = jwt.decode(token, AUTH_SECRET_KEY, algorithms=["HS256"])
    except Exception:
        return ""
    return str(payload.get("sub") or payload.get("id") or payload.get("email") or "")


@app.post("/api/ai/chat")
@app.post("/api/v1/ai/chat")
async def ui_ai_chat(request: Request):
    body = await request.json()
    question = str(body.get("question") or "")
    mode = str(body.get("mode") or "genie")
    history = body.get("history") or []
    model = str(body["model"]) if body.get("model") else None
    request_id = str(body.get("request_id") or "")
    catalogs = _resolve_ui_all_catalogs(request)
    ws = getattr(request.state, "workspace", None)
    req_ws = str(
        body.get("workspace_slug")
        or request.query_params.get("workspace_slug")
        or request.headers.get("X-Workspace-Slug")
        or ""
    ).strip()
    ws_slug = (
        (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None))
        or req_ws
        or "default"
    )
    user = getattr(request.state, "user", None)
    is_superadmin = (
        user.get("role") == "superadmin"
        if isinstance(user, dict)
        else getattr(user, "role", None) == "superadmin"
    )

    cancel = duckdb_ai.CancelToken()
    if request_id:
        _GENIE_CANCEL_TOKENS[request_id] = (_request_user_id(request), cancel)

    work = asyncio.ensure_future(
        run_in_threadpool(
            _ui_genie_chat,
            question=question,
            mode=mode,
            history=history,
            catalogs=catalogs,
            model=model,
            cancel=cancel,
            workspace_slug=ws_slug,
            is_superadmin=is_superadmin,
        )
    )

    async def _watch_disconnect() -> None:
        while not work.done():
            if await request.is_disconnected():
                cancel.cancel()
                return
            await asyncio.sleep(0.5)

    watcher = asyncio.ensure_future(_watch_disconnect())
    try:
        res = await work
    except duckdb_ai.GenieCancelled:
        res = {"ok": False, "mode": mode, "cancelled": True, "error": "Request cancelled"}
    finally:
        watcher.cancel()
        if request_id:
            _GENIE_CANCEL_TOKENS.pop(request_id, None)
    return JSONResponse(res)


@app.post("/api/ai/chat/stream")
@app.post("/api/v1/ai/chat/stream")
async def ui_ai_chat_stream(request: Request):
    body = await request.json()
    question = str(body.get("question") or "")
    mode = str(body.get("mode") or "genie")
    history = body.get("history") or []
    model = str(body["model"]) if body.get("model") else None
    request_id = str(body.get("request_id") or "")
    catalogs = _resolve_ui_all_catalogs(request)
    ws = getattr(request.state, "workspace", None)
    req_ws = str(
        body.get("workspace_slug")
        or request.query_params.get("workspace_slug")
        or request.headers.get("X-Workspace-Slug")
        or ""
    ).strip()
    ws_slug = (
        (ws.get("slug") if isinstance(ws, dict) else getattr(ws, "slug", None))
        or req_ws
        or "default"
    )
    user = getattr(request.state, "user", None)
    is_superadmin = (
        user.get("role") == "superadmin"
        if isinstance(user, dict)
        else getattr(user, "role", None) == "superadmin"
    )

    cancel = duckdb_ai.CancelToken()
    if request_id:
        _GENIE_CANCEL_TOKENS[request_id] = (_request_user_id(request), cancel)

    loop = asyncio.get_running_loop()
    event_queue: asyncio.Queue[tuple[str, dict[str, Any]] | None] = asyncio.Queue()

    def on_step(evt: dict[str, Any]) -> None:
        loop.call_soon_threadsafe(event_queue.put_nowait, ("step", evt))

    async def _worker() -> None:
        try:
            res = await run_in_threadpool(
                _ui_genie_chat,
                question=question,
                mode=mode,
                history=history,
                catalogs=catalogs,
                model=model,
                cancel=cancel,
                workspace_slug=ws_slug,
                is_superadmin=is_superadmin,
                progress_callback=on_step,
            )
            await event_queue.put(("result", res))
        except duckdb_ai.GenieCancelled:
            await event_queue.put(
                (
                    "cancelled",
                    {"ok": False, "mode": mode, "cancelled": True, "error": "Request cancelled"},
                )
            )
        except Exception as exc:
            await event_queue.put(("error", {"ok": False, "mode": mode, "error": str(exc)}))
        finally:
            await event_queue.put(None)

    worker_task = asyncio.create_task(_worker())

    async def _watch_disconnect() -> None:
        while not worker_task.done():
            if await request.is_disconnected():
                cancel.cancel()
                return
            await asyncio.sleep(0.5)

    watcher_task = asyncio.create_task(_watch_disconnect())

    async def sse_generator():
        try:
            while True:
                item = await event_queue.get()
                if item is None:
                    break
                event_name, data = item
                yield f"event: {event_name}\ndata: {json.dumps(data)}\n\n"
        except asyncio.CancelledError:
            cancel.cancel()
            raise
        finally:
            watcher_task.cancel()
            if not worker_task.done():
                cancel.cancel()
            if request_id:
                _GENIE_CANCEL_TOKENS.pop(request_id, None)

    return StreamingResponse(
        sse_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@app.post("/api/ai/chat/cancel")
@app.post("/api/v1/ai/chat/cancel")
async def ui_ai_chat_cancel(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}
    request_id = str(body.get("request_id") or "")
    entry = _GENIE_CANCEL_TOKENS.get(request_id)
    if not entry or entry[0] != _request_user_id(request):
        return JSONResponse({"ok": False, "error": "No matching running request."}, status_code=404)
    entry[1].cancel()
    return JSONResponse({"ok": True})


# ---------------------------------------------------------------------------
# Lake Asset Bundles (LABs) API Proxies & AI Generator
# ---------------------------------------------------------------------------


def _get_bundle_workspace_context(
    request: Request,
) -> tuple[str | None, str | None, str | None]:
    token = _get_request_token(request)
    ws = getattr(request.state, "workspace", None) or {}
    ws_id = str(ws.get("id")) if ws.get("id") else request.query_params.get("workspace_id")
    ws_slug = str(ws.get("slug")) if ws.get("slug") else request.query_params.get("workspace_slug")
    return token, ws_id, ws_slug


@app.get("/api/bundles")
async def api_bundles_list(request: Request):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    target = request.query_params.get("target")
    status_filter = request.query_params.get("status")
    params: dict[str, str] = {}
    if target and target != "all":
        params["target"] = target
    if status_filter and status_filter != "all":
        params["status"] = status_filter

    query_str = f"?{urllib.parse.urlencode(params)}" if params else ""
    try:
        with httpx.Client(timeout=10.0) as client:
            resp = client.get(
                f"{BACKEND_URL}/api/bundles{query_str}",
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="application/json",
        )
    except Exception as exc:
        return JSONResponse({"detail": f"Failed to contact backend: {exc}"}, status_code=502)


@app.get("/api/bundles/{bundle_id}")
async def api_bundles_detail(request: Request, bundle_id: str):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    include_drift = request.query_params.get("include_drift", "true")
    try:
        with httpx.Client(timeout=10.0) as client:
            resp = client.get(
                f"{BACKEND_URL}/api/bundles/{bundle_id}?include_drift={include_drift}",
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        if resp.status_code == 200:
            try:
                data = json.loads(resp.content)
                if isinstance(data, dict):
                    for res in data.get("resources_detail") or []:
                        res["url"] = _bundle_resource_url(res)
                    return JSONResponse(data)
            except (ValueError, TypeError, AttributeError):
                pass
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="application/json",
        )
    except Exception as exc:
        return JSONResponse({"detail": f"Failed to contact backend: {exc}"}, status_code=502)


@app.post("/api/bundles/validate")
async def api_bundles_validate(request: Request):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    try:
        body = await request.json()
    except Exception:
        body = {}

    if ws_slug and not body.get("workspace_slug"):
        body["workspace_slug"] = ws_slug
    if ws_id and not body.get("workspace_id"):
        body["workspace_id"] = ws_id

    try:
        with httpx.Client(timeout=15.0) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/bundles/validate",
                json=body,
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="application/json",
        )
    except Exception as exc:
        return JSONResponse({"detail": f"Failed to contact backend: {exc}"}, status_code=502)


@app.post("/api/bundles/deploy")
async def api_bundles_deploy(request: Request):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    try:
        body = await request.json()
    except Exception:
        body = {}

    if ws_slug and not body.get("workspace_slug"):
        body["workspace_slug"] = ws_slug
    if ws_id and not body.get("workspace_id"):
        body["workspace_id"] = ws_id

    try:
        with httpx.Client(timeout=30.0) as client:
            resp = client.post(
                f"{BACKEND_URL}/api/bundles/deploy",
                json=body,
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="application/json",
        )
    except Exception as exc:
        return JSONResponse({"detail": f"Failed to contact backend: {exc}"}, status_code=502)


@app.post("/api/bundles/{bundle_id}/run")
async def api_bundles_run(request: Request, bundle_id: str):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    pipeline_name = request.query_params.get("pipeline_name")
    try:
        body = await request.json()
        if not pipeline_name:
            pipeline_name = body.get("pipeline_name")
    except Exception:
        body = {}

    url = f"{BACKEND_URL}/api/bundles/{bundle_id}/run"
    if pipeline_name:
        url += f"?pipeline_name={urllib.parse.quote(pipeline_name)}"

    try:
        with httpx.Client(timeout=30.0) as client:
            resp = client.post(
                url,
                json=body,
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="application/json",
        )
    except Exception as exc:
        return JSONResponse({"detail": f"Failed to contact backend: {exc}"}, status_code=502)


@app.delete("/api/bundles/destroyed")
async def api_bundles_purge_destroyed(request: Request):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    query_params: dict[str, str] = {}
    if "dry_run" in request.query_params:
        query_params["dry_run"] = request.query_params["dry_run"]
    qs = f"?{urllib.parse.urlencode(query_params)}" if query_params else ""
    url = f"{BACKEND_URL}/api/bundles/destroyed{qs}"

    try:
        with httpx.Client(timeout=20.0) as client:
            resp = client.delete(
                url,
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="application/json",
        )
    except Exception as exc:
        return JSONResponse({"detail": f"Failed to contact backend: {exc}"}, status_code=502)


@app.delete("/api/bundles/{bundle_id}")
async def api_bundles_delete(request: Request, bundle_id: str):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    query_params: dict[str, str] = {
        "cascade": request.query_params.get("cascade", "true"),
        "purge_storage": request.query_params.get("purge_storage", "false"),
        "keep_catalogs": request.query_params.get("keep_catalogs", "false"),
    }
    for opt_param in ("dry_run", "record_only", "purge_record"):
        if opt_param in request.query_params:
            query_params[opt_param] = request.query_params[opt_param]
    url = f"{BACKEND_URL}/api/bundles/{bundle_id}?{urllib.parse.urlencode(query_params)}"

    try:
        with httpx.Client(timeout=20.0) as client:
            resp = client.delete(
                url,
                headers=_build_backend_headers(token or "", ws_id, ws_slug),
            )
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type="application/json",
        )
    except Exception as exc:
        return JSONResponse({"detail": f"Failed to contact backend: {exc}"}, status_code=502)


@app.post("/api/bundles/generate-ai")
async def api_bundles_generate_ai(request: Request):
    token, ws_id, ws_slug = _get_bundle_workspace_context(request)
    if not token and AUTH_ENABLED:
        return JSONResponse({"detail": "Not authenticated"}, status_code=401)

    try:
        body = await request.json()
    except Exception:
        body = {}

    prompt = str(body.get("prompt") or "").strip()
    if not prompt:
        return JSONResponse({"error": "Prompt is required"}, status_code=400)

    slug = ws_slug or body.get("workspace_slug") or "analytics"
    manifest_str = None
    model_used = "ai-gateway"

    # Attempt AI Gateway first
    try:
        if ai_gateway_client.is_configured():
            client = ai_gateway_client.GatewayClient()
            sys_inst = (
                "You are an expert Lake of Tears Lake Asset Bundle (LAB) architect.\n"
                "Generate a concise, valid TOON manifest (`lake.toon`) matching the user requirements.\n"
                "Return ONLY the TOON text without markdown code blocks, backticks, or intro/outro comments.\n"
                "Ensure valid TOON syntax:\n"
                "bundle:\n"
                "  name: <bundle_slug>\n"
                "  version: 0.1.0\n"
                "targets:\n"
                "  dev:\n"
                f"    workspace: {slug}\n"
                "resources:\n"
                "  catalogs[...]{...}:\n"
                "  schemas[...]{...}:\n"
                "  tables[...]{...}:\n"
                "  pipelines: ...\n"
            )
            ai_res = client.models.generate_content(
                contents=prompt,
                config={"system_instruction": sys_inst, "temperature": 0.2},
            )
            raw_text = (ai_res.text or "").strip()
            raw_text = re.sub(r"^```[a-z]*\n?", "", raw_text)
            raw_text = re.sub(r"\n?```$", "", raw_text).strip()
            if raw_text:
                manifest_str = raw_text
                model_used = ai_gateway_client.chat_model() or "ai-gateway"
    except Exception:
        manifest_str = None

    # Fallback to intelligent heuristic generator
    if not manifest_str:
        model_used = "heuristic-starter-architect"
        words = re.findall(r"[a-zA-Z0-9]+", prompt.lower())
        stop_words = {
            "build",
            "a",
            "an",
            "the",
            "with",
            "and",
            "in",
            "for",
            "to",
            "create",
            "bundle",
            "lakehouse",
        }
        name_parts = [w for w in words if w not in stop_words][:3]
        bundle_name = "-".join(name_parts) if name_parts else "data-lake-bundle"
        pipeline_name = bundle_name.replace("-", "_")

        manifest_str = f"""# Lake Asset Bundle (TOON Specification)
bundle:
  name: {bundle_name}
  version: 0.1.0
  description: {prompt[:80]}...

targets:
  dev:
    workspace: {slug}
    default_catalog: main_lake
  prod:
    workspace: {slug}
    default_catalog: main_lake

resources:
  catalogs[1]{{name,description}}:
    main_lake,Core Lakehouse Catalog

  schemas[3]{{catalog,name,tier,description}}:
    main_lake,bronze,bronze,Raw ingested events
    main_lake,silver,silver,Cleaned dimensional models
    main_lake,gold,gold,Aggregated revenue marts

  tables[2]{{name,catalog,schema,format,s3_path_pattern}}:
    raw_events,main_lake,bronze,parquet,"s3://datalake/bronze/events/*.parquet"
    aggregated_metrics,main_lake,gold,parquet,"s3://datalake/gold/metrics/*.parquet"

  pipelines:
    {pipeline_name}_pipeline:
      schedule: "0 4 * * *"
      tasks[2]{{name,type,entrypoint,upstream_tasks}}:
        ingest_bronze,duckdb_sql,sql/ingest.sql,[]
        aggregate_gold,duckdb_sql,sql/aggregate.sql,[ingest_bronze]

  dashboards:
    {pipeline_name}_overview:
      title: "{bundle_name.replace("-", " ").title()} Overview"
      widgets:
        kpi_count:
          type: metric
          query: "SELECT count(*) AS total_rows FROM main_lake.gold.aggregated_metrics"
"""

    return JSONResponse(
        {
            "manifest": manifest_str,
            "format": "toon",
            "model": model_used,
            "valid": True,
        }
    )


# ---------------------------------------------------------------------------
# OpenAI-Compatible Gateway Proxy Routes (/api/v1/models, /api/v1/chat/completions, /api/v1/embeddings)
# ---------------------------------------------------------------------------


def _build_proxy_auth_headers(request: Request) -> dict[str, str]:
    headers: dict[str, str] = {}
    auth_hdr = request.headers.get("Authorization")
    api_key_hdr = request.headers.get("X-API-Key")
    if auth_hdr:
        headers["Authorization"] = auth_hdr
    elif api_key_hdr:
        headers["X-API-Key"] = api_key_hdr
    else:
        cookie_tok = request.cookies.get("lake_token")
        if cookie_tok:
            headers["Authorization"] = f"Bearer {cookie_tok}"

    for hdr_name in (
        "X-On-Behalf-Of",
        "X-Lot-User-Email",
        "X-Workspace-Slug",
        "X-Workspace-Id",
    ):
        val = request.headers.get(hdr_name)
        if val:
            headers[hdr_name] = val
    return headers


@app.get("/api/v1/models")
@app.get("/api/ai/v1/models")
@app.get("/v1/models")
async def ui_openai_list_models(request: Request):
    headers = _build_proxy_auth_headers(request)
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/models",
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/api/v1/chat/completions")
@app.post("/api/ai/v1/chat/completions")
@app.post("/v1/chat/completions")
async def ui_openai_chat_completions(request: Request):
    headers = _build_proxy_auth_headers(request)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"detail": "Invalid JSON body"}, status_code=400)

    if body.get("stream"):

        async def _proxy_stream():
            async with httpx.AsyncClient(timeout=120.0) as client:
                async with client.stream(
                    "POST",
                    f"{BACKEND_URL}/api/v1/chat/completions",
                    json=body,
                    headers=headers,
                    cookies=request.cookies,
                ) as resp:
                    async for chunk in resp.aiter_bytes():
                        yield chunk

        return StreamingResponse(
            _proxy_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    try:
        async with httpx.AsyncClient(timeout=120.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/chat/completions",
                json=body,
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/api/v1/embeddings")
@app.post("/api/ai/v1/embeddings")
@app.post("/v1/embeddings")
async def ui_openai_embeddings(request: Request):
    headers = _build_proxy_auth_headers(request)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"detail": "Invalid JSON body"}, status_code=400)
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/embeddings",
                json=body,
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/api/v1/retrieve")
@app.post("/api/v1/vector/search")
@app.post("/api/ai/retrieve")
@app.post("/api/ai/vector/search")
@app.post("/v1/retrieve")
async def ui_vector_retrieve_proxy(request: Request):
    headers = _build_proxy_auth_headers(request)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"detail": "Invalid JSON body"}, status_code=400)
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/retrieve",
                json=body,
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.get("/api/v1/vector_stores")
@app.get("/api/ai/v1/vector_stores")
@app.get("/v1/vector_stores")
async def ui_openai_list_vector_stores(request: Request):
    headers = _build_proxy_auth_headers(request)
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/v1/vector_stores",
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/api/v1/vector_stores/{vector_store_id:path}/search")
@app.post("/api/ai/v1/vector_stores/{vector_store_id:path}/search")
@app.post("/v1/vector_stores/{vector_store_id:path}/search")
async def ui_openai_search_vector_store(vector_store_id: str, request: Request):
    headers = _build_proxy_auth_headers(request)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"detail": "Invalid JSON body"}, status_code=400)
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/v1/vector_stores/{vector_store_id}/search",
                json=body,
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.post("/api/mcp")
@app.post("/api/mcp/messages")
@app.post("/api/v1/mcp")
@app.post("/api/v1/mcp/messages")
async def ui_mcp_post_proxy(request: Request):
    headers = _build_proxy_auth_headers(request)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"detail": "Invalid JSON body"}, status_code=400)
    try:
        async with httpx.AsyncClient(timeout=120.0) as client:
            resp = await client.post(
                f"{BACKEND_URL}/api/mcp",
                json=body,
                headers=headers,
                cookies=request.cookies,
            )
            if resp.status_code == 202:
                return Response(status_code=202)
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)


@app.get("/api/mcp")
@app.get("/api/mcp/sse")
@app.get("/api/v1/mcp")
@app.get("/api/v1/mcp/sse")
async def ui_mcp_get_proxy(request: Request):
    headers = _build_proxy_auth_headers(request)
    accept = (request.headers.get("accept") or "").lower()
    if request.url.path.endswith("/sse") or "text/event-stream" in accept:

        async def _sse_proxy():
            async with httpx.AsyncClient(timeout=120.0) as client:
                async with client.stream(
                    "GET",
                    f"{BACKEND_URL}{request.url.path}",
                    headers=headers,
                    cookies=request.cookies,
                ) as resp:
                    async for chunk in resp.aiter_bytes():
                        yield chunk

        return StreamingResponse(
            _sse_proxy(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get(
                f"{BACKEND_URL}/api/mcp",
                headers=headers,
                cookies=request.cookies,
            )
            return JSONResponse(
                resp.json() if resp.content else {},
                status_code=resp.status_code,
            )
    except Exception as exc:
        return JSONResponse({"detail": str(exc)}, status_code=502)
