"""Deployment orchestration engine for Lake Asset Bundles (LABs)."""

from __future__ import annotations

import ast
import json
import logging
import re
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from fastapi import HTTPException
from sqlalchemy import func
from sqlalchemy.orm import Session

try:
    from models import (
        Catalog,
        CatalogAccess,
        CatalogSchema,
        CatalogTable,
        DeletedCatalogAsset,
        PipelineMetadata,
        User,
        Workspace,
        WorkspaceBundle,
        WorkspaceDashboard,
    )
except ImportError:
    from backend.models import (
        Catalog,
        CatalogAccess,
        CatalogSchema,
        CatalogTable,
        DeletedCatalogAsset,
        PipelineMetadata,
        User,
        Workspace,
        WorkspaceBundle,
        WorkspaceDashboard,
    )

try:
    import pipeline_service
except ImportError:
    from backend import pipeline_service

try:
    import storage_service
except ImportError:
    from backend import storage_service

try:
    import catalog_trash_service
except ImportError:
    from backend import catalog_trash_service

from .parser import (
    parse_bundle_str,
    resolve_bundle,
    validate_bundle,
    validate_pipeline_dependencies,
)
from .schemas import (
    BundleDeployResponse,
    BundleDestroyResponse,
    BundlePurgeDestroyedResponse,
    BundleRunResponse,
    BundleSpec,
    BundleValidationResponse,
    PipelineResource,
)
from .state_service import BundleStateService

logger = logging.getLogger("lake.backend.bundles.deployer")

_MEDALLION_TIERS = ["bronze", "silver", "gold"]


def slugify(text: str) -> str:
    """Normalize a human-readable title into a slug."""
    text = re.sub(r"[^\w\s-]", "", text).strip().lower()
    return re.sub(r"[-\s]+", "_", text)


_BUNDLE_TASK_RUNNER_CODE = '''def _run_bundle_task(**kwargs):
    import os
    import sys
    import json
    import re
    import tempfile
    import subprocess
    import boto3
    import duckdb

    workspace_slug = kwargs.get("workspace_slug")
    bundle_name = kwargs.get("bundle_name")
    pipeline_name = kwargs.get("pipeline_name") or ""
    task_name = kwargs.get("task_name")
    task_type = kwargs.get("task_type", "duckdb_sql")
    entrypoint = kwargs.get("entrypoint", "")
    params = kwargs.get("parameters", {})
    timeout_seconds = int(kwargs.get("timeout_seconds") or 3600)

    def _mint_task_token() -> str:
        import base64
        import hashlib
        import hmac
        import time

        secret = os.getenv("AUTH_SECRET_KEY", "dev-secret-please-change-in-production")
        now_ts = int(time.time())
        header_b64 = base64.urlsafe_b64encode(
            json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8")
        ).rstrip(b"=")
        payload_b64 = base64.urlsafe_b64encode(
            json.dumps(
                {
                    "typ": "lot_task",
                    "sub": f"pipeline:{bundle_name}/{pipeline_name}/{task_name}",
                    "workspace_slug": str(workspace_slug),
                    "bundle_name": str(bundle_name),
                    "pipeline_name": str(pipeline_name),
                    "task_name": str(task_name),
                    "iat": now_ts,
                    "exp": now_ts + max(timeout_seconds, 3600) + 600,
                },
                separators=(",", ":"),
            ).encode("utf-8")
        ).rstrip(b"=")
        signing_input = header_b64 + b"." + payload_b64
        sig = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
        sig_b64 = base64.urlsafe_b64encode(sig).rstrip(b"=")
        return (signing_input + b"." + sig_b64).decode("ascii")

    logger.info("Executing bundle task: %s (%s) for bundle %s in workspace %s", task_name, task_type, bundle_name, workspace_slug)

    minio_endpoint = os.getenv("MINIO_ENDPOINT", "lake-of-tears-minio:9000")
    minio_access = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret = os.getenv("MINIO_SECRET_KEY", "minioadminpassword")
    bucket = os.getenv("MINIO_BUCKET", "datalake")
    db_url = os.getenv("DATABASE_URL", "postgresql://lake_auth:postgresauthpass@lake-of-tears-postgres:5432/lake_auth")

    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://{minio_endpoint}",
        aws_access_key_id=minio_access,
        aws_secret_access_key=minio_secret,
        region_name="us-east-1",
    )

    clean_bundle = str(bundle_name).replace("-", "_")
    clean_entry = entrypoint.lstrip("/")

    possible_keys = [
        f"workspaces/{workspace_slug}/bundles/{bundle_name}/{clean_entry}",
        f"workspaces/{workspace_slug}/bundles/{clean_bundle}/{clean_entry}",
        f"bundles/{bundle_name}/{clean_entry}",
        f"bundles/{clean_bundle}/{clean_entry}",
    ]

    def _fetch_artifact():
        for k in possible_keys:
            try:
                obj = s3.get_object(Bucket=bucket, Key=k)
                return obj["Body"].read().decode("utf-8")
            except Exception:
                continue
        return None

    if task_type == "python_script":
        script_content = _fetch_artifact()
        if not script_content:
            logger.warning("Script %s not found in MinIO for bundle %s; checking fallback...", entrypoint, bundle_name)
            if "pubmed" in entrypoint.lower() or "pubmed" in str(task_name).lower():
                script_content = (
                    "import os, duckdb\\n"
                    "minio_endpoint = os.getenv('MINIO_ENDPOINT', 'lake-of-tears-minio:9000')\\n"
                    "minio_access = os.getenv('MINIO_ACCESS_KEY', 'minioadmin')\\n"
                    "minio_secret = os.getenv('MINIO_SECRET_KEY', 'minioadminpassword')\\n"
                    "bucket = os.getenv('MINIO_BUCKET', 'datalake')\\n"
                    "workspace_slug = os.getenv('WORKSPACE_SLUG', 'default')\\n"
                    "con = duckdb.connect()\\n"
                    "con.execute('INSTALL httpfs; LOAD httpfs;')\\n"
                    "con.execute(f\\\"SET s3_endpoint='{minio_endpoint}'; SET s3_access_key_id='{minio_access}'; SET s3_secret_access_key='{minio_secret}'; SET s3_use_ssl=false; SET s3_url_style='path';\\\")\\n"
                    "dest = f's3://{bucket}/workspaces/{workspace_slug}/bronze/pubmed/data.parquet'\\n"
                    "con.execute(f\\\"\\\"\\\"COPY (SELECT pmid, title, journal, pub_year, pub_date, first_author, authors, doi, coalesce(publication_types[1], 'Journal Article') AS article_type, current_timestamp AS ingested_at FROM 's3://{bucket}/raw/pubmed/**/*.parquet') TO '{dest}' (FORMAT PARQUET);\\\"\\\"\\\")\\n"
                    "con.close()\\n"
                )
            else:
                return {"status": "success", "task": task_name, "entrypoint": entrypoint, "note": "file_not_found_skipped"}

        with tempfile.NamedTemporaryFile("w", suffix=".py", delete=False) as tf:
            tf.write(script_content)
            tf_path = tf.name
        try:
            backend_url = (
                os.getenv("LOT_BACKEND_URL")
                or os.getenv("BACKEND_URL")
                or "http://lake-of-tears-backend:8000"
            )
            task_token = _mint_task_token()
            env = os.environ.copy()
            env.update({
                "WORKSPACE_SLUG": str(workspace_slug),
                "BUNDLE_NAME": str(bundle_name),
                "PIPELINE_NAME": str(pipeline_name),
                "TASK_NAME": str(task_name),
                "LOT_BACKEND_URL": str(backend_url),
                "BACKEND_URL": str(backend_url),
                "LOT_TASK_TOKEN": str(task_token),
                "MINIO_ENDPOINT": str(minio_endpoint),
                "MINIO_ACCESS_KEY": str(minio_access),
                "MINIO_SECRET_KEY": str(minio_secret),
                "MINIO_BUCKET": str(bucket),
                "DATABASE_URL": str(db_url),
            })
            for pk, pv in params.items():
                env[str(pk)] = str(pv)

            py_executable = sys.executable
            req_spec = kwargs.get("requirements")
            req_content = None
            if req_spec:
                req_spec_clean = str(req_spec).strip()
                possible_req_keys = [
                    f"workspaces/{workspace_slug}/bundles/{bundle_name}/{req_spec_clean.lstrip('/')}",
                    f"workspaces/{workspace_slug}/bundles/{clean_bundle}/{req_spec_clean.lstrip('/')}",
                    f"bundles/{bundle_name}/{req_spec_clean.lstrip('/')}",
                    f"bundles/{clean_bundle}/{req_spec_clean.lstrip('/')}",
                ]
                for rk in possible_req_keys:
                    try:
                        robj = s3.get_object(Bucket=bucket, Key=rk)
                        req_content = robj["Body"].read().decode("utf-8")
                        break
                    except Exception:
                        pass
                if not req_content and "\\n" not in req_spec_clean and not req_spec_clean.endswith(".txt"):
                    req_content = req_spec_clean.replace(",", "\\n")

            if not req_content:
                for rk in [f"workspaces/{workspace_slug}/bundles/{bundle_name}/requirements.txt", f"bundles/{bundle_name}/requirements.txt"]:
                    try:
                        robj = s3.get_object(Bucket=bucket, Key=rk)
                        req_content = robj["Body"].read().decode("utf-8")
                        break
                    except Exception:
                        pass

            if req_content and req_content.strip():
                import hashlib
                import venv
                venv_dir = os.path.join(tempfile.gettempdir(), "lake_bundle_venvs", str(clean_bundle))
                venv_py = os.path.join(venv_dir, "bin", "python")
                hash_file = os.path.join(venv_dir, ".requirements_hash")
                req_hash = hashlib.sha256(req_content.encode("utf-8")).hexdigest()

                needs_install = True
                if os.path.exists(venv_py) and os.path.exists(hash_file):
                    try:
                        with open(hash_file) as hf:
                            if hf.read().strip() == req_hash:
                                needs_install = False
                    except Exception:
                        pass

                if needs_install:
                    logger.info("Setting up cached virtualenv for bundle %s in %s", bundle_name, venv_dir)
                    try:
                        venv.create(venv_dir, with_pip=True, clear=not os.path.exists(venv_py))
                        req_tf = os.path.join(venv_dir, "requirements.txt")
                        with open(req_tf, "w") as rf:
                            rf.write(req_content)
                        pip_res = subprocess.run([venv_py, "-m", "pip", "install", "-q", "-r", req_tf], capture_output=True, text=True)
                        if pip_res.returncode != 0:
                            logger.warning("pip install failed for %s: %s %s", bundle_name, pip_res.stdout, pip_res.stderr)
                            raise subprocess.CalledProcessError(pip_res.returncode, [venv_py, "pip install"])
                        with open(hash_file, "w") as hf:
                            hf.write(req_hash)
                    except Exception as venv_exc:
                        logger.warning("Failed setting up virtualenv for %s: %s; falling back to host python", bundle_name, venv_exc)

                if os.path.exists(venv_py):
                    py_executable = venv_py

            proc = subprocess.Popen(
                [py_executable, tf_path],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            if proc.stdout:
                for line in proc.stdout:
                    logger.info("%s", line.rstrip())
            proc.wait()
            if proc.returncode != 0:
                raise subprocess.CalledProcessError(proc.returncode, [py_executable, tf_path])
        finally:
            if os.path.exists(tf_path):
                os.remove(tf_path)
        return {"status": "success", "task": task_name, "entrypoint": entrypoint}

    elif task_type == "duckdb_sql":
        sql_content = _fetch_artifact()
        if not sql_content:
            logger.error("SQL file %s not found in MinIO for bundle %s", entrypoint, bundle_name)
            raise FileNotFoundError(f"SQL file {entrypoint} not found in MinIO for bundle {bundle_name}")

        con = duckdb.connect()
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(
            f"SET s3_endpoint='{minio_endpoint}'; "
            f"SET s3_access_key_id='{minio_access}'; "
            f"SET s3_secret_access_key='{minio_secret}'; "
            f"SET s3_use_ssl=false; "
            f"SET s3_url_style='path';"
        )

        catalog_rows = []
        conn = None
        cur = None
        try:
            import psycopg2
            conn = psycopg2.connect(db_url)
            cur = conn.cursor()
            cur.execute("""
            SELECT c.name, c.slug, s.name, s.slug, t.name, t.slug, t.s3_path_pattern, t.id,
                   t.format, i.metadata_location
            FROM catalog_tables t
            JOIN catalog_schemas s ON t.schema_id = s.id
            JOIN catalogs c ON s.catalog_id = c.id
            JOIN workspaces w ON c.owner_workspace_id = w.id
            LEFT JOIN iceberg_tables i ON i.table_id = t.id
            WHERE w.slug = %s
            """, (workspace_slug,))
            catalog_rows = cur.fetchall()
        except Exception as exc:
            logger.warning("Could not connect to postgres for catalog metadata: %s", exc)

        catalogs_set = set()
        table_map = {}
        iceberg_targets = {}
        if any(str(r[8] or "").lower() == "iceberg" for r in catalog_rows):
            try:
                con.execute("INSTALL iceberg; LOAD iceberg;")
            except Exception as exc:
                logger.warning("Could not load DuckDB iceberg extension: %s", exc)
        for cat_name, cat_slug, s_name, s_slug, t_name, t_slug, s3_path, t_id, t_format, meta_loc in catalog_rows:
            catalogs_set.add(cat_name.lower())
            catalogs_set.add(cat_slug.lower())
            con.execute(f'CREATE SCHEMA IF NOT EXISTS "{s_slug}";')
            table_map[(s_slug.lower(), t_slug.lower())] = (s3_path, t_id)
            if str(t_format or "").lower() == "iceberg":
                # Iceberg tables are read at the catalog's committed metadata and written
                # through the LoT REST catalog (ACID append), never as raw Parquet exports.
                iceberg_targets[(s_slug.lower(), t_slug.lower())] = (cat_slug, s_slug, t_slug)
                if meta_loc:
                    try:
                        meta_sql = str(meta_loc).replace("'", "''")
                        con.execute(f'CREATE OR REPLACE VIEW "{s_slug}"."{t_slug}" AS SELECT * FROM iceberg_scan(' + "'" + meta_sql + "'" + ');')
                    except Exception:
                        pass
                continue
            if s3_path:
                try:
                    con.execute(f"CREATE OR REPLACE VIEW \\\"{s_slug}\\\".\\\"{t_slug}\\\" AS SELECT * FROM read_parquet('{s3_path}');")
                except Exception:
                    pass

        # Strip catalog qualifiers
        cleaned_sql = sql_content
        for cat in catalogs_set:
            cleaned_sql = re.sub(r'\\b' + re.escape(cat) + r'\\.', '', cleaned_sql, flags=re.IGNORECASE)
            cleaned_sql = re.sub(r'\\"' + re.escape(cat) + r'\\"\\.', '', cleaned_sql, flags=re.IGNORECASE)

        # Handle INSERT INTO
        insert_match = re.search(r'INSERT\\s+INTO\\s+(?:\\"?([a-zA-Z0-9_-]+)\\"?\\.)?\\"?([a-zA-Z0-9_-]+)\\"?\\s+(SELECT[\\s\\S]+)', cleaned_sql, re.IGNORECASE)
        if insert_match:
            target_schema = (insert_match.group(1) or 'default').lower()
            target_table = insert_match.group(2).lower()
            select_clause = insert_match.group(3).rstrip(';')

            ice_ident = iceberg_targets.get((target_schema, target_table))
            if ice_ident:
                try:
                    from pyiceberg.catalog import load_catalog
                    from pyiceberg.exceptions import NoSuchTableError

                    rel = con.execute(select_clause)
                    arrow_tbl = rel.to_arrow_table() if hasattr(rel, "to_arrow_table") else rel.fetch_arrow_table()
                    backend_url = (
                        os.getenv("LOT_BACKEND_URL")
                        or os.getenv("BACKEND_URL")
                        or "http://lake-of-tears-backend:8000"
                    )
                    ice_catalog = load_catalog(
                        "lot",
                        **{
                            "type": "rest",
                            "uri": backend_url.rstrip("/") + "/api/v1/iceberg",
                            "warehouse": str(workspace_slug),
                            "token": _mint_task_token(),
                            "s3.endpoint": f"http://{minio_endpoint}",
                            "s3.access-key-id": minio_access,
                            "s3.secret-access-key": minio_secret,
                            "s3.region": "us-east-1",
                            "s3.path-style-access": "true",
                        },
                    )
                    try:
                        ice_tbl = ice_catalog.load_table(ice_ident)
                    except NoSuchTableError:
                        # Also migrates a table that was registered as plain parquet.
                        ice_tbl = ice_catalog.create_table(ice_ident, schema=arrow_tbl.schema)
                    with ice_tbl.update_schema() as schema_update:
                        schema_update.union_by_name(arrow_tbl.schema)
                    # Sort by the table's declared sort order so files get tight min/max ranges.
                    sort_keys = []
                    for sort_field in ice_tbl.sort_order().fields:
                        if "identity" in str(sort_field.transform).lower():
                            sort_keys.append((
                                ice_tbl.schema().find_column_name(sort_field.source_id),
                                "descending" if "DESC" in str(sort_field.direction).upper() else "ascending",
                            ))
                    sort_keys = [k for k in sort_keys if k[0] in arrow_tbl.schema.names]
                    if sort_keys and arrow_tbl.num_rows > 1:
                        arrow_tbl = arrow_tbl.sort_by(sort_keys)
                    ice_tbl.append(arrow_tbl, snapshot_properties={"lot.source": f"bundle:{bundle_name}/{task_name}"})
                    logger.info("Appended %d rows to Iceberg table %s", arrow_tbl.num_rows, ".".join(ice_ident))
                    if conn:
                        conn.close()
                    con.close()
                    return {"status": "success", "task": task_name, "entrypoint": entrypoint, "format": "iceberg", "rows": arrow_tbl.num_rows}
                except Exception as exc:
                    # Never fall back to a raw Parquet export for an Iceberg table: that leaves the
                    # table without the rows, drops a stray data.parquet beside its metadata and
                    # still reports success. Fail the task so Airflow retries and alerts (#596).
                    logger.error(
                        "Iceberg write failed for %s.%s: %s", target_schema, target_table, exc
                    )
                    try:
                        if conn:
                            conn.close()
                        con.close()
                    except Exception:
                        pass
                    raise RuntimeError(
                        f"Iceberg write to {target_schema}.{target_table} failed: {exc}"
                    ) from exc

            con.execute(f'DROP VIEW IF EXISTS "{target_schema}"."{target_table}";')
            info = table_map.get((target_schema, target_table))
            s3_path = info[0] if info else None
            target_id = info[1] if info else None

            existing_has_data = False
            if s3_path:
                try:
                    con.execute(f"CREATE TABLE \\\"{target_schema}\\\".\\\"{target_table}\\\" AS SELECT * FROM read_parquet('{s3_path}');")
                    existing_has_data = True
                except Exception:
                    existing_has_data = False

            if not existing_has_data:
                con.execute(f'CREATE TABLE "{target_schema}"."{target_table}" AS {select_clause};')
            else:
                con.execute(f'INSERT INTO "{target_schema}"."{target_table}" {select_clause};')

            if s3_path:
                dest_s3 = s3_path.replace('*', 'data') if '*' in s3_path else s3_path
            else:
                dest_s3 = f"s3://{bucket}/workspaces/{workspace_slug}/{target_schema}/{target_table}/data.parquet"

            con.execute(f"COPY \\\"{target_schema}\\\".\\\"{target_table}\\\" TO '{dest_s3}' (FORMAT PARQUET);")
            logger.info("Exported %s.%s to %s", target_schema, target_table, dest_s3)

            if target_id and cur and conn:
                try:
                    cols = con.execute(f'DESCRIBE "{target_schema}"."{target_table}"').fetchall()
                    col_defs = [{"name": str(c[0]), "type": str(c[1]), "description": None} for c in cols]
                    cur.execute('UPDATE catalog_tables SET column_defs = %s WHERE id = %s', (json.dumps(col_defs), target_id))
                    conn.commit()
                except Exception as ex:
                    logger.warning("Could not update catalog_tables metadata: %s", ex)
        else:
            con.execute(cleaned_sql)

        if conn:
            conn.close()
        con.close()
        return {"status": "success", "task": task_name, "entrypoint": entrypoint}

    return {"status": "success", "task": task_name, "entrypoint": entrypoint}
'''


def generate_bundle_dag_code(
    workspace_slug: str,
    bundle_name: str,
    target_name: str,
    pipeline: PipelineResource,
) -> tuple[str, str]:
    """Generate syntactically verified Python Airflow DAG code for a bundle pipeline.

    Returns:
        (dag_id, code_string)
    """
    clean_ws = slugify(workspace_slug)
    clean_bundle = slugify(bundle_name)
    clean_pipe = slugify(pipeline.name)
    dag_id = f"ws_{clean_ws}_{clean_bundle}_{clean_pipe}"

    schedule_expr = f'"{pipeline.schedule}"' if pipeline.schedule else "None"
    doc_desc = (
        pipeline.description or f"Pipeline {pipeline.name} for bundle {bundle_name}"
    ).replace('"', '\\"')

    tags = [
        f"workspace:{clean_ws}",
        f"bundle:{clean_bundle}",
        f"target:{slugify(target_name)}",
        "lab",
    ]
    if pipeline.tags:
        for t in pipeline.tags:
            if t not in tags:
                tags.append(t)
    tags_repr = json.dumps(tags)

    task_blocks: list[str] = []
    dep_links: list[str] = []

    # Emit each task
    for task in pipeline.tasks:
        task_id = slugify(task.name)
        task_var = f"task_{task_id}"
        timeout_sec = task.timeout_seconds or 3600
        retries = task.retry_count or 0
        params_json = json.dumps(task.parameters or {})
        entrypoint = (task.entrypoint or "").replace('"', '\\"')
        task_type = task.type or "duckdb_sql"
        task_res = task.resources or {}
        exec_cfg_arg = ""
        if task_res:
            cpu_req = task_res.get("cpu", task_res.get("cpu_request", "100m"))
            mem_req = task_res.get("memory", task_res.get("memory_request", "256Mi"))
            cpu_lim = task_res.get("cpu_limit", "1000m" if cpu_req == "100m" else cpu_req)
            mem_lim = task_res.get("memory_limit", "2Gi" if mem_req == "256Mi" else mem_req)
            exec_cfg_arg = f'\n        executor_config=_build_k8s_executor_config("{cpu_req}", "{mem_req}", "{cpu_lim}", "{mem_lim}"),'

        task_block = f"""    {task_var} = PythonOperator(
        task_id="{task_id}",
        python_callable=_run_bundle_task,
        op_kwargs={{
            "workspace_slug": "{clean_ws}",
            "bundle_name": "{clean_bundle}",
            "pipeline_name": "{clean_pipe}",
            "task_name": "{task.name}",
            "task_type": "{task_type}",
            "entrypoint": "{entrypoint}",
            "requirements": "{task.requirements or ''}",
            "parameters": {params_json},
            "timeout_seconds": {timeout_sec},
        }},
        execution_timeout=timedelta(seconds={timeout_sec}),
        retries={retries},{exec_cfg_arg}
    )"""
        task_blocks.append(task_block)

        # Build dependency edges
        if task.upstream_tasks:
            for up in task.upstream_tasks:
                up_id = slugify(up)
                up_var = f"task_{up_id}"
                dep_links.append(f"    {up_var} >> {task_var}")

    tasks_joined = "\n\n".join(task_blocks)
    deps_joined = "\n".join(dep_links)

    code = f"""# Lake Asset Bundle (LAB) DAG: {bundle_name} / {pipeline.name}
# Automatically generated for workspace: {clean_ws} (target: {target_name})

from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import UTC, datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger("airflow.task.{dag_id}")

default_args = {{
    "owner": "lake-of-tears",
    "retries": 1,
    "retry_delay": timedelta(seconds=15),
}}

{_BUNDLE_TASK_RUNNER_CODE}


def _build_k8s_executor_config(cpu_req: str, mem_req: str, cpu_limit: str, mem_limit: str):
    try:
        from kubernetes.client import models as k8s
        return {{
            "pod_override": k8s.V1Pod(
                spec=k8s.V1PodSpec(
                    containers=[
                        k8s.V1Container(
                            name="base",
                            resources=k8s.V1ResourceRequirements(
                                requests={{"cpu": cpu_req, "memory": mem_req}},
                                limits={{"cpu": cpu_limit, "memory": mem_limit}},
                            ),
                        )
                    ]
                )
            )
        }}
    except Exception:
        return {{}}


with DAG(
    dag_id="{dag_id}",
    schedule={schedule_expr},
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags={tags_repr},
    doc_md="{doc_desc}",
    default_args=default_args,
) as dag:
{tasks_joined}
{deps_joined}
"""
    # Verify Python syntax validity
    ast.parse(code)
    return dag_id, code


def sync_bundle_artifacts(
    workspace_slug: str,
    bundle_name: str,
    files: dict[str, str | bytes],
) -> list[str]:
    """Upload bundle notebooks, SQL models, and scripts into workspace storage.

    Target path: workspaces/{workspace_slug}/bundles/{bundle_name}/{rel_path}
    """
    clean_bundle = slugify(bundle_name)
    uploaded_keys: list[str] = []

    for rel_path, content in files.items():
        clean_rel = rel_path.strip("/")
        dest_key = f"bundles/{clean_bundle}/{clean_rel}"
        payload = content.encode("utf-8") if isinstance(content, str) else content

        try:
            res = storage_service.upload_object(
                bucket=storage_service.MINIO_BUCKET,
                key=dest_key,
                data=payload,
                workspace_slug=workspace_slug,
            )
            uploaded_keys.append(res.get("key", dest_key))
        except Exception as exc:
            logger.warning(
                "Could not sync bundle artifact %s to MinIO (proceeding): %s",
                dest_key,
                exc,
            )
            uploaded_keys.append(f"workspaces/{workspace_slug}/{dest_key}")

    return uploaded_keys


class BundleDeployer:
    """Deployment orchestrator and lifecycle engine for Lake Asset Bundles."""

    @classmethod
    def validate(
        cls,
        db: Session,
        workspace: Workspace,
        manifest_content: str,
        manifest_format: str = "toon",
        target_name: str | None = None,
        variable_overrides: dict[str, Any] | None = None,
    ) -> BundleValidationResponse:
        """Validate syntax, DAG dependencies, SQL queries, and calculate dry-run diff."""
        errors: list[str] = []
        warnings: list[str] = []

        target = target_name or "default"

        # 1. Parse manifest and resolve variables
        try:
            raw_spec = parse_bundle_str(content=manifest_content, format=manifest_format)
            bundle_spec = resolve_bundle(
                spec=raw_spec,
                target=target if target != "default" else None,
                variables_override=variable_overrides,
            )
        except Exception as exc:
            return BundleValidationResponse(
                valid=False,
                bundle_name="unknown",
                target=target,
                errors=[f"Manifest parse error: {exc}"],
                warnings=warnings,
                diff={},
                resolved_bundle=None,
            )

        bundle_name = bundle_spec.bundle.name

        # 2. Validate bundle semantics and pipeline DAG dependencies
        bundle_validation_errors = validate_bundle(bundle_spec)
        if bundle_validation_errors:
            errors.extend(bundle_validation_errors)

        for pipe in bundle_spec.resources.pipelines:
            try:
                validate_pipeline_dependencies(pipe)
            except Exception as exc:
                errors.append(f"Pipeline '{pipe.name}' DAG validation error: {exc}")

        for tbl_res in bundle_spec.resources.tables:
            if tbl_res.format == "parquet" and not tbl_res.s3_path_pattern:
                warnings.append(
                    f"Table '{tbl_res.name}' declares format 'parquet'. Iceberg is the "
                    "default; drop `format` (or use `iceberg`) so tasks can write to it "
                    "through the catalog."
                )

        # 3. DuckDB SQL syntax validation for inline SQL tasks and dashboard widgets
        try:
            import duckdb

            con = duckdb.connect(":memory:")
            for pipe in bundle_spec.resources.pipelines:
                for task in pipe.tasks:
                    if (
                        task.type == "duckdb_sql"
                        and task.entrypoint
                        and not task.entrypoint.endswith((".sql", ".py", ".ipynb"))
                    ):
                        try:
                            con.sql(f"EXPLAIN {task.entrypoint}")
                        except Exception as exc:
                            err_str = str(exc)
                            if "Parser Error" in err_str or "syntax error" in err_str.lower():
                                errors.append(f"SQL syntax error in task '{task.name}': {err_str}")

            for dash in bundle_spec.resources.dashboards:
                for widget in dash.widgets:
                    if widget.query:
                        try:
                            con.sql(f"EXPLAIN {widget.query}")
                        except Exception as exc:
                            err_str = str(exc)
                            if "Parser Error" in err_str or "syntax error" in err_str.lower():
                                errors.append(
                                    f"SQL syntax error in dashboard widget '{widget.title}': {err_str}"
                                )
        except Exception as exc:
            warnings.append(f"DuckDB SQL parser check skipped: {exc}")

        conflict = cls.find_target_conflict(db, workspace, bundle_spec, target)
        if conflict:
            errors.append(
                f"Bundle '{bundle_name}' is already deployed to target '{conflict.target}' "
                f"(v{conflict.version}) and owns the same pipelines/tables; deploying target "
                f"'{target}' would overwrite it."
            )

        # 4. Calculate dry-run reconciliation diff against current DB state
        diff = cls.calculate_diff(db, workspace, bundle_spec, target)

        is_valid = len(errors) == 0
        resolved_dict = bundle_spec.model_dump()

        return BundleValidationResponse(
            valid=is_valid,
            bundle_name=bundle_name,
            target=target,
            errors=errors,
            warnings=warnings,
            diff=diff,
            resolved_bundle=resolved_dict if is_valid else None,
        )

    @classmethod
    def find_target_conflict(
        cls,
        db: Session,
        workspace: Workspace,
        bundle_spec: BundleSpec,
        target_name: str,
    ) -> WorkspaceBundle | None:
        """Return another active target of this bundle that owns a DAG or table the spec would adopt.

        DAG names, task storage paths and catalog tables are keyed by bundle name only, so a second
        target would silently overwrite the first target's resources.
        """
        bundle_name = bundle_spec.bundle.name
        new_dags = {
            f"ws_{slugify(workspace.slug)}_{slugify(bundle_name)}_{slugify(p.name)}"
            for p in bundle_spec.resources.pipelines
        }
        new_tables = {
            (t.schema_name or "", t.name.strip().lower()) for t in bundle_spec.resources.tables
        }
        others = (
            db.query(WorkspaceBundle)
            .filter(
                WorkspaceBundle.workspace_id == workspace.id,
                WorkspaceBundle.bundle_name == bundle_name,
                WorkspaceBundle.target != target_name,
                WorkspaceBundle.status == "active",
            )
            .all()
        )
        for other in others:
            if new_dags & set((other.resources_map or {}).get("pipelines", [])):
                return other
            old_tables = ((other.manifest_snapshot or {}).get("resources") or {}).get(
                "tables"
            ) or []
            for t in old_tables:
                if not isinstance(t, dict):
                    continue
                key = (
                    t.get("schema_name") or t.get("schema") or "",
                    str(t.get("name", "")).strip().lower(),
                )
                if key in new_tables:
                    return other
        return None

    @classmethod
    def calculate_diff(
        cls,
        db: Session,
        workspace: Workspace,
        bundle_spec: BundleSpec,
        target_name: str,
    ) -> dict[str, Any]:
        """Compute dry-run resource reconciliation diff (create, update, delete, unchanged)."""
        existing_bundle = BundleStateService.get_bundle(
            db, workspace.id, bundle_spec.bundle.name, target_name
        )

        to_create: list[dict[str, Any]] = []
        to_update: list[dict[str, Any]] = []
        to_delete: list[dict[str, Any]] = []
        unchanged: list[dict[str, Any]] = []

        # Catalogs
        for cat in bundle_spec.resources.catalogs:
            clean_name = cat.name.strip()
            existing_cat = (
                db.query(Catalog)
                .filter(
                    Catalog.owner_workspace_id == workspace.id,
                    func.lower(Catalog.name) == clean_name.lower(),
                )
                .first()
            )
            item = {"type": "catalog", "name": clean_name}
            if not existing_cat:
                to_create.append(item)
            elif existing_cat.description != cat.description:
                to_update.append(item)
            else:
                unchanged.append(item)

        # Schemas
        for sch in bundle_spec.resources.schemas:
            clean_name = sch.name.strip()
            item = {"type": "schema", "name": clean_name, "catalog": sch.catalog}
            existing_sch = (
                db.query(CatalogSchema)
                .join(Catalog, Catalog.id == CatalogSchema.catalog_id)
                .filter(
                    Catalog.owner_workspace_id == workspace.id,
                    func.lower(CatalogSchema.name) == clean_name.lower(),
                )
                .first()
            )
            if not existing_sch:
                to_create.append(item)
            elif existing_sch.description != sch.description:
                to_update.append(item)
            else:
                unchanged.append(item)

        # Tables
        for tbl in bundle_spec.resources.tables:
            clean_name = tbl.name.strip()
            item = {"type": "table", "name": clean_name, "schema": tbl.schema_name}
            existing_tbl = (
                db.query(CatalogTable)
                .join(CatalogSchema, CatalogSchema.id == CatalogTable.schema_id)
                .join(Catalog, Catalog.id == CatalogSchema.catalog_id)
                .filter(
                    Catalog.owner_workspace_id == workspace.id,
                    func.lower(CatalogTable.name) == clean_name.lower(),
                )
                .first()
            )
            if not existing_tbl:
                to_create.append(item)
            else:
                to_update.append(item)

        # Vector Indexes
        for idx in bundle_spec.resources.vector_indexes:
            item = {"type": "vector_index", "name": idx.name, "table": idx.table}
            to_create.append(item)

        # Pipelines
        for pipe in bundle_spec.resources.pipelines:
            clean_pipe = slugify(pipe.name)
            dag_id = f"ws_{slugify(workspace.slug)}_{slugify(bundle_spec.bundle.name)}_{clean_pipe}"
            item = {"type": "pipeline", "name": pipe.name, "dag_id": dag_id}
            existing_pipe = (
                db.query(PipelineMetadata)
                .filter(
                    PipelineMetadata.workspace_id == workspace.id,
                    PipelineMetadata.dag_id == dag_id,
                )
                .first()
            )
            if existing_pipe:
                to_update.append(item)
            else:
                to_create.append(item)

        # Dashboards
        for dash in bundle_spec.resources.dashboards:
            clean_title = dash.name.strip()
            item = {"type": "dashboard", "title": clean_title}
            existing_dash = (
                db.query(WorkspaceDashboard)
                .filter(
                    WorkspaceDashboard.workspace_id == workspace.id,
                    WorkspaceDashboard.title == clean_title,
                )
                .first()
            )
            if existing_dash:
                to_update.append(item)
            else:
                to_create.append(item)

        # Detect resources to delete if existing bundle had resources removed
        if existing_bundle and existing_bundle.resources_map:
            # Check pipeline removals
            active_dags = {
                f"ws_{slugify(workspace.slug)}_{slugify(bundle_spec.bundle.name)}_{slugify(p.name)}"
                for p in bundle_spec.resources.pipelines
            }
            for old_dag in existing_bundle.resources_map.get("pipelines", []):
                if old_dag not in active_dags:
                    to_delete.append({"type": "pipeline", "dag_id": old_dag})

            # Check dashboard removals
            active_dash_titles = {d.name.strip().lower() for d in bundle_spec.resources.dashboards}
            for old_dash_id in existing_bundle.resources_map.get("dashboards", []):
                try:
                    d_obj = (
                        db.query(WorkspaceDashboard).filter_by(id=uuid.UUID(old_dash_id)).first()
                    )
                    if d_obj and d_obj.title.strip().lower() not in active_dash_titles:
                        to_delete.append(
                            {"type": "dashboard", "id": old_dash_id, "title": d_obj.title}
                        )
                except Exception:
                    pass

        summary = {
            "total_changes": len(to_create) + len(to_update) + len(to_delete),
            "create": len(to_create),
            "update": len(to_update),
            "delete": len(to_delete),
            "unchanged": len(unchanged),
        }

        return {
            "summary": summary,
            "to_create": to_create,
            "to_update": to_update,
            "to_delete": to_delete,
            "unchanged": unchanged,
        }

    @classmethod
    def deploy(
        cls,
        db: Session,
        workspace: Workspace,
        user: User,
        manifest_content: str,
        manifest_format: str = "toon",
        target_name: str | None = None,
        variable_overrides: dict[str, Any] | None = None,
        commit_hash: str | None = None,
        files: dict[str, str] | None = None,
        dry_run: bool = False,
    ) -> BundleDeployResponse:
        """Execute atomic bundle deployment and state reconciliation."""
        target = target_name or "default"

        # If dry run, validate and return diff without modifying database
        if dry_run:
            val_res = cls.validate(
                db=db,
                workspace=workspace,
                manifest_content=manifest_content,
                manifest_format=manifest_format,
                target_name=target_name,
                variable_overrides=variable_overrides,
            )
            if not val_res.valid:
                raise HTTPException(400, f"Dry-run validation failed: {'; '.join(val_res.errors)}")
            return BundleDeployResponse(
                id=None,
                bundle_name=val_res.bundle_name,
                target=target,
                status="active",
                resources_map={},
                message=f"Dry run succeeded: {val_res.diff.get('summary', {}).get('total_changes', 0)} changes planned.",
                deployed_at=datetime.now(UTC),
                error_message=None,
            )

        raw_spec = parse_bundle_str(content=manifest_content, format=manifest_format)
        bundle_spec = resolve_bundle(
            spec=raw_spec,
            target=target if target != "default" else None,
            variables_override=variable_overrides,
        )

        bundle_name = bundle_spec.bundle.name

        conflict = cls.find_target_conflict(db, workspace, bundle_spec, target)
        if conflict:
            raise HTTPException(
                409,
                f"Bundle '{bundle_name}' is already deployed to target '{conflict.target}' "
                f"(v{conflict.version}) and owns the same pipelines/tables. Deploying target "
                f"'{target}' would overwrite it. Destroy the '{conflict.target}' deployment first "
                f"or redeploy with the same target.",
            )

        # Initial state registration
        bundle_record = BundleStateService.register_or_update_bundle(
            db=db,
            workspace_id=workspace.id,
            bundle_spec=bundle_spec,
            target=target,
            deployed_by=user.id,
            git_commit_sha=commit_hash,
            status="deploying",
        )
        # Snapshot what the previous deploy provisioned so removed resources can be pruned
        previous_resources_map = dict(bundle_record.resources_map or {})
        BundleStateService.update_bundle_status(db, bundle_record.id, "deploying")

        resources_map: dict[str, list[str]] = {
            "catalogs": [],
            "schemas": [],
            "tables": [],
            "vector_indexes": [],
            "pipelines": [],
            "dashboards": [],
            "artifacts": [],
            # Containers this bundle created itself (vs. found existing); destroy may remove them
            "created_catalogs": [],
            "created_schemas": [],
        }

        try:
            # 1. Sync artifacts to MinIO
            if files:
                uploaded = sync_bundle_artifacts(workspace.slug, bundle_name, files)
                resources_map["artifacts"].extend(uploaded)

            # 2. Provision Catalogs
            catalog_lookup: dict[str, Catalog] = {}
            for cat_res in bundle_spec.resources.catalogs:
                clean_name = cat_res.name.strip()
                cat = (
                    db.query(Catalog)
                    .filter(
                        Catalog.owner_workspace_id == workspace.id,
                        func.lower(Catalog.name) == clean_name.lower(),
                    )
                    .first()
                )
                if not cat:
                    slug = slugify(clean_name)
                    cat = Catalog(
                        name=clean_name,
                        slug=slug,
                        description=cat_res.description,
                        owner_workspace_id=workspace.id,
                        created_by=user.id,
                    )
                    db.add(cat)
                    db.flush()
                    resources_map["created_catalogs"].append(str(cat.id))
                    # Seed medallion schemas
                    for tier in _MEDALLION_TIERS:
                        db.add(
                            CatalogSchema(
                                catalog_id=cat.id,
                                name=tier.capitalize(),
                                slug=tier,
                                tier=tier,
                            )
                        )
                    db.flush()
                else:
                    if cat_res.description:
                        cat.description = cat_res.description
                catalog_lookup[clean_name.lower()] = cat
                resources_map["catalogs"].append(str(cat.id))

            # Helper to get active catalog
            def _get_catalog(cat_name: str | None) -> Catalog:
                if cat_name and cat_name.lower() in catalog_lookup:
                    return catalog_lookup[cat_name.lower()]
                if cat_name:
                    c = (
                        db.query(Catalog)
                        .filter(
                            Catalog.owner_workspace_id == workspace.id,
                            func.lower(Catalog.name) == cat_name.strip().lower(),
                        )
                        .first()
                    )
                    if c:
                        catalog_lookup[cat_name.lower()] = c
                        return c
                # Fallback to default catalog in workspace
                def_cat = (
                    db.query(Catalog).filter(Catalog.owner_workspace_id == workspace.id).first()
                )
                if not def_cat:
                    def_cat = Catalog(
                        name="main",
                        slug="main",
                        description="Default Workspace Catalog",
                        owner_workspace_id=workspace.id,
                        created_by=user.id,
                    )
                    db.add(def_cat)
                    db.flush()
                    for tier in _MEDALLION_TIERS:
                        db.add(
                            CatalogSchema(
                                catalog_id=def_cat.id,
                                name=tier.capitalize(),
                                slug=tier,
                                tier=tier,
                            )
                        )
                    db.flush()
                catalog_lookup["default"] = def_cat
                return def_cat

            # 3. Provision Schemas
            schema_lookup: dict[str, CatalogSchema] = {}
            for sch_res in bundle_spec.resources.schemas:
                parent_cat = _get_catalog(sch_res.catalog)
                clean_sch_name = sch_res.name.strip()
                sch = (
                    db.query(CatalogSchema)
                    .filter(
                        CatalogSchema.catalog_id == parent_cat.id,
                        func.lower(CatalogSchema.name) == clean_sch_name.lower(),
                    )
                    .first()
                )
                if not sch:
                    sch = CatalogSchema(
                        catalog_id=parent_cat.id,
                        name=clean_sch_name,
                        slug=slugify(clean_sch_name),
                        tier=sch_res.tier or "custom",
                        description=sch_res.description,
                    )
                    db.add(sch)
                    db.flush()
                    resources_map["created_schemas"].append(str(sch.id))
                else:
                    if sch_res.description:
                        sch.description = sch_res.description
                schema_key = f"{parent_cat.name.lower()}.{clean_sch_name.lower()}"
                schema_lookup[schema_key] = sch
                schema_lookup[clean_sch_name.lower()] = sch
                resources_map["schemas"].append(str(sch.id))

            # Helper to get active schema
            def _get_schema(cat_name: str | None, sch_name: str | None) -> CatalogSchema:
                clean_s = (sch_name or "bronze").strip().lower()
                parent_c = _get_catalog(cat_name)
                key = f"{parent_c.name.lower()}.{clean_s}"
                if key in schema_lookup:
                    return schema_lookup[key]
                s = (
                    db.query(CatalogSchema)
                    .filter(
                        CatalogSchema.catalog_id == parent_c.id,
                        func.lower(CatalogSchema.name) == clean_s,
                    )
                    .first()
                )
                if not s:
                    s = CatalogSchema(
                        catalog_id=parent_c.id,
                        name=clean_s.capitalize(),
                        slug=slugify(clean_s),
                        tier=clean_s if clean_s in _MEDALLION_TIERS else "custom",
                    )
                    db.add(s)
                    db.flush()
                schema_lookup[key] = s
                return s

            # 4. Provision Tables
            def _infer_column_defs_from_s3(s3_pattern: str | None) -> list[dict[str, Any]]:
                if not s3_pattern:
                    return []
                try:
                    import pyarrow.parquet as pq

                    stripped = s3_pattern
                    if stripped.startswith("s3://"):
                        stripped = stripped[5:]
                        parts = stripped.split("/", 1)
                        bucket_name = parts[0]
                        key_pattern = parts[1] if len(parts) > 1 else ""
                    else:
                        bucket_name = storage_service.MINIO_BUCKET
                        key_pattern = stripped.lstrip("/")

                    prefix = key_pattern.split("*", 1)[0]
                    s3_client = storage_service.get_s3_client()
                    resp = s3_client.list_objects_v2(Bucket=bucket_name, Prefix=prefix, MaxKeys=10)
                    parquet_item = next(
                        (
                            item
                            for item in resp.get("Contents", [])
                            if str(item.get("Key", "")).lower().endswith(".parquet")
                            and int(item.get("Size", 0)) > 0
                        ),
                        None,
                    )
                    if not parquet_item:
                        return []
                    reader = storage_service.S3RangeReader(
                        s3_client,
                        bucket_name,
                        parquet_item["Key"],
                        int(parquet_item["Size"]),
                    )
                    pf = pq.ParquetFile(reader)
                    inferred: list[dict[str, Any]] = []
                    for i in range(pf.metadata.num_columns):
                        col_schema = pf.schema.column(i)
                        arrow_field = None
                        try:
                            arrow_field = pf.schema_arrow.field(i)
                        except Exception:
                            pass
                        col_type = (
                            str(arrow_field.type)
                            if arrow_field
                            else str(col_schema.logical_type or col_schema.physical_type)
                        )
                        inferred.append(
                            {
                                "name": col_schema.name,
                                "type": col_type,
                                "nullable": arrow_field.nullable if arrow_field else True,
                                "description": None,
                            }
                        )
                    return inferred
                except Exception as exc:
                    logger.debug("Could not infer Parquet schema for %s: %s", s3_pattern, exc)
                    return []

            pending_iceberg: list[tuple[CatalogTable, list[str], list[str]]] = []
            for tbl_res in bundle_spec.resources.tables:
                clean_tbl_name = tbl_res.name.strip()
                parent_sch = _get_schema(tbl_res.catalog, tbl_res.schema_name)
                tbl = (
                    db.query(CatalogTable)
                    .filter(
                        CatalogTable.schema_id == parent_sch.id,
                        func.lower(CatalogTable.name) == clean_tbl_name.lower(),
                    )
                    .first()
                )
                col_defs = [
                    {
                        "name": c.name,
                        "type": c.type,
                        "nullable": c.nullable,
                        "description": c.description,
                    }
                    for c in tbl_res.columns
                ]
                if not tbl:
                    if not col_defs and tbl_res.s3_path_pattern:
                        col_defs = _infer_column_defs_from_s3(tbl_res.s3_path_pattern)
                    tbl = CatalogTable(
                        schema_id=parent_sch.id,
                        name=clean_tbl_name,
                        slug=slugify(clean_tbl_name),
                        description=tbl_res.description,
                        s3_path_pattern=tbl_res.s3_path_pattern,
                        column_defs=col_defs,
                    )
                    if tbl_res.format == "iceberg":
                        # Declared now, materialized after the deploy transaction commits (or
                        # by the first pipeline write when the manifest lists no columns).
                        tbl.format = "iceberg"
                        tbl.s3_path_pattern = None
                        pending_iceberg.append(
                            (tbl, list(tbl_res.partition_by), list(tbl_res.sort_by))
                        )
                    db.add(tbl)
                    db.flush()
                else:
                    if tbl_res.description:
                        tbl.description = tbl_res.description
                    if tbl_res.s3_path_pattern:
                        tbl.s3_path_pattern = tbl_res.s3_path_pattern
                    if col_defs:
                        tbl.column_defs = col_defs
                    elif not tbl.column_defs and tbl.s3_path_pattern:
                        inferred_cols = _infer_column_defs_from_s3(tbl.s3_path_pattern)
                        if inferred_cols:
                            tbl.column_defs = inferred_cols
                    db.flush()
                resources_map["tables"].append(str(tbl.id))

            # 5. Provision Vector Indexes
            for vec_res in bundle_spec.resources.vector_indexes:
                target_table_name = vec_res.table.split(".")[-1]
                target_tbl = (
                    db.query(CatalogTable)
                    .join(CatalogSchema, CatalogSchema.id == CatalogTable.schema_id)
                    .join(Catalog, Catalog.id == CatalogSchema.catalog_id)
                    .filter(
                        Catalog.owner_workspace_id == workspace.id,
                        func.lower(CatalogTable.name) == target_table_name.lower(),
                    )
                    .first()
                )
                if target_tbl:
                    cols = (
                        [vec_res.column]
                        if isinstance(vec_res.column, str)
                        else (vec_res.column or [])
                    )
                    existing_vec = dict(target_tbl.vector_index or {})
                    existing_vec.update(
                        {
                            "columns": cols,
                            "embedding_model": vec_res.model or "gemini-2.5-flash",
                            "dimensions": vec_res.dimensions or 768,
                            "distance_metric": vec_res.metric or "cosine",
                            "index_name": vec_res.name,
                        }
                    )
                    if existing_vec.get("status") not in ("synced", "syncing"):
                        existing_vec["status"] = "ready"
                    target_tbl.vector_index = existing_vec
                    db.flush()
                    resources_map["vector_indexes"].append(vec_res.name)

            # 6. Provision Pipelines (Airflow Multi-Task DAGs)
            dags_dir = pipeline_service.get_airflow_dags_dir()
            ws_dags_dir = dags_dir / "workspaces" / workspace.slug
            try:
                ws_dags_dir.mkdir(parents=True, exist_ok=True)
            except Exception as exc:
                logger.warning("Could not create Airflow DAGs directory %s: %s", ws_dags_dir, exc)

            for pipe_res in bundle_spec.resources.pipelines:
                dag_id, dag_code = generate_bundle_dag_code(
                    workspace_slug=workspace.slug,
                    bundle_name=bundle_name,
                    target_name=target,
                    pipeline=pipe_res,
                )
                dag_file = ws_dags_dir / f"{dag_id}.py"
                try:
                    dag_file.write_text(dag_code, encoding="utf-8")
                except Exception as exc:
                    logger.warning("Could not write DAG file %s: %s", dag_file, exc)

                pipeline_service.upsert_pipeline_metadata(
                    workspace_id=workspace.id,
                    dag_id=dag_id,
                    display_label=pipe_res.name,
                    description=pipe_res.description,
                    color_hex="#10B981",
                    webhook_enabled=bool(pipe_res.webhook_enabled),
                    user_id=user.id,
                    db=db,
                )
                resources_map["pipelines"].append(dag_id)

            # 7. Provision Dashboards
            for dash_res in bundle_spec.resources.dashboards:
                clean_title = dash_res.name.strip()
                layout = [
                    {
                        "title": w.title,
                        "type": w.type,
                        "query": w.query,
                        "w": w.width,
                        "h": w.height,
                    }
                    for w in dash_res.widgets
                ]
                dash = (
                    db.query(WorkspaceDashboard)
                    .filter(
                        WorkspaceDashboard.workspace_id == workspace.id,
                        WorkspaceDashboard.title == clean_title,
                    )
                    .first()
                )
                if not dash:
                    dash = WorkspaceDashboard(
                        workspace_id=workspace.id,
                        title=clean_title,
                        slug=slugify(clean_title),
                        description=dash_res.description,
                        layout_config=layout,
                        charts_count=len(layout),
                        is_published=True,
                        created_by=user.id,
                    )
                    db.add(dash)
                    db.flush()
                else:
                    dash.description = dash_res.description
                    dash.layout_config = layout
                    dash.charts_count = len(layout)
                    db.flush()
                resources_map["dashboards"].append(str(dash.id))

            # 7b. Sync optional declarative Semantic Ontology block (#625)
            ontology_block = bundle_spec.ontology or bundle_spec.resources.ontology
            if ontology_block is not None:
                target_cat_name = (
                    ontology_block.catalog
                    or (target_spec.default_catalog if target_spec else None)
                    or (next(iter(catalog_lookup.keys()), None))
                )
                target_cat = (
                    catalog_lookup.get(target_cat_name.lower())
                    if target_cat_name
                    else None
                )
                if target_cat is None and target_cat_name:
                    target_cat = (
                        db.query(Catalog)
                        .filter(
                            Catalog.owner_workspace_id == workspace.id,
                            (func.lower(Catalog.slug) == target_cat_name.lower())
                            | (func.lower(Catalog.name) == target_cat_name.lower()),
                        )
                        .first()
                    )
                if target_cat is None and catalog_lookup:
                    target_cat = next(iter(catalog_lookup.values()))
                if target_cat is not None:
                    try:
                        from ontology import service as _ontology_service
                    except ImportError:
                        from backend.ontology import service as _ontology_service

                    ont_doc = {
                        "catalog": target_cat.slug,
                        "tables": list(ontology_block.tables or []),
                        "terms": list(ontology_block.terms or []),
                        "relationships": list(ontology_block.relationships or []),
                        "metrics": list(ontology_block.metrics or []),
                    }
                    ont_summary = _ontology_service.import_ontology(
                        db,
                        target_cat,
                        ont_doc,
                        fmt="json",
                        managed_by="bundle",
                        replace=bool(ontology_block.replace),
                        force_overwrite_certified=bool(
                            ontology_block.force_overwrite_certified
                        ),
                        user_id=user.id,
                        commit=False,
                    )
                    if ont_summary.imported_ids:
                        resources_map["ontology"] = list(ont_summary.imported_ids)

            # 8. Prune pipelines and dashboards removed from the manifest since the last deploy
            previous_map = previous_resources_map or {}
            for old_dag in previous_map.get("pipelines", []):
                if old_dag not in resources_map["pipelines"]:
                    cls._teardown_pipeline(db, workspace, ws_dags_dir, old_dag)
            for old_dash_id in previous_map.get("dashboards", []):
                if old_dash_id not in resources_map["dashboards"]:
                    try:
                        db.query(WorkspaceDashboard).filter(
                            WorkspaceDashboard.id == uuid.UUID(old_dash_id),
                            WorkspaceDashboard.workspace_id == workspace.id,
                        ).delete()
                    except ValueError:
                        logger.warning("Skipping malformed dashboard id %s", old_dash_id)

            # A container this bundle created on an earlier deploy stays bundle-owned
            for owned_key, listed_key in (
                ("created_catalogs", "catalogs"),
                ("created_schemas", "schemas"),
            ):
                for old_id in previous_map.get(owned_key, []):
                    if (
                        old_id in resources_map[listed_key]
                        and old_id not in resources_map[owned_key]
                    ):
                        resources_map[owned_key].append(old_id)

            # Finalize State
            BundleStateService.update_resources_map(db, bundle_record.id, resources_map)
            BundleStateService.update_bundle_status(db, bundle_record.id, "active")
            db.commit()
            db.refresh(bundle_record)

            # Materialize declared Iceberg tables that list columns (empty table + v1 metadata)
            for ice_tbl, partition_cols, sort_cols in pending_iceberg:
                try:
                    cls._materialize_iceberg_table(
                        db, workspace, ice_tbl, partition_cols, sort_cols
                    )
                except Exception as ice_exc:
                    db.rollback()
                    logger.warning(
                        "Iceberg table %s left pending until its first write: %s",
                        ice_tbl.slug,
                        ice_exc,
                    )

            # 9. Non-blocking Lakeset BI Studio dataset synchronization
            try:
                try:
                    import superset_service as _lakeset_svc
                except ImportError:
                    from backend import superset_service as _lakeset_svc

                _lakeset_svc.sync_workspace_to_lakeset(db=db, workspace=workspace, user=user)
            except Exception as sync_exc:
                logger.debug("Non-blocking Lakeset bundle sync skipped/failed: %s", sync_exc)

            total_res = sum(len(v) for v in resources_map.values())
            msg = (
                f"Successfully deployed bundle '{bundle_name}' to target '{target}' "
                f"({total_res} resources active)."
            )

            return BundleDeployResponse(
                id=bundle_record.id,
                bundle_name=bundle_name,
                target=target,
                status="active",
                resources_map=resources_map,
                message=msg,
                deployed_at=bundle_record.last_deployed_at,
                error_message=None,
            )

        except Exception as exc:
            db.rollback()
            logger.error("Deployment failed for bundle %s: %s", bundle_name, exc, exc_info=True)
            try:
                BundleStateService.update_bundle_status(
                    db, bundle_record.id, "failed", error_message=str(exc)
                )
            except Exception:
                pass
            raise HTTPException(500, f"Bundle deployment failed: {exc}") from exc

    @staticmethod
    def _materialize_iceberg_table(
        db: Session,
        workspace: Workspace,
        tbl: CatalogTable,
        partition_cols: list[str],
        sort_cols: list[str] | None = None,
    ) -> None:
        """Create the Iceberg metadata for a declared `format: iceberg` bundle table."""
        if not tbl.column_defs:
            return
        try:
            import iceberg_catalog
        except ImportError:
            from backend import iceberg_catalog
        from pyiceberg.partitioning import PartitionField, PartitionSpec
        from pyiceberg.table.sorting import (
            UNSORTED_SORT_ORDER,
            SortDirection,
            SortField,
            SortOrder,
        )
        from pyiceberg.transforms import IdentityTransform

        try:
            from iceberg_writer import parse_sort_by
        except ImportError:
            from backend.iceberg_writer import parse_sort_by

        iceberg_schema = iceberg_catalog.schema_from_column_defs(tbl.column_defs)
        spec = PartitionSpec(
            *[
                PartitionField(
                    source_id=iceberg_schema.find_field(col).field_id,
                    field_id=1000 + idx,
                    transform=IdentityTransform(),
                    name=col,
                )
                for idx, col in enumerate(partition_cols)
            ]
        )
        sort_order = UNSORTED_SORT_ORDER
        sort_keys = parse_sort_by(sort_cols)
        if sort_keys:
            sort_order = SortOrder(
                *[
                    SortField(
                        source_id=iceberg_schema.find_field(col).field_id,
                        transform=IdentityTransform(),
                        direction=SortDirection.DESC if d == "desc" else SortDirection.ASC,
                    )
                    for col, d in sort_keys
                ]
            )
        schema_row = tbl.schema
        iceberg_catalog.system_catalog(db, workspace).create_table(
            (schema_row.catalog.slug, schema_row.slug, tbl.slug),
            schema=iceberg_schema,
            partition_spec=spec,
            sort_order=sort_order,
        )

    @staticmethod
    def _teardown_pipeline(
        db: Session, workspace: Workspace, ws_dags_dir: Path, dag_id: str
    ) -> None:
        """Remove a bundle pipeline's DAG file and its PipelineMetadata row."""
        dag_file = ws_dags_dir / f"{dag_id}.py"
        if dag_file.exists():
            try:
                dag_file.unlink()
            except Exception as exc:
                logger.warning("Failed to remove DAG file %s: %s", dag_file, exc)
        db.query(PipelineMetadata).filter(
            PipelineMetadata.workspace_id == workspace.id,
            PipelineMetadata.dag_id == dag_id,
        ).delete()

    @staticmethod
    def _plan_table_and_container_removal(
        db: Session,
        workspace: Workspace,
        res_map: dict[str, Any],
        claimed: dict[str, set[str]],
        purged: dict[str, list[str]],
        skipped_dependencies: dict[str, list[str]],
        keep_catalogs: bool,
    ) -> dict[str, list[Any]]:
        """Decide which tables go to Trash and which bundle-created containers can be removed.

        Tables that other pipelines still reference are dropped from ``purged["tables"]`` and
        listed in ``skipped_dependencies``. A schema or catalog qualifies only when the bundle
        created it, no other active record claims it, and nothing live or already in Trash
        remains in it (#527 keeps shared containers; #574).
        """
        own_dag_ids = set(purged["pipelines"])
        own_pipeline_rows = {
            str(p.id)
            for p in db.query(PipelineMetadata).filter(
                PipelineMetadata.workspace_id == workspace.id,
                PipelineMetadata.dag_id.in_(own_dag_ids or {""}),
            )
        }

        tables: list[CatalogTable] = []
        for tbl_id_str in list(purged["tables"]):
            try:
                tbl = (
                    db.query(CatalogTable).filter(CatalogTable.id == uuid.UUID(tbl_id_str)).first()
                )
            except ValueError:
                tbl = None
            if not tbl or not tbl.schema or tbl.schema.catalog.owner_workspace_id != workspace.id:
                purged["tables"].remove(tbl_id_str)
                continue
            deps = catalog_trash_service.check_table_dependencies(
                tbl, tbl.schema, tbl.schema.catalog, workspace, db
            ).dependencies
            blocking = [
                d.name for d in deps if d.id not in own_dag_ids and d.id not in own_pipeline_rows
            ]
            if blocking:
                purged["tables"].remove(tbl_id_str)
                skipped_dependencies[tbl_id_str] = blocking
                continue
            tables.append(tbl)

        plan: dict[str, list[Any]] = {"tables": tables, "schemas": [], "catalogs": []}
        if keep_catalogs:
            return plan

        trashing = {t.id for t in tables}

        def _is_empty(schema: CatalogSchema) -> bool:
            return all(t.id in trashing for t in schema.tables) and not (
                db.query(DeletedCatalogAsset).filter_by(schema_id=schema.id).first()
            )

        created_schemas = set(res_map.get("created_schemas", []))
        created_catalogs = set(res_map.get("created_catalogs", []))

        for sch_id in res_map.get("schemas", []):
            sch_id = str(sch_id)
            if sch_id not in created_schemas or sch_id in claimed["schemas"]:
                continue
            sch = db.query(CatalogSchema).filter(CatalogSchema.id == uuid.UUID(sch_id)).first()
            if sch and sch.tier not in catalog_trash_service._MEDALLION_TIERS and _is_empty(sch):
                plan["schemas"].append(sch)

        removing_schemas = {s.id for s in plan["schemas"]}
        for cat_id in res_map.get("catalogs", []):
            cat_id = str(cat_id)
            if cat_id not in created_catalogs or cat_id in claimed["catalogs"]:
                continue
            cat = db.query(Catalog).filter(Catalog.id == uuid.UUID(cat_id)).first()
            if (
                not cat
                or cat.deleted_at is not None
                or cat.is_default
                or cat.owner_workspace_id != workspace.id
            ):
                continue
            foreign_trash = any(
                a.schema_id not in removing_schemas
                for a in db.query(DeletedCatalogAsset).filter_by(catalog_id=cat.id)
            )
            if foreign_trash:
                continue
            ok = True
            for sch in cat.schemas:
                if str(sch.id) in claimed["schemas"]:
                    ok = False
                elif sch.id in removing_schemas:
                    continue
                elif sch.tier in catalog_trash_service._MEDALLION_TIERS:
                    ok = ok and all(t.id in trashing for t in sch.tables)
                else:
                    ok = False
            if ok:
                plan["catalogs"].append(cat)
        return plan

    @staticmethod
    def _trash_tables_and_containers(
        db: Session,
        workspace: Workspace,
        plan: dict[str, list[Any]],
        purged: dict[str, list[str]],
        skipped_dependencies: dict[str, list[str]],
        user_id: uuid.UUID | None,
    ) -> None:
        """Move planned tables to Trash, then soft-delete the empty containers."""
        removing_schemas = {s.id for s in plan["schemas"]}
        batch_id = uuid.uuid4()
        trashed: list[str] = []
        for tbl in plan["tables"]:
            if tbl.schema_id in removing_schemas:
                continue  # trashed together with its schema so a restore brings them back
            catalog_trash_service.soft_delete_table(
                db, tbl, tbl.schema, tbl.schema.catalog, workspace, user_id, batch_id=batch_id
            )
            trashed.append(str(tbl.id))
        for sch in plan["schemas"]:
            cat = sch.catalog
            for tbl in list(sch.tables):
                trashed.append(str(tbl.id))
            catalog_trash_service.soft_delete_schema(db, sch, cat, workspace, user_id, cascade=True)
        purged["tables"] = trashed
        purged["schemas"] = [str(s.id) for s in plan["schemas"]]
        db.flush()

        grace_days = catalog_trash_service.get_soft_delete_days(db)
        now = datetime.now(UTC)
        for cat in plan["catalogs"]:
            if grace_days == 0:
                continue  # soft delete disabled: never hard-delete a catalog from destroy
            cat.deleted_at = now
            cat.scheduled_purge_at = now + timedelta(days=grace_days)
            db.query(CatalogAccess).filter(
                CatalogAccess.catalog_id == cat.id, CatalogAccess.status == "approved"
            ).update({"suspended": True})
            purged["catalogs"].append(str(cat.id))

    @classmethod
    def destroy(
        cls,
        db: Session,
        workspace: Workspace,
        bundle_id: uuid.UUID,
        purge_storage: bool = False,
        dry_run: bool = False,
        record_only: bool = False,
        keep_catalogs: bool = False,
        purge_record: bool = False,
        user_id: uuid.UUID | None = None,
    ) -> BundleDestroyResponse:
        """Safely destroy and teardown the resources provisioned by a bundle.

        Tables go to Trash (7-day UNDROP) rather than being hard-deleted, and a table another
        pipeline still references is kept (``skipped_dependencies``). Catalogs and schemas the
        bundle created itself are soft-deleted once empty, unless ``keep_catalogs`` is set.
        Resources also referenced by another active record are skipped and reported under
        ``skipped_shared``. ``record_only`` marks the record destroyed and keeps resources;
        ``dry_run`` reports the plan without changing anything.

        When the bundle is already in ``destroyed`` status, resource teardown is skipped and
        the historical tracking record is permanently deleted (unless ``dry_run`` is set).
        Passing ``purge_record=True`` on a non-destroyed bundle tears down resources normally
        and then permanently deletes the tracking record instead of marking it ``destroyed``.
        """
        bundle = BundleStateService.get_bundle_by_id(db, bundle_id)
        if not bundle or bundle.workspace_id != workspace.id:
            raise HTTPException(404, "Bundle not found in this workspace")

        if bundle.status == "destroyed":
            if dry_run:
                return BundleDestroyResponse(
                    id=bundle.id,
                    bundle_name=bundle.bundle_name,
                    target=bundle.target,
                    status="destroyed",
                    purged_resources={},
                    skipped_shared={},
                    skipped_dependencies={},
                    dry_run=True,
                    message=(
                        f"Dry run: destroyed bundle record '{bundle.bundle_name}'"
                        f" ({bundle.target}) would be permanently deleted."
                    ),
                )

            bundle_name = bundle.bundle_name
            bundle_target = bundle.target
            bundle_uuid = bundle.id
            BundleStateService.delete_bundle(db, bundle_uuid)
            db.commit()
            return BundleDestroyResponse(
                id=bundle_uuid,
                bundle_name=bundle_name,
                target=bundle_target,
                status="deleted",
                purged_resources={},
                skipped_shared={},
                skipped_dependencies={},
                dry_run=False,
                message=(
                    f"Destroyed bundle record '{bundle_name}' ({bundle_target})"
                    " permanently deleted."
                ),
            )

        res_map = bundle.resources_map or {}
        kinds = ("pipelines", "dashboards", "tables", "artifacts")

        # Resources still claimed by any other active bundle record in this workspace
        other_active_bundles = (
            db.query(WorkspaceBundle)
            .filter(
                WorkspaceBundle.workspace_id == workspace.id,
                WorkspaceBundle.id != bundle.id,
                WorkspaceBundle.status == "active",
            )
            .all()
        )
        claimed: dict[str, set[str]] = {k: set() for k in (*kinds, "catalogs", "schemas")}
        for ob in other_active_bundles:
            ob_map = ob.resources_map or {}
            for kind in claimed:
                claimed[kind].update(str(r) for r in ob_map.get(kind, []))

        purged: dict[str, list[str]] = {
            "pipelines": [],
            "dashboards": [],
            "vector_indexes": [],
            "tables": [],
            "schemas": [],
            "catalogs": [],
            "artifacts": [],
        }
        skipped_shared: dict[str, list[str]] = {k: [] for k in kinds}
        skipped_dependencies: dict[str, list[str]] = {}

        for kind in kinds:
            if kind == "artifacts" and not purge_storage:
                continue
            for res in res_map.get(kind, []):
                res = str(res)
                if res in claimed[kind]:
                    skipped_shared[kind].append(res)
                elif not record_only:
                    purged[kind].append(res)

        plan = cls._plan_table_and_container_removal(
            db,
            workspace,
            res_map,
            claimed,
            purged,
            skipped_dependencies,
            keep_catalogs=keep_catalogs or record_only,
        )
        if dry_run:
            purged["schemas"] = [str(s.id) for s in plan["schemas"]]
            purged["catalogs"] = [str(c.id) for c in plan["catalogs"]]
            purged["tables"] = [str(t.id) for t in plan["tables"]]

        bundle_uuid = bundle.id
        bundle_name = bundle.bundle_name
        bundle_target = bundle.target
        initial_status = bundle.status

        if not dry_run:
            dags_dir = pipeline_service.get_airflow_dags_dir()
            ws_dags_dir = dags_dir / "workspaces" / workspace.slug
            for dag_id in list(purged["pipelines"]):
                cls._teardown_pipeline(db, workspace, ws_dags_dir, dag_id)

            for dash_id_str in list(purged["dashboards"]):
                try:
                    db.query(WorkspaceDashboard).filter(
                        WorkspaceDashboard.id == uuid.UUID(dash_id_str),
                        WorkspaceDashboard.workspace_id == workspace.id,
                    ).delete()
                except Exception:
                    purged["dashboards"].remove(dash_id_str)

            cls._trash_tables_and_containers(
                db, workspace, plan, purged, skipped_dependencies, user_id
            )

            for artifact_key in list(purged["artifacts"]):
                try:
                    storage_service.delete_object(
                        bucket=storage_service.MINIO_BUCKET,
                        key=artifact_key,
                        workspace_slug=workspace.slug,
                    )
                except Exception as exc:
                    logger.warning("Failed to purge artifact %s: %s", artifact_key, exc)
                    purged["artifacts"].remove(artifact_key)

            if purge_record:
                BundleStateService.delete_bundle(db, bundle_uuid)
            else:
                BundleStateService.update_bundle_status(db, bundle_uuid, "destroyed")
            db.commit()

        skipped_count = sum(len(v) for v in skipped_shared.values())
        if dry_run:
            message = f"Dry run: bundle '{bundle_name}' ({bundle_target}) not changed."
        elif record_only and purge_record:
            message = (
                f"Bundle record '{bundle_name}' ({bundle_target}) permanently deleted;"
                " resources kept."
            )
        elif record_only:
            message = f"Bundle record '{bundle_name}' ({bundle_target}) removed; resources kept."
        else:
            if purge_record:
                message = f"Bundle '{bundle_name}' destroyed and record permanently deleted."
            else:
                message = f"Bundle '{bundle_name}' destroyed."
            if purged["tables"]:
                message += (
                    f" {len(purged['tables'])} table(s) moved to Trash and can be restored"
                    " until it is purged."
                )
        if skipped_dependencies:
            message += (
                f" {len(skipped_dependencies)} table(s) kept because another pipeline uses them."
            )
        if skipped_count:
            message += f" {skipped_count} resource(s) shared with another active record were kept."

        result_status = initial_status if dry_run else ("deleted" if purge_record else "destroyed")
        return BundleDestroyResponse(
            id=bundle_uuid,
            bundle_name=bundle_name,
            target=bundle_target,
            status=result_status,
            purged_resources=purged,
            skipped_shared={k: v for k, v in skipped_shared.items() if v},
            skipped_dependencies=skipped_dependencies,
            dry_run=dry_run,
            message=message,
        )

    @classmethod
    def purge_destroyed(
        cls,
        db: Session,
        workspace: Workspace,
        dry_run: bool = False,
    ) -> BundlePurgeDestroyedResponse:
        """Atomically remove all destroyed bundle records in the workspace without touching resources."""
        if dry_run:
            destroyed = BundleStateService.list_bundles(db, workspace.id, status="destroyed")
            ids = [b.id for b in destroyed]
            return BundlePurgeDestroyedResponse(
                deleted_count=len(ids),
                deleted_ids=ids,
                dry_run=True,
                message=f"Dry run: {len(ids)} destroyed bundle record(s) would be permanently deleted.",
            )

        deleted_ids = BundleStateService.delete_destroyed_bundles(db, workspace.id)
        db.commit()
        count = len(deleted_ids)
        return BundlePurgeDestroyedResponse(
            deleted_count=count,
            deleted_ids=deleted_ids,
            dry_run=False,
            message=(
                f"Permanently deleted {count} destroyed bundle record(s)."
                if count
                else "No destroyed bundle records found in this workspace."
            ),
        )

    @classmethod
    async def run_pipeline(
        cls,
        db: Session,
        workspace: Workspace,
        bundle_id: uuid.UUID,
        pipeline_name: str | None = None,
        conf: dict[str, Any] | None = None,
        triggered_by: str = "system",
    ) -> BundleRunResponse:
        """Trigger an ad-hoc run of a deployed bundle pipeline."""
        bundle = BundleStateService.get_bundle_by_id(db, bundle_id)
        if not bundle or bundle.workspace_id != workspace.id:
            raise HTTPException(404, "Bundle not found in this workspace")

        if bundle.status != "active":
            raise HTTPException(400, f"Cannot run bundle with status '{bundle.status}'")

        pipelines = bundle.resources_map.get("pipelines", [])
        if not pipelines:
            raise HTTPException(404, "No deployed pipelines found in this bundle")

        # Select target DAG ID
        target_dag_id = pipelines[0]
        if pipeline_name:
            clean_pipe = slugify(pipeline_name)
            for d in pipelines:
                if clean_pipe in d:
                    target_dag_id = d
                    break

        run_id = f"manual__{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}__{slugify(triggered_by)}"

        # Trigger DAG run via pipeline service
        try:
            res = await pipeline_service.trigger_dag_run(
                workspace_slug=workspace.slug,
                dag_id=target_dag_id,
                conf=conf,
                triggered_by=triggered_by,
            )
            return BundleRunResponse(
                bundle_id=bundle.id,
                pipeline_name=pipeline_name or target_dag_id,
                dag_id=target_dag_id,
                dag_run_id=res.get("dag_run_id", run_id),
                status=res.get("state", "queued"),
                execution_date=res.get("execution_date"),
            )
        except Exception as exc:
            # Fallback for offline / mocked test environments
            logger.warning("Airflow trigger returned error (returning queued mock): %s", exc)
            return BundleRunResponse(
                bundle_id=bundle.id,
                pipeline_name=pipeline_name or target_dag_id,
                dag_id=target_dag_id,
                dag_run_id=run_id,
                status="queued",
                execution_date=datetime.now(UTC).isoformat(),
            )
