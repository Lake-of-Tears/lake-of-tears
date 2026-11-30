import logging
import os
import pathlib

import duckdb


def _load_env():
    for candidate in (
        pathlib.Path(__file__).parent / ".env",
        pathlib.Path(__file__).parent.parent.parent / ".env",
    ):
        if candidate.exists():
            with open(candidate) as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith("#") and "=" in line:
                        k, _, v = line.partition("=")
                        os.environ.setdefault(k.strip(), v.strip())
            break


_load_env()

logger = logging.getLogger("lake.pipeline.storage_writer")

SUPPORTED_FORMATS = ("parquet", "iceberg")

MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "")


def get_duckdb_con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"""
        INSTALL httpfs; LOAD httpfs;
        SET s3_endpoint='{MINIO_ENDPOINT}';
        SET s3_access_key_id='{MINIO_ACCESS_KEY}';
        SET s3_secret_access_key='{MINIO_SECRET_KEY}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con


def resolve_workspace(workspace: str | None = None) -> str:
    """Resolve and clean the target workspace slug.

    Precedence:
    1. Explicit workspace parameter
    2. WORKSPACE_SLUG environment variable
    3. WORKSPACE environment variable
    4. Fallback: "default"
    """
    raw = workspace or os.environ.get("WORKSPACE_SLUG") or os.environ.get("WORKSPACE") or "default"
    clean = raw.replace("\\", "/").strip("/ ")
    return clean or "default"


def _validated_format(value: str) -> str:
    fmt = value.strip().lower()
    if fmt not in SUPPORTED_FORMATS:
        raise ValueError("format must be 'parquet' or 'iceberg'")
    return fmt


def _is_legacy_parquet_table(workspace: str, catalog: str, schema: str, table: str) -> bool:
    """True when the table already exists as plain Hive Parquet (data files, no Iceberg metadata).

    Such a table keeps being written as Parquet so a pipeline never silently changes its format;
    it moves to Iceberg through the zero-copy migration instead. If the check itself fails we
    also answer True: staying on the existing behaviour is the safe choice.
    """
    prefix = f"s3://datalake/workspaces/{workspace}/{catalog}/{schema}/{table}"
    try:
        con = get_duckdb_con()
        if con.execute(f"SELECT count(*) FROM glob('{prefix}/metadata/*')").fetchone()[0]:
            return False
        return bool(
            con.execute(f"SELECT count(*) FROM glob('{prefix}/**/*.parquet')").fetchone()[0]
        )
    except Exception as exc:
        logger.warning(
            "Could not inspect %s to choose a table format (%s); writing Parquet", prefix, exc
        )
        return True


def resolve_table_format(
    format: str | None,
    *,
    workspace: str,
    catalog: str | None,
    schema: str | None,
    table: str | None,
) -> str:
    """Pick the storage format for a write.

    Order: explicit ``format`` argument, then ``$LOT_DEFAULT_TABLE_FORMAT``, then Iceberg for a
    new catalog table. Writes without a catalog table (``source=`` only) have nothing to register
    in Iceberg and stay Hive Parquet, as do existing Parquet tables (see
    ``_is_legacy_parquet_table``).
    """
    if format and format.strip():
        return _validated_format(format)
    has_table = bool(catalog and schema and table)
    env_format = os.environ.get("LOT_DEFAULT_TABLE_FORMAT", "")
    if env_format.strip():
        fmt = _validated_format(env_format)
        return fmt if (fmt == "parquet" or has_table) else "parquet"
    if not has_table:
        return "parquet"
    if _is_legacy_parquet_table(workspace, catalog, schema, table):
        logger.info(
            "%s.%s.%s is an existing Parquet table; writing Parquet. Migrate it to Iceberg with "
            "POST .../migrate-to-iceberg, or pass format='iceberg' to convert on write.",
            catalog,
            schema,
            table,
        )
        return "parquet"
    return "iceberg"


def write_to_storage(
    df,
    source: str | None = None,
    date_str: str | None = None,
    *,
    workspace: str | None = None,
    catalog: str | None = None,
    schema: str | None = None,
    table: str | None = None,
    format: str | None = None,
    mode: str = "append",
    partition_by: list[str] | None = None,
    sort_by: list[str] | str | None = None,
):
    """Write a DataFrame to MinIO scoped to a workspace prefix (Parquet files or an Iceberg table).

    Workspace usage: write_to_storage(df, source="stripe_charges", date_str="2024-01-01", workspace="dev")
      → s3://datalake/workspaces/dev/raw/stripe_charges/year=.../

    Catalog usage: write_to_storage(df, date_str="2024-01-01", workspace="dev", catalog="production", schema="revenue", table="stripe_charges")
      → s3://datalake/workspaces/dev/production/revenue/stripe_charges/year=.../

    Iceberg usage: write_to_storage(df, workspace="dev", catalog="production", schema="revenue", table="stripe_charges", format="iceberg", mode="append")
      → ACID commit (append | overwrite, with schema evolution) through the LoT Iceberg REST
        catalog; returns the table location. `sort_by=["ts", "user_id desc"]` sorts each write
        and stores the table's sort order, so queries filtering on those columns skip files
        (Iceberg only; later writes and compaction keep using the stored order).

    Format: `format` defaults to $LOT_DEFAULT_TABLE_FORMAT, otherwise Iceberg for a new
    catalog table. `source=`-only writes and tables that already exist as Parquet stay Parquet
    (pass format="parquet" to force it, or format="iceberg" to convert on write).
    """
    ws = resolve_workspace(workspace)
    fmt = resolve_table_format(format, workspace=ws, catalog=catalog, schema=schema, table=table)
    if fmt == "iceberg":
        if not (catalog and schema and table):
            raise ValueError("Iceberg writes need 'catalog', 'schema' and 'table'")
        try:
            from pipeline.shared import iceberg_client
        except ImportError:
            import iceberg_client

        result = iceberg_client.write_table(
            df,
            catalog=catalog,
            schema=schema,
            table=table,
            workspace=ws,
            mode=mode,
            partition_by=partition_by,
            sort_by=sort_by,
            snapshot_properties={"lot.source": source or "storage-writer"},
        )
        return result["location"]

    if date_str is None:
        from datetime import date

        date_str = date.today().isoformat()

    y, m, d = date_str[:4], date_str[5:7], date_str[8:10]
    if catalog and schema and table:
        path = f"s3://datalake/workspaces/{ws}/{catalog}/{schema}/{table}/year={y}/month={m}/day={d}/data.parquet"
    elif source:
        clean_source = source.strip("/")
        path = f"s3://datalake/workspaces/{ws}/raw/{clean_source}/year={y}/month={m}/day={d}/data.parquet"
    else:
        raise ValueError("Either 'source' or all of 'catalog', 'schema', 'table' must be provided")

    con = get_duckdb_con()
    con.register("df", df)
    con.execute(f"COPY df TO '{path}' (FORMAT PARQUET)")
    return path


class StorageWriter:
    """Helper class exposing write_to_storage."""

    @staticmethod
    def write(df, source: str | None = None, date_str: str | None = None, **kwargs):
        return write_to_storage(df, source=source, date_str=date_str, **kwargs)
