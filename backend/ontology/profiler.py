"""Deterministic DuckDB Data Profiler with PII Safety & RSS/Timeout Guardrails (#626)."""

from __future__ import annotations

import gc
import logging
import os
import re
import resource
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
from models import (
    Catalog,
    CatalogColumnProfile,
    CatalogSchema,
    CatalogTable,
    CatalogTableSemantics,
)
from sqlalchemy.orm import Session
from table_scan import ensure_iceberg_loaded, is_iceberg, table_scan_for

from . import service

logger = logging.getLogger("lake.backend.ontology.profiler")

DEFAULT_SAMPLE_ROWS = 1000
DEFAULT_MAX_DISTINCT_VALUES = 50
DEFAULT_MAX_SAMPLE_VALUES = 5
DEFAULT_MAX_VALUE_LEN = 120
DEFAULT_MAX_CONCURRENCY = 1
DEFAULT_QUERY_TIMEOUT_S = 20.0
DEFAULT_MAX_RSS_FALLBACK_MB = 1536.0
DEFAULT_CGROUP_RSS_FRACTION = 0.75
_CGROUP_UNLIMITED_THRESHOLD = 1 << 50

BUILTIN_PII_NAME_PATTERNS: tuple[str, ...] = (
    r"(^|_)e?_?mail(_|$)",
    r"(^|_)(phone|mobile|cell|tel)(_|$)",
    r"(^|_)(ssn|social_security)(_|$)",
    r"(^|_)(dob|birth_?date|date_of_birth)(_|$)",
    r"(^|_)(address|street|zip|postal_?code)(_|$)",
    r"(^|_)(password|passwd|token|secret|api_?key)(_|$)",
    r"(^|_)(hourly_?wage|salary|pay_?rate|wage)(_|$)",
    r"(^|_)(bank_?account|routing_?number|iban|credit_?card|card_?number)(_|$)",
)
_COMPILED_BUILTIN_PII_NAMES = tuple(re.compile(p, re.IGNORECASE) for p in BUILTIN_PII_NAME_PATTERNS)

_PII_VALUE_REGEXES: tuple[re.Pattern[str], ...] = (
    # Email
    re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"),
    # US SSN: XXX-XX-XXXX
    re.compile(r"^\d{3}-\d{2}-\d{4}$"),
    # US Phone: (123) 456-7890, 123-456-7890, +1 123-456-7890
    re.compile(r"^(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]\d{3}[-.\s]\d{4}$"),
)

_DATE_FORMAT_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("YYYY-MM-DD", re.compile(r"^\d{4}-\d{2}-\d{2}$")),
    (
        "RFC3339",
        re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?$"),
    ),
    ("MM/DD/YYYY", re.compile(r"^\d{1,2}/\d{1,2}/\d{4}$")),
    ("YYYY/MM/DD", re.compile(r"^\d{4}/\d{2}/\d{2}$")),
)

_PROFILE_SEMAPHORE_LOCK = threading.Lock()
_PROFILE_SEMAPHORE_LIMIT = DEFAULT_MAX_CONCURRENCY
_PROFILE_SEMAPHORE = threading.BoundedSemaphore(_PROFILE_SEMAPHORE_LIMIT)


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name, "").strip()
    if raw:
        try:
            val = int(raw)
            if val >= minimum:
                return val
        except ValueError:
            pass
    return default


def _env_float(name: str, default: float, minimum: float = 0.1) -> float:
    raw = os.getenv(name, "").strip()
    if raw:
        try:
            val = float(raw)
            if val >= minimum:
                return val
        except ValueError:
            pass
    return default


def _cgroup_memory_limit_mb() -> float | None:
    for path in (
        Path("/sys/fs/cgroup/memory.max"),
        Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
    ):
        try:
            raw = path.read_text(encoding="utf-8").strip()
        except OSError:
            continue
        if not raw or raw == "max":
            continue
        try:
            limit_bytes = int(raw)
        except ValueError:
            continue
        if 0 < limit_bytes < _CGROUP_UNLIMITED_THRESHOLD:
            return limit_bytes / (1024 * 1024)
    return None


def _max_rss_mb() -> float:
    raw = os.getenv("ONTOLOGY_PROFILE_MAX_RSS_MB", "").strip()
    if raw:
        try:
            val = float(raw)
            if val > 0:
                return val
        except ValueError:
            pass
    cgroup_mb = _cgroup_memory_limit_mb()
    if cgroup_mb is not None:
        return round(cgroup_mb * DEFAULT_CGROUP_RSS_FRACTION, 1)
    return DEFAULT_MAX_RSS_FALLBACK_MB


def _current_rss_mb() -> float:
    try:
        parts = Path("/proc/self/statm").read_text(encoding="utf-8").split()
        if len(parts) >= 2:
            pages = int(parts[1])
            page_size = os.sysconf("SC_PAGE_SIZE")
            return (pages * page_size) / (1024 * 1024)
    except (OSError, ValueError, AttributeError):
        pass
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    if sys.platform == "darwin":
        return rss / (1024 * 1024)
    return rss / 1024.0


def _get_profile_semaphore() -> threading.BoundedSemaphore:
    global _PROFILE_SEMAPHORE, _PROFILE_SEMAPHORE_LIMIT
    desired = _env_int("ONTOLOGY_PROFILE_MAX_CONCURRENCY", DEFAULT_MAX_CONCURRENCY, minimum=1)
    if desired != _PROFILE_SEMAPHORE_LIMIT:
        with _PROFILE_SEMAPHORE_LOCK:
            if desired != _PROFILE_SEMAPHORE_LIMIT:
                _PROFILE_SEMAPHORE = threading.BoundedSemaphore(desired)
                _PROFILE_SEMAPHORE_LIMIT = desired
    return _PROFILE_SEMAPHORE


@contextmanager
def _profile_slot():
    sem = _get_profile_semaphore()
    sem.acquire()
    try:
        yield
    finally:
        sem.release()


def _quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _truncate_val(val: Any) -> Any:
    if val is None or isinstance(val, int | float | bool):
        return val
    s = str(val)
    if len(s) > DEFAULT_MAX_VALUE_LEN:
        return s[:DEFAULT_MAX_VALUE_LEN] + "..."
    return s


def is_pii_column_name(column_name: str, custom_patterns: list[str] | None = None) -> bool:
    name = (column_name or "").strip()
    if not name:
        return False
    for rx in _COMPILED_BUILTIN_PII_NAMES:
        if rx.search(name):
            return True
    for pat in custom_patterns or []:
        try:
            if re.search(pat, name, re.IGNORECASE):
                return True
        except re.error:
            continue
    return False


def values_look_like_pii(values: list[Any]) -> bool:
    """Inspect non-null sample values in memory; returns True if >= 30% match PII patterns."""
    str_vals = [str(v).strip() for v in values if v is not None and str(v).strip()]
    if not str_vals:
        return False
    hits = 0
    for val in str_vals:
        if any(rx.match(val) for rx in _PII_VALUE_REGEXES):
            hits += 1
    return (hits / len(str_vals)) >= 0.3


def infer_date_format(duck_type: str, values: list[Any]) -> str | None:
    dt_upper = (duck_type or "").upper()
    if dt_upper == "DATE":
        return "YYYY-MM-DD"
    if "TIMESTAMP" in dt_upper:
        return "RFC3339"
    str_vals = [str(v).strip() for v in values if v is not None and str(v).strip()]
    if not str_vals:
        return None
    for fmt_name, rx in _DATE_FORMAT_PATTERNS:
        matches = sum(1 for v in str_vals if rx.match(v))
        if matches / len(str_vals) >= 0.8:
            return fmt_name
    return None


def _is_categorical_type(duck_type: str) -> bool:
    t = (duck_type or "").upper()
    return any(tok in t for tok in ("VARCHAR", "CHAR", "STRING", "TEXT", "ENUM", "BOOL"))


def _open_duckdb_connection(needs_iceberg: bool) -> duckdb.DuckDBPyConnection:
    """Create a fresh bounded DuckDB connection configured with S3/MinIO credentials."""
    try:
        import ai_service

        con = ai_service.create_duckdb_connection(load_vss=False, register_ai=False)
    except Exception:
        con = duckdb.connect(":memory:")
    if needs_iceberg:
        ensure_iceberg_loaded(con)
    return con


def _execute_with_timeout(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    timeout_s: float,
) -> list[tuple[Any, ...]]:
    """Run a DuckDB query with a hard watchdog timer calling `con.interrupt()` on timeout."""
    timed_out = threading.Event()

    def _abort() -> None:
        timed_out.set()
        try:
            con.interrupt()
        except Exception:
            pass

    timer = threading.Timer(timeout_s, _abort)
    timer.daemon = True
    timer.start()
    try:
        rel = con.execute(sql)
        return rel.fetchall()
    except Exception as exc:
        if timed_out.is_set():
            raise TimeoutError(f"Profiling query exceeded timeout of {timeout_s}s") from exc
        raise
    finally:
        timer.cancel()


def profile_table(
    db: Session,
    table: CatalogTable,
    *,
    custom_pii_patterns: list[str] | None = None,
    dry_run: bool = False,
    sample_rows: int | None = None,
    max_distinct_values: int | None = None,
    timeout_s: float | None = None,
) -> dict[str, Any]:
    """Deterministically profile a single Parquet or Iceberg catalog table using DuckDB."""
    t0 = time.perf_counter()
    sample_limit = sample_rows or _env_int("ONTOLOGY_PROFILE_SAMPLE_ROWS", DEFAULT_SAMPLE_ROWS)
    max_distinct = max_distinct_values or _env_int(
        "ONTOLOGY_MAX_DISTINCT_VALUES", DEFAULT_MAX_DISTINCT_VALUES
    )
    query_timeout = timeout_s or _env_float(
        "ONTOLOGY_PROFILE_QUERY_TIMEOUT_S", DEFAULT_QUERY_TIMEOUT_S
    )

    try:
        scan_expr = table_scan_for(table)
    except ValueError as exc:
        return {
            "table_id": str(table.id),
            "table": service.table_fq_name(table),
            "status": "skipped",
            "reason": str(exc),
            "columns_profiled": 0,
            "pii_columns_redacted": 0,
        }

    existing_profiles: dict[str, CatalogColumnProfile] = {
        p.column_name: p
        for p in db.query(CatalogColumnProfile)
        .filter(CatalogColumnProfile.table_id == table.id)
        .all()
    }

    con: duckdb.DuckDBPyConnection | None = None
    try:
        con = _open_duckdb_connection(needs_iceberg=is_iceberg(table))
        # Materialize bounded sample once into temp table for fast per-column metrics
        _execute_with_timeout(
            con,
            f"CREATE TEMP TABLE __lot_profile_sample AS SELECT * FROM {scan_expr} LIMIT {int(sample_limit)}",
            query_timeout,
        )
        desc_rows = _execute_with_timeout(con, "DESCRIBE __lot_profile_sample", query_timeout)
        total_rows_res = _execute_with_timeout(
            con, "SELECT COUNT(*) FROM __lot_profile_sample", query_timeout
        )
        sample_count = int(total_rows_res[0][0]) if total_rows_res else 0

        col_meta: list[tuple[str, str]] = [(str(r[0]), str(r[1])) for r in desc_rows]
        if not col_meta:
            return {
                "table_id": str(table.id),
                "table": service.table_fq_name(table),
                "status": "ok",
                "columns_profiled": 0,
                "pii_columns_redacted": 0,
                "sample_rows": sample_count,
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # Single batched query for null counts and distinct counts across all columns
        agg_parts: list[str] = []
        for idx, (c_name, _) in enumerate(col_meta):
            qcol = _quote_ident(c_name)
            agg_parts.append(f"COUNT({qcol}) AS nn_{idx}")
            agg_parts.append(f"COUNT(DISTINCT {qcol}) AS nd_{idx}")
        agg_row = _execute_with_timeout(
            con,
            f"SELECT {', '.join(agg_parts)} FROM __lot_profile_sample",
            query_timeout,
        )[0]

        # Track columns that were 100% NULL in sample so we verify against full table in one query
        all_null_indices: list[int] = []
        stats_by_col: dict[str, dict[str, Any]] = {}
        for idx, (c_name, c_type) in enumerate(col_meta):
            non_null = int(agg_row[idx * 2] or 0)
            n_distinct = int(agg_row[idx * 2 + 1] or 0)
            if sample_count > 0 and non_null == 0:
                all_null_indices.append(idx)
            stats_by_col[c_name] = {
                "type": c_type,
                "non_null": non_null,
                "n_distinct": n_distinct,
                "all_null_verified": False,
            }

        if all_null_indices:
            verify_parts = [
                f"COUNT({_quote_ident(col_meta[i][0])}) AS full_nn_{i}" for i in all_null_indices
            ]
            try:
                verify_row = _execute_with_timeout(
                    con,
                    f"SELECT {', '.join(verify_parts)} FROM {scan_expr}",
                    query_timeout,
                )[0]
                for pos, col_idx in enumerate(all_null_indices):
                    c_name = col_meta[col_idx][0]
                    if int(verify_row[pos] or 0) == 0:
                        stats_by_col[c_name]["all_null_verified"] = True
            except Exception as exc:
                logger.debug("Full all-null verification skipped for %s: %s", table.slug, exc)

        now = datetime.now(UTC)
        pii_count = 0
        profiled_cols = 0

        for c_name, c_type in col_meta:
            st = stats_by_col[c_name]
            non_null = st["non_null"]
            n_distinct = st["n_distinct"]
            qcol = _quote_ident(c_name)

            null_rate = (
                1.0
                if st["all_null_verified"]
                else (
                    round((sample_count - non_null) / sample_count, 6) if sample_count > 0 else None
                )
            )
            distinct_ratio = round(n_distinct / non_null, 6) if non_null > 0 else 0.0
            is_unique = bool(
                (non_null >= 10 and distinct_ratio >= 0.95)
                or (1 <= non_null < 10 and distinct_ratio == 1.0)
            )

            existing = existing_profiles.get(c_name)
            already_pii = existing is not None and existing.semantic_role == "pii"
            name_is_pii = is_pii_column_name(c_name, custom_pii_patterns)

            raw_samples: list[Any] = []
            if non_null > 0:
                sample_res = _execute_with_timeout(
                    con,
                    f"SELECT DISTINCT {qcol} FROM __lot_profile_sample WHERE {qcol} IS NOT NULL LIMIT 20",
                    query_timeout,
                )
                raw_samples = [r[0] for r in sample_res]

            value_is_pii = values_look_like_pii(raw_samples)
            is_pii = already_pii or name_is_pii or value_is_pii

            # Respect human-certified non-PII override only if they explicitly certified a different role,
            # but STILL suppress values if name/value matches PII or role == 'pii'!
            distinct_values: list[Any] | None = None
            sample_values: list[Any] | None = None
            date_fmt = infer_date_format(c_type, raw_samples)

            if is_pii:
                pii_count += 1
                distinct_values = None
                sample_values = None
            else:
                sample_values = [_truncate_val(v) for v in raw_samples[:DEFAULT_MAX_SAMPLE_VALUES]]
                if _is_categorical_type(c_type) and 0 < n_distinct <= max_distinct:
                    try:
                        dv_rows = _execute_with_timeout(
                            con,
                            f"SELECT DISTINCT CAST({qcol} AS VARCHAR) AS v "
                            f"FROM {scan_expr} WHERE {qcol} IS NOT NULL LIMIT {max_distinct + 1}",
                            query_timeout,
                        )
                        if len(dv_rows) <= max_distinct:
                            distinct_values = sorted(str(r[0]) for r in dv_rows)
                    except Exception as exc:
                        logger.debug(
                            "Distinct values scan skipped for %s.%s: %s", table.slug, c_name, exc
                        )

            profiled_cols += 1
            if dry_run:
                continue

            prof = existing
            if prof is None:
                prof = CatalogColumnProfile(table_id=table.id, column_name=c_name)
                db.add(prof)
                existing_profiles[c_name] = prof

            # Never overwrite human-edited/certified description, unit, or semantic_role
            if is_pii:
                if not prof.certified or prof.semantic_role is None:
                    prof.semantic_role = "pii"
            elif prof.semantic_role is None and date_fmt is not None:
                prof.semantic_role = "date"

            prof.null_rate = null_rate
            prof.distinct_ratio = distinct_ratio
            prof.is_unique = is_unique
            prof.distinct_values = (
                None if (is_pii or prof.semantic_role == "pii") else distinct_values
            )
            prof.sample_values = None if (is_pii or prof.semantic_role == "pii") else sample_values
            prof.date_format = date_fmt
            prof.profiled_at = now
            prof.updated_at = now

        if not dry_run:
            sem = (
                db.query(CatalogTableSemantics)
                .filter(CatalogTableSemantics.table_id == table.id)
                .first()
            )
            if sem is None:
                sem = CatalogTableSemantics(table_id=table.id, managed_by="auto")
                db.add(sem)
            sem.profiled_at = now
            sem.updated_at = now
            db.commit()

        return {
            "table_id": str(table.id),
            "table": service.table_fq_name(table),
            "status": "ok",
            "sample_rows": sample_count,
            "columns_profiled": profiled_cols,
            "pii_columns_redacted": pii_count,
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
    except Exception as exc:
        logger.warning("Failed to profile table %s: %s", service.table_fq_name(table), exc)
        if not dry_run:
            db.rollback()
        return {
            "table_id": str(table.id),
            "table": service.table_fq_name(table),
            "status": "skipped",
            "reason": str(exc),
            "columns_profiled": 0,
            "pii_columns_redacted": 0,
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        gc.collect()


def profile_catalog(
    db: Session,
    catalog: Catalog,
    *,
    table_ids: list[uuid.UUID] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Profile all (or selected) tables in a catalog under concurrency and RSS guardrails."""
    t0 = time.perf_counter()
    settings = service.get_or_create_settings(db, catalog)
    custom_patterns = list(settings.pii_column_patterns or [])

    q = (
        db.query(CatalogTable)
        .join(CatalogSchema, CatalogTable.schema_id == CatalogSchema.id)
        .filter(CatalogSchema.catalog_id == catalog.id)
        .order_by(CatalogSchema.slug, CatalogTable.slug)
    )
    if table_ids:
        q = q.filter(CatalogTable.id.in_(table_ids))
    tables = q.all()

    results: list[dict[str, Any]] = []
    tables_profiled = 0
    columns_profiled = 0
    pii_columns_redacted = 0
    skipped: list[dict[str, Any]] = []
    rss_ceiling = _max_rss_mb()

    with _profile_slot():
        for tbl in tables:
            rss_now = _current_rss_mb()
            if rss_now > rss_ceiling:
                msg = f"Skipped due to RSS ceiling ({rss_now:.1f} MiB > {rss_ceiling:.1f} MiB)"
                logger.warning("Ontology profiler halting catalog %s: %s", catalog.slug, msg)
                entry = {
                    "table_id": str(tbl.id),
                    "table": service.table_fq_name(tbl),
                    "status": "skipped",
                    "reason": msg,
                }
                skipped.append(entry)
                results.append(entry)
                continue

            res = profile_table(
                db,
                tbl,
                custom_pii_patterns=custom_patterns,
                dry_run=dry_run,
            )
            results.append(res)
            if res["status"] == "ok":
                tables_profiled += 1
                columns_profiled += int(res.get("columns_profiled", 0))
                pii_columns_redacted += int(res.get("pii_columns_redacted", 0))
            else:
                skipped.append(
                    {
                        "table_id": res["table_id"],
                        "table": res["table"],
                        "reason": res.get("reason", "unknown error"),
                    }
                )

    if not dry_run:
        settings.last_profiled_at = datetime.now(UTC)
        settings.updated_at = datetime.now(UTC)
        db.commit()

    return {
        "ok": True,
        "catalog": catalog.slug,
        "dry_run": dry_run,
        "tables_total": len(tables),
        "tables_profiled": tables_profiled,
        "columns_profiled": columns_profiled,
        "pii_columns_redacted": pii_columns_redacted,
        "skipped": skipped,
        "results": results,
        "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
    }
