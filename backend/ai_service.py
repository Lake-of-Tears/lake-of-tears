from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urlparse

import duckdb
import pyarrow as pa
import sqlglot
from ai_providers import AIProvider, ProviderNotConfigured, get_active_provider
from ai_providers.compat import ProviderClient
from ai_providers.gemini import GeminiProvider
from auth import DEFAULT_GEMINI_MODEL
from sql_guardrails import validate_sql_s3_paths
from sqlalchemy import or_
from sqlalchemy.orm import Session
from sqlglot import exp
from table_scan import (
    apply_time_travel_views,
    catalogs_have_iceberg,
    ensure_iceberg_loaded,
    is_iceberg,
    rewrite_time_travel,
    table_scan_for,
)

logger = logging.getLogger("lake.backend.ai.service")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "datalake")
GEMINI_KEY_NOT_CONFIGURED_MSG = (
    "No AI provider is configured. A superadmin can set one up in Settings → Admin Panel."
)

_MODEL_CACHE_TTL = 30.0
_MODEL_CACHE: tuple[str, float] | None = None


def get_default_model() -> str:
    """Default Gemini model from the Admin Panel setting (cached briefly), else built-in default."""
    global _MODEL_CACHE
    now = time.monotonic()
    cached = _MODEL_CACHE
    if cached is not None and now - cached[1] < _MODEL_CACHE_TTL:
        return cached[0]
    try:
        model = get_active_provider().chat_model or DEFAULT_GEMINI_MODEL
    except Exception:
        model = DEFAULT_GEMINI_MODEL
    _MODEL_CACHE = (model, now)
    return model


def clear_model_cache() -> None:
    global _MODEL_CACHE
    _MODEL_CACHE = None


AI_MAX_ROWS_PER_QUERY = int(os.getenv("AI_MAX_ROWS_PER_QUERY", "50"))
AI_MAX_CONCURRENCY = int(os.getenv("AI_MAX_CONCURRENCY", "5"))
AI_CACHE_MAX_SIZE = 1024


_PROVIDER_ACCESS = "provider"


def _resolve_api_key(api_key: str | None = None) -> str:
    """Non-empty when AI can be used: an explicit Gemini key override, or a configured provider.

    A configured provider is represented by a placeholder (never a credential); the credentials
    stay inside the provider object returned by ``_provider_for``.
    """
    if api_key is not None and api_key.strip():
        return api_key.strip()
    try:
        get_active_provider()
    except Exception:
        return ""
    return _PROVIDER_ACCESS


def _provider_for(api_key: str | None = None) -> AIProvider:
    """The provider to use: a Gemini one for an explicit key override, else the active provider."""
    if api_key and api_key.strip() and api_key != _PROVIDER_ACCESS:
        return GeminiProvider(api_key.strip(), chat_model=get_default_model())
    return get_active_provider()


def _client_for(api_key: str | None = None) -> ProviderClient:
    return ProviderClient(_provider_for(api_key))


def test_gemini_api_key(
    api_key: str | None = None,
    model: str | None = None,
) -> dict[str, Any]:
    """Perform a lightweight live test of a Gemini API key."""
    model = model or get_default_model()
    key = _resolve_api_key(api_key)
    if not key:
        return {
            "ok": False,
            "model": model,
            "message": GEMINI_KEY_NOT_CONFIGURED_MSG,
        }
    try:
        provider = (
            GeminiProvider(key, chat_model=model)
            if key != _PROVIDER_ACCESS
            else get_active_provider()
        )
        reply = provider.generate("Reply with the single word OK.", model=model).strip()
        return {
            "ok": True,
            "model": model,
            "message": f"Connected to {model} successfully ({reply or 'OK'}).",
        }
    except Exception as exc:
        return {
            "ok": False,
            "model": model,
            "message": f"Gemini API validation failed: {exc}",
        }


# Thread-safe in-memory LRU cache for SQL AI scalar calls
_AI_CACHE_LOCK = threading.Lock()
_AI_CACHE: OrderedDict[tuple[str, str, str], str] = OrderedDict()

# Known default lakehouse S3 datasets & column metadata for fallback context
DEFAULT_LAKEHOUSE_DATASETS: list[dict[str, Any]] = [
    {
        "name": "stripe_charges",
        "schema": "bronze",
        "s3_path": f"s3://{MINIO_BUCKET}/raw/stripe_charges/**/*.parquet",
        "description": "Stripe payment charge records including amount, currency, status, and customer details.",
        "columns": [
            {"name": "id", "type": "VARCHAR"},
            {"name": "amount_usd", "type": "DOUBLE"},
            {"name": "currency", "type": "VARCHAR"},
            {"name": "status", "type": "VARCHAR"},
            {"name": "customer_email", "type": "VARCHAR"},
            {"name": "description", "type": "VARCHAR"},
            {"name": "refunded", "type": "BOOLEAN"},
            {"name": "created_at", "type": "TIMESTAMP"},
        ],
    },
    {
        "name": "shopify_line_items",
        "schema": "bronze",
        "s3_path": f"s3://{MINIO_BUCKET}/raw/shopify_line_items/**/*.parquet",
        "description": "Shopify e-commerce order line items with product title, quantity, and unit price.",
        "columns": [
            {"name": "order_id", "type": "VARCHAR"},
            {"name": "title", "type": "VARCHAR"},
            {"name": "sku", "type": "VARCHAR"},
            {"name": "quantity", "type": "BIGINT"},
            {"name": "price_usd", "type": "DOUBLE"},
            {"name": "created_at", "type": "TIMESTAMP"},
        ],
    },
    {
        "name": "hubspot_deals",
        "schema": "bronze",
        "s3_path": f"s3://{MINIO_BUCKET}/raw/hubspot_deals/**/*.parquet",
        "description": "HubSpot CRM deals pipeline with deal name, stage, owner, and USD value.",
        "columns": [
            {"name": "deal_id", "type": "VARCHAR"},
            {"name": "deal_name", "type": "VARCHAR"},
            {"name": "stage", "type": "VARCHAR"},
            {"name": "amount_usd", "type": "DOUBLE"},
            {"name": "owner_name", "type": "VARCHAR"},
            {"name": "closed_at", "type": "TIMESTAMP"},
            {"name": "created_at", "type": "TIMESTAMP"},
        ],
    },
    {
        "name": "weather",
        "schema": "bronze",
        "s3_path": f"s3://{MINIO_BUCKET}/raw/weather/**/*.parquet",
        "description": "Hourly weather observations and forecasts.",
        "columns": [
            {"name": "timestamp", "type": "TIMESTAMP"},
            {"name": "temperature_c", "type": "DOUBLE"},
            {"name": "humidity", "type": "DOUBLE"},
            {"name": "condition", "type": "VARCHAR"},
        ],
    },
    {
        "name": "embeddings",
        "schema": "gold",
        "s3_path": f"s3://{MINIO_BUCKET}/embeddings/**/*.parquet",
        "description": "Embeddings of each source's record text (content), written daily by the embed_sources pipeline, one row per chunk (parent_id, chunk_index and total_chunks say which record a chunk came from); provider, model and dimension record which model made them.",
        "columns": [
            {"name": "id", "type": "VARCHAR"},
            {"name": "source", "type": "VARCHAR"},
            {"name": "content", "type": "VARCHAR"},
            {"name": "embedding", "type": "DOUBLE[]"},
            {"name": "source_date", "type": "VARCHAR"},
            {"name": "provider", "type": "VARCHAR"},
            {"name": "model", "type": "VARCHAR"},
            {"name": "dimension", "type": "BIGINT"},
            {"name": "parent_id", "type": "VARCHAR"},
            {"name": "chunk_index", "type": "BIGINT"},
            {"name": "total_chunks", "type": "BIGINT"},
            {"name": "metadata", "type": "VARCHAR"},
            {"name": "ingested_at", "type": "TIMESTAMP"},
        ],
    },
]

SQL_AI_FUNCTIONS: list[dict[str, str]] = [
    {
        "name": "ai_query",
        "signature": "ai_query([model,] prompt)",
        "description": "Invoke a Gemini foundation model per row with a custom prompt (supports 1-arg prompt or 2-arg Databricks-style model + prompt).",
        "example": "SELECT description, ai_query('gemini-2.5-flash', 'Classify sentiment in one word: ' || description) AS sentiment FROM read_parquet('s3://datalake/workspaces/default/raw/stripe_charges/**/*.parquet') LIMIT 10",
    },
    {
        "name": "ai_summarize",
        "signature": "ai_summarize(text)",
        "description": "Generate a concise 1–2 sentence summary of unstructured text per row.",
        "example": "SELECT source, ai_summarize(content) AS brief FROM read_parquet('s3://datalake/workspaces/default/embeddings/**/*.parquet') LIMIT 5",
    },
    {
        "name": "ai_classify",
        "signature": "ai_classify(text, categories[])",
        "description": "Zero-shot categorical classification into one of the provided array labels.",
        "example": "SELECT stage, ai_classify(stage, ['early_funnel', 'negotiation', 'closed']) AS deal_bucket FROM read_parquet('s3://datalake/workspaces/default/raw/hubspot_deals/**/*.parquet') LIMIT 10",
    },
    {
        "name": "ai_extract",
        "signature": "ai_extract(text, fields[])",
        "description": "Extract structured JSON object with the specified keys from unstructured text.",
        "example": "SELECT ai_extract(content, ['primary_metric', 'status', 'anomaly']) AS extracted_json FROM read_parquet('s3://datalake/workspaces/default/embeddings/**/*.parquet') LIMIT 5",
    },
]

LEGACY_EMBEDDING_MODEL = "gemini-embedding-001"


def vector_search_sql(dimension: int, has_model_column: bool) -> str:
    """Nearest-neighbour SQL over ``embeddings/**`` for one embedding dimension (and model).

    Parameters, in order: query vector, parquet path, model name (only if ``has_model_column``),
    row limit. Files written before models were recorded have no ``model`` column and count as
    ``LEGACY_EMBEDDING_MODEL``. Keep identical to ``pipeline/shared/ai_gateway.py`` (a test checks).
    """
    dim = int(dimension)
    model_filter = (
        f"AND coalesce(model, '{LEGACY_EMBEDDING_MODEL}') = ?" if has_model_column else ""
    )
    return f"""
        SELECT source, ingested_at, content,
               CASE WHEN len(embedding) = {dim}
                    THEN array_cosine_similarity(embedding::DOUBLE[{dim}], ?::DOUBLE[{dim}])
               END AS score
        FROM read_parquet(?, union_by_name = true)
        WHERE len(embedding) = {dim} {model_filter}
        ORDER BY score DESC
        LIMIT ?
    """


_MODEL_NAME_RE = re.compile(r"^(models/)?(gemini|gemma|learnlm)-[a-z0-9._-]+$", re.IGNORECASE)
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_FORBIDDEN_SQL_RE = re.compile(
    r"^\s*(DROP|DELETE|INSERT|UPDATE|ALTER|CREATE|COPY|ATTACH|DETACH|INSTALL|LOAD|PRAGMA|CALL|EXPORT|IMPORT|VACUUM)\b",
    re.IGNORECASE,
)


def clear_ai_cache() -> None:
    """Clear the in-memory LRU cache for SQL AI UDF responses."""
    with _AI_CACHE_LOCK:
        _AI_CACHE.clear()
    clear_model_cache()


def _cache_get(key: tuple[str, str, str]) -> str | None:
    with _AI_CACHE_LOCK:
        if key in _AI_CACHE:
            _AI_CACHE.move_to_end(key)
            return _AI_CACHE[key]
    return None


def _cache_set(key: tuple[str, str, str], value: str) -> None:
    with _AI_CACHE_LOCK:
        _AI_CACHE[key] = value
        _AI_CACHE.move_to_end(key)
        while len(_AI_CACHE) > AI_CACHE_MAX_SIZE:
            _AI_CACHE.popitem(last=False)


def _is_model_identifier(text: str) -> bool:
    s = text.strip()
    if not s or " " in s or len(s) > 64:
        return False
    return bool(_MODEL_NAME_RE.match(s))


def resolve_model_and_prompt(
    arg1: str, arg2: str | None = None, default_model: str | None = None
) -> tuple[str, str]:
    """Resolve (model, prompt) from 1-arg or 2-arg ai_query calls.

    Supports:
    - ai_query(prompt)
    - ai_query(model, prompt)  [Databricks standard]
    - ai_query(prompt, model)  [Alternative 2-arg order]
    """
    default_model = default_model or get_default_model()
    if arg2 is None:
        return default_model, str(arg1)

    s1 = str(arg1).strip()
    s2 = str(arg2).strip()
    if _is_model_identifier(s1) and not _is_model_identifier(s2):
        return s1, str(arg2)
    if _is_model_identifier(s2) and not _is_model_identifier(s1):
        return s2, str(arg1)
    # Default to Databricks order: (model, prompt)
    return s1 or default_model, str(arg2)


def _strip_code_fences(text: str) -> str:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```[a-zA-Z0-9_-]*\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    return cleaned.strip()


def _normalize_extracted_json(raw_text: str, fields: list[str]) -> str:
    """Ensure ai_extract returns a valid compact JSON object containing all requested fields."""
    cleaned = _strip_code_fences(raw_text)
    parsed: dict[str, Any] = {}
    try:
        candidate = json.loads(cleaned)
        if isinstance(candidate, dict):
            parsed = candidate
    except Exception:
        # Try finding first {...} block
        match = re.search(r"\{.*\}", cleaned, re.DOTALL)
        if match:
            try:
                candidate = json.loads(match.group(0))
                if isinstance(candidate, dict):
                    parsed = candidate
            except Exception:
                pass

    normalized = {f: parsed.get(f, None) for f in fields}
    return json.dumps(normalized, ensure_ascii=False)


def _normalize_classification(raw_text: str, categories: list[str]) -> str:
    """Match LLM output to the closest canonical category label."""
    cleaned = _strip_code_fences(raw_text).strip().strip("\"'`")
    lower_map = {c.lower(): c for c in categories}
    if cleaned.lower() in lower_map:
        return lower_map[cleaned.lower()]
    for cat in categories:
        if cat.lower() in cleaned.lower():
            return cat
    return cleaned


def _call_gemini_text(
    prompt: str,
    model: str | None = None,
    api_key: str | None = None,
    max_retries: int = 2,
) -> str:
    model = model or get_default_model()
    key = _resolve_api_key(api_key)
    if not key:
        raise RuntimeError(GEMINI_KEY_NOT_CONFIGURED_MSG)

    try:
        client = _client_for(key)
    except ProviderNotConfigured as exc:
        raise RuntimeError(GEMINI_KEY_NOT_CONFIGURED_MSG) from exc
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            resp = client.models.generate_content(
                model=model,
                contents=prompt,
            )
            return (resp.text or "").strip()
        except Exception as exc:
            last_exc = exc
            err_str = str(exc).lower()
            if attempt < max_retries and (
                "429" in err_str or "rate" in err_str or "quota" in err_str
            ):
                time.sleep(0.25 * (2**attempt))
                continue
            raise
    if last_exc:
        raise last_exc
    return ""


def _execute_batch_prompts(
    tasks: list[tuple[str, str, str]],
    api_key: str | None,
    max_workers: int,
    state: dict[str, int],
) -> dict[tuple[str, str, str], str]:
    """Execute deduplicated (fn_name, model, prompt) tasks with LRU caching and ThreadPool concurrency."""
    results: dict[tuple[str, str, str], str] = {}
    uncached: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str, str]] = set()

    for key in tasks:
        if key in seen:
            continue
        seen.add(key)
        cached = _cache_get(key)
        if cached is not None:
            results[key] = cached
        else:
            uncached.append(key)

    if not uncached:
        return results

    effective_key = _resolve_api_key(api_key)
    if not effective_key:
        raise RuntimeError(GEMINI_KEY_NOT_CONFIGURED_MSG)

    def _worker(item: tuple[str, str, str]) -> tuple[tuple[str, str, str], str]:
        _, model, prompt = item
        text = _call_gemini_text(prompt=prompt, model=model, api_key=effective_key)
        return item, text

    workers = max(1, min(max_workers, len(uncached)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for item, output in pool.map(_worker, uncached):
            _cache_set(item, output)
            results[item] = output
            state["ai_calls"] = state.get("ai_calls", 0) + 1

    return results


def register_ai_functions(
    con: duckdb.DuckDBPyConnection,
    api_key: str | None = None,
    max_rows: int = AI_MAX_ROWS_PER_QUERY,
    max_workers: int = AI_MAX_CONCURRENCY,
    state: dict[str, int] | None = None,
) -> dict[str, int]:
    """Register Databricks-style SQL AI scalar/vectorized functions on a DuckDB connection.

    Functions registered:
    - ai_query([model,] prompt) -> VARCHAR
    - ai_summarize(text) -> VARCHAR
    - ai_classify(text, categories[]) -> VARCHAR
    - ai_extract(text, fields[]) -> VARCHAR (JSON object string)
    """
    if state is None:
        state = {"rows_processed": 0, "ai_calls": 0}

    def _check_and_increment_rows(count: int) -> None:
        state["rows_processed"] = state.get("rows_processed", 0) + count
        if state["rows_processed"] > max_rows:
            raise RuntimeError(
                f"AI function row limit exceeded ({max_rows} rows max per query). "
                "Add a LIMIT clause or narrow your filter."
            )

    def _ai_query_arrow(*args: Any) -> pa.Array:
        if len(args) not in (1, 2):
            raise ValueError(
                "ai_query expects 1 or 2 arguments: ai_query(prompt) or ai_query(model, prompt)"
            )
        cols = [a.to_pylist() for a in args]
        row_items: list[tuple[str, str, str] | None] = []
        valid_count = 0

        for row in zip(*cols):
            if any(v is None for v in row):
                row_items.append(None)
                continue
            if len(row) == 1:
                model, prompt = resolve_model_and_prompt(str(row[0]), None)
            else:
                model, prompt = resolve_model_and_prompt(str(row[0]), str(row[1]))
            valid_count += 1
            row_items.append(("ai_query", model, prompt))

        if valid_count > 0:
            _check_and_increment_rows(valid_count)
            batch_map = _execute_batch_prompts(
                [item for item in row_items if item is not None],
                api_key=api_key,
                max_workers=max_workers,
                state=state,
            )
        else:
            batch_map = {}

        out = [None if item is None else batch_map[item] for item in row_items]
        return pa.array(out, type=pa.string())

    def _ai_summarize_arrow(text_col: Any) -> pa.Array:
        texts = text_col.to_pylist()
        row_items: list[tuple[str, str, str] | None] = []
        valid_count = 0

        for t in texts:
            if t is None:
                row_items.append(None)
                continue
            s = str(t).strip()
            if not s:
                row_items.append(None)
                continue
            valid_count += 1
            prompt = (
                "Summarize the following text concisely in 1 to 2 sentences. "
                "Return only the summary without preamble:\n\n"
                f"{s}"
            )
            row_items.append(("ai_summarize", get_default_model(), prompt))

        if valid_count > 0:
            _check_and_increment_rows(valid_count)
            batch_map = _execute_batch_prompts(
                [item for item in row_items if item is not None],
                api_key=api_key,
                max_workers=max_workers,
                state=state,
            )
        else:
            batch_map = {}

        out = [None if item is None else batch_map[item] for item in row_items]
        return pa.array(out, type=pa.string())

    def _ai_classify_arrow(text_col: Any, categories_col: Any) -> pa.Array:
        texts = text_col.to_pylist()
        cats_list = categories_col.to_pylist()
        row_meta: list[tuple[tuple[str, str, str], list[str]] | None] = []
        valid_count = 0

        for t, cats in zip(texts, cats_list):
            if t is None or cats is None:
                row_meta.append(None)
                continue
            clean_cats = [str(c).strip() for c in cats if c is not None and str(c).strip()]
            if not clean_cats:
                row_meta.append(None)
                continue
            valid_count += 1
            cats_joined = ", ".join(f"'{c}'" for c in clean_cats)
            prompt = (
                f"Classify the following text into strictly one of these categories: [{cats_joined}]. "
                "Respond with ONLY the exact category label and nothing else.\n\n"
                f"Text: {t}"
            )
            key = ("ai_classify", get_default_model(), prompt)
            row_meta.append((key, clean_cats))

        if valid_count > 0:
            _check_and_increment_rows(valid_count)
            batch_map = _execute_batch_prompts(
                [m[0] for m in row_meta if m is not None],
                api_key=api_key,
                max_workers=max_workers,
                state=state,
            )
        else:
            batch_map = {}

        out: list[str | None] = []
        for m in row_meta:
            if m is None:
                out.append(None)
            else:
                key, clean_cats = m
                out.append(_normalize_classification(batch_map[key], clean_cats))
        return pa.array(out, type=pa.string())

    def _ai_extract_arrow(text_col: Any, fields_col: Any) -> pa.Array:
        texts = text_col.to_pylist()
        fields_list = fields_col.to_pylist()
        row_meta: list[tuple[tuple[str, str, str], list[str]] | None] = []
        valid_count = 0

        for t, fields in zip(texts, fields_list):
            if t is None or fields is None:
                row_meta.append(None)
                continue
            clean_fields = [str(f).strip() for f in fields if f is not None and str(f).strip()]
            if not clean_fields:
                row_meta.append(None)
                continue
            valid_count += 1
            fields_joined = ", ".join(f'"{f}"' for f in clean_fields)
            prompt = (
                f"Extract the following fields from the text as a JSON object with keys [{fields_joined}]. "
                "If a field is not present, set its value to null. "
                "Respond with ONLY valid JSON and no markdown formatting.\n\n"
                f"Text: {t}"
            )
            key = ("ai_extract", get_default_model(), prompt)
            row_meta.append((key, clean_fields))

        if valid_count > 0:
            _check_and_increment_rows(valid_count)
            batch_map = _execute_batch_prompts(
                [m[0] for m in row_meta if m is not None],
                api_key=api_key,
                max_workers=max_workers,
                state=state,
            )
        else:
            batch_map = {}

        out: list[str | None] = []
        for m in row_meta:
            if m is None:
                out.append(None)
            else:
                key, clean_fields = m
                out.append(_normalize_extracted_json(batch_map[key], clean_fields))
        return pa.array(out, type=pa.string())

    con.create_function(
        "ai_query",
        _ai_query_arrow,
        return_type="VARCHAR",
        type="arrow",
        null_handling="special",
        side_effects=True,
    )
    con.create_function(
        "ai_summarize",
        _ai_summarize_arrow,
        ["VARCHAR"],
        "VARCHAR",
        type="arrow",
        null_handling="special",
        side_effects=True,
    )
    con.create_function(
        "ai_classify",
        _ai_classify_arrow,
        ["VARCHAR", "VARCHAR[]"],
        "VARCHAR",
        type="arrow",
        null_handling="special",
        side_effects=True,
    )
    con.create_function(
        "ai_extract",
        _ai_extract_arrow,
        ["VARCHAR", "VARCHAR[]"],
        "VARCHAR",
        type="arrow",
        null_handling="special",
        side_effects=True,
    )
    return state


def _parse_s3_endpoint_and_ssl(
    raw_endpoint: str | None = None,
) -> tuple[str, bool]:
    raw = (raw_endpoint or os.getenv("MINIO_ENDPOINT", "localhost:9000")).strip()
    derived_ssl = False
    clean_endpoint = raw
    if "://" in raw:
        parsed = urlparse(raw)
        derived_ssl = parsed.scheme.lower() == "https"
        clean_endpoint = parsed.netloc or parsed.path
    elif raw.startswith("//"):
        parsed = urlparse("http:" + raw)
        clean_endpoint = parsed.netloc

    env_secure = os.getenv("MINIO_SECURE") or os.getenv("MINIO_USE_SSL") or os.getenv("S3_USE_SSL")
    if env_secure is not None:
        use_ssl = env_secure.strip().lower() in ("true", "1", "yes")
    else:
        use_ssl = derived_ssl

    clean_endpoint = clean_endpoint.split("/")[0]
    return clean_endpoint, use_ssl


def create_duckdb_connection(
    load_vss: bool = False,
    register_ai: bool = True,
    api_key: str | None = None,
    max_ai_rows: int = AI_MAX_ROWS_PER_QUERY,
    ai_state: dict[str, int] | None = None,
) -> duckdb.DuckDBPyConnection:
    """Create an in-process DuckDB connection configured for MinIO S3 and optional AI UDFs."""
    s3_endpoint, s3_ssl = _parse_s3_endpoint_and_ssl(MINIO_ENDPOINT)
    config = {
        "s3_endpoint": s3_endpoint,
        "s3_access_key_id": MINIO_ACCESS_KEY,
        "s3_secret_access_key": MINIO_SECRET_KEY,
        "s3_use_ssl": s3_ssl,
        "s3_url_style": os.getenv("S3_URL_STYLE", "path"),
        "s3_region": os.getenv("AWS_REGION") or os.getenv("MINIO_REGION", "us-east-1"),
        "enable_object_cache": True,
    }
    con = duckdb.connect(config=config)
    try:
        con.execute("LOAD httpfs;")
    except Exception:
        try:
            con.execute("INSTALL httpfs; LOAD httpfs;")
        except Exception as exc:
            logger.warning("Failed to install/load httpfs: %s", exc)

    if load_vss:
        try:
            con.execute("LOAD vss;")
        except Exception:
            try:
                con.execute("INSTALL vss; LOAD vss;")
            except Exception as exc:
                logger.warning("Failed to install/load vss: %s", exc)

    if register_ai:
        register_ai_functions(
            con,
            api_key=api_key,
            max_rows=max_ai_rows,
            state=ai_state,
        )
    return con


def _safe_identifier(name: str | None) -> str:
    slug = re.sub(r"[^A-Za-z0-9_]", "_", (name or "").strip())
    if not slug or slug[0].isdigit():
        slug = f"t_{slug}"
    return slug


def register_catalog_views(
    con: duckdb.DuckDBPyConnection,
    catalogs: list[dict[str, Any]] | None = None,
) -> list[str]:
    """Register workspace Catalog tables as DuckDB schemas/views when S3 paths are available.

    Returns list of registered view names (e.g. 'bronze.stripe_charges').
    """
    registered: list[str] = []
    if not catalogs:
        return registered

    if catalogs_have_iceberg(catalogs):
        ensure_iceberg_loaded(con)

    for cat in catalogs:
        for schema in cat.get("schemas") or []:
            schema_slug = _safe_identifier(schema.get("slug") or schema.get("name") or "default")
            try:
                con.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema_slug}"')
            except Exception:
                continue

            for table in schema.get("tables") or []:
                table_slug = _safe_identifier(table.get("slug") or table.get("name") or "")
                s3_path = (table.get("s3_path_pattern") or "").strip()
                if not table_slug or not s3_path:
                    continue
                try:
                    # Iceberg tables route to iceberg_scan, legacy tables to read_parquet
                    scan = table_scan_for(table)
                    con.execute(
                        f'CREATE OR REPLACE VIEW "{schema_slug}"."{table_slug}" AS '
                        f"SELECT * FROM {scan}"
                    )
                    registered.append(f"{schema_slug}.{table_slug}")
                    try:
                        con.execute(
                            f'CREATE OR REPLACE VIEW "{table_slug}" AS SELECT * FROM {scan}'
                        )
                    except Exception:
                        pass
                except Exception:
                    # View creation may fail if S3 bucket/files do not exist yet; ignore safely
                    pass
    return registered


def get_workspace_catalogs_from_db(
    db: Session,
    workspace_id: Any,
    user_id: Any = None,
) -> list[dict[str, Any]]:
    """Query active owned and approved shared catalogs with schemas and tables for a workspace and user."""
    from models import Catalog, CatalogAccess, WorkspaceShare

    shared_filters = [
        CatalogAccess.workspace_id == workspace_id,
        CatalogAccess.status == "approved",
        CatalogAccess.suspended.is_(False),
    ]
    if user_id:
        shared_filters.append(CatalogAccess.requested_by == user_id)
    shared_ids = db.query(CatalogAccess.catalog_id).filter(*shared_filters)

    query_filters = [
        Catalog.owner_workspace_id == workspace_id,
        Catalog.id.in_(shared_ids),
    ]

    if user_id:
        shared_ws_ids = db.query(WorkspaceShare.workspace_id).filter(
            WorkspaceShare.user_id == user_id,
            WorkspaceShare.status == "approved",
        )
        query_filters.append(Catalog.owner_workspace_id.in_(shared_ws_ids))

    catalogs = (
        db.query(Catalog)
        .filter(
            or_(*query_filters),
            Catalog.deleted_at.is_(None),
        )
        .order_by(Catalog.created_at)
        .all()
    )

    seen_cat_ids: set[Any] = set()
    result: list[dict[str, Any]] = []
    for c in catalogs:
        if c.id in seen_cat_ids:
            continue
        seen_cat_ids.add(c.id)
        schemas_list: list[dict[str, Any]] = []
        _tier_order = {"bronze": 1, "silver": 2, "gold": 3}
        sorted_schemas = sorted(
            c.schemas,
            key=lambda s: (
                _tier_order.get((s.tier or s.slug or "").lower(), 99),
                (s.name or s.slug or "").lower(),
            ),
        )
        for s in sorted_schemas:
            tables_list: list[dict[str, Any]] = []
            for t in s.tables:
                tables_list.append(
                    {
                        "id": str(t.id),
                        "name": t.name,
                        "slug": t.slug,
                        "description": t.description,
                        "s3_path_pattern": t.s3_path_pattern
                        or f"s3://{MINIO_BUCKET}/raw/{t.slug}/**/*.parquet",
                        "column_defs": t.column_defs or [],
                        "vector_index": t.vector_index or {},
                        "format": getattr(t, "format", None) or "parquet",
                        "iceberg_metadata_location": getattr(t, "iceberg_metadata_location", None),
                        "iceberg_snapshot_id": getattr(t, "iceberg_snapshot_id", None),
                    }
                )
            schemas_list.append(
                {
                    "id": str(s.id),
                    "name": s.name,
                    "slug": s.slug,
                    "tier": s.tier,
                    "description": s.description,
                    "tables": tables_list,
                }
            )
        owner_ws = getattr(c, "owner_workspace", None)
        owner_ws_slug = getattr(owner_ws, "slug", None) if owner_ws else None
        ontology_payload: dict[str, Any] | None = None
        try:
            from ontology import service as _ont_service

            payload = _ont_service.build_catalog_ontology_payload(db, c)
            has_sem = bool(
                payload.get("terms")
                or payload.get("relationships")
                or payload.get("metrics")
                or any(
                    t.get("grain")
                    or t.get("deprecated")
                    or t.get("business_rules")
                    or t.get("columns")
                    for t in (payload.get("tables") or [])
                )
            )
            if has_sem:
                ontology_payload = payload
        except Exception:
            ontology_payload = None
        cat_dict: dict[str, Any] = {
            "id": str(c.id),
            "name": c.name,
            "slug": c.slug,
            "description": c.description,
            "is_default": getattr(c, "is_default", False),
            "owner_workspace_id": str(
                getattr(c, "owner_workspace_id", None) or getattr(c, "workspace_id", "")
            ),
            "owner_workspace_slug": owner_ws_slug if isinstance(owner_ws_slug, str) else None,
            "schemas": schemas_list,
        }
        if ontology_payload is not None:
            cat_dict["ontology"] = ontology_payload
        result.append(cat_dict)
    return result


def resolve_user_ai_scope(
    db: Session,
    user: Any,
    workspace_slug: str | None = None,
    catalog_filter: str | None = None,
    schema_filter: str | None = None,
    table_filter: str | None = None,
) -> dict[str, Any]:
    """Resolve authorized workspaces, catalogs, and S3 vector patterns for a user."""
    from auth import get_user_accessible_workspaces, is_effective_superadmin
    from fastapi import HTTPException
    from models import Catalog, Workspace

    is_super = is_effective_superadmin(user)
    accessible_workspaces = get_user_accessible_workspaces(db, user)
    accessible_ws_ids = {str(w.id) for w in accessible_workspaces}

    if workspace_slug and workspace_slug.strip():
        clean_slug = workspace_slug.strip()
        ws = (
            db.query(Workspace)
            .filter(Workspace.slug == clean_slug, Workspace.status == "active")
            .first()
        )
        if not ws:
            try:
                import uuid as _uuid

                ws_uuid = _uuid.UUID(clean_slug)
                ws = (
                    db.query(Workspace)
                    .filter(Workspace.id == ws_uuid, Workspace.status == "active")
                    .first()
                )
            except (ValueError, TypeError):
                ws = None
        if not ws:
            raise HTTPException(404, f"Workspace '{clean_slug}' not found")
        if str(ws.id) not in accessible_ws_ids:
            raise HTTPException(
                403, f"Forbidden: You do not have permission to access workspace '{ws.slug}'."
            )
        target_workspaces = [ws]
        primary_ws = ws
    else:
        if not accessible_workspaces:
            raise HTTPException(
                403, "Forbidden: User does not have access to any active workspaces."
            )
        target_workspaces = accessible_workspaces
        primary_ws = next(
            (w for w in accessible_workspaces if w.slug == "default"),
            accessible_workspaces[0],
        )

    all_catalogs: list[dict[str, Any]] = []
    seen_cat_ids: set[str] = set()
    for w in target_workspaces:
        ws_cats = get_workspace_catalogs_from_db(
            db,
            w.id,
            user_id=None if is_super else user.id,
        )
        for cat in ws_cats:
            cid = str(cat.get("id", ""))
            if cid and cid not in seen_cat_ids:
                seen_cat_ids.add(cid)
                if not cat.get("owner_workspace_slug"):
                    cat["owner_workspace_slug"] = w.slug
                all_catalogs.append(cat)

    if catalog_filter and catalog_filter.strip():
        cf = catalog_filter.strip().lower()
        filtered_cats = [
            c
            for c in all_catalogs
            if (c.get("slug") or "").lower() == cf
            or (c.get("name") or "").lower() == cf
            or str(c.get("id") or "").lower() == cf
        ]
        if not filtered_cats:
            exists_in_db = (
                db.query(Catalog)
                .filter(
                    Catalog.deleted_at.is_(None),
                    (Catalog.slug == catalog_filter.strip())
                    | (Catalog.name == catalog_filter.strip()),
                )
                .first()
            )
            if exists_in_db:
                raise HTTPException(
                    403,
                    f"Forbidden: You do not have permission to access catalog '{catalog_filter.strip()}'.",
                )
        all_catalogs = filtered_cats

    sf = schema_filter.strip().lower() if schema_filter and schema_filter.strip() else None
    tf = table_filter.strip().lower() if table_filter and table_filter.strip() else None
    has_granular_filter = bool((catalog_filter and catalog_filter.strip()) or sf or tf)

    allowed_patterns: list[str] = []
    if not has_granular_filter:
        for w in target_workspaces:
            pat = (
                f"s3://{MINIO_BUCKET}/workspaces/{_safe_identifier(w.slug)}/embeddings/**/*.parquet"
            )
            if pat not in allowed_patterns:
                allowed_patterns.append(pat)

    for cat in all_catalogs:
        for sch in cat.get("schemas") or []:
            sch_slug = (sch.get("slug") or sch.get("name") or "").lower()
            sch_name = (sch.get("name") or "").lower()
            if sf and sf not in (sch_slug, sch_name):
                continue
            for tbl in sch.get("tables") or []:
                tbl_slug = (tbl.get("slug") or tbl.get("name") or "").lower()
                tbl_name = (tbl.get("name") or "").lower()
                if tf and tf not in (tbl_slug, tbl_name):
                    continue
                vec_cfg = tbl.get("vector_index") or {}
                if isinstance(vec_cfg, dict):
                    vpath = (vec_cfg.get("s3_vector_path") or "").strip()
                    if vpath and vpath not in allowed_patterns:
                        allowed_patterns.append(vpath)

    return {
        "is_superadmin": is_super,
        "primary_workspace": primary_ws,
        "target_workspaces": target_workspaces,
        "catalogs": all_catalogs,
        "allowed_patterns": allowed_patterns,
    }


def _prune_ontology_for_question(
    ont: dict[str, Any],
    question: str,
    max_tables: int = 20,
) -> dict[str, Any]:
    """When a catalog has >25 tables, retain top-K tables/terms/metrics most relevant to `question`."""
    tables = list(ont.get("tables") or [])
    if len(tables) <= 25 or not (question or "").strip():
        return ont

    from ontology.service import _lexical_score

    scored_tables = sorted(
        tables,
        key=lambda t: (
            _lexical_score(
                question,
                f"{t.get('schema_slug', '')}.{t.get('table_slug', '')}",
                t.get("description") or "",
                t.get("grain") or "",
                " ".join(t.get("business_rules") or []),
                " ".join(c.get("column_name", "") for c in (t.get("columns") or [])),
            )
            + (0.15 if t.get("certification_status") == "certified" else 0.0)
            - (0.2 if t.get("deprecated") else 0.0)
        ),
        reverse=True,
    )
    kept_tables = scored_tables[:max_tables]
    kept_fq = {f"{t.get('schema_slug', '')}.{t.get('table_slug', '')}" for t in kept_tables}
    kept_rels = [
        r
        for r in (ont.get("relationships") or [])
        if r.get("left_table") in kept_fq or r.get("right_table") in kept_fq
    ]
    return {
        **ont,
        "tables": kept_tables,
        "relationships": kept_rels,
    }


def build_schema_prompt_context(
    catalogs: list[dict[str, Any]] | None = None,
    *,
    question: str | None = None,
) -> str:
    """Build a comprehensive schema + certified ontology context string for Text-to-SQL and Genie."""
    lines: list[str] = ["### Workspace Catalog Tables"]
    has_catalog_tables = False
    ontology_sections: list[str] = []

    if catalogs:
        from ontology import ossie as _ont_ossie

        for cat in catalogs:
            cat_slug = cat.get("slug") or cat.get("name") or "default"
            ont = cat.get("ontology")
            if isinstance(ont, dict):
                pruned = _prune_ontology_for_question(ont, question or "")
                toon_block = _ont_ossie.export_ontology_toon(pruned, max_distinct_values=12)
                if toon_block.strip():
                    ontology_sections.append(toon_block)
            for schema in cat.get("schemas") or []:
                schema_slug = schema.get("slug") or schema.get("name") or "bronze"
                for table in schema.get("tables") or []:
                    has_catalog_tables = True
                    t_slug = table.get("slug") or table.get("name")
                    s3_path = (
                        table.get("s3_path_pattern")
                        or f"s3://{MINIO_BUCKET}/raw/{t_slug}/**/*.parquet"
                    )
                    cols = table.get("column_defs") or []
                    col_str = (
                        ", ".join(
                            f"{c.get('name')} ({c.get('type', 'VARCHAR')})"
                            for c in cols
                            if isinstance(c, dict) and c.get("name")
                        )
                        if cols
                        else "schema-on-read"
                    )
                    desc = f" — {table.get('description')}" if table.get("description") else ""
                    # The views are created with _safe_identifier names (a slug like
                    # "tmdb-trending" becomes tmdb_trending), so that is what queries must use.
                    view = f"{_safe_identifier(schema_slug)}.{_safe_identifier(t_slug or '')}"
                    if is_iceberg(table):
                        lines.append(
                            f"- `{cat_slug}.{schema_slug}.{t_slug}` (Iceberg table; View: `{view}`, "
                            f"time travel: `{view} FOR SYSTEM_VERSION AS OF <snapshot_id>`){desc}\n"
                            f"  Columns: {col_str}"
                        )
                        continue
                    lines.append(
                        f"- `{cat_slug}.{schema_slug}.{t_slug}` (View: `{view}` or `read_parquet('{s3_path}')`){desc}\n"
                        f"  Columns: {col_str}"
                    )

    if not has_catalog_tables:
        lines.append("- (No custom tables registered in this workspace catalog yet)")

    if ontology_sections:
        lines.append(
            "\n### Certified Catalog Ontology (TOON — Prefer Certified Tables, Metrics & Verified Joins)"
        )
        lines.append(
            "IMPORTANT: Follow certified `metrics` (including `required_filters`), avoid `deprecated` tables "
            "(use `use_instead`), use exact profiled `values` in WHERE filters, and pre-aggregate the N-side "
            "of `1:N` / `M:N` joins in a CTE before summing columns from the 1-side."
        )
        for block in ontology_sections:
            lines.append(f"```toon\n{block}\n```")

    lines.append("\n### Built-in DuckDB SQL AI Functions")
    for fn in SQL_AI_FUNCTIONS:
        lines.append(f"- `{fn['signature']}`: {fn['description']}\n  Example: `{fn['example']}`")

    return "\n".join(lines)


def is_read_only_sql(sql: str) -> tuple[bool, str | None]:
    """Validate that a SQL query is read-only (SELECT, WITH, DESCRIBE, SUMMARIZE, SHOW, EXPLAIN, VALUES)."""
    cleaned = re.sub(r"--.*?$", "", sql, flags=re.MULTILINE)
    cleaned = re.sub(r"/\*.*?\*/", "", cleaned, flags=re.DOTALL).strip()
    if not cleaned:
        return False, "SQL query cannot be empty."

    # 1. AST parsing via sqlglot for accurate statement count and write-node detection
    try:
        parsed_stmts = [s for s in sqlglot.parse(cleaned, read="duckdb") if s is not None]
        if len(parsed_stmts) > 1:
            return False, "Only a single read-only SQL statement is permitted."
        if len(parsed_stmts) == 0:
            return False, "SQL query cannot be empty."

        ast = parsed_stmts[0]
        # Inspect for any write / modification AST nodes (including within CTEs)
        has_write = any(
            isinstance(
                node,
                exp.Insert | exp.Delete | exp.Update | exp.Create | exp.Drop | exp.Copy | exp.Alter,
            )
            for node in ast.walk()
        )
        if has_write:
            return (
                False,
                "Only read-only queries (SELECT, WITH, DESCRIBE, SUMMARIZE, SHOW, EXPLAIN, VALUES) are allowed.",
            )
    except Exception:
        # Fallback to semicolon-based splitting if AST parsing fails
        statements = [s.strip() for s in cleaned.split(";") if s.strip()]
        if len(statements) > 1:
            return False, "Only a single read-only SQL statement is permitted."

    # 2. Validate against forbidden verbs regex
    if _FORBIDDEN_SQL_RE.match(cleaned):
        return (
            False,
            "Only read-only queries (SELECT, WITH, DESCRIBE, SUMMARIZE, SHOW, EXPLAIN, VALUES) are allowed.",
        )

    # 3. Require query to start with read-only statement keyword
    if not re.match(
        r"^\s*\(?\s*(SELECT|WITH|DESCRIBE|SUMMARIZE|SHOW|EXPLAIN|VALUES)\b",
        cleaned,
        re.IGNORECASE,
    ):
        return (
            False,
            "Query must begin with SELECT, WITH, DESCRIBE, SUMMARIZE, SHOW, EXPLAIN, or VALUES.",
        )

    return True, None


def _serialize_cell(val: Any) -> Any:
    if val is None or isinstance(val, int | float | str | bool):
        return val
    from decimal import Decimal

    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, list | tuple):
        return [_serialize_cell(v) for v in val]
    if isinstance(val, dict):
        return {str(k): _serialize_cell(v) for k, v in val.items()}
    return str(val)


def execute_sql_query(
    sql: str,
    catalogs: list[dict[str, Any]] | None = None,
    read_only: bool = True,
    max_ai_rows: int = AI_MAX_ROWS_PER_QUERY,
    api_key: str | None = None,
    workspace_slug: str | None = None,
    is_superadmin: bool = False,
) -> dict[str, Any]:
    """Execute a DuckDB SQL query with registered workspace Catalog views and SQL AI UDFs."""
    try:
        # Iceberg time travel clauses become references to snapshot-pinned views
        sql, time_travel_views = rewrite_time_travel(sql, catalogs)
    except ValueError as exc:
        return {
            "ok": False,
            "columns": [],
            "rows": [],
            "row_count": 0,
            "execution_ms": 0.0,
            "ai_calls_made": 0,
            "registered_views": [],
            "error": str(exc),
        }

    if read_only:
        allowed, reason = is_read_only_sql(sql)
        if not allowed:
            return {
                "ok": False,
                "columns": [],
                "rows": [],
                "row_count": 0,
                "execution_ms": 0.0,
                "ai_calls_made": 0,
                "registered_views": [],
                "error": reason,
            }

    if not is_superadmin:
        allowed, reason = validate_sql_s3_paths(
            sql=sql,
            workspace_slug=workspace_slug or "default",
            catalogs=catalogs,
            is_superadmin=is_superadmin,
            bucket=MINIO_BUCKET,
        )
        if not allowed:
            return {
                "ok": False,
                "columns": [],
                "rows": [],
                "row_count": 0,
                "execution_ms": 0.0,
                "ai_calls_made": 0,
                "registered_views": [],
                "error": reason,
                "error_code": 403,
            }

    ai_state = {"rows_processed": 0, "ai_calls": 0}
    start_ts = time.perf_counter()
    con = None
    from ontology import guardrails as _ont_guardrails

    schema_index = _ont_guardrails.build_schema_index(catalogs)
    non_blocking_warnings: list[dict[str, Any]] = []
    if schema_index.get("tables"):
        val_info = _ont_guardrails.validate_sql_against_catalog(sql, schema_index)
        non_blocking_warnings.extend(val_info.get("warnings") or [])
        non_blocking_warnings.extend(_ont_guardrails.detect_join_fanout(sql, schema_index))

    try:
        con = create_duckdb_connection(
            load_vss=False,
            register_ai=True,
            api_key=api_key,
            max_ai_rows=max_ai_rows,
            ai_state=ai_state,
        )
        registered_views = register_catalog_views(con, catalogs)
        apply_time_travel_views(con, time_travel_views)
        rel = con.execute(sql)
        columns = [desc[0] for desc in (rel.description or [])]
        raw_rows = rel.fetchall()
        rows = [[_serialize_cell(cell) for cell in r] for r in raw_rows]
        elapsed_ms = round((time.perf_counter() - start_ts) * 1000.0, 2)
        filter_hints: list[dict[str, Any]] = []
        if len(rows) == 0 and schema_index.get("tables"):
            filter_hints = _ont_guardrails.probe_empty_result_filters(sql, schema_index)
        return {
            "ok": True,
            "columns": columns,
            "rows": rows,
            "row_count": len(rows),
            "execution_ms": elapsed_ms,
            "ai_calls_made": ai_state.get("ai_calls", 0),
            "registered_views": registered_views,
            "warnings": non_blocking_warnings,
            "filter_hints": filter_hints,
            "suggestions": [],
            "error": None,
        }
    except Exception as exc:
        elapsed_ms = round((time.perf_counter() - start_ts) * 1000.0, 2)
        err_text = str(exc)
        suggestions = (
            _ont_guardrails.suggest_for_duckdb_error(err_text, sql, schema_index)
            if schema_index.get("tables")
            else []
        )
        if suggestions:
            err_text = f"{err_text} | Suggestions: {'; '.join(suggestions)}"
        return {
            "ok": False,
            "columns": [],
            "rows": [],
            "row_count": 0,
            "execution_ms": elapsed_ms,
            "ai_calls_made": ai_state.get("ai_calls", 0),
            "registered_views": [],
            "warnings": non_blocking_warnings,
            "filter_hints": [],
            "suggestions": suggestions,
            "error": err_text,
        }
    finally:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass


def _parse_json_response(raw_text: str) -> dict[str, Any]:
    cleaned = _strip_code_fences(raw_text)
    try:
        data = json.loads(cleaned)
        if isinstance(data, dict):
            return data
    except Exception:
        match = re.search(r"\{.*\}", cleaned, re.DOTALL)
        if match:
            try:
                data = json.loads(match.group(0))
                if isinstance(data, dict):
                    return data
            except Exception:
                pass
    return {}


def generate_sql_from_prompt(
    prompt: str,
    catalogs: list[dict[str, Any]] | None = None,
    current_sql: str | None = None,
    model: str | None = None,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Generate executable DuckDB SQL from natural language using workspace Catalog schemas."""
    effective_key = _resolve_api_key(api_key)
    if not effective_key:
        return {"ok": False, "error": GEMINI_KEY_NOT_CONFIGURED_MSG}

    schema_ctx = build_schema_prompt_context(catalogs)
    current_ctx = f"\nCurrent SQL in editor:\n```sql\n{current_sql}\n```\n" if current_sql else ""

    full_prompt = (
        "You are an expert DuckDB SQL assistant for the Lake of Tears datalakehouse.\n"
        "Convert the user's natural language request into a clean, executable DuckDB SQL query.\n"
        "Prefer `read_parquet('s3://...')` paths unless a registered catalog view explicitly exists.\n"
        "When the user asks for sentiment analysis, summarization, classification, or extraction across rows, "
        "use the built-in DuckDB AI functions (`ai_query`, `ai_summarize`, `ai_classify`, `ai_extract`) and include a reasonable LIMIT (e.g. LIMIT 20).\n\n"
        f"{schema_ctx}\n"
        f"{current_ctx}\n"
        f"User Request: {prompt}\n\n"
        "Respond ONLY with a valid JSON object matching this exact schema:\n"
        '{"sql": "SELECT ...", "explanation": "Brief 1-2 sentence explanation", '
        '"tables_used": ["stripe_charges"], "ai_functions_used": ["ai_query"]}'
    )

    try:
        raw = _call_gemini_text(full_prompt, model=model, api_key=effective_key)
        parsed = _parse_json_response(raw)
        sql = _strip_code_fences(str(parsed.get("sql") or raw)).strip()
        explanation = str(
            parsed.get("explanation") or "Generated DuckDB SQL query from workspace schema."
        )
        tables_used = [str(t) for t in (parsed.get("tables_used") or []) if t]
        ai_fns = [str(f) for f in (parsed.get("ai_functions_used") or []) if f]
        if not ai_fns:
            for fn in ("ai_query", "ai_summarize", "ai_classify", "ai_extract"):
                if fn in sql:
                    ai_fns.append(fn)
        return {
            "ok": True,
            "sql": sql,
            "explanation": explanation,
            "tables_used": tables_used,
            "ai_functions_used": ai_fns,
            "error": None,
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def fix_sql_query(
    sql: str,
    error_message: str,
    catalogs: list[dict[str, Any]] | None = None,
    model: str | None = None,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Diagnose and fix a failing DuckDB SQL query using the error message and Catalog schemas."""
    effective_key = _resolve_api_key(api_key)
    if not effective_key:
        return {"ok": False, "error": GEMINI_KEY_NOT_CONFIGURED_MSG}

    schema_ctx = build_schema_prompt_context(catalogs)
    full_prompt = (
        "You are an expert DuckDB SQL debugger for the Lake of Tears datalakehouse.\n"
        "Fix the broken SQL query below based on the DuckDB error message and available workspace schema.\n\n"
        f"{schema_ctx}\n\n"
        f"Broken SQL:\n```sql\n{sql}\n```\n\n"
        f"DuckDB Error:\n{error_message}\n\n"
        "Respond ONLY with a valid JSON object matching this exact schema:\n"
        '{"fixed_sql": "SELECT ...", "explanation": "What caused the error and how it was fixed"}'
    )

    try:
        raw = _call_gemini_text(full_prompt, model=model, api_key=effective_key)
        parsed = _parse_json_response(raw)
        fixed_sql = _strip_code_fences(str(parsed.get("fixed_sql") or raw)).strip()
        explanation = str(
            parsed.get("explanation") or "Corrected syntax and column references for DuckDB."
        )
        return {
            "ok": True,
            "fixed_sql": fixed_sql,
            "explanation": explanation,
            "error": None,
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def explain_sql_query(
    sql: str,
    catalogs: list[dict[str, Any]] | None = None,
    model: str | None = None,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Explain a DuckDB SQL query step-by-step."""
    effective_key = _resolve_api_key(api_key)
    if not effective_key:
        return {"ok": False, "error": GEMINI_KEY_NOT_CONFIGURED_MSG}

    schema_ctx = build_schema_prompt_context(catalogs)
    full_prompt = (
        "You are an expert data analyst explaining a DuckDB SQL query in Lake of Tears.\n"
        "Break down what the query does clearly and concisely.\n\n"
        f"{schema_ctx}\n\n"
        f"SQL Query:\n```sql\n{sql}\n```\n\n"
        "Respond ONLY with a valid JSON object matching this exact schema:\n"
        '{"summary": "High-level 1-2 sentence overview", '
        '"steps": ["Step 1...", "Step 2..."], '
        '"tables_referenced": ["stripe_charges"], '
        '"ai_functions_used": ["ai_query"]}'
    )

    try:
        raw = _call_gemini_text(full_prompt, model=model, api_key=effective_key)
        parsed = _parse_json_response(raw)
        summary = str(parsed.get("summary") or raw)
        steps = [str(s) for s in (parsed.get("steps") or []) if s]
        tables_ref = [str(t) for t in (parsed.get("tables_referenced") or []) if t]
        ai_fns = [str(f) for f in (parsed.get("ai_functions_used") or []) if f]
        if not ai_fns:
            for fn in ("ai_query", "ai_summarize", "ai_classify", "ai_extract"):
                if fn in sql:
                    ai_fns.append(fn)
        return {
            "ok": True,
            "summary": summary,
            "steps": steps,
            "tables_referenced": tables_ref,
            "ai_functions_used": ai_fns,
            "error": None,
        }
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def _heuristic_table_from_prompt(
    prompt: str,
    catalog: str | None = None,
    schema: str | None = None,
) -> dict[str, Any]:
    """Fallback deterministic table & column inference when LLM key is unavailable or fails."""
    try:
        from pipeline.shared.toon_catalog import table_to_toon, toon_to_sql_ddl
    except ImportError:
        from toon_catalog import table_to_toon, toon_to_sql_ddl

    cat_slug = (catalog or "main").strip().lower()
    sch_slug = (schema or "bronze").strip().lower()

    # Detect table name candidate
    clean_prompt = prompt.strip()
    tbl_name = "dataset"
    before_table = re.search(
        r"\b([a-zA-Z0-9_]+(?:\s+[a-zA-Z0-9_]+)?)\s+table\b", clean_prompt, re.I
    )
    if before_table:
        cand = before_table.group(1).lower().strip()
        cand = re.sub(r"^(?:a|an|the|new|silver|gold|bronze)\s+", "", cand).strip()
        if cand:
            tbl_name = cand
    else:
        after_verb = re.search(
            r"\b(?:create|table|for|dataset)\s+(?:a|an|the|new|silver|gold|bronze\s+)?([a-zA-Z0-9_]+)\b",
            clean_prompt,
            re.I,
        )
        if after_verb:
            cand = after_verb.group(1).lower().strip()
            if cand not in (
                "a",
                "an",
                "the",
                "new",
                "table",
                "dataset",
                "silver",
                "gold",
                "bronze",
            ):
                tbl_name = cand
        else:
            first_word = re.findall(r"\b[a-zA-Z0-9_]{3,}\b", clean_prompt)
            if first_word:
                tbl_name = first_word[0].lower()

    slug = re.sub(r"[^\w\s-]", "", tbl_name).strip().lower()
    slug = re.sub(r"[-\s]+", "_", slug) or "table"
    display_name = slug.replace("_", " ").title()

    # Detect column candidates from prompt
    raw_col_candidates: list[str] = []
    if "with" in clean_prompt.lower():
        after_with = clean_prompt.lower().split("with", 1)[1]
        for part in re.split(r"[,;]+|\band\b", after_with):
            p = part.strip()
            if p:
                raw_col_candidates.append(p)

    cols: list[dict[str, Any]] = []
    if raw_col_candidates:
        for idx, item in enumerate(raw_col_candidates):
            words = item.split()
            if not words:
                continue
            col_name = re.sub(r"[^\w-]", "", words[0]).strip().lower()
            if not col_name or col_name in ("a", "an", "the", "some", "and"):
                continue

            # Inferred type
            item_lower = item.lower()
            if "json" in item_lower or "metadata" in item_lower or "payload" in item_lower:
                c_type = "JSON"
            elif any(
                w in col_name for w in ("amount", "price", "rate", "cost", "total", "pct", "score")
            ):
                c_type = "DOUBLE"
            elif any(w in col_name for w in ("count", "qty", "quantity", "num", "idx", "index")):
                c_type = "BIGINT"
            elif any(w in col_name for w in ("date", "time", "at", "timestamp")):
                c_type = "TIMESTAMP"
            elif col_name.startswith("is_") or col_name.startswith("has_"):
                c_type = "BOOLEAN"
            else:
                c_type = "VARCHAR"

            nullable = not (col_name.endswith("_id") or col_name == "id" or idx == 0)
            cols.append(
                {
                    "name": col_name,
                    "type": c_type,
                    "description": f"{col_name.replace('_', ' ').title()} attribute",
                    "nullable": nullable,
                }
            )

    if not cols:
        cols = [
            {
                "name": f"{slug}_id",
                "type": "VARCHAR",
                "description": f"Unique {display_name} identifier",
                "nullable": False,
            },
            {
                "name": "name",
                "type": "VARCHAR",
                "description": f"{display_name} name or label",
                "nullable": True,
            },
            {
                "name": "status",
                "type": "VARCHAR",
                "description": "Operational lifecycle status",
                "nullable": True,
            },
            {
                "name": "created_at",
                "type": "TIMESTAMP",
                "description": "Record ingestion timestamp",
                "nullable": True,
            },
        ]

    spec = {
        "table": slug,
        "name": display_name,
        "catalog": cat_slug,
        "schema": sch_slug,
        "description": f"Managed {sch_slug} table for {display_name} data.",
        "columns": cols,
    }

    toon_str = table_to_toon(spec, catalog_name=cat_slug, schema_name=sch_slug)
    ddl_str = toon_to_sql_ddl(spec)

    return {
        "ok": True,
        "toon": toon_str,
        "table_name": slug,
        "display_name": display_name,
        "description": spec["description"],
        "columns": cols,
        "sql_ddl": ddl_str,
        "error": None,
    }


def generate_table_from_prompt(
    prompt: str,
    catalog: str | None = None,
    schema: str | None = None,
    model: str | None = None,
    api_key: str | None = None,
) -> dict[str, Any]:
    """Generate structured TOON table definition and DDL from a natural language prompt."""
    try:
        from pipeline.shared.toon_catalog import (
            table_to_toon,
            toon_to_sql_ddl,
            toon_to_table_spec,
        )
    except ImportError:
        from toon_catalog import table_to_toon, toon_to_sql_ddl, toon_to_table_spec

    cat_slug = (catalog or "main").strip().lower()
    sch_slug = (schema or "bronze").strip().lower()
    effective_key = _resolve_api_key(api_key)

    if effective_key:
        system_prompt = (
            "You are an expert Lakehouse Data Architect for Lake of Tears.\n"
            "Convert the user's natural language request into a valid TOON (Token-Oriented Object Notation) table specification.\n"
            "Follow this exact TOON specification format:\n\n"
            "table: <table_slug>\n"
            "name: <Human Readable Table Name>\n"
            f"catalog: {cat_slug}\n"
            f"schema: {sch_slug}\n"
            "description: <Comprehensive 1-2 sentence semantic business description of the table>\n"
            "columns[N]{name,type,description,nullable}:\n"
            "  col1,type1,description1,false\n"
            "  col2,type2,description2,true\n\n"
            "Guidelines:\n"
            "- Types should be standard SQL types: VARCHAR, BIGINT, INTEGER, DOUBLE, BOOLEAN, TIMESTAMP, DATE, JSON.\n"
            "- Primary/surrogate keys must be nullable: false.\n"
            "- Generate meaningful descriptions for every column.\n"
            "- Output ONLY valid TOON text. Do not wrap in markdown or backticks."
        )

        try:
            full_prompt = f"{system_prompt}\n\nUser Request: {prompt}"
            raw = _call_gemini_text(full_prompt, model=model, api_key=effective_key)
            cleaned = _strip_code_fences(raw).strip()
            spec = toon_to_table_spec(cleaned)
            if spec.get("columns"):
                if not spec.get("catalog"):
                    spec["catalog"] = cat_slug
                if not spec.get("schema"):
                    spec["schema"] = sch_slug
                canonical_toon = table_to_toon(
                    spec, catalog_name=spec["catalog"], schema_name=spec["schema"]
                )
                sql_ddl = toon_to_sql_ddl(spec)
                return {
                    "ok": True,
                    "toon": canonical_toon,
                    "table_name": spec["table"],
                    "display_name": spec["name"],
                    "description": spec["description"],
                    "columns": spec["columns"],
                    "sql_ddl": sql_ddl,
                    "error": None,
                }
        except Exception as exc:
            logger.warning("LLM table-from-prompt call failed: %s", exc)

    return _heuristic_table_from_prompt(prompt, catalog=cat_slug, schema=sch_slug)


def generate_semantic_description(
    asset_type: str,
    name: str,
    catalog_name: str | None = None,
    schema_name: str | None = None,
    columns: list[dict[str, Any]] | None = None,
    model: str | None = None,
    api_key: str | None = None,
    sample_rows: list[dict[str, Any]] | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Generate business semantic descriptions and column comments for schemas or tables."""
    effective_key = _resolve_api_key(api_key)
    clean_name = name.strip()
    human_name = clean_name.replace("_", " ").title()

    if effective_key:
        col_ctx = ""
        if columns:
            col_ctx = "Columns: " + ", ".join(
                f"{c.get('name')} ({c.get('type')})" for c in columns if isinstance(c, dict)
            )

        sample_ctx = ""
        if sample_rows and isinstance(sample_rows, list):
            sample_ctx = "\nSample Data Rows (up to 3):\n" + json.dumps(
                sample_rows[:3], default=str
            )

        prompt = (
            f"You are a semantic metadata curator for Lake of Tears.\n"
            f"Generate a professional, concise business description (1-2 sentences) for {asset_type} '{clean_name}'.\n"
            f"Catalog: {catalog_name or 'main'}, Schema: {schema_name or 'default'}.\n"
            f"{col_ctx}\n"
            f"{sample_ctx}\n"
            "If this is a table with columns, also generate a concise 1-sentence comment for each column.\n"
            "Respond ONLY with a valid JSON object matching:\n"
            '{"description": "...", "column_descriptions": {"column_name": "comment", ...}}'
        )

        try:
            raw = _call_gemini_text(prompt, model=model, api_key=effective_key)
            parsed = _parse_json_response(raw)
            desc = str(
                parsed.get("description") or f"Semantic dataset for {human_name} operations."
            ).strip()
            col_descs = parsed.get("column_descriptions")
            if not isinstance(col_descs, dict):
                col_descs = {}
            return {
                "ok": True,
                "description": desc,
                "column_descriptions": {str(k): str(v) for k, v in col_descs.items()},
                "error": None,
            }
        except Exception as exc:
            logger.warning("LLM generate-description call failed: %s", exc)

    # Heuristic fallback
    col_dict: dict[str, str] = {}
    if columns:
        for c in columns:
            if isinstance(c, dict) and c.get("name"):
                c_name = c["name"]
                if c_name.endswith("_id") or c_name == "id":
                    col_dict[c_name] = (
                        f"Unique {c_name.replace('_id', '').replace('_', ' ').title()} identifier"
                    )
                elif any(w in c_name for w in ("date", "time", "at")):
                    col_dict[c_name] = f"Timestamp of the {c_name.replace('_', ' ')} event"
                elif any(w in c_name for w in ("amount", "price", "total", "cost")):
                    col_dict[c_name] = f"Calculated {c_name.replace('_', ' ')} value"
                elif c_name.startswith("is_") or c_name.startswith("has_"):
                    col_dict[c_name] = f"Flag indicating whether {c_name[3:].replace('_', ' ')}"
                else:
                    col_dict[c_name] = f"{c_name.replace('_', ' ').title()} attribute value"

    if asset_type == "schema":
        schema_desc = f"Curated collection of analytical datasets and tables for {human_name} domain operations."
    else:
        schema_desc = f"Managed lakehouse table storing verified {human_name} records."

    return {
        "ok": True,
        "description": schema_desc,
        "column_descriptions": col_dict,
        "error": None,
    }


def infer_chart_config(
    columns: list[str],
    rows: list[list[Any]],
    question: str = "",
) -> dict[str, Any]:
    """Infer an Apache ECharts visualization configuration from tabular query results."""
    if not columns or not rows:
        return {"type": "table", "title": "Query Results", "x_column": None, "y_columns": []}

    if len(rows) == 1 and len(columns) <= 3:
        numeric_cols = [
            col for idx, col in enumerate(columns) if isinstance(rows[0][idx], int | float)
        ]
        if numeric_cols:
            return {
                "type": "kpi",
                "title": question[:60] or "Key Metric",
                "x_column": columns[0],
                "y_columns": numeric_cols,
            }

    x_col = columns[0]
    numeric_cols = []
    for idx, col in enumerate(columns):
        if idx == 0 and len(columns) > 1:
            continue
        sample_vals = [r[idx] for r in rows[:10] if idx < len(r) and r[idx] is not None]
        if sample_vals and all(
            isinstance(v, int | float) and not isinstance(v, bool) for v in sample_vals
        ):
            numeric_cols.append(col)

    if not numeric_cols:
        return {
            "type": "table",
            "title": question[:60] or "Query Results",
            "x_column": x_col,
            "y_columns": [],
        }

    q_lower = question.lower()
    x_lower = x_col.lower()
    is_time = any(
        k in x_lower or k in q_lower
        for k in ("date", "day", "month", "year", "time", "week", "trend", "daily", "monthly")
    )
    if "pie" in q_lower or "share" in q_lower or "breakdown" in q_lower and len(rows) <= 8:
        chart_type = "pie"
    elif is_time:
        chart_type = "line"
    else:
        chart_type = "bar"

    return {
        "type": chart_type,
        "title": question[:60] or f"{', '.join(numeric_cols[:2])} by {x_col}",
        "x_column": x_col,
        "y_columns": numeric_cols[:3],
    }


def _parse_source_metadata(
    source_str: str,
    default_workspace_slug: str,
    catalog_lookup: dict[str, dict[str, str]],
) -> dict[str, str]:
    """Parse a vector chunk `source` string into structured catalog/schema/table metadata."""
    clean_src = (source_str or "").strip()
    lower_src = clean_src.lower()
    if lower_src in catalog_lookup:
        info = catalog_lookup[lower_src]
        return {
            "source": clean_src,
            "workspace_slug": info.get("workspace_slug") or default_workspace_slug,
            "catalog_slug": info.get("catalog_slug") or default_workspace_slug,
            "schema_slug": info.get("schema_slug") or "default",
            "table_slug": info.get("table_slug") or clean_src,
        }

    parts = [p.strip() for p in clean_src.split(".") if p.strip()]
    if len(parts) >= 3:
        cat_slug, sch_slug, tbl_slug = parts[0], parts[1], ".".join(parts[2:])
        match = catalog_lookup.get(f"{cat_slug}.{sch_slug}.{tbl_slug}".lower())
        ws_slug = (match or {}).get("workspace_slug") or cat_slug or default_workspace_slug
        return {
            "source": clean_src,
            "workspace_slug": ws_slug,
            "catalog_slug": cat_slug,
            "schema_slug": sch_slug,
            "table_slug": tbl_slug,
        }
    if len(parts) == 2:
        sch_slug, tbl_slug = parts[0], parts[1]
        match = catalog_lookup.get(f"{sch_slug}.{tbl_slug}".lower())
        ws_slug = (match or {}).get("workspace_slug") or default_workspace_slug
        cat_slug = (match or {}).get("catalog_slug") or default_workspace_slug
        return {
            "source": clean_src,
            "workspace_slug": ws_slug,
            "catalog_slug": cat_slug,
            "schema_slug": sch_slug,
            "table_slug": tbl_slug,
        }
    return {
        "source": clean_src,
        "workspace_slug": default_workspace_slug,
        "catalog_slug": default_workspace_slug,
        "schema_slug": "default",
        "table_slug": clean_src or "unknown",
    }


def retrieve_vector_chunks(
    query: str,
    api_key: str | None = None,
    workspace_slug: str = "default",
    catalogs: list[dict[str, Any]] | None = None,
    allowed_patterns: list[str] | None = None,
    catalog_slug: str | None = None,
    schema_slug: str | None = None,
    table_slug: str | None = None,
    top_k: int = 5,
    score_threshold: float | None = None,
    include_workspace_pattern: bool = True,
    _client: Any = None,
) -> dict[str, Any]:
    """Retrieve permission-scoped semantic vector chunks across authorized workspace/catalog Parquet indices."""
    effective_key = _resolve_api_key(api_key)
    if not effective_key:
        return {
            "ok": False,
            "query": query,
            "model": None,
            "dimension": None,
            "chunks": [],
            "snippets": [],
            "error": GEMINI_KEY_NOT_CONFIGURED_MSG,
        }
    try:
        client = _client if _client is not None else _client_for(effective_key)
        embed_resp = client.models.embed_content(
            contents=query, config={"task_type": "RETRIEVAL_QUERY"}
        )
        q_vec = embed_resp.embeddings[0].values
        embed_model = getattr(embed_resp, "model", None)
        embed_dim = getattr(embed_resp, "dimension", len(q_vec))

        clean_ws = _safe_identifier(workspace_slug) if workspace_slug else "default"
        cf = catalog_slug.strip().lower() if catalog_slug and catalog_slug.strip() else None
        sf = schema_slug.strip().lower() if schema_slug and schema_slug.strip() else None
        tf = table_slug.strip().lower() if table_slug and table_slug.strip() else None
        has_granular_filter = bool(cf or sf or tf)

        active_pattern = f"s3://{MINIO_BUCKET}/workspaces/{clean_ws}/embeddings/**/*.parquet"
        patterns: list[str] = (
            [active_pattern] if (include_workspace_pattern and not has_granular_filter) else []
        )

        catalog_lookup: dict[str, dict[str, str]] = {}
        if catalogs:
            for cat in catalogs:
                c_slug = str(cat.get("slug") or cat.get("name") or clean_ws)
                c_name = str(cat.get("name") or c_slug)
                c_ws = str(cat.get("owner_workspace_slug") or clean_ws)
                for sch in cat.get("schemas") or []:
                    s_slug = str(sch.get("slug") or sch.get("name") or "default")
                    s_name = str(sch.get("name") or s_slug)
                    for tbl in sch.get("tables") or []:
                        t_slug = str(tbl.get("slug") or tbl.get("name") or "")
                        t_name = str(tbl.get("name") or t_slug)
                        meta_entry = {
                            "workspace_slug": c_ws,
                            "catalog_slug": c_slug,
                            "schema_slug": s_slug,
                            "table_slug": t_slug,
                        }
                        catalog_lookup[f"{c_slug}.{s_slug}.{t_slug}".lower()] = meta_entry
                        catalog_lookup[f"{c_name}.{s_name}.{t_name}".lower()] = meta_entry
                        catalog_lookup[f"{s_slug}.{t_slug}".lower()] = meta_entry
                        if t_slug:
                            catalog_lookup[t_slug.lower()] = meta_entry

                        if cf and cf not in (c_slug.lower(), c_name.lower()):
                            continue
                        if sf and sf not in (s_slug.lower(), s_name.lower()):
                            continue
                        if tf and tf not in (t_slug.lower(), t_name.lower()):
                            continue

                        vec_cfg = tbl.get("vector_index") or {}
                        if isinstance(vec_cfg, dict):
                            vpath = (vec_cfg.get("s3_vector_path") or "").strip()
                            if vpath:
                                catalog_lookup[vpath.lower()] = meta_entry
                                if vpath not in patterns:
                                    patterns.append(vpath)

        if allowed_patterns:
            for pat in allowed_patterns:
                if pat and pat not in patterns:
                    patterns.append(pat)

        limit_k = max(1, min(int(top_k or 5), 50))
        sql_limit = (
            max(limit_k * 4, 50)
            if (has_granular_filter or score_threshold is not None)
            else limit_k
        )

        con = create_duckdb_connection(register_ai=False)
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
                params = (
                    [q_vec, target_pattern] + ([embed_model] if has_model else []) + [sql_limit]
                )
                rows = con.execute(vector_search_sql(embed_dim, has_model), params).fetchall()
        finally:
            con.close()

        chunks: list[dict[str, Any]] = []
        snippets: list[dict[str, Any]] = []
        for idx, r in enumerate(rows):
            src_str = str(r[0] or "")
            ingested_str = str(r[1] or "")
            content_str = str(r[2] or "")
            score_val = round(float(r[3]), 4)

            if score_threshold is not None and score_val < float(score_threshold):
                continue

            parsed_meta = _parse_source_metadata(src_str, clean_ws, catalog_lookup)
            if cf and parsed_meta["catalog_slug"].lower() != cf:
                continue
            if sf and parsed_meta["schema_slug"].lower() != sf:
                continue
            if tf and parsed_meta["table_slug"].lower() != tf:
                continue

            metadata = {
                "source": src_str,
                "workspace_slug": parsed_meta["workspace_slug"],
                "catalog_slug": parsed_meta["catalog_slug"],
                "schema_slug": parsed_meta["schema_slug"],
                "table_slug": parsed_meta["table_slug"],
                "ingested_at": ingested_str,
            }
            chunk_id = f"{src_str}:{idx}" if src_str else f"chunk:{idx}"
            chunks.append(
                {
                    "id": chunk_id,
                    "chunk_id": chunk_id,
                    "row_id": idx,
                    "text": content_str,
                    "page_content": content_str,
                    "summary": content_str,
                    "score": score_val,
                    "source": src_str,
                    "ingested_at": ingested_str,
                    "metadata": metadata,
                }
            )
            snippets.append(
                {
                    "source": src_str,
                    "ingested_at": ingested_str,
                    "summary": content_str,
                    "score": score_val,
                    "metadata": metadata,
                }
            )
            if len(chunks) >= limit_k:
                break

        return {
            "ok": True,
            "query": query,
            "model": embed_model,
            "dimension": embed_dim,
            "chunks": chunks,
            "snippets": snippets,
            "error": None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "query": query,
            "model": None,
            "dimension": None,
            "chunks": [],
            "snippets": [],
            "error": str(exc),
        }


def run_rag_search(
    question: str,
    api_key: str | None = None,
    workspace_slug: str = "default",
    catalogs: list[dict[str, Any]] | None = None,
    allowed_patterns: list[str] | None = None,
    top_k: int = 5,
    include_workspace_pattern: bool = True,
) -> dict[str, Any]:
    """Execute semantic vector search over active workspace (and shared catalog) embeddings and synthesize a grounded answer."""
    effective_key = _resolve_api_key(api_key)
    if not effective_key:
        return {"ok": False, "error": GEMINI_KEY_NOT_CONFIGURED_MSG, "snippets": []}
    try:
        client = _client_for(effective_key)
        clean_ws = _safe_identifier(workspace_slug) if workspace_slug else "default"
        retrieval = retrieve_vector_chunks(
            query=question,
            api_key=effective_key,
            workspace_slug=workspace_slug,
            catalogs=catalogs,
            allowed_patterns=allowed_patterns,
            top_k=top_k,
            include_workspace_pattern=include_workspace_pattern,
            _client=client,
        )
        if not retrieval.get("ok"):
            return {
                "ok": False,
                "error": retrieval.get("error") or "Vector retrieval failed",
                "snippets": [],
            }

        snippets = [
            {
                "source": s["source"],
                "ingested_at": s["ingested_at"],
                "summary": s["summary"],
                "score": s["score"],
            }
            for s in retrieval.get("snippets", [])
        ]
        if snippets:
            context_text = "\n\n".join(
                f"[{s['source']} @ {s['ingested_at']} (score={s['score']})]:\n{s['summary']}"
                for s in snippets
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
        return {"ok": True, "answer": (answer or "").strip(), "snippets": snippets}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "snippets": []}


run_vector_rag = run_rag_search


def run_genie_chat(
    question: str,
    mode: str = "genie",
    history: list[dict[str, Any]] | None = None,
    catalogs: list[dict[str, Any]] | None = None,
    model: str | None = None,
    api_key: str | None = None,
    cancel: Any = None,
    workspace_slug: str = "default",
    allowed_patterns: list[str] | None = None,
    is_superadmin: bool = False,
    progress_callback: Any = None,
    top_k: int = 5,
    include_workspace_pattern: bool = True,
) -> dict[str, Any]:
    """Execute the Databricks Genie-style conversational data analyst loop:
    Question -> Schema Discovery -> SQL Synthesis -> DuckDB Execution (with 1-step self-correction) ->
    Chart Inference + Grounded Narrative Insight.
    """

    def _is_cancelled() -> bool:
        if cancel is not None:
            if hasattr(cancel, "is_set") and cancel.is_set():
                return True
            if hasattr(cancel, "cancelled") and cancel.cancelled:
                return True
        return False

    def _cancelled_res() -> dict[str, Any]:
        return {"ok": False, "mode": mode, "cancelled": True, "error": "Request cancelled"}

    def _report(stage: str, label: str, status: str = "running", **extra: Any) -> None:
        if progress_callback is not None:
            try:
                progress_callback({"stage": stage, "label": label, "status": status, **extra})
            except Exception:
                pass

    if _is_cancelled():
        return _cancelled_res()

    effective_key = _resolve_api_key(api_key)
    if not effective_key:
        return {"ok": False, "mode": mode, "error": GEMINI_KEY_NOT_CONFIGURED_MSG}

    if mode == "rag":
        if _is_cancelled():
            return _cancelled_res()
        t0 = time.time()
        _report("rag_search", "Retrieving workspace semantic embeddings...", "running")
        rag_res = run_rag_search(
            question,
            api_key=effective_key,
            workspace_slug=workspace_slug,
            catalogs=catalogs,
            allowed_patterns=allowed_patterns,
            top_k=top_k,
            include_workspace_pattern=include_workspace_pattern,
        )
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
            "cancelled": False,
            "error": None,
        }

    # Build multi-turn conversation history context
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
    schema_ctx = build_schema_prompt_context(catalogs, question=question)
    table_count = sum(
        len(s.get("tables", [])) for c in (catalogs or []) for s in c.get("schemas", [])
    )
    cat_count = len(catalogs or [])
    schema_ms = int((time.time() - t_schema) * 1000)
    _report(
        "schema",
        f"Discovered {table_count} table(s) across {cat_count} catalog(s)",
        "done",
        duration_ms=schema_ms,
    )

    synth_prompt = (
        "You are the Lake of Tears Genie Data Analyst, an autonomous conversational SQL agent.\n"
        "Given the workspace catalog schema, certified ontology, conversation history, and the user's question, "
        "write a single read-only DuckDB SELECT query to answer the question.\n"
        "Rules:\n"
        "1. Only generate read-only SELECT / WITH queries (never DROP/INSERT/UPDATE/DELETE).\n"
        "2. Always include a LIMIT (e.g. LIMIT 50) unless aggregating to a small summary table.\n"
        "3. You may use DuckDB SQL AI functions (`ai_query`, `ai_summarize`, `ai_classify`, `ai_extract`) when appropriate.\n"
        "4. Prefer certified tables, metrics, required filters, and verified join paths from the ontology.\n\n"
        f"{schema_ctx}\n"
        f"{history_ctx}\n"
        f"User Question: {question}\n\n"
        "Respond ONLY with a valid JSON object matching this exact schema:\n"
        '{"sql": "SELECT ...", "tables_used": ["stripe_charges"], "reasoning": "Brief plan"}'
    )

    t_synth = time.time()
    _report("sql_gen", "Synthesizing DuckDB SQL query with AI...", "running")
    try:
        raw_plan = _call_gemini_text(synth_prompt, model=model, api_key=effective_key)
        parsed_plan = _parse_json_response(raw_plan)
        generated_sql = _strip_code_fences(str(parsed_plan.get("sql") or raw_plan)).strip()
        tables_used = [str(t) for t in (parsed_plan.get("tables_used") or []) if t]
        gen_ms = int((time.time() - t_synth) * 1000)
        _report(
            "sql_gen",
            "Generated DuckDB SQL",
            "done",
            duration_ms=gen_ms,
            sql=generated_sql,
        )
    except Exception as exc:
        _report("sql_gen", f"SQL synthesis failed: {exc}", "error")
        return {"ok": False, "mode": mode, "error": f"Failed to synthesize SQL: {exc}"}

    if _is_cancelled():
        return _cancelled_res()

    from ontology import guardrails as _ont_guardrails

    schema_index = _ont_guardrails.build_schema_index(catalogs)
    self_corrected = False
    initial_error: str | None = None
    repaired_once = False

    # Pre-execution deterministic guardrails: column/table typos & join-fanout (#628)
    if schema_index.get("tables"):
        pre_val = _ont_guardrails.validate_sql_against_catalog(generated_sql, schema_index)
        pre_fanout = _ont_guardrails.detect_join_fanout(generated_sql, schema_index)
        pre_reasons: list[str] = []
        if not pre_val["ok"]:
            pre_reasons.extend(e["hint"] for e in pre_val["errors"] if e.get("hint"))
        if pre_fanout:
            pre_reasons.extend(w["suggestion"] for w in pre_fanout if w.get("suggestion"))
        if pre_reasons:
            initial_error = " | ".join(pre_reasons)
            _report("sql_fix", f"Guardrail repair: {initial_error}", "running")
            fix_res = fix_sql_query(
                sql=generated_sql,
                error_message=initial_error,
                catalogs=catalogs,
                model=model,
                api_key=effective_key,
            )
            repaired_once = True
            if fix_res.get("ok") and fix_res.get("fixed_sql"):
                generated_sql = fix_res["fixed_sql"]
                self_corrected = True
                _report(
                    "sql_fix",
                    "Auto-repaired SQL via ontology guardrails",
                    "done",
                    sql=generated_sql,
                )

    # Execute generated SQL in DuckDB (read_only=True)
    t_exec = time.time()
    _report("sql_exec", "Executing query against DuckDB...", "running", sql=generated_sql)
    exec_res = execute_sql_query(
        generated_sql,
        catalogs=catalogs,
        read_only=True,
        api_key=effective_key,
        workspace_slug=workspace_slug,
        is_superadmin=is_superadmin,
    )
    exec_ms = int((time.time() - t_exec) * 1000)

    if _is_cancelled():
        return _cancelled_res()

    # Automatic 1-step self-correction if DuckDB execution failed
    if not exec_res["ok"] and exec_res.get("error"):
        initial_error = initial_error or exec_res["error"]
        _report("sql_exec", f"Execution error: {exec_res['error']}", "error", duration_ms=exec_ms)
        t_fix = time.time()
        _report("sql_fix", "Self-correcting SQL query...", "running")
        fix_res = fix_sql_query(
            sql=generated_sql,
            error_message=exec_res["error"] or "",
            catalogs=catalogs,
            model=model,
            api_key=effective_key,
        )
        if fix_res.get("ok") and fix_res.get("fixed_sql"):
            candidate_sql = fix_res["fixed_sql"]
            retry_res = execute_sql_query(
                candidate_sql,
                catalogs=catalogs,
                read_only=True,
                api_key=effective_key,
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
    elif (
        exec_res["ok"]
        and exec_res.get("row_count", 0) == 0
        and exec_res.get("filter_hints")
        and not repaired_once
    ):
        # Empty-result filter probe auto-repair (#628)
        hints_desc = "; ".join(
            f"Filter {h['table']}.{h['column']}='{h['requested_value']}' matched 0 rows; "
            f"actual values include {h['available_values'][:10]}"
            for h in exec_res["filter_hints"]
        )
        initial_error = initial_error or hints_desc
        _report("sql_fix", f"Repairing empty-result filter: {hints_desc}", "running")
        fix_res = fix_sql_query(
            sql=generated_sql,
            error_message=hints_desc,
            catalogs=catalogs,
            model=model,
            api_key=effective_key,
        )
        if fix_res.get("ok") and fix_res.get("fixed_sql"):
            candidate_sql = fix_res["fixed_sql"]
            retry_res = execute_sql_query(
                candidate_sql,
                catalogs=catalogs,
                read_only=True,
                api_key=effective_key,
                workspace_slug=workspace_slug,
                is_superadmin=is_superadmin,
            )
            if retry_res["ok"]:
                generated_sql = candidate_sql
                exec_res = retry_res
                self_corrected = True
                _report(
                    "sql_fix",
                    f"Auto-repaired filter query ({retry_res.get('row_count', 0)} rows)",
                    "done",
                    sql=candidate_sql,
                )
    else:
        _report(
            "sql_exec",
            f"DuckDB query executed ({exec_res.get('row_count', 0)} row{'s' if exec_res.get('row_count', 0) != 1 else ''})",
            "done",
            duration_ms=exec_ms,
        )

    if _is_cancelled():
        return _cancelled_res()

    snippets: list[dict[str, Any]] = []
    if mode == "hybrid" or not exec_res["ok"]:
        t_rag = time.time()
        _report("rag_context", "Retrieving semantic search context...", "running")
        rag_res = run_rag_search(
            question,
            api_key=effective_key,
            workspace_slug=workspace_slug,
            catalogs=catalogs,
            allowed_patterns=allowed_patterns,
            top_k=top_k,
            include_workspace_pattern=include_workspace_pattern,
        )
        if rag_res.get("ok"):
            snippets = rag_res.get("snippets", [])
            rag_ms = int((time.time() - t_rag) * 1000)
            _report(
                "rag_context",
                f"Retrieved {len(snippets)} semantic snippet(s)",
                "done",
                duration_ms=rag_ms,
            )
        else:
            _report("rag_context", "No semantic search context retrieved", "done")

    columns = exec_res.get("columns", [])
    rows = exec_res.get("rows", [])
    row_count = exec_res.get("row_count", 0)
    execution_ms = exec_res.get("execution_ms", 0.0)
    chart_config = infer_chart_config(columns, rows, question=question) if exec_res["ok"] else None

    # Synthesize grounded narrative insight from SQL results (and optional RAG snippets)
    sample_rows = rows[:20]
    if exec_res["ok"]:
        insight_prompt = (
            "You are the Lake of Tears Genie Data Analyst.\n"
            "Provide a clear, concise, data-driven answer to the user's question based on the executed DuckDB query results.\n"
            "Highlight key numbers, trends, or top items.\n\n"
            f"Question: {question}\n"
            f"Executed SQL:\n```sql\n{generated_sql}\n```\n"
            f"Columns: {columns}\n"
            f"Sample Rows ({row_count} total): {json.dumps(sample_rows, default=str)}\n"
        )
        if snippets:
            snippet_text = "\n".join(f"- [{s['source']}]: {s['summary']}" for s in snippets[:3])
            insight_prompt += f"\nAdditional Semantic Context:\n{snippet_text}\n"
    else:
        # If SQL failed even after self-correction, still provide a helpful explanation or RAG fallback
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

    if _is_cancelled():
        return _cancelled_res()

    t_insight = time.time()
    _report("insight", "Generating executive summary & insights...", "running")
    try:
        answer = _call_gemini_text(insight_prompt, model=model, api_key=effective_key)
        # Lightweight post-execution numeric grounding check (#628)
        if exec_res["ok"] and rows:
            grounded, mismatches = _ont_guardrails.check_narrative_number_grounding(answer, rows)
            if not grounded:
                try:
                    retry_prompt = (
                        insight_prompt
                        + f"\nIMPORTANT: Cite ONLY exact numbers from Sample Rows above (previous draft cited ungrounded numbers: {mismatches})."
                    )
                    answer = _call_gemini_text(retry_prompt, model=model, api_key=effective_key)
                except Exception:
                    answer = f"Query returned {row_count} row(s). Sample: {json.dumps(sample_rows[:5], default=str)}"
        insight_ms = int((time.time() - t_insight) * 1000)
        _report("insight", "Generated narrative insights", "done", duration_ms=insight_ms)
    except Exception as exc:
        answer = f"Query returned {row_count} rows. (Narrative synthesis error: {exc})"
        _report("insight", "Completed query with summary", "done")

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
        "warnings": exec_res.get("warnings") or [],
        "filter_hints": exec_res.get("filter_hints") or [],
        "error": None,
    }


def strip_catalog_qualifiers(sql: str, catalogs: list[dict[str, Any]] | None) -> str:
    """Drop a leading Lake catalog qualifier from three-part names (``catalog.schema.table``).

    Lake catalogs are not DuckDB databases: their schemas are created directly on the connection.
    ``"default".telemetry.events`` would otherwise fail with "Schema with name telemetry does not
    exist", so the catalog part is removed when it names a workspace catalog. The SQL is returned
    unchanged when nothing matches or it cannot be parsed.
    """
    if not sql or not catalogs:
        return sql
    names = {
        str(v).strip().lower() for cat in catalogs for v in (cat.get("name"), cat.get("slug")) if v
    }
    names -= {"memory", "system", "temp"}
    if not names or "." not in sql:
        return sql
    try:
        statements = sqlglot.parse(sql, read="duckdb")
    except Exception:
        return sql
    changed = False
    for stmt in statements:
        if stmt is None:
            continue
        for tbl in stmt.find_all(exp.Table):
            cat_part = tbl.args.get("catalog")
            if cat_part is not None and tbl.args.get("db") is not None:
                if str(cat_part.name).strip().lower() in names:
                    tbl.set("catalog", None)
                    changed = True
    if not changed:
        return sql
    try:
        return ";\n".join(s.sql(dialect="duckdb") for s in statements if s is not None)
    except Exception:
        return sql
