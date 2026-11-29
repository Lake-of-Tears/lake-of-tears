#!/usr/bin/env python3
"""Benchmark Iceberg compaction: what does merging small files buy a reader?

Creates a partitioned Iceberg table, appends many small batches (the "small files problem"),
measures scans, runs the platform's real compaction (the same internal endpoint the nightly
``iceberg_table_maintenance`` DAG calls), then measures again.

Measured before and after compaction:
  * data file count and total size,
  * full-scan and partition-pruned scan latency (median of ``--repeats``),
  * file opens per scan. Every open of a data, manifest or metadata file is at least one S3
    GET on MinIO/S3, so this is the request count a reader pays, measured at the FileIO layer.

Live run against a deployed Lake of Tears (needs a task/PAT token and the internal secret):

    LOT_BACKEND_URL=http://localhost LOT_TASK_TOKEN=lot_pat_... AUTH_SECRET_KEY=... \\
        python scripts/bench_iceberg_compaction.py --workspace dev --catalog main_lake \\
            --schema bronze --files 200 --out bench-report

``--files 20`` is the smoke size used by the test suite (tests/test_iceberg_compaction_bench.py).
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
import urllib.request
from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path
from typing import Any

PARTITIONS = 4  # distinct values of the `part` column, so every append writes PARTITIONS files


def _batch(start: int, rows: int):
    import pyarrow as pa

    ids = range(start, start + rows)
    return pa.table(
        {
            "id": pa.array(ids, pa.int64()),
            "part": pa.array([i % PARTITIONS for i in ids], pa.int32()),
            "val": [f"value_{i}" for i in ids],
        }
    )


def build_small_files_table(catalog: Any, ident: tuple[str, ...], files: int, rows_per_file: int):
    """Create the table and append until it holds about ``files`` small data files."""
    appends = max(1, files // PARTITIONS)
    rows_per_append = rows_per_file * PARTITIONS
    table = catalog.create_table(ident, schema=_batch(0, 1).schema)
    with table.update_spec() as spec:
        spec.add_identity("part")
    for i in range(appends):
        table.append(_batch(i * rows_per_append, rows_per_append))
    return table


@contextmanager
def count_file_opens(table: Any):
    """Count FileIO opens (data, manifest and metadata files) for the duration of the block."""
    counter = {"opens": 0}
    io = table.io
    original = io.new_input

    def counting(location: str):
        counter["opens"] += 1
        return original(location)

    io.new_input = counting
    try:
        yield counter
    finally:
        io.new_input = original


def _data_files(table: Any) -> tuple[int, int]:
    tasks = list(table.scan().plan_files())
    return len(tasks), sum(t.file.file_size_in_bytes for t in tasks)


def measure(table: Any, repeats: int = 5) -> dict[str, Any]:
    """Scan metrics for the table's current snapshot."""
    from pyiceberg.expressions import EqualTo

    table = table.refresh()
    files, size = _data_files(table)
    out: dict[str, Any] = {"data_files": files, "total_bytes": size}
    for label, row_filter in (("full_scan", None), ("pruned_scan", EqualTo("part", 1))):
        times: list[float] = []
        rows = 0
        with count_file_opens(table) as counter:
            for _ in range(repeats):
                scan = table.scan(row_filter=row_filter) if row_filter else table.scan()
                started = time.perf_counter()
                rows = scan.to_arrow().num_rows
                times.append((time.perf_counter() - started) * 1000)
        out[label] = {
            "rows": rows,
            "median_ms": round(statistics.median(times), 2),
            "file_opens_per_scan": counter["opens"] // repeats,
        }
    return out


def _improvement(before: float, after: float) -> float | None:
    return round((1 - after / before) * 100, 1) if before else None


def run_benchmark(
    catalog: Any,
    ident: tuple[str, ...],
    compact: Callable[[], dict[str, Any]],
    files: int = 200,
    rows_per_file: int = 1000,
    repeats: int = 5,
) -> dict[str, Any]:
    """Build, measure, compact (via ``compact``), measure again, and return the report."""
    table = build_small_files_table(catalog, ident, files, rows_per_file)
    before = measure(table, repeats)
    compaction = compact()
    after = measure(table, repeats)
    summary = {
        "files_reduction_pct": _improvement(before["data_files"], after["data_files"]),
        "full_scan_latency_reduction_pct": _improvement(
            before["full_scan"]["median_ms"], after["full_scan"]["median_ms"]
        ),
        "pruned_scan_latency_reduction_pct": _improvement(
            before["pruned_scan"]["median_ms"], after["pruned_scan"]["median_ms"]
        ),
        "full_scan_requests_reduction_pct": _improvement(
            before["full_scan"]["file_opens_per_scan"], after["full_scan"]["file_opens_per_scan"]
        ),
        "rows_preserved": before["full_scan"]["rows"] == after["full_scan"]["rows"],
    }
    return {
        "table": ".".join(ident),
        "requested_files": files,
        "rows_per_file": rows_per_file,
        "repeats": repeats,
        "before": before,
        "after": after,
        "compaction": {
            k: compaction.get(k)
            for k in ("files_before", "files_after", "files_rewritten", "partitions_compacted")
        },
        "summary": summary,
    }


def render_markdown(report: dict[str, Any]) -> str:
    b, a, s = report["before"], report["after"], report["summary"]

    def row(name: str, before: Any, after: Any, pct: Any) -> str:
        gain = f"{pct}%" if pct is not None else "n/a"
        return f"| {name} | {before} | {after} | {gain} |"

    mb = lambda n: f"{n / 1024 / 1024:.1f} MB"  # noqa: E731
    return "\n".join(
        [
            f"# Iceberg compaction benchmark: `{report['table']}`",
            "",
            f"{report['requested_files']} requested small files, {report['rows_per_file']} rows "
            f"each, median of {report['repeats']} scans.",
            "",
            "| Metric | Before | After | Reduction |",
            "|---|---:|---:|---:|",
            row("Data files", b["data_files"], a["data_files"], s["files_reduction_pct"]),
            row("Total size", mb(b["total_bytes"]), mb(a["total_bytes"]), None),
            row(
                "Full scan latency (ms)",
                b["full_scan"]["median_ms"],
                a["full_scan"]["median_ms"],
                s["full_scan_latency_reduction_pct"],
            ),
            row(
                "Pruned scan latency (ms)",
                b["pruned_scan"]["median_ms"],
                a["pruned_scan"]["median_ms"],
                s["pruned_scan_latency_reduction_pct"],
            ),
            row(
                "File opens (>= S3 GETs) per full scan",
                b["full_scan"]["file_opens_per_scan"],
                a["full_scan"]["file_opens_per_scan"],
                s["full_scan_requests_reduction_pct"],
            ),
            "",
            f"Rows preserved: **{s['rows_preserved']}**",
            "",
        ]
    )


# ── Live mode: drive a deployed backend through the same endpoints the DAG uses ──────────────


def _internal(method: str, path: str, body: dict | None = None) -> dict[str, Any]:
    base = (os.getenv("LOT_BACKEND_URL") or os.getenv("BACKEND_URL") or "http://localhost").rstrip(
        "/"
    )
    secret = os.getenv("AUTH_SECRET_KEY") or os.getenv("SECRET_KEY") or ""
    req = urllib.request.Request(  # noqa: S310 - operator-supplied backend URL
        f"{base}/api/internal/iceberg/maintenance{path}",
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json", "X-Internal-Secret": secret},
    )
    with urllib.request.urlopen(req, timeout=3600) as resp:  # noqa: S310  # nosec B310
        return json.loads(resp.read().decode())


def live_compactor(ident: tuple[str, ...]) -> Callable[[], dict[str, Any]]:
    """Compaction through the internal API (the endpoint ``iceberg_table_maintenance`` calls)."""

    def compact() -> dict[str, Any]:
        _catalog, schema, table = ident
        tables = _internal("GET", "/tables")["tables"]
        entry = next(t for t in tables if t["schema"] == schema and t["table"] == table)
        report = _internal("POST", f"/tables/{entry['table_id']}/run", {"dry_run": False})
        return (report.get("steps") or {}).get("compact") or {}

    return compact


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--workspace", default=os.getenv("WORKSPACE_SLUG", "default"))
    p.add_argument("--catalog", default="main_lake")
    p.add_argument("--schema", default="bronze")
    p.add_argument("--table", default=f"compaction_bench_{int(time.time())}")
    p.add_argument("--files", type=int, default=200, help="approximate number of small files")
    p.add_argument("--rows-per-file", type=int, default=1000)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--out", help="write <out>.json and <out>.md")
    args = p.parse_args(argv)

    try:
        from pipeline.shared import iceberg_client
    except ImportError:  # run from a checkout without the package on the path
        import sys

        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
        from pipeline.shared import iceberg_client

    catalog = iceberg_client.get_catalog(args.workspace)
    ident = (args.catalog, args.schema, args.table)
    report = run_benchmark(
        catalog,
        ident,
        live_compactor(ident),
        files=args.files,
        rows_per_file=args.rows_per_file,
        repeats=args.repeats,
    )
    markdown = render_markdown(report)
    print(markdown)
    if args.out:
        Path(f"{args.out}.json").write_text(json.dumps(report, indent=2))
        Path(f"{args.out}.md").write_text(markdown)
    print(f"Benchmark table left in place for inspection: {'.'.join(ident)} (drop it when done).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
