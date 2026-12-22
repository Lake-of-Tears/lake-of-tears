"""Tests for Phase 4: Iceberg table maintenance engine (compaction, snapshot expiration & orphan cleanup) (#547)."""

from __future__ import annotations

import pyarrow as pa
from iceberg_testkit import _REPO_ROOT, client, iceberg_env  # noqa: F401
from models import CatalogTable


def _batch(start: int, count: int) -> pa.Table:
    return pa.table(
        {
            "id": pa.array(range(start, start + count), pa.int64()),
            "val": [f"val_{i}" for i in range(start, start + count)],
        }
    )


def test_maintenance_policy_api(env):
    """GET and PUT /iceberg/maintenance endpoints inspect and update per-table maintenance settings."""
    rest = env["rest"](env["writer"])
    rest.create_table(("main_lake", "bronze", "policy_tbl"), _batch(0, 1).schema)

    db = env["Session"]()
    row = db.query(CatalogTable).filter_by(slug="policy_tbl").one()
    token = env["token"](env["writer"])
    headers = {"Authorization": f"Bearer {token}", "X-Workspace-Slug": "dev"}
    cat_id = str(env["cat"].id)
    sch_id = str(row.schema_id)
    tbl_id = str(row.id)

    # 1. GET default policy
    resp_get = client.get(
        f"/api/catalogs/{cat_id}/schemas/{sch_id}/tables/{tbl_id}/iceberg/maintenance",
        headers=headers,
    )
    assert resp_get.status_code == 200
    policy = resp_get.json()["policy"]
    assert policy["enabled"] is True
    assert policy["compaction_enabled"] is True
    assert policy["compaction_min_files"] == 5

    # 2. PUT custom policy
    resp_put = client.put(
        f"/api/catalogs/{cat_id}/schemas/{sch_id}/tables/{tbl_id}/iceberg/maintenance",
        headers=headers,
        json={"compaction_min_files": 2, "snapshot_retention_days": 14},
    )
    assert resp_put.status_code == 200
    updated = resp_put.json()["policy"]
    assert updated["compaction_min_files"] == 2
    assert updated["snapshot_retention_days"] == 14
    db.close()


def test_compaction_optimize_rewrites_small_files(env):
    """OPTIMIZE compacts accumulated small files into fewer data files while preserving all records."""
    rest = env["rest"](env["writer"])
    table = rest.create_table(("main_lake", "bronze", "compact_tbl"), _batch(0, 1).schema)

    # Append 4 tiny batches
    for i in range(4):
        table.append(_batch(i * 10, 10))

    assert table.scan().to_arrow().num_rows == 40
    data_files_before = list(table.current_snapshot().manifests(table.io))
    assert len(data_files_before) >= 1

    db = env["Session"]()
    row = db.query(CatalogTable).filter_by(slug="compact_tbl").one()
    token = env["token"](env["writer"])
    headers = {"Authorization": f"Bearer {token}", "X-Workspace-Slug": "dev"}
    cat_id = str(env["cat"].id)
    sch_id = str(row.schema_id)
    tbl_id = str(row.id)

    # Dry-run check
    resp_dry = client.post(
        f"/api/catalogs/{cat_id}/schemas/{sch_id}/tables/{tbl_id}/iceberg/optimize",
        headers=headers,
        json={"dry_run": True, "compaction_min_files": 2},
    )
    assert resp_dry.status_code == 200
    assert resp_dry.json()["dry_run"] is True

    # Real compaction execution
    resp_opt = client.post(
        f"/api/catalogs/{cat_id}/schemas/{sch_id}/tables/{tbl_id}/iceberg/optimize",
        headers=headers,
        json={"dry_run": False, "compaction_min_files": 2},
    )
    assert resp_opt.status_code == 200
    opt_data = resp_opt.json()
    assert opt_data["action"] == "compact"
    assert opt_data["files_rewritten"] >= 1

    # Verify all 40 records are intact
    reloaded = rest.load_table(("main_lake", "bronze", "compact_tbl"))
    assert reloaded.scan().to_arrow().num_rows == 40
    db.close()


def test_vacuum_snapshot_expiration_and_orphan_cleanup(env):
    """VACUUM drops expired snapshots and purges unreferenced orphan files."""
    rest = env["rest"](env["writer"])
    table = rest.create_table(("main_lake", "bronze", "vacuum_tbl"), _batch(0, 1).schema)

    # Create 3 snapshots
    table.append(_batch(0, 5))
    table.append(_batch(5, 5))
    table.append(_batch(10, 5))
    s3 = table.current_snapshot().snapshot_id

    db = env["Session"]()
    row = db.query(CatalogTable).filter_by(slug="vacuum_tbl").one()
    token = env["token"](env["writer"])
    headers = {"Authorization": f"Bearer {token}", "X-Workspace-Slug": "dev"}
    cat_id = str(env["cat"].id)
    sch_id = str(row.schema_id)
    tbl_id = str(row.id)

    # VACUUM retaining only the last 1 snapshot
    resp_vac = client.post(
        f"/api/catalogs/{cat_id}/schemas/{sch_id}/tables/{tbl_id}/iceberg/vacuum",
        headers=headers,
        json={
            "dry_run": False,
            "snapshot_retention_days": 0,
            "retain_last_snapshots": 1,
            "orphan_older_than_hours": 0,
        },
    )
    assert resp_vac.status_code == 200
    vac_data = resp_vac.json()
    assert vac_data["ok"] is True
    assert vac_data["action"] == "vacuum"
    assert "expire_snapshots" in vac_data
    assert "remove_orphan_files" in vac_data

    # Verify current snapshot is s3 and data is intact
    reloaded = rest.load_table(("main_lake", "bronze", "vacuum_tbl"))
    assert reloaded.current_snapshot().snapshot_id == s3
    assert reloaded.scan().to_arrow().num_rows == 15
    db.close()


def test_internal_endpoints_serve_the_nightly_maintenance_dag(env):
    """The internal list/run endpoints return exactly what iceberg_maintenance_dag consumes (#590)."""
    import auth

    rest = env["rest"](env["writer"])
    table = rest.create_table(("main_lake", "bronze", "dag_tbl"), _batch(0, 1).schema)
    for i in range(3):
        table.append(_batch(i * 10, 10))

    headers = {"X-Internal-Secret": auth.SECRET_KEY}
    assert client.get("/api/internal/iceberg/maintenance/tables").status_code == 403

    listing = client.get("/api/internal/iceberg/maintenance/tables", headers=headers).json()
    entry = next(t for t in listing["tables"] if t["table"] == "dag_tbl")
    assert {"table_id", "schema", "catalog", "workspace", "enabled"} <= set(entry)

    dry = client.post(
        f"/api/internal/iceberg/maintenance/tables/{entry['table_id']}/run",
        headers=headers,
        json={"dry_run": True},
    )
    assert dry.status_code == 200
    report = dry.json()
    assert report["dry_run"] is True
    assert {"compact", "expire_snapshots", "remove_orphan_files"} <= set(report["steps"])
    assert table.scan().to_arrow().num_rows == 30  # dry run leaves data untouched


def test_default_max_rewrite_mb_is_256_and_overrides_work(env, monkeypatch):
    """DEFAULT_POLICY uses 256 MB rewrite budget; env and per-table overrides take effect (#612)."""
    import iceberg_maintenance

    assert iceberg_maintenance.DEFAULT_POLICY["max_rewrite_mb"] == 256

    rest = env["rest"](env["writer"])
    rest.create_table(("main_lake", "bronze", "budget_tbl"), _batch(0, 1).schema)

    db = env["Session"]()
    try:
        row = db.query(CatalogTable).filter_by(slug="budget_tbl").one()
        assert iceberg_maintenance.get_policy(row)["max_rewrite_mb"] == 256

        monkeypatch.setenv("ICEBERG_MAINTENANCE_DEFAULT_MAX_REWRITE_MB", "512")
        assert iceberg_maintenance.get_policy(row)["max_rewrite_mb"] == 512

        # Per-table persisted policy overrides the env default
        iceberg_maintenance.set_policy(db, row, {"max_rewrite_mb": 1024})
        assert iceberg_maintenance.get_policy(row)["max_rewrite_mb"] == 1024

        # Call-level override takes highest precedence
        assert iceberg_maintenance.get_policy(row, {"max_rewrite_mb": 64})["max_rewrite_mb"] == 64
    finally:
        db.close()


def test_semaphore_serializes_concurrent_maintenance_runs(env, monkeypatch):
    """BoundedSemaphore serializes concurrent run_table_maintenance calls when concurrency=1 (#612)."""
    import threading
    import time

    import iceberg_maintenance

    monkeypatch.setenv("ICEBERG_MAINTENANCE_MAX_CONCURRENCY", "1")
    rest = env["rest"](env["writer"])
    rest.create_table(("main_lake", "bronze", "ser_tbl_1"), _batch(0, 1).schema)
    rest.create_table(("main_lake", "bronze", "ser_tbl_2"), _batch(0, 1).schema)

    active = 0
    max_active = 0
    state_lock = threading.Lock()
    entered_first = threading.Event()
    release_first = threading.Event()

    def slow_compact(db, row, overrides=None, dry_run=False):
        nonlocal active, max_active
        with state_lock:
            active += 1
            max_active = max(max_active, active)
            first = max_active == 1 and not entered_first.is_set()
            if first:
                entered_first.set()
        if first:
            release_first.wait(timeout=2.0)
        else:
            time.sleep(0.05)
        with state_lock:
            active -= 1
        return {"action": "compact", "files_rewritten": 0, "skipped": [], "dry_run": dry_run}

    monkeypatch.setattr(iceberg_maintenance, "compact_table", slow_compact)
    monkeypatch.setattr(
        iceberg_maintenance,
        "expire_snapshots",
        lambda db, row, overrides=None, dry_run=False: {
            "action": "expire_snapshots",
            "snapshots_expired": 0,
            "files_deleted": 0,
            "dry_run": dry_run,
        },
    )
    monkeypatch.setattr(
        iceberg_maintenance,
        "remove_orphan_files",
        lambda db, row, overrides=None, dry_run=False: {
            "action": "remove_orphan_files",
            "orphan_files": 0,
            "files_deleted": 0,
            "dry_run": dry_run,
        },
    )

    errors: list[Exception] = []

    def worker(slug: str) -> None:
        db = env["Session"]()
        try:
            row = db.query(CatalogTable).filter_by(slug=slug).one()
            iceberg_maintenance.run_table_maintenance(db, row, dry_run=True)
        except Exception as exc:
            errors.append(exc)
        finally:
            db.close()

    t1 = threading.Thread(target=worker, args=("ser_tbl_1",))
    t2 = threading.Thread(target=worker, args=("ser_tbl_2",))
    t1.start()
    assert entered_first.wait(timeout=2.0)
    t2.start()
    time.sleep(0.1)
    assert max_active == 1
    release_first.set()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)

    assert not errors
    assert max_active == 1


def test_soft_rss_ceiling_skips_compaction_cleanly_with_warning(env, monkeypatch, caplog):
    """When process RSS exceeds the soft ceiling, compaction skips cleanly with a warning (#612)."""
    import logging

    import iceberg_maintenance

    rest = env["rest"](env["writer"])
    table = rest.create_table(("main_lake", "bronze", "rss_skip_tbl"), _batch(0, 1).schema)
    for i in range(4):
        table.append(_batch(i * 10, 10))
    files_before = len(iceberg_maintenance._live_data_files(table))

    monkeypatch.setenv("ICEBERG_MAINTENANCE_MAX_RSS_MB", "512")
    monkeypatch.setattr(iceberg_maintenance, "_current_rss_mb", lambda: 900.0)

    release_calls = 0
    orig_release = iceberg_maintenance._release_memory

    def spy_release():
        nonlocal release_calls
        release_calls += 1
        orig_release()

    monkeypatch.setattr(iceberg_maintenance, "_release_memory", spy_release)

    db = env["Session"]()
    try:
        row = db.query(CatalogTable).filter_by(slug="rss_skip_tbl").one()
        with caplog.at_level(logging.WARNING, logger="lake.backend.iceberg.maintenance"):
            report = iceberg_maintenance.run_table_maintenance(
                db, row, overrides={"compaction_min_files": 2}, dry_run=False
            )
    finally:
        db.close()

    assert report["status"] == "ok"
    compact = report["steps"]["compact"]
    assert compact["files_rewritten"] == 0
    assert any("soft ceiling" in msg for msg in compact["skipped"])
    assert any("soft ceiling" in rec.message for rec in caplog.records)
    assert release_calls >= 1

    reloaded = rest.load_table(("main_lake", "bronze", "rss_skip_tbl"))
    assert len(iceberg_maintenance._live_data_files(reloaded)) == files_before
    assert reloaded.scan().to_arrow().num_rows == 40


def test_compaction_releases_arrow_pool_and_runs_gc_and_logs_telemetry(env, monkeypatch, caplog):
    """compact_table invokes gc.collect(), pa.default_memory_pool().release_unused(), and logs RSS telemetry (#612)."""
    import logging

    import iceberg_maintenance

    rest = env["rest"](env["writer"])
    table = rest.create_table(("main_lake", "bronze", "gc_tbl"), _batch(0, 1).schema)
    for i in range(3):
        table.append(_batch(i * 10, 10))

    gc_calls = 0
    orig_gc = iceberg_maintenance.gc.collect

    def spy_gc(*args, **kwargs):
        nonlocal gc_calls
        gc_calls += 1
        return orig_gc(*args, **kwargs)

    pool_release_calls = 0
    real_pool = pa.default_memory_pool()

    class _PoolProxy:
        def release_unused(self):
            nonlocal pool_release_calls
            pool_release_calls += 1
            return real_pool.release_unused()

        def bytes_allocated(self):
            return real_pool.bytes_allocated()

    monkeypatch.setattr(iceberg_maintenance.gc, "collect", spy_gc)
    monkeypatch.setattr(iceberg_maintenance.pa, "default_memory_pool", lambda: _PoolProxy())
    monkeypatch.setenv("ICEBERG_MAINTENANCE_MAX_RSS_MB", "65536")

    db = env["Session"]()
    try:
        row = db.query(CatalogTable).filter_by(slug="gc_tbl").one()
        with caplog.at_level(logging.INFO, logger="lake.backend.iceberg.maintenance"):
            result = iceberg_maintenance.compact_table(
                db, row, overrides={"compaction_min_files": 2}, dry_run=False
            )
    finally:
        db.close()

    assert result["files_rewritten"] >= 1
    assert gc_calls >= 1
    assert pool_release_calls >= 1
    telemetry_logs = [r for r in caplog.records if "rss_before_mb=" in r.message]
    assert telemetry_logs
    for field in ("rss_before_mb", "rss_after_mb", "rss_peak_delta_mb", "arrow_allocated_mb"):
        assert hasattr(telemetry_logs[0], field)


def test_helm_backend_resources_and_maintenance_env_vars():
    """Helm chart defaults backend memory to 2Gi and exposes optional Iceberg maintenance env vars (#612)."""
    import shutil
    import subprocess

    import pytest
    import yaml

    chart_dir = _REPO_ROOT / "deploy" / "helm" / "lake-of-tears"
    values_local = _REPO_ROOT / "deploy" / "helm" / "values-local.example.yaml"
    values_prod = _REPO_ROOT / "deploy" / "helm" / "values-prod.example.yaml"

    default_vals = yaml.safe_load((chart_dir / "values.yaml").read_text(encoding="utf-8"))
    assert default_vals["backend"]["resources"]["requests"] == {"cpu": "250m", "memory": "512Mi"}
    assert default_vals["backend"]["resources"]["limits"] == {"cpu": "2", "memory": "2Gi"}

    prod_vals = yaml.safe_load(values_prod.read_text(encoding="utf-8"))
    assert prod_vals["backend"]["resources"]["requests"] == {"cpu": "250m", "memory": "512Mi"}
    assert prod_vals["backend"]["resources"]["limits"] == {"cpu": "2", "memory": "2Gi"}

    if shutil.which("helm") is None:
        pytest.skip("helm binary not found")

    cmd = [
        "helm",
        "template",
        "lake-of-tears",
        str(chart_dir),
        "--namespace",
        "lake-of-tears",
        "-f",
        str(values_local),
        "--set",
        "backend.icebergMaintenance.maxConcurrency=1",
        "--set",
        "backend.icebergMaintenance.maxRssMb=1536",
        "--set",
        "backend.icebergMaintenance.defaultMaxRewriteMb=256",
    ]
    out = subprocess.check_output(cmd, text=True)
    manifests = list(yaml.safe_load_all(out))
    backend_dep = next(
        m
        for m in manifests
        if m and m.get("kind") == "Deployment" and m["metadata"]["name"] == "lake-of-tears-backend"
    )
    container = backend_dep["spec"]["template"]["spec"]["containers"][0]
    env_map = {e["name"]: e.get("value") for e in container["env"]}
    assert env_map["ICEBERG_MAINTENANCE_MAX_CONCURRENCY"] == "1"
    assert env_map["ICEBERG_MAINTENANCE_MAX_RSS_MB"] == "1536"
    assert env_map["ICEBERG_MAINTENANCE_DEFAULT_MAX_REWRITE_MB"] == "256"
