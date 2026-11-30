"""#104: Iceberg sort-on-write. Sort order lives in table metadata and is honoured by writes,
the bundle runner template, compaction and the pipeline client."""

from __future__ import annotations

import sys
from pathlib import Path

import pyarrow as pa
import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "backend"))

from bundles.schemas import TableResource  # noqa: E402
from iceberg_writer import (  # noqa: E402
    parse_sort_by,
    set_table_sort_order,
    sort_arrow,
    table_sort_by,
)
from pyiceberg.catalog.sql import SqlCatalog  # noqa: E402


def _table(tmp_path):
    cat = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    cat.create_namespace("ns")
    schema = pa.schema([("ts", pa.int64()), ("user_id", pa.string()), ("v", pa.int64())])
    return cat.create_table("ns.t", schema=schema)


def _unsorted(n=200):
    # interleaved so every file would span the full range if left unsorted
    return pa.table(
        {
            "ts": [(i * 37) % n for i in range(n)],
            "user_id": [f"u{i % 5}" for i in range(n)],
            "v": list(range(n)),
        }
    )


def test_parse_sort_by_forms():
    assert parse_sort_by("ts, user_id desc") == [("ts", "asc"), ("user_id", "desc")]
    assert parse_sort_by(["ts ASC"]) == [("ts", "asc")]
    assert parse_sort_by(None) == []
    with pytest.raises(ValueError):
        parse_sort_by(["ts sideways"])
    with pytest.raises(ValueError):
        parse_sort_by(["a b c"])


def test_sort_arrow_orders_and_validates():
    out = sort_arrow(_unsorted(), [("ts", "asc")])
    assert out["ts"].to_pylist() == sorted(out["ts"].to_pylist())
    desc = sort_arrow(_unsorted(), [("ts", "desc")])
    assert desc["ts"].to_pylist()[0] == 199
    with pytest.raises(ValueError, match="not in the data"):
        sort_arrow(_unsorted(), [("nope", "asc")])
    one = pa.table({"ts": [1]})
    assert sort_arrow(one, [("nope", "asc")]) is one  # nothing to sort


def test_sort_order_roundtrips_through_iceberg_metadata(tmp_path):
    tbl = _table(tmp_path)
    assert table_sort_by(tbl) == []
    set_table_sort_order(tbl, [("ts", "asc"), ("user_id", "desc")])
    assert table_sort_by(tbl) == [("ts", "asc"), ("user_id", "desc")]
    set_table_sort_order(tbl, [("ts", "asc"), ("user_id", "desc")])  # unchanged: no new order id
    assert len(tbl.metadata.sort_orders) == 2


def test_sorted_write_gives_tight_file_ranges(tmp_path):
    tbl = _table(tmp_path)
    set_table_sort_order(tbl, [("ts", "asc")])
    data = sort_arrow(_unsorted(), table_sort_by(tbl))
    for i in range(4):  # four sorted chunks -> four files with disjoint ts ranges
        tbl.append(data.slice(i * 50, 50))
    ranges = []
    for task in tbl.scan().plan_files():
        stats = task.file
        lo = int.from_bytes(stats.lower_bounds[1], "little", signed=True)
        hi = int.from_bytes(stats.upper_bounds[1], "little", signed=True)
        ranges.append((lo, hi))
    ranges.sort()
    assert len(ranges) == 4
    assert all(ranges[i][1] < ranges[i + 1][0] for i in range(3)), ranges


def test_bundle_table_sort_by_validation():
    ok = TableResource(
        name="events",
        format="iceberg",
        columns=[{"name": "ts", "type": "BIGINT"}, {"name": "user_id", "type": "VARCHAR"}],
        sort_by="ts, user_id desc",
    )
    assert ok.sort_by == ["ts", "user_id desc"]
    with pytest.raises(ValueError, match="not a declared column"):
        TableResource(
            name="events",
            format="iceberg",
            columns=[{"name": "ts", "type": "BIGINT"}],
            sort_by=["missing"],
        )
    with pytest.raises(ValueError, match="only supported for iceberg"):
        TableResource(
            name="x", format="parquet", s3_path_pattern="s3://b/x/*.parquet", sort_by=["a"]
        )


# ── Through the real catalog: write_arrow + compaction ───────────────────────────────────────
from iceberg_testkit import iceberg_env  # noqa: E402, F401
from models import CatalogTable  # noqa: E402


def _bounds(table):
    out = []
    for task in table.scan().plan_files():
        f = task.file
        out.append(
            (
                int.from_bytes(f.lower_bounds[1], "little", signed=True),
                int.from_bytes(f.upper_bounds[1], "little", signed=True),
            )
        )
    return sorted(out)


def test_write_arrow_sorts_and_persists_order(env):
    import iceberg_catalog
    import iceberg_writer

    rest = env["rest"](env["writer"])
    rest.create_table(("main_lake", "bronze", "sorted_tbl"), _unsorted(1).schema)
    db = env["Session"]()
    row = db.query(CatalogTable).filter_by(slug="sorted_tbl").one()

    res = iceberg_writer.write_arrow(db, row, _unsorted(), sort_by=["ts"])
    assert res["sorted_by"] == ["ts asc"]
    table = iceberg_catalog.load_iceberg_table(db, row)
    assert table_sort_by(table) == [("ts", "asc")]
    ts = table.scan().to_arrow()["ts"].to_pylist()
    assert ts == sorted(ts)

    # A later write without sort_by keeps using the stored order.
    res2 = iceberg_writer.write_arrow(db, row, _unsorted())
    assert res2["sorted_by"] == ["ts asc"]
    db.close()


def test_compaction_rewrites_in_sort_order(env):
    import iceberg_catalog
    import iceberg_maintenance

    rest = env["rest"](env["writer"])
    table = rest.create_table(("main_lake", "bronze", "compact_sorted"), _unsorted(1).schema)
    set_table_sort_order(table, [("ts", "asc")])
    for i in range(6):  # unsorted small appends: every file spans most of the range
        table.append(_unsorted(40).slice(0, 40))
    db = env["Session"]()
    row = db.query(CatalogTable).filter_by(slug="compact_sorted").one()

    result = iceberg_maintenance.compact_table(db, row, {"compaction_min_files": 2})
    assert result["files_rewritten"] >= 6
    after = iceberg_catalog.load_iceberg_table(db, row)
    ts = after.scan().to_arrow()["ts"].to_pylist()
    assert ts == sorted(ts)
    assert len(_bounds(after)) < 6
    db.close()


def test_pipeline_client_sorts_and_persists_order(tmp_path):
    sys.path.insert(0, str(Path(__file__).parents[1] / "pipeline" / "shared"))
    import iceberg_client

    cat = SqlCatalog("t2", uri=f"sqlite:///{tmp_path}/c2.db", warehouse=f"file://{tmp_path}")
    res = iceberg_client.write_table(
        _unsorted(), ("lake", "bronze", "ev"), client=cat, sort_by=["ts", "user_id desc"]
    )
    assert res["rows_written"] == 200
    tbl = cat.load_table(("lake", "bronze", "ev"))
    assert table_sort_by(tbl) == [("ts", "asc"), ("user_id", "desc")]
    ts = tbl.scan().to_arrow()["ts"].to_pylist()
    assert ts == sorted(ts)
    # No sort_by on the next write: stored order still applies.
    iceberg_client.write_table(_unsorted(), ("lake", "bronze", "ev"), client=cat)
    ts2 = cat.load_table(("lake", "bronze", "ev")).scan().to_arrow()["ts"].to_pylist()
    assert ts2[:200] == sorted(ts2[:200]) or ts2[200:] == sorted(ts2[200:])
    with pytest.raises(ValueError, match="not in the data"):
        iceberg_client.write_table(
            _unsorted(), ("lake", "bronze", "ev"), client=cat, sort_by=["nope"]
        )
