# Table Maintenance & Compaction

Many small files make every query slower: each file costs the reader at least one request to S3/MinIO, and the table's metadata grows with every commit. Lake of Tears keeps **Apache Iceberg** tables healthy automatically: it merges small files into larger ones (compaction), expires old snapshots and removes orphaned files.

## What runs, and when

| Operation | What it does | Default |
|---|---|---|
| **Compaction** (`OPTIMIZE`) | Bin-packs small data files per partition into files near the target size, as one atomic snapshot. Readers are never blocked. | Runs when a partition has at least 5 small files; target 128 MB; rewrites at most 256 MB per run |
| **Snapshot expiry** | Drops snapshots older than the retention window, always keeping the most recent ones. Time travel works back to the oldest kept snapshot. | 7 days, keeps the last 5 |
| **Orphan cleanup** | Deletes data files no snapshot references. Files newer than the safety window are never touched, so in-flight writes are safe. | Older than 72 hours |

The **`iceberg_table_maintenance`** Airflow DAG runs all three every night at 03:00 for every Iceberg table with maintenance enabled. It asks the backend for the table list and triggers one run per table. One failing table never stops the others; the run fails at the end and lists the tables that failed.

Trigger it manually in Airflow with these parameters:

| Param | Default | Meaning |
|---|---|---|
| `dry_run` | `false` | Report what would change without changing anything |
| `workspace` | empty | Only maintain tables in this workspace slug |
| `max_parallel` | `1` | Tables maintained at the same time |

## Policy per table

Defaults apply to every table. Override them per table through the API (there is no UI for this yet):

```
GET  /api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}/iceberg/maintenance
PUT  /api/catalogs/{catalog_id}/schemas/{schema_id}/tables/{table_id}/iceberg/maintenance
```

| Field | Default | Meaning |
|---|---|---|
| `enabled` | `true` | `false` removes the table from the nightly run |
| `compaction_enabled` | `true` | Turn compaction off but keep expiry and cleanup |
| `compaction_min_files` | `5` | Small files in one partition before it is compacted |
| `target_file_size_mb` | `128` | Size compaction aims for |
| `max_rewrite_mb` | `256` | Upper bound on data rewritten per run (env `ICEBERG_MAINTENANCE_DEFAULT_MAX_REWRITE_MB`) |
| `snapshot_retention_days` | `7` | Snapshot age limit |
| `retain_last_snapshots` | `5` | Snapshots always kept |
| `orphan_older_than_hours` | `72` | Minimum age of an orphan before deletion |

## Sort order (clustering) for faster filters

Compaction only helps filters if each file covers a narrow slice of the data. Give a table a
sort order and every write and every compaction sorts by it, so min/max statistics per file stay
tight and a `WHERE ts >= ...` query skips most files.

- **Bundle:** `sort_by: [ts, user_id desc]` on an Iceberg table in `lake.toon` (columns must be declared; Iceberg tables only). Applied when the table is created and by the task runner on every append.
- **Python:** `write_to_storage(df, ..., format="iceberg", sort_by=["ts", "user_id desc"])`. The order is stored in the table's Iceberg metadata, so later writes without `sort_by` keep using it.
- **Compaction:** rewrites each partition in the table's sort order.

Notes: the order is applied per write, not globally. A small append is sorted within itself, and
compaction is what merges the files into a clustered layout. Only plain column (identity) sort
keys are applied; bucket or date transforms set by other engines are kept in the metadata but
ignored by LoT sorting.

## Run it by hand

```
POST .../iceberg/optimize            {"dry_run": true}     # compaction only
POST .../iceberg/vacuum              {"dry_run": true}     # snapshot expiry + orphan cleanup
POST .../iceberg/maintenance/run     {"dry_run": false}    # the full nightly pass for one table
```

Always start with `dry_run: true`: the response lists how many files and snapshots would be touched. The last run's report is stored with the table and returned as `last_run` by the `GET .../iceberg/maintenance` call above.

## Which tables are covered

- **Iceberg tables** (the default for new tables from bundles and from `write_to_storage`): covered by everything above.
- **Existing Parquet tables registered by Lake of Tears**: not compacted in place. Move them to Iceberg with the zero-copy migration (`POST .../migrate-to-iceberg`, or `.../catalogs/{catalog_id}/migrate-to-iceberg` for a whole catalog). It reuses the existing files, then the nightly DAG compacts them.
- **External Parquet** (a table that only points at files with `s3_path_pattern`): not compacted. Lake of Tears does not own those files, and rewriting a Hive layout in place is not atomic.

## Measured effect

`scripts/bench_iceberg_compaction.py` builds a partitioned table from many small appends, measures scans, runs the real compaction (the same internal endpoint the DAG uses), then measures again. "File opens" counts every data, manifest and metadata file a scan opens; each is at least one S3 GET on MinIO/S3.

Reference run, 200 small files (1,000 rows each), median of 5 scans, local filesystem warehouse:

| Metric | Before | After | Reduction |
|---|---:|---:|---:|
| Data files | 200 | 4 | 98.0% |
| Full scan latency (ms) | 70.24 | 3.77 | 94.6% |
| Partition-pruned scan latency (ms) | 42.66 | 2.05 | 95.2% |
| File opens (>= S3 GETs) per full scan | 251 | 9 | 96.4% |

These numbers come from a local disk, where a file open costs microseconds. On MinIO or S3 each avoided request also avoids a network round trip, so the latency gain on real storage is expected to be larger. Run the benchmark against your own deployment to get your numbers:

```bash
LOT_BACKEND_URL=http://localhost LOT_TASK_TOKEN=lot_pat_... AUTH_SECRET_KEY=... \
  python scripts/bench_iceberg_compaction.py --workspace dev --catalog main_lake \
      --schema bronze --files 200 --out bench-report
```

It writes `bench-report.json` and `bench-report.md` and leaves the benchmark table in place so you can inspect it; drop it afterwards. `--files 20` is the quick smoke size.

## Troubleshooting

- **Nothing gets compacted:** a partition needs at least `compaction_min_files` files smaller than 75% of the target size. Lower the threshold for the table, or check the dry-run report.
- **A run is skipped:** the table's policy has `enabled: false`.
- **The DAG run is red:** open the task log; every failed table is listed with its error. Re-run with `dry_run=true` and `workspace` set to narrow it down.
- **Storage did not shrink right away:** compaction writes new files first; old files are removed by orphan cleanup after `orphan_older_than_hours`, and old snapshots after the retention window.
