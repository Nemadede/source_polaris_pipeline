# DB Snapshot Tool

Time-consistent database snapshots with Polaris catalog sync and data quality hashing.

## Architecture

```
snapshot.py                 ← orchestrator
  core/
    config.py               ← DatabaseConfig, PolarisConfig, SnapshotConfig
    dumper.py               ← streams mysqldump / pg_dump → .sql.gz  
    hasher.py               ← SHA-256 hashing + manifest.json writing
  polaris/
    client.py               ← PolarisClient (real REST) + MockPolarisBackend (SQLite)
    sync.py                 ← parse dump → diff vs Polaris → apply SCD changes
```

## Memory & Speed Design

| Concern | Solution |
|---|---|
| Large tables | `mysqldump --quick` + `pg_dump`: rows streamed 1-by-1 from server |
| Python memory | Subprocess pipes dump directly to `gzip.open(dest, 'wb')` in 1 MB chunks — Python never holds a full table |
| Hashing large files | `_hash_sql_content()` streams through gzip line-by-line |
| Parallel dumps | `parallel_tables` config controls concurrent table workers per DB |
| Row parsing for sync | INSERT parser streams line-by-line; builds only `{row_key: row_data}` dict |

## Snapshot Output

```
snapshots/
  20250223_143000/
    manifest.json                    ← root manifest (all DBs + hashes)
    myapp_mysql/
      manifest.json                  ← per-DB manifest
      users__20250223_143000.sql.gz
      orders__20250223_143000.sql.gz
    analytics_pg/
      manifest.json
      events__20250223_143000.sql.gz
```

### manifest.json (root)
```json
{
  "snapshot_time": "2025-02-23T14:30:00",
  "databases": {
    "myapp_mysql": {
      "db_type": "mysql",
      "tables": {
        "users": "<sha256>",
        "orders": "<sha256>"
      }
    }
  }
}
```

## Hashing Strategy

- **Content hash**: strips dump-tool header comments (timestamps, version strings) before hashing
- Same data dumped at different times → **same hash**
- Any data change → **different hash**
- Stored in local `manifest.json` AND in Polaris manifest table

## Polaris Sync (SCD-2 style)

Each row is identified by `SHA256(canonical_json(row))`. On each upload:

| Row state | Action |
|---|---|
| In dump, not in Polaris | INSERT as `active` |
| In Polaris, not in dump | Mark as `deleted` |
| In both, content unchanged | No-op |
| In both, content changed | Old row → `superseded`, new row → `active` (version++) |

**No source timestamps are trusted** — comparison is purely content-based.

## Polaris-side Manifest

A `polaris_manifest` table stores the hash per (db, table) after each upload. On the next run:
- Local hash is compared to the stored Polaris hash
- Any difference is printed to stdout

## Usage

```bash
# Install deps
pip install -r requirements.txt

# Run with a config file (real DBs)
python snapshot.py --config config.yaml

# Snapshot at a specific time
python snapshot.py --config config.yaml --time 2025-02-23T14:30:00

# Mock mode (no real DB or Polaris needed) — set mock: true in config.yaml
python snapshot.py --config config.yaml
```

## Adding a New Database Type

1. Add a `list_tables` and `dump_table` method to `core/dumper.py`
2. The rest of the pipeline (hashing, manifest, Polaris sync) is DB-agnostic

## Real Polaris Integration

Set `mock: false` in config and implement the `_real_*` methods in `polaris/client.py` using PyIceberg:

```python
pip install pyiceberg[pyarrow]
```

The stubs are already in place with the correct interface.
