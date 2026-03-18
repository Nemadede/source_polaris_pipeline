#!/usr/bin/env python3
"""
DB Snapshot Tool
----------------
Dumps database tables at time T, hashes them, and syncs with Polaris catalog.
Supports MySQL and PostgreSQL with memory-efficient streaming.
"""

import argparse
import sys
import logging
from datetime import datetime
from pathlib import Path

from config import SnapshotConfig, load_config
from dumper import TableDumper
from hasher import ManifestManager
from client import PolarisClient
from sync import PolarisSync

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("snapshot")


def run_snapshot(config: SnapshotConfig, snapshot_time: datetime):
    log.info(f"=== Starting snapshot at {snapshot_time.isoformat()} ===")

    output_root = Path(config.output_dir) / snapshot_time.strftime("%Y%m%d_%H%M%S")
    output_root.mkdir(parents=True, exist_ok=True) # create output directory
    manifest_mgr = ManifestManager(output_root) # pass output directory to create an instance of the hasher
    dumper = TableDumper(config, snapshot_time, output_root) # initialize the dumper

    polaris = PolarisClient(config.polaris) # Initialize polaris

    syncer = PolarisSync(polaris)  # Initialize polaris sync

    for db_config in config.databases:
        log.info(f"Processing database: {db_config.name} ({db_config.db_type})") # loop through each database
        db_dir = output_root / db_config.name # output directory per db created
        db_dir.mkdir(exist_ok=True)

        table_hashes = {}
        tables = dumper.list_tables(db_config) # return available from db
        log.info(f"  Found {len(tables)} tables: {tables}")

        for table in tables:
            table_name = table['table']
            pk_col = table['pk_col']
            log.info(f"  Dumping table: {table_name} pk: {pk_col}")
            dump_file, row_count = dumper.dump_table(db_config, table_name, db_dir) # return the zip and the row count
            content_hash = manifest_mgr.hash_file(dump_file, pk_col=pk_col) # create the table hash, content_only=true
            table_hashes[table_name] = {
                "file": str(dump_file.relative_to(output_root)),
                "hash": content_hash,
                "row_count": row_count,
                "dumped_at": snapshot_time.isoformat(),
                "pk_col": pk_col
            }
            # append info for each table
            log.info(f"    rows={row_count} hash={content_hash[:12]}...")

        # manifest_mgr.write_db_manifest(db_config.name, db_config.db_type, table_hashes, snapshot_time)
        # A per database manifest the json is created.

        # Sync Data to Polaris
        log.info(f"  Syncing {db_config.name} to Polaris...")
        for table, meta in table_hashes.items():
            dump_file = output_root / meta["file"]

            diff = syncer.sync_table(
                db_name=db_config.name,
                table_name=table,
                dump_file=dump_file,
                local_hash=meta["hash"],
                snapshot_time=snapshot_time,
                pk_col=meta['pk_col']
            )
            _print_diff(db_config.name, table, diff)

    manifest_mgr.finalize(snapshot_time)
    log.info(f"=== Snapshot complete. Output: {output_root} ===")
    return output_root


def _print_diff(db_name: str, table: str, diff: dict):
    label = f"[{db_name}.{table}]"
    if diff.get("hash_match"):
        log.info(f"  {label} ✓ Hash matches Polaris — no changes.")
        return

    log.warning(f"  {label} ✗ Differences detected vs Polaris:")
    if diff.get("new_rows"):
        print(f"    + {diff['new_rows']:,} new rows inserted")
    if diff.get("updated_rows"):
        print(f"    ~ {diff['updated_rows']:,} rows updated (new version written)")
    if diff.get("deleted_rows"):
        print(f"    - {diff['deleted_rows']:,} rows tagged as deleted")
    if diff.get("unchanged_rows"):
        print(f"    = {diff['unchanged_rows']:,} rows unchanged")
    if diff.get("hash_diff"):
        print(f"    ⚠ Table hash mismatch: local={diff['local_hash'][:12]}... polaris={diff['polaris_hash'][:12]}...")


def main():
    parser = argparse.ArgumentParser(description="Database snapshot tool")
    parser.add_argument("--config", default="../config.yaml", help="Path to config file")
    parser.add_argument(
        "--time",
        help="Snapshot time (ISO format). Defaults to now.",
        default=None,
    )
    args = parser.parse_args()

    snapshot_time = datetime.fromisoformat(args.time) if args.time else datetime.utcnow()
    config = load_config(args.config)
    run_snapshot(config, snapshot_time)


if __name__ == "__main__":
    main()
