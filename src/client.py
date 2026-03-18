"""
PolarisClient
-------------
Thin wrapper around the Apache Polaris (Iceberg REST Catalog) API.

In mock mode (config.polaris.mock=True) it simulates Polaris with a local
SQLite-backed store so the tool runs end-to-end without a real Polaris server.

Real mode uses the Polaris REST API + PyIceberg to write Iceberg tables.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from config import PolarisConfig
from src.helper import _compute_rows_hash

log = logging.getLogger("polaris.client")

# Local mock storage path
_MOCK_DB = Path("./snapshots/polaris_mock.sqlite")


class PolarisClient:
    def __init__(self, config: PolarisConfig):
        self.config = config
        if config.mock:
            log.warning("Polaris running in MOCK mode (local SQLite simulation).")
            self._mock = MockPolarisBackend(_MOCK_DB)
        else:
            self._mock = None
            self._init_real_client()

    # ------------------------------------------------------------------
    # Table-level operations
    # ------------------------------------------------------------------

    def get_table_manifest(self, db_name: str, table_name: str) -> Optional[Dict]:
        """Return the current manifest entry for this table in Polaris, or None."""
        if self._mock:
            return self._mock.get_table_manifest(db_name, table_name)
        return self._real_get_table_manifest(db_name, table_name)

    def get_all_rows(self, db_name: str, table_name: str) -> List[Dict]:
        """Fetch all current (non-deleted) rows from Polaris for this table."""
        # Todo 1. create table if not exist

        if self._mock:
            return self._mock.get_active_rows(db_name, table_name)
        return self._real_get_all_rows(db_name, table_name)

    def upsert_rows(self, db_name: str, table_name: str, new_rows: List[Dict], updated_rows: List[Dict],
                    deleted_row_keys: List[str],snapshot_time: datetime) -> Dict:
        """
        Apply incremental changes to the Polaris table.
        Returns counts of each operation.
        """
        if self._mock:
            return self._mock.upsert_rows(
                db_name, table_name, new_rows, updated_rows, deleted_row_keys, snapshot_time
            )
        return self._real_upsert_rows(
            db_name, table_name, new_rows, updated_rows, deleted_row_keys, snapshot_time
        )

    def update_table_manifest(
        self,
        db_name: str,
        table_name: str,
        polaris_hash: str,
        local_hash: str,
        row_count: int,
        snapshot_time: datetime,
    ):
        """Update the Polaris-side manifest hash for this table."""
        if self._mock:
            self._mock.update_table_manifest(db_name, table_name, local_hash, row_count, snapshot_time)
        else:
            self._real_update_table_manifest(db_name, table_name, polaris_hash, local_hash, row_count, snapshot_time)

    def get_polaris_hash(self, db_name: str, table_name: str) -> Optional[str]:
        """Get the stored hash for this table from the Polaris manifest."""

        manifest = self.get_table_manifest(db_name, table_name)
        if manifest:
            return manifest.get("polaris_hash")
        return None

    # ------------------------------------------------------------------
    # Real Polaris (PyIceberg) — stubs for extension
    # ------------------------------------------------------------------

    def _init_real_client(self):
        try:
            from pyiceberg.catalog import load_catalog
            from pyiceberg.catalog.rest import RestCatalog

            self._catalog = RestCatalog(
                "polaris",  # local name in your code
                uri=self.config.catalog_uri,  # CATALOG_URI
                warehouse=self.config.warehouse,  # CATALOG_NAME (Snowflake/Open Catalog naming)
                credential=self.config.token,
                scope=self.config.scope,
                **{"header.X-Iceberg-Access-Delegation": ""},
            )
            log.info(f"Connected to Polaris at {self.config.catalog_uri}")
        except ImportError:
            raise RuntimeError(
                "PyIceberg not installed. Run: pip install pyiceberg[pyarrow]"
            )

    def _create_db_name_space(self, db_name):
        try:
            namespace = f"lake_{db_name}"
            if (namespace,) not in self._catalog.list_namespaces():
                self._catalog.create_namespace((namespace,))
                log.info(f"Created namespace {namespace}")
        except Exception as e:
            log.warning(f"Namespace creation failed or already exists: {e}")

    def ensure_iceberg_tables(self, db_name, table_name):
        from pyiceberg.schema import Schema
        from pyiceberg.types import NestedField, StringType, LongType
        from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError

        lake_namespace = f"lake_{db_name}"
        self._create_db_name_space(db_name)

        # Create db_name as a schema (nested namespace) under lake_{db_name}
        try:
            if (lake_namespace, db_name) not in self._catalog.list_namespaces((lake_namespace,)):
                self._catalog.create_namespace((lake_namespace, db_name))
                log.info(f"Created schema {lake_namespace}.{db_name}")
        except Exception as e:
            log.warning(f"Schema creation failed or already exists: {e}")

        rows_schema = Schema(
            NestedField(1, "db_name", StringType(), required=True),
            NestedField(2, "table_name", StringType(), required=True),
            NestedField(3, "row_key", StringType(), required=True),
            NestedField(4, "row_data", StringType(), required=True),
            NestedField(5, "status", StringType(), required=True),
            NestedField(6, "created_at", StringType(), required=True),
            NestedField(7, "updated_at", StringType(), required=True),
            NestedField(8, "snapshot_time", StringType(), required=True),
            NestedField(9, "version", LongType(), required=True),
        )

        manifest_schema = Schema(
            NestedField(1, "db_name", StringType(), required=True),
            NestedField(2, "table_name", StringType(), required=True),
            NestedField(3, "polaris_hash", StringType(), required=False),
            NestedField(4, "local_hash", StringType(), required=False),
            NestedField(5, "row_count", LongType(), required=False),
            NestedField(6, "snapshot_time", StringType(), required=False),
            NestedField(7, "updated_at", StringType(), required=False),
        )

        for name, schema in [
            (table_name, rows_schema),
            (f"{db_name}_manifest", manifest_schema),
        ]:
            try:
                self._catalog.load_table((lake_namespace, db_name, name)) # TODO , look at the implementation of the db/schema/table when it concerns postgresql.
                # TODO: because pyiceberg.exceptions.NoSuchTableError: NoSuchTableException: Table does not exist: lake_ejara.ejara.fiat_currency
                log.info(f"Table {lake_namespace}.{db_name}.{name} already exists, skipping")
            except NoSuchTableError:
                try:
                    self._catalog.create_table(
                        identifier=(lake_namespace, db_name, name),
                        schema=schema,
                    )
                    log.info(f"Created Iceberg table {lake_namespace}.{db_name}.{name}")
                except TableAlreadyExistsError:
                    pass


    def _rows_table(self, db_name, table_name):
        lake_namespace = f"lake_{db_name}"
        return self._catalog.load_table((lake_namespace,db_name, table_name))

    def _manifest_table(self, db_name):
        lake_namespace = f"lake_{db_name}"
        return self._catalog.load_table((lake_namespace, db_name, db_name+"_manifest"))

    def _real_get_table_manifest(self, db_name: str, table_name: str):
        """
        Read the manifest entry for (db_name, table_name) from the
        polaris_manifest Iceberg table. Returns a dict or None.
        """
        from pyiceberg.expressions import And, EqualTo

        table = self._manifest_table(db_name)
        scan = table.scan(
            row_filter=And(
                EqualTo("db_name", db_name),
                EqualTo("table_name", table_name),
            )
        )
        batches = scan.to_arrow()
        if batches.num_rows == 0:
            return None
        row = {col: batches.column(col)[0].as_py() for col in batches.schema.names}
        return row

    def _real_get_all_rows(self, db_name: str, table_name: str) -> list:
        """
        Return all active rows for (db_name, table_name) as a list of
        {"row_key": ..., "row_data": <parsed dict>} — matching mock output.
        """
        import json
        from pyiceberg.expressions import And, EqualTo

        self.ensure_iceberg_tables(db_name, table_name)

        # print(table_name, db_name)

        table = self._rows_table(db_name, table_name)
        arrow = table.scan(
            row_filter=And(
                EqualTo("db_name", db_name),
                EqualTo("table_name", table_name),
                EqualTo("status", "active"),
            )
        ).to_arrow()

        results = []
        for i in range(arrow.num_rows):
            results.append({
                "row_key": arrow.column("row_key")[i].as_py(),
                "row_data": json.loads(arrow.column("row_data")[i].as_py()),
            })
        return results



    # def _compute_rows_hash(self, rows: list[dict]) -> str:
    #     """Compute a deterministic hash from row data."""
    #
    #     import hashlib
    #     import json
    #
    #     # Sort by row_key for determinism
    #     sorted_rows = sorted(rows, key=lambda r: r["row_key"])
    #     canonical = json.dumps(sorted_rows, sort_keys=True)
    #
    #     return hashlib.sha256(canonical.encode()).hexdigest()

    def _real_upsert_rows(self, db_name: str, table_name: str, new_rows: list,
                          updated_rows: list, deleted_row_keys: list, snapshot_time) -> dict:
        """
        SCD-2 upsert into the polaris_rows Iceberg table.

        Strategy: read the full partition for (db_name, table_name) into
        PyArrow, apply all mutations in-memory, then overwrite that partition
        atomically. This is the correct PyIceberg pattern since PyIceberg does
        not yet expose row-level UPDATE/DELETE DML.
        """


        import json
        import pyarrow as pa
        from datetime import datetime, timezone
        from pyiceberg.expressions import And, EqualTo

        table = self._rows_table(db_name, table_name)
        now = datetime.utcnow().isoformat()
        ts = snapshot_time.isoformat() if hasattr(snapshot_time, "isoformat") else str(snapshot_time)

        # ── 1. Read existing rows for this (db_name, table_name) partition ──
        existing_arrow = table.scan(
            row_filter=And(
                EqualTo("db_name", db_name),
                EqualTo("table_name", table_name),
            )
        ).to_arrow()

        # we'll convert back to Arrow at the end
        existing: list[dict] = [
            {col: existing_arrow.column(col)[i].as_py()
             for col in existing_arrow.schema.names}
            for i in range(existing_arrow.num_rows)
        ]

        # ── 2. Build lookup: row_key → index in existing (active rows only) ──
        active_idx: dict[str, int] = {
            r["row_key"]: i
            for i, r in enumerate(existing)
            if r["status"] == "active"
        }

        new_records: list[dict] = []

        if new_rows or updated_rows or deleted_row_keys:

            # ── 3. Apply deletes — mark active row as 'deleted' ──
            for key in deleted_row_keys:
                if key in active_idx:
                    old = existing[active_idx[key]]
                    old["status"] = "superseded"
                    old["updated_at"] = now
                    prev_version = old["version"]

                    new_records.append({
                        "db_name": db_name,
                        "table_name": table_name,
                        "row_key": key,
                        "row_data": json.dumps(old["row_data"]),
                        "status": "deleted",
                        "created_at": now,
                        "updated_at": now,
                        "snapshot_time": ts,
                        "version": prev_version + 1,
                    })


            # ── 4. Apply updates — supersede old, append new version ──

            for row in updated_rows:
                key = row["row_key"]
                if key in active_idx:
                    old = existing[active_idx[key]]
                    old["status"] = "superseded"
                    old["updated_at"] = now
                    prev_version = old["version"]
                else:
                    prev_version = 0

                new_records.append({
                    "db_name": db_name,
                    "table_name": table_name,
                    "row_key": key,
                    "row_data": json.dumps(row["row_data"]),
                    "status": "active",
                    "created_at": now,
                    "updated_at": now,
                    "snapshot_time": ts,
                    "version": prev_version + 1,
                })

            # ── 5. Apply inserts ──
            for row in new_rows:
                new_records.append({
                    "db_name": db_name,
                    "table_name": table_name,
                    "row_key": row["row_key"],
                    "row_data": json.dumps(row["row_data"]),
                    "status": "active",
                    "created_at": now,
                    "updated_at": now,
                    "snapshot_time": ts,
                    "version": 1,
                })

        # ── 6. Merge and write back ──
        all_records = existing + new_records

        arrow_schema = pa.schema([
            pa.field("db_name", pa.string(), nullable=False),
            pa.field("table_name", pa.string(), nullable=False),
            pa.field("row_key", pa.string(), nullable=False),
            pa.field("row_data", pa.string(), nullable=False),
            pa.field("status", pa.string(), nullable=False),
            pa.field("created_at", pa.string(), nullable=False),
            pa.field("updated_at", pa.string(), nullable=False),
            pa.field("snapshot_time", pa.string(), nullable=False),
            pa.field("version", pa.int64(), nullable=False),
        ])

        arrow_table = pa.table(
            {col: [r[col] for r in all_records] for col in arrow_schema.names},
            schema=arrow_schema,
        )

        # Overwrite only this (db_name, table_name) slice atomically
        table.overwrite(
            arrow_table,
            overwrite_filter=And(
                EqualTo("db_name", db_name),
                EqualTo("table_name", table_name),
            ),
        )

        # After table.overwrite(...), compute hash from what was just written
        polaris_rows = self.get_all_rows(db_name, table_name)
        active_rows = [
            {"row_key": r["row_key"], "row_data": r["row_data"]}
            for r in polaris_rows ]
        polaris_derived_hash = _compute_rows_hash(active_rows)

        log.info(
            f"Upsert {db_name}.{table_name}: "
            f"+{len(new_rows)} updated={len(updated_rows)} deleted={len(deleted_row_keys)}"
        )

        return {
            "inserted": len(new_rows),
            "updated": len(updated_rows),
            "deleted": len(deleted_row_keys),
            "polaris_hash": polaris_derived_hash
        }

    def _real_update_table_manifest(
            self,db_name: str,table_name: str, polaris_hash, local_hash: str,row_count: int,snapshot_time,):
        """
        Upsert a single row in polaris_manifest for (db_name, table_name).
        Same read-mutate-overwrite pattern as upsert_rows.
        """
        import pyarrow as pa
        from pyiceberg.expressions import And, EqualTo

        table = self._manifest_table(db_name)
        now = datetime.utcnow().isoformat()
        ts = snapshot_time.isoformat() if hasattr(snapshot_time, "isoformat") else str(snapshot_time)

        new_row = {
            "db_name": db_name,
            "table_name": table_name,
            "polaris_hash": polaris_hash,
            "local_hash": local_hash,
            "row_count": row_count,
            "snapshot_time": ts,
            "updated_at": now,
        }

        arrow_schema = pa.schema([
            pa.field("db_name", pa.string(), nullable=False),
            pa.field("table_name", pa.string(), nullable=False),
            pa.field("polaris_hash", pa.string()),
            pa.field("local_hash", pa.string()),
            pa.field("row_count", pa.int64()),
            pa.field("snapshot_time", pa.string()),
            pa.field("updated_at", pa.string()),
        ])

        arrow_table = pa.table(
            {col: [new_row[col]] for col in arrow_schema.names},
            schema=arrow_schema,
        )

        table.overwrite(
            arrow_table,
            overwrite_filter=And(
                EqualTo("db_name", db_name),
                EqualTo("table_name", table_name),
            ),
        )
        log.info(f"Manifest updated for {db_name}.{table_name} hash={polaris_hash}")



# ---------------------------------------------------------------------------
# Mock backend (SQLite) — full working simulation of Polaris SCD logic
# ---------------------------------------------------------------------------

class MockPolarisBackend:
    """
    Simulates Polaris using local SQLite.
    Schema:
      polaris_rows     — one row per source row (with SCD-2 style versioning)
      polaris_manifest — one row per table with hash and metadata
    """

    def __init__(self, db_path: Path):
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self):
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS polaris_rows (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                db_name        TEXT NOT NULL,
                table_name     TEXT NOT NULL,
                row_key        TEXT NOT NULL,   -- SHA256 of full serialized row
                row_data       TEXT NOT NULL,   -- JSON
                status         TEXT NOT NULL DEFAULT 'active',  -- active | deleted
                created_at     TEXT NOT NULL,
                updated_at     TEXT NOT NULL,
                snapshot_time  TEXT NOT NULL,
                version        INTEGER NOT NULL DEFAULT 1
            );
            CREATE INDEX IF NOT EXISTS idx_polaris_rows_key
                ON polaris_rows(db_name, table_name, row_key, status);

            CREATE TABLE IF NOT EXISTS polaris_manifest (
                db_name        TEXT NOT NULL,
                table_name     TEXT NOT NULL,
                hash           TEXT,
                row_count      INTEGER,
                snapshot_time  TEXT,
                updated_at     TEXT,
                PRIMARY KEY (db_name, table_name)
            );
        """)
        self.conn.commit()

    def get_table_manifest(self, db_name: str, table_name: str) -> Optional[Dict]:
        row = self.conn.execute(
            "SELECT * FROM polaris_manifest WHERE db_name=? AND table_name=?",
            (db_name, table_name),
        ).fetchone()
        return dict(row) if row else None

    def get_active_rows(self, db_name: str, table_name: str) -> List[Dict]:
        rows = self.conn.execute(
            "SELECT row_key, row_data FROM polaris_rows "
            "WHERE db_name=? AND table_name=? AND status='active'",
            (db_name, table_name),
        ).fetchall()
        return [{"row_key": r["row_key"], "row_data": json.loads(r["row_data"])} for r in rows]

    def upsert_rows(
        self,
        db_name: str,
        table_name: str,
        new_rows: List[Dict],
        updated_rows: List[Dict],
        deleted_row_keys: List[str],
        snapshot_time: datetime,
    ) -> Dict:
        now = datetime.utcnow().isoformat()
        ts = snapshot_time.isoformat()
        cur = self.conn

        inserted = len(new_rows)
        for row in new_rows:
            cur.execute(
                "INSERT INTO polaris_rows (db_name, table_name, row_key, row_data, status, created_at, updated_at, snapshot_time, version) "
                "VALUES (?,?,?,?,?,?,?,?,1)",
                (db_name, table_name, row["row_key"], json.dumps(row["row_data"]), "active", now, now, ts),
            )

        updated = len(updated_rows)
        for row in updated_rows:
            # Mark old version inactive
            cur.execute(
                "UPDATE polaris_rows SET status='superseded', updated_at=? "
                "WHERE db_name=? AND table_name=? AND row_key=? AND status='active'",
                (now, db_name, table_name, row["row_key"]),
            )
            # Get version
            prev = cur.execute(
                "SELECT COALESCE(MAX(version),0) FROM polaris_rows WHERE db_name=? AND table_name=? AND row_key=?",
                (db_name, table_name, row["row_key"]),
            ).fetchone()[0]
            cur.execute(
                "INSERT INTO polaris_rows (db_name, table_name, row_key, row_data, status, created_at, updated_at, snapshot_time, version) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (db_name, table_name, row["row_key"], json.dumps(row["row_data"]), "active", now, now, ts, prev + 1),
            )

        deleted = len(deleted_row_keys)
        for key in deleted_row_keys:
            prev = cur.execute(
                "SELECT COALESCE(MAX(version),0) FROM polaris_rows WHERE db_name=? AND table_name=? AND row_key=?",
                (db_name, table_name, row["row_key"]),
            ).fetchone()[0]
            cur.execute(
                "UPDATE polaris_rows SET status='deleted', updated_at=? "
                "WHERE db_name=? AND table_name=? AND row_key=? AND status='active'",
                (now, db_name, table_name, key),
            )

        self.conn.commit()
        return {"inserted": inserted, "updated": updated, "deleted": deleted}

    def update_table_manifest(
        self,
        db_name: str,
        table_name: str,
        local_hash: str,
        row_count: int,
        snapshot_time: datetime,
    ):
        now = datetime.utcnow().isoformat()
        self.conn.execute(
            "INSERT INTO polaris_manifest (db_name, table_name, hash, row_count, snapshot_time, updated_at) "
            "VALUES (?,?,?,?,?,?) "
            "ON CONFLICT(db_name, table_name) DO UPDATE SET "
            "hash=excluded.hash, row_count=excluded.row_count, "
            "snapshot_time=excluded.snapshot_time, updated_at=excluded.updated_at",
            (db_name, table_name, local_hash, row_count, snapshot_time.isoformat(), now),
        )
        self.conn.commit()
