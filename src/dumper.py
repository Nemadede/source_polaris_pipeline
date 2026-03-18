"""
TableDumper
-----------
Uses native CLI tools (mysqldump / pg_dump) to dump each table individually.

Memory strategy:
  - CLI tools stream directly to gzip-compressed files; Python never loads rows.
  - For row counting we use a fast COUNT(*) query via the DB driver.
  - Dump files are named:  <table>__<YYYYMMDD_HHMMSS>.sql.gz
"""

from __future__ import annotations

import gzip
import logging
import shutil
import subprocess
from datetime import datetime
from pathlib import Path
from typing import List, Tuple

from config import DatabaseConfig, SnapshotConfig

log = logging.getLogger("dumper")


class TableDumper:
    def __init__(self, config: SnapshotConfig, snapshot_time: datetime, output_root: Path):
        self.config = config
        self.snapshot_time = snapshot_time
        self.output_root = output_root
        self._ts = snapshot_time.strftime("%Y%m%d_%H%M%S")

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def list_tables(self, db: DatabaseConfig) -> List[dict]:
        # if db.tables:
        #     return db.tables
        if db.db_type == "mysql":
            return self._mysql_list_tables_with_pk(db)
        elif db.db_type == "postgresql":
            return self._pg_list_tables_with_pk(db)
        elif db.tables:
            return db.tables
        else:
            raise ValueError(f"Unsupported db_type: {db.db_type}")

    def dump_table(self, db: DatabaseConfig, table: str, dest_dir: Path) -> Tuple[Path, int]:
        """
        Dump a single table to a gzip-compressed SQL file.
        Returns (path_to_dump_file, row_count).
        """
        filename = f"{table}__{self._ts}.sql.gz"
        dump_file = dest_dir / filename

        row_count = self._count_rows(db, table)

        if db.db_type == "mysql":
            self._mysql_dump_table(db, table, dump_file)
        elif db.db_type == "postgresql":
            self._pg_dump_table(db, table, dump_file)
        else:
            raise ValueError(f"Unsupported db_type: {db.db_type}")

        return dump_file, row_count

    # ------------------------------------------------------------------
    # MySQL helpers
    # ------------------------------------------------------------------

    # def _mysql_list_tables(self, db: DatabaseConfig) -> List[str]:
    #     cmd = [
    #         "mysql",
    #         f"--host={db.host}",
    #         f"--port={db.port}",
    #         f"--user={db.user}",
    #         f"--password={db.password}",
    #         db.database,
    #         "-e", "SHOW TABLES;",
    #         "--batch",
    #         "--skip-column-names",
    #     ]
    #     result = self._run(cmd, capture=True, env=self._mysql_env(db))
    #     return [line.strip() for line in result.stdout.splitlines() if line.strip()]

    def _mysql_list_tables_with_pk(self, db: DatabaseConfig) -> List[dict]:
        cmd = [
            "mysql",
            f"--host={db.host}",
            f"--port={db.port}",
            f"--user={db.user}",
            f"--password={db.password}",
            db.database,
            "-e", """
                SELECT t.TABLE_NAME, k.COLUMN_NAME
                FROM information_schema.TABLES t
                LEFT JOIN information_schema.KEY_COLUMN_USAGE k
                    ON t.TABLE_NAME = k.TABLE_NAME
                    AND t.TABLE_SCHEMA = k.TABLE_SCHEMA
                    AND k.CONSTRAINT_NAME = 'PRIMARY'
                WHERE t.TABLE_SCHEMA = DATABASE()
                AND k.ORDINAL_POSITION = 1;
            """,
            "--batch",
            "--skip-column-names",
        ]
        result = self._run(cmd, capture=True, env=self._mysql_env(db))
        tables = []
        for line in result.stdout.splitlines():
            if line.strip():
                table_name, pk_col = line.strip().split("\t")
                tables.append({"table": table_name, "pk_col": pk_col})
        return tables

    def _mysql_dump_table(self, db: DatabaseConfig, table: str, dest: Path):
        """
        mysqldump data-only for a single table, piped through gzip.
        Flags:
          --no-create-info   : skip CREATE TABLE
          --skip-triggers    : skip triggers
          --complete-insert  : include column names (safer for schema diffs)
          --single-transaction: consistent snapshot without locking (InnoDB)
          --quick            : fetch rows one at a time (low memory)
        """
        dump_cmd = [
            "mysqldump",
            f"--host={db.host}",
            f"--port={db.port}",
            f"--user={db.user}",
            f"--password={db.password}",
            "--no-create-info",
            "--skip-triggers",
            "--complete-insert",
            "--single-transaction",
            "--quick",                # stream rows — key for large tables
            "--set-gtid-purged=OFF",
            *db.dump_args,
            db.database,
            table,
        ]
        self._pipe_to_gzip(dump_cmd, dest, env=self._mysql_env(db))

    def _mysql_env(self, db: DatabaseConfig) -> dict:
        import os
        env = os.environ.copy()
        # Avoid password in command line warning by using env var when possible
        env["MYSQL_PWD"] = db.password
        return env

    # ------------------------------------------------------------------
    # PostgreSQL helpers
    # ------------------------------------------------------------------

    # def _pg_list_tables(self, db: DatabaseConfig) -> List[str]:
    #     sql = (
    #         "SELECT tablename FROM pg_tables "
    #         "WHERE schemaname NOT IN ('pg_catalog','information_schema') "
    #         "ORDER BY tablename;"
    #     )
    #     cmd = [
    #         "psql",
    #         f"--host={db.host}",
    #         f"--port={db.port}",
    #         f"--username={db.user}",
    #         f"--dbname={db.database}",
    #         "-t", "-A",
    #         "-c", sql,
    #     ]
    #     result = self._run(cmd, capture=True, env=self._pg_env(db))
    #     print(result)
    #     return [line.strip() for line in result.stdout.splitlines() if line.strip()]

    def _pg_list_tables_with_pk(self, db: DatabaseConfig) -> List[dict]:
        sql = (
            "SELECT t.tablename, a.attname "
            "FROM pg_tables t "
            "LEFT JOIN pg_class c "
            "  ON c.relname = t.tablename "
            "LEFT JOIN pg_namespace n "
            "  ON n.oid = c.relnamespace "
            "  AND n.nspname = t.schemaname "
            "LEFT JOIN pg_index i "
            "  ON i.indrelid = c.oid "
            "  AND i.indisprimary = true "
            "LEFT JOIN pg_attribute a "
            "  ON a.attrelid = c.oid "
            "  AND a.attnum = i.indkey[0] "
            f"WHERE t.schemaname = '{db.schema}' "
            "ORDER BY t.tablename;"
        )

        cmd = [
            "psql",
            f"--host={db.host}",
            f"--port={db.port}",
            f"--username={db.user}",
            f"--dbname={db.database}",
            "-t", "-A",
            "-c", sql,
        ]
        result = self._run(cmd, capture=True, env=self._pg_env(db))
        # print(repr(result.stdout))
        tables = []
        for line in result.stdout.splitlines():
            if line.strip():
                parts = line.strip().split("|")
                tables.append({"table": parts[0], "pk_col": parts[1] if len(parts) > 1 else None})
        return tables

    def _pg_dump_table(self, db: DatabaseConfig, table: str, dest: Path):
        """
        pg_dump data-only for a single table.
        Flags:
          --data-only        : no DDL
          --inserts          : use INSERT statements (portable, diff-friendly)
          --column-inserts   : include column names
          --no-privileges    : skip GRANT/REVOKE
          --no-owner         : skip ALTER OWNER
        Note: For very large tables, --format=custom + pg_restore is faster,
              but INSERT format makes content-hashing and diffs practical.
        """
        dump_cmd = [
            "pg_dump",
            f"--host={db.host}",
            f"--port={db.port}",
            f"--username={db.user}",
            f"--dbname={db.database}",
            "--data-only",
            "--inserts",
            "--column-inserts",
            "--no-privileges",
            "--no-owner",
            f"--table={db.schema}.{table}",
            *db.dump_args,
        ]
        self._pipe_to_gzip(dump_cmd, dest, env=self._pg_env(db))

    def _pg_env(self, db: DatabaseConfig) -> dict:
        import os
        env = os.environ.copy()
        env["PGPASSWORD"] = db.password
        return env

    # ------------------------------------------------------------------
    # Row count (fast, driver-independent via subprocess)
    # ------------------------------------------------------------------

    def _count_rows(self, db: DatabaseConfig, table: str) -> int:
        try:
            if db.db_type == "mysql":
                cmd = [
                    "mysql",
                    f"--host={db.host}", f"--port={db.port}",
                    f"--user={db.user}", f"--password={db.password}",
                    db.database, "-e", f"SELECT COUNT(*) FROM `{table}`;",
                    "--batch", "--skip-column-names",
                ]
                r = self._run(cmd, capture=True, env=self._mysql_env(db))
                return int(r.stdout.strip())
            elif db.db_type == "postgresql":
                cmd = [
                    "psql",
                    f"--host={db.host}",
                    f"--port={db.port}",
                    f"--username={db.user}",
                    f"--dbname={db.database}",
                    "-t", "-A", "-c", f'SELECT COUNT(*) FROM "{db.schema}"."{table}";',
                ]
                r = self._run(cmd, capture=True, env=self._pg_env(db))
                return int(r.stdout.strip())
        except Exception as e:
            log.warning(f"Could not count rows for {table}: {e}")
            return -1

    # ------------------------------------------------------------------
    # Subprocess helpers
    # ------------------------------------------------------------------

    def _pipe_to_gzip(self, cmd: list, dest: Path, env: dict = None):
        """Run cmd and pipe stdout directly to a gzip file without buffering in Python."""
        import os
        with gzip.open(dest, "wb") as gz_out:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env or os.environ,
            )
            # Stream in 1 MB chunks — never loads full table into RAM
            chunk_size = 1024 * 1024
            while True:
                chunk = proc.stdout.read(chunk_size)
                if not chunk:
                    break
                gz_out.write(chunk)
            proc.wait()
            if proc.returncode != 0:
                err = proc.stderr.read().decode(errors="replace")
                raise RuntimeError(f"Dump command failed (rc={proc.returncode}): {err[:500]}")

    def _run(self, cmd: list, capture: bool = False, env: dict = None) -> subprocess.CompletedProcess:
        import os
        return subprocess.run(
            cmd,
            capture_output=capture,
            text=capture,
            env=env or os.environ,
            check=True,
        )
