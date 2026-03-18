"""
ManifestManager
---------------
Hashes dump files and writes a manifest.json per database and a root manifest.

Hashing strategy:
  - SHA-256 of the raw gzip file content (content-addressable).
  - The gzip includes the dump timestamp as a comment (injected by dumper),
    ensuring that even an identical table re-dumped at a different time T
    will produce a different file hash if mysqldump/pg_dump embeds timestamps.
  - For content-only hashing (ignoring dump metadata), we also expose
    hash_sql_content() which decompresses and strips comment headers before hashing.
    Use this for the "did the data actually change?" comparison.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import re
from datetime import datetime
from pathlib import Path
from typing import Dict, Any

from src.helper import _parse_dump, _compute_rows_hash, _hash_source

log = logging.getLogger("hasher")

# Regex to strip mysqldump / pg_dump header comment lines
_COMMENT_RE = re.compile(
    rb"^--\s*(Dump completed|Host:|Server version:|PostgreSQL database dump|pg_dump version|Dumped from|Dumped by|.*\d{4}-\d{2}-\d{2})",
    re.MULTILINE,
)


class ManifestManager:
    def __init__(self, output_root: Path):
        self.output_root = output_root
        self._root_manifest: Dict[str, Any] = {"databases": {}}

    # ------------------------------------------------------------------
    # Hashing
    # ------------------------------------------------------------------

    def hash_file(self, path: Path, *, pk_col: str = 'id', content_only: bool = True) -> str:
        """
        Hash a dump file.

        content_only=True  → strips dump-tool header comments before hashing.
                             Two identical tables dumped at different times
                             will have the SAME hash iff data is unchanged.
                             This is what we use for change detection.

        content_only=False → raw file hash (includes gzip metadata / timestamps).
                             Useful for verifying file integrity.
        """
        if content_only:
            return _hash_source(path, pk_col)
        return self._hash_raw_file(path)

    def _hash_raw_file(self, path: Path) -> str:
        h = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()

    def _hash_sql_content(self, path: Path) -> str:
        """
        Decompress and hash only the SQL data lines, stripping tool-generated
        header/footer comments that contain timestamps or version strings.
        Streams through the file without loading it all into memory.
        """
        h = hashlib.sha256()
        with gzip.open(path, "rb") as gz:
            for raw_line in gz:
                # Skip comment lines that contain dump-time metadata
                if raw_line.startswith(b"--"):
                    if _COMMENT_RE.match(raw_line):
                        continue
                    # Keep meaningful SQL comments (e.g. table names)
                h.update(raw_line)
        return h.hexdigest()


    # ------------------------------------------------------------------
    # Manifest writing
    # ------------------------------------------------------------------

    def write_db_manifest(self, db_name: str, db_type: str, table_hashes: Dict[str, Dict], snapshot_time: datetime,
    ):
        """Write a per-database manifest.json."""
        manifest = {
            "database": db_name,
            "db_type": db_type,
            "snapshot_time": snapshot_time.isoformat(),
            "tables": table_hashes,
        }
        manifest_path = self.output_root / db_name / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2))
        log.info(f"  Wrote manifest: {manifest_path}")

        # Accumulate into root manifest
        self._root_manifest["databases"][db_name] = {
            "db_type": db_type,
            "snapshot_time": snapshot_time.isoformat(),
            "table_count": len(table_hashes),
            "tables": {t: v["hash"] for t, v in table_hashes.items()},
        }

    def finalize(self, snapshot_time: datetime):
        """Write the root manifest.json at the snapshot root."""
        self._root_manifest["snapshot_time"] = snapshot_time.isoformat()
        self._root_manifest["created_at"] = datetime.utcnow().isoformat()
        root_path = self.output_root / "manifest.json"
        root_path.write_text(json.dumps(self._root_manifest, indent=2))
        log.info(f"Root manifest written: {root_path}")
