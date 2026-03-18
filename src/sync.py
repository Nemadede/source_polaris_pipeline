"""
PolarisSync
-----------
Parses a dump file, loads current Polaris state, computes the diff, applies
changes (new / updated / deleted rows), and compares hashes.

Row identity strategy:
  - We serialize each row from the dump to a canonical JSON string (keys sorted).
  - SHA-256 of that canonical JSON = row_key.
  - We compare the SET of row_keys in the dump vs in Polaris.
  - We don't trust source timestamps → pure content comparison.
"""

from __future__ import annotations

import gzip
import logging
import re
from datetime import datetime
from pathlib import Path
from typing import Dict, Set

from client import PolarisClient
from src.helper import _split_value_tuples, _parse_value_list, _row_hash, _parse_dump

log = logging.getLogger("polaris.sync")


class PolarisSync:
    def __init__(self, client: PolarisClient):
        self.client = client

    def sync_table(
        self,
        db_name: str,
        table_name: str,
        dump_file: Path,
        local_hash: str,
        snapshot_time: datetime,
        pk_col: str #TODO: manage composite keys
    ) -> Dict:
        """
        Full sync cycle for one table. Returns a diff summary dict.
        """
        # 1. Parse dump into row dict {row_key -> row_data}
        dump_rows = _parse_dump(dump_file, pk_col)

        # 2. Fetch current state from Polaris
        polaris_rows = self.client.get_all_rows(db_name, table_name)
        # former_polaris_hash = self.client.get_polaris_hash(db_name, table_name)
        polaris_set: Dict[str, dict] = {r["row_key"]: r["row_data"] for r in polaris_rows}
        dump_set: Dict[str, dict] = dump_rows

        # print(polaris_set)

        # 3. Diff
        dump_keys: Set[str] = set(dump_set.keys())
        polaris_keys: Set[str] = set(polaris_set.keys())

        new_keys = dump_keys - polaris_keys
        deleted_keys = polaris_keys - dump_keys
        common_keys = dump_keys & polaris_keys

        # "updated" = key existed but content changed (shouldn't happen with content-hash keys,
        #   but guard for key collision or re-keying)
        updated_keys = {k for k in common_keys if dump_set[k] != polaris_set[k]}
        unchanged_keys = common_keys - updated_keys

        new_rows = [{"row_key": k, "row_data": dump_set[k]} for k in new_keys]
        updated_rows = [{"row_key": k, "row_data": dump_set[k]} for k in updated_keys]
        deleted_row_keys = list(deleted_keys)

        polaris_derived_hash = ""
        # 4. Apply changes
                # if new_rows or updated_rows or deleted_row_keys:
        res = self.client.upsert_rows(
                db_name, table_name, new_rows, updated_rows, deleted_row_keys, snapshot_time
            )
        polaris_derived_hash = res['polaris_hash']


        # 5. Update manifest hash in Polaris
        self.client.update_table_manifest(
            db_name, table_name, polaris_derived_hash, local_hash, len(dump_keys), snapshot_time
        )

        # 6. Hash comparison
        hash_match = (polaris_derived_hash == local_hash) if polaris_derived_hash else None

        res = {
            "hash_match": hash_match,
            "local_hash": local_hash,
            "polaris_hash": polaris_derived_hash,
            "hash_diff": polaris_derived_hash and (polaris_derived_hash != local_hash),
            "new_rows": len(new_rows),
            "updated_rows": len(updated_rows),
            "deleted_rows": len(deleted_row_keys),
            "unchanged_rows": len(unchanged_keys),
            "total_dump_rows": len(dump_keys),
            "total_polaris_rows_before": len(polaris_keys),
        }

        return res

