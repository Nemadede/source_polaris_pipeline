from __future__ import annotations

import hashlib
import json

from typing import List
import gzip
import logging
import re

from pathlib import Path
from typing import Dict, Set


log = logging.getLogger("polaris.helper")

# Matches:  INSERT INTO `table` (`col1`, `col2`) VALUES ('v1', 'v2');
# or        INSERT INTO "table" ("col1") VALUES ('v1');
_INSERT_RE = re.compile(
    r"INSERT INTO\s+[`\"]?\w+[`\"]?\s*\(([^)]+)\)\s*VALUES\s*(.+);",
    re.IGNORECASE,
)


# ------------------------------------------------------------------
# Dump parser
# ------------------------------------------------------------------

def _parse_dump(dump_file: Path, pk_col: str = 'id') -> Dict[str, dict]:
    """
    Parse INSERT statements from a gzip'd SQL dump.
    Returns {row_key: row_dict}.
    Streams line-by-line — constant memory regardless of file size.
    """
    rows: Dict[str, dict] = {}
    with gzip.open(dump_file, "rt", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line.startswith("INSERT"):
                continue
            m = _INSERT_RE.match(line)
            if not m:
                continue
            cols_raw, vals_raw = m.group(1), m.group(2)
            cols = [c.strip().strip("`\"'") for c in cols_raw.split(",")]

            # Parse potentially multiple value tuples: VALUES (1,'a'),(2,'b')
            for val_tuple in _split_value_tuples(vals_raw):
                values = _parse_value_list(val_tuple)
                if len(values) != len(cols):
                    log.debug(f"Column/value count mismatch, skipping: {line[:80]}")
                    continue
                row = dict(zip(cols, values))
                # print(row)
                row_key = str(row[pk_col])
                rows[row_key] = row

    return rows


def _hash_source(dump_file: Path, pk_col: str) -> str:
    """
    Parse the dump file and compute a deterministic hash from the
    structured row data. Returns both the hash and the parsed rows
    so we don't parse twice.
    """
    dump_rows = _parse_dump(dump_file, pk_col=pk_col)

    rows_for_hashing = [
        {"row_key": k, "row_data": v}
        for k, v in dump_rows.items()
    ]

    local_hash = _compute_rows_hash(rows_for_hashing)

    return local_hash


# ---------------------------------------------------------------------------
# SQL value parsing helpers (lightweight, not a full SQL parser)
# ---------------------------------------------------------------------------




def _split_value_tuples(vals_raw: str) -> List[str]:
    """Split  (1,'a',NULL),(2,'b','c')  into individual tuple strings."""
    tuples = []
    depth = 0
    current = []
    in_str = False
    escape = False
    for ch in vals_raw:
        if escape:
            current.append(ch)
            escape = False
            continue
        if ch == "\\":
            escape = True
            current.append(ch)
            continue
        if ch == "'" and not in_str:
            in_str = True
            current.append(ch)
        elif ch == "'" and in_str:
            in_str = False
            current.append(ch)
        elif ch == "(" and not in_str:
            depth += 1
            if depth == 1:
                current = []
            else:
                current.append(ch)
        elif ch == ")" and not in_str:
            depth -= 1
            if depth == 0:
                tuples.append("".join(current))
                current = []
            else:
                current.append(ch)
        else:
            current.append(ch)
    return tuples


def _parse_value_list(vals: str) -> List:
    """Parse comma-separated SQL values, respecting quoted strings."""
    items = []
    current = []
    in_str = False
    escape = False
    for ch in vals:
        if escape:
            current.append(ch)
            escape = False
            continue
        if ch == "\\":
            escape = True
            current.append(ch)
            continue
        if ch == "'" and not in_str:
            in_str = True
        elif ch == "'" and in_str:
            in_str = False
        elif ch == "," and not in_str:
            items.append(_coerce("".join(current).strip()))
            current = []
            continue
        else:
            current.append(ch)
    items.append(_coerce("".join(current).strip()))
    return items


def _coerce(val: str):
    """Convert SQL literal to Python value."""
    if val.upper() == "NULL":
        return None
    if val.startswith("'") and val.endswith("'"):
        return val[1:-1].replace("\\'", "'").replace("\\\\", "\\")
    try:
        if "." in val:
            return float(val)
        return int(val)
    except ValueError:
        return val


def _row_hash(row: dict) -> str:
    """Content-addressable hash of a row (order-independent)."""
    canonical = json.dumps(row, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode()).hexdigest()

def _compute_rows_hash(rows: list[dict]) -> str:
    """Compute a deterministic hash from row data."""

    import hashlib
    import json

    # Sort by row_key for determinism
    sorted_rows = sorted(rows, key=lambda r: r["row_key"])
    canonical = json.dumps(sorted_rows, sort_keys=True)

    return hashlib.sha256(canonical.encode()).hexdigest()