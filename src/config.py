"""
config.py
---------
Reads config.yaml from the project root and exposes typed config objects.

Usage anywhere in the project:
    from core.config import config
    print(config.polaris.catalog_uri)
    print(config.databases[0].name)
"""

from __future__ import annotations

import os
import yaml
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional


# ---------------------------------------------------------------------------
# Dataclasses
# ---------------------------------------------------------------------------

@dataclass
class DatabaseConfig:
    name: str
    db_type: str          # "mysql" | "postgresql"
    host: str
    port: int
    user: str
    password: str
    database: str
    schema: Optional[str] = None
    tables: Optional[List[dict]] = None   # None = all tables
    dump_args: List[str] = field(default_factory=list)


@dataclass
class PolarisConfig:
    catalog_uri: str
    warehouse: str
    namespace: str
    scope: str
    token: Optional[str] = None
    mock: bool = False


@dataclass
class SnapshotConfig:
    output_dir: str
    databases: List[DatabaseConfig]
    polaris: PolarisConfig
    chunk_size: int = 10_000
    parallel_tables: int = 4


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------

def _find_config_file() -> Path:
    """
    Search for config.yaml starting from this file's location upward,
    so it works regardless of the working directory.
    """
    # 1. Explicit env var override
    env_path = os.environ.get("SNAPSHOT_CONFIG")
    if env_path:
        p = Path(env_path)
        if p.exists():
            return p
        raise FileNotFoundError(f"SNAPSHOT_CONFIG set but not found: {env_path}")

    # 2. Walk up from this file's directory to find config.yaml
    search = Path(__file__).resolve().parent
    for _ in range(5):  # max 5 levels up
        candidate = search / "config.yaml"
        if candidate.exists():
            return candidate
        search = search.parent

    raise FileNotFoundError(
        "config.yaml not found. Place it in the project root or set "
        "the SNAPSHOT_CONFIG environment variable."
    )


def load_config(path: Optional[str] = None) -> SnapshotConfig:
    config_path = Path(path) if path else _find_config_file()

    with open(config_path) as f:
        raw = yaml.safe_load(f)

    databases = [
        DatabaseConfig(
            name=db["name"],
            db_type=db["db_type"],
            host=db["host"],
            port=int(db["port"]),
            user=db["user"],
            password=str(db["password"]),
            database=db["database"],
            tables=db.get("tables"),
            schema=db.get("schema"),
            dump_args=db.get("dump_args", []),
        )
        for db in raw["databases"]
    ]

    polaris_raw = raw["polaris"]
    polaris = PolarisConfig(
        catalog_uri=polaris_raw["catalog_uri"],
        warehouse=polaris_raw["warehouse"],
        namespace=polaris_raw["namespace"],
        scope=polaris_raw.get("scope"),
        token=polaris_raw.get("token"),
        mock=polaris_raw.get("mock", False),
    )

    return SnapshotConfig(
        output_dir=raw.get("output_dir", "./snapshots"),
        databases=databases,
        polaris=polaris,
        chunk_size=raw.get("chunk_size", 10_000),
        parallel_tables=raw.get("parallel_tables", 4),
    )


# ---------------------------------------------------------------------------
# Module-level singleton — import this directly
# ---------------------------------------------------------------------------

config: SnapshotConfig = load_config()
