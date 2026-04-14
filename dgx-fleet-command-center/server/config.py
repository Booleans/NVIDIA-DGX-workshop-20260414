"""Configuration for Lakebase connection with local/deployed dual-mode support."""

import os


def get_pg_config() -> dict | None:
    """Return asyncpg connection kwargs, or None if Lakebase is not configured."""
    host = os.environ.get("PGHOST")
    if not host:
        return None
    return {
        "host": host,
        "port": int(os.environ.get("PGPORT", "5432")),
        "database": os.environ.get("PGDATABASE", "gpu_fleet_db"),
        "user": os.environ.get("PGUSER", "postgres"),
    }
