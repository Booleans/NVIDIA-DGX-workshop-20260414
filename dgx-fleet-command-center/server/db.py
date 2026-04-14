"""Database layer: asyncpg pool for Lakebase, with demo JSON fallback."""

import json
import pathlib
from typing import Any

try:
    import asyncpg
except ImportError:
    asyncpg = None  # type: ignore[assignment]

from server.config import get_pg_config

_pool = None
_demo_mode: bool = False

DEMO_DIR = pathlib.Path(__file__).resolve().parent.parent / "demo_data"


async def init_db():
    """Initialize the database connection pool, or activate demo mode."""
    global _pool, _demo_mode
    pg = get_pg_config()
    if pg is None:
        _demo_mode = True
        print("[db] Lakebase not configured — running in demo mode (static JSON)")
        return
    if asyncpg is None:
        _demo_mode = True
        print("[db] asyncpg not installed — running in demo mode")
        return
    try:
        _pool = await asyncpg.create_pool(**pg, min_size=2, max_size=10)
        _demo_mode = False
        print(f"[db] Connected to Lakebase at {pg['host']}:{pg['port']}/{pg['database']}")
    except Exception as exc:
        _demo_mode = True
        print(f"[db] Lakebase connection failed ({exc}) — falling back to demo mode")


async def close_db():
    global _pool
    if _pool:
        await _pool.close()
        _pool = None


def is_demo_mode() -> bool:
    return _demo_mode


async def fetch_all(query: str, *args) -> list[dict]:
    """Run a SELECT and return rows as dicts. Falls back to demo data."""
    if _pool is None:
        return []
    rows = await _pool.fetch(query, *args)
    return [dict(r) for r in rows]


async def fetch_one(query: str, *args) -> dict | None:
    if _pool is None:
        return None
    row = await _pool.fetchrow(query, *args)
    return dict(row) if row else None


async def execute(query: str, *args) -> str:
    if _pool is None:
        return "DEMO"
    return await _pool.execute(query, *args)


def load_demo(name: str) -> Any:
    """Load a demo JSON file by name (without extension)."""
    path = DEMO_DIR / f"{name}.json"
    if not path.exists():
        return []
    with open(path) as f:
        return json.load(f)
