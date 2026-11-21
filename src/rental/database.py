"""PostgreSQL pool, atomic migrations and explicit transaction ownership."""

import os
from pathlib import Path

import asyncpg


async def connect(url: str) -> asyncpg.Pool:
    pool = await asyncpg.create_pool(url, min_size=2, max_size=20, command_timeout=10)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(810001)")
            await conn.execute("CREATE TABLE IF NOT EXISTS schema_versions (name text PRIMARY KEY)")
            for path in sorted(Path(os.getenv("MIGRATIONS_DIR", "migrations")).glob("*.sql")):
                if not await conn.fetchval(
                    "SELECT 1 FROM schema_versions WHERE name=$1", path.name
                ):
                    await conn.execute(path.read_text())
                    await conn.execute("INSERT INTO schema_versions VALUES ($1)", path.name)
    return pool
