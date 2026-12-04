import asyncio
import json
import random
from pathlib import Path

import asyncpg

from app.config import settings

_SCHEMA = (Path(__file__).parent / "schema.sql").read_text(encoding="utf-8")
_MIGRATION_LOCK = 724_001  # arbitrary advisory-lock id: replicas migrate one at a time


async def _init_conn(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str | None = None, max_size: int | None = None) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn or settings.database_url, min_size=1,
                                     max_size=max_size or settings.db_pool_max, init=_init_conn)


async def migrate(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock($1)", _MIGRATION_LOCK)
        await conn.execute(_SCHEMA)


async def retry_tx(pool: asyncpg.Pool, fn, attempts: int = 6):
    """Run `fn(conn)` in a transaction; retry on deadlock/serialization failure.
    Lock ordering should make deadlocks impossible; this is the backstop."""
    for i in range(attempts):
        try:
            async with pool.acquire() as conn, conn.transaction():
                return await fn(conn)
        except (asyncpg.DeadlockDetectedError, asyncpg.SerializationError):
            if i == attempts - 1:
                raise
            await asyncio.sleep(random.uniform(0, 0.01 * 2 ** i))
