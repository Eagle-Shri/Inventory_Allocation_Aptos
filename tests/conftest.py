"""DB-backed tests run against a real Postgres (docker compose up -d postgres).
They use a separate `aptos_test` database, wiped before every test."""
import os

import asyncpg
import pytest

from app import db, inventory

ADMIN_DSN = os.getenv("TEST_ADMIN_DSN", "postgresql://aptos:aptos@127.0.0.1:5433/aptos")
TEST_DSN = os.getenv("TEST_DATABASE_URL", "postgresql://aptos:aptos@127.0.0.1:5433/aptos_test")


@pytest.fixture(scope="session")
def _test_database():
    import asyncio

    async def ensure():
        conn = await asyncpg.connect(ADMIN_DSN)
        try:
            if not await conn.fetchval("SELECT 1 FROM pg_database WHERE datname='aptos_test'"):
                await conn.execute("CREATE DATABASE aptos_test")
        finally:
            await conn.close()
        pool = await db.create_pool(TEST_DSN)
        await db.migrate(pool)
        await pool.close()

    asyncio.run(ensure())
    return TEST_DSN


@pytest.fixture
async def pool(_test_database):
    p = await db.create_pool(_test_database, max_size=60)
    async with p.acquire() as c:
        await c.execute(f"TRUNCATE {inventory.ALL_TABLES}")
    yield p
    await p.close()


async def pool_totals(pool, sku):
    async with pool.acquire() as c:
        r = await c.fetchrow("SELECT SUM(sellable)::int s, SUM(reserved)::int r, SUM(sold)::int d "
                             "FROM sku_pool WHERE sku=$1", sku)
    return {"sellable": r["s"], "reserved": r["r"], "sold": r["d"],
            "available": r["s"] - r["r"] - r["d"]}
