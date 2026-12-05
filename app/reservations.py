"""Reservation use-cases. Handlers return (http_status, body) so the idempotency layer
can store and replay them verbatim."""
from __future__ import annotations

import uuid

import asyncpg

from app import inventory
from app.db import retry_tx
from app.inventory import OutOfStock


async def render(conn: asyncpg.Connection, reservation_id: uuid.UUID) -> dict | None:
    r = await conn.fetchrow("SELECT reservation_id, status, expires_at FROM reservations "
                            "WHERE reservation_id = $1", reservation_id)
    if r is None:
        return None
    lines = await conn.fetch("SELECT sku, SUM(qty)::int qty FROM reservation_lines "
                             "WHERE reservation_id = $1 GROUP BY sku ORDER BY sku", reservation_id)
    return {"reservation_id": str(r["reservation_id"]), "status": r["status"],
            "expires_at": r["expires_at"].isoformat(),
            "lines": [{"sku": ln["sku"], "qty": ln["qty"]} for ln in lines]}


def out_of_stock_body(e: OutOfStock) -> dict:
    return {"error": "OUT_OF_STOCK", "sku": e.sku, "requested": e.requested, "available": e.available}


async def create(pool: asyncpg.Pool, reservation_id: uuid.UUID, lines: dict[str, int],
                 ttl_s: int) -> tuple[int, dict]:
    """Idempotent by reservation_id: a re-run after a crash returns the existing hold."""
    async def tx(conn):
        if not await conn.fetchval("SELECT true FROM reservations WHERE reservation_id = $1",
                                   reservation_id):
            await inventory.reserve(conn, reservation_id, lines, ttl_s)

    try:
        await retry_tx(pool, tx)  # render AFTER commit: shorter hold on the hot pool row
        async with pool.acquire() as conn:
            return 201, await render(conn, reservation_id)
    except OutOfStock as e:
        return 409, out_of_stock_body(e)
    except asyncpg.UniqueViolationError:
        # A concurrent re-run (idempotency takeover) inserted the same id first.
        async with pool.acquire() as conn:
            return 201, await render(conn, reservation_id)
