"""Stock accounting: the only module that writes sku_pool / node_stock / reservation_lines.

Zero-oversell argument
----------------------
Every reservation is a conditional UPDATE on one `sku_pool` row:
    reserved = reserved + q  WHERE sellable - reserved - sold >= q
Postgres row locks make that check-and-set atomic per row, and the table-level
CHECK (reserved + sold <= sellable) rejects any write that would oversell even if
this code had a bug. Only rows of the SKUs in the cart are locked; there is no
global lock.

Lock ordering (deadlock freedom)
--------------------------------
Within a transaction, pool rows are touched in ascending SKU order. Within one SKU:
  1. take a random FREE shard with enough units (SKIP LOCKED): never waits;
  2. all busy: wait on ONE random shard with enough units, holding no sibling shard;
  3. stock fragmented across shards: lock ALL shards in ascending order and draw across.
Tiers 1-2 hold at most one shard of the SKU and never wait while holding one, and tier 3
waits only in ascending order -> no cycles. Tier 2 is what makes sharding pay off under
contention: before it existed, "all shards busy" fell through to tier 3 and serialised
every request on every shard (measured: no gain from 16 shards).
"""
from __future__ import annotations

import math
import uuid
from datetime import datetime

import asyncpg

from app.allocator import NodeOffer


class OutOfStock(Exception):
    def __init__(self, sku: str, requested: int, available: int):
        super().__init__(f"{sku}: requested {requested}, available {available}")
        self.sku, self.requested, self.available = sku, requested, available


class _Miss(Exception):
    """Roll back the current SAVEPOINT (dropping any lock it took) and try the next tier."""


# Tier 1: any shard that is free right now (SKIP LOCKED) and can cover qty. Never waits.
_FREE_SHARD = """
    WITH pick AS (
        SELECT shard FROM sku_pool
         WHERE sku = $1 AND sellable - reserved - sold >= $2
         ORDER BY random() LIMIT 1
         FOR UPDATE SKIP LOCKED)
    UPDATE sku_pool p SET reserved = p.reserved + $2
      FROM pick
     WHERE p.sku = $1 AND p.shard = pick.shard
    RETURNING p.shard"""

# Tier 2: all shards busy -> queue on ONE random shard that had enough stock in our
# snapshot, re-checking after the wait. `picked` NULL means no single shard can cover qty.
_ONE_SHARD = """
    WITH pick AS (
        SELECT shard FROM sku_pool
         WHERE sku = $1 AND sellable - reserved - sold >= $2
         ORDER BY random() LIMIT 1),
    upd AS (
        UPDATE sku_pool p SET reserved = p.reserved + $2
          FROM pick
         WHERE p.sku = $1 AND p.shard = pick.shard AND p.sellable - p.reserved - p.sold >= $2
        RETURNING p.shard)
    SELECT (SELECT shard FROM pick) AS picked, (SELECT shard FROM upd) AS got"""


async def _single_shard(conn: asyncpg.Connection, sku: str, qty: int) -> int | None:
    """Take qty from one shard, or return None if stock is too fragmented for that.

    Every attempt runs in its own SAVEPOINT. When a row lock meets a concurrently
    updated row, Postgres locks the newest version, re-checks the WHERE and, if that
    fails, skips the row but KEEPS the lock. A stray lock like that would break the
    ordered locking of the fallback and deadlock; rolling back the savepoint drops it.
    Statements are CTEs because a CTE with random()/FOR UPDATE is evaluated exactly once
    (as a subquery in UPDATE ... FROM it could be rescanned and hit a second shard).
    (Both bugs were found by test_concurrent_multi_sku_carts_never_oversell_or_deadlock.)
    """
    try:
        async with conn.transaction():
            rows = await conn.fetch(_FREE_SHARD, sku, qty)
            assert len(rows) <= 1, "must touch at most one shard"
            if not rows:
                raise _Miss
            return rows[0]["shard"]
    except _Miss:
        pass
    for _ in range(3):
        try:
            async with conn.transaction():
                r = await conn.fetchrow(_ONE_SHARD, sku, qty)
                if r["got"] is not None:
                    return r["got"]
                if r["picked"] is None:
                    return None          # no shard holds qty on its own: go to fallback
                raise _Miss              # someone drained it while we waited: retry
        except _Miss:
            continue
    return None


async def _reserve_sku(conn: asyncpg.Connection, sku: str, qty: int) -> list[tuple[int, int]]:
    shard = await _single_shard(conn, sku, qty)
    if shard is not None:
        return [(shard, qty)]

    # Fallback: lock every shard of the SKU in order and draw across them.
    rows = await conn.fetch(
        "SELECT shard, sellable - reserved - sold AS avail FROM sku_pool "
        "WHERE sku = $1 ORDER BY shard FOR UPDATE", sku)
    total = sum(r["avail"] for r in rows)
    if total < qty:
        raise OutOfStock(sku, qty, total)
    takes, left = [], qty
    for r in rows:
        take = min(left, r["avail"])
        if take > 0:
            await conn.execute(
                "UPDATE sku_pool SET reserved = reserved + $3 WHERE sku = $1 AND shard = $2",
                sku, r["shard"], take)
            takes.append((r["shard"], take))
            left -= take
        if left == 0:
            break
    return takes


async def reserve(conn: asyncpg.Connection, reservation_id: uuid.UUID,
                  lines: dict[str, int], ttl_s: int) -> datetime:
    """Hold `lines` for `ttl_s` seconds. Call inside a transaction: on OutOfStock the
    caller's rollback undoes partial holds of earlier SKUs (all-or-nothing cart)."""
    expires_at = await conn.fetchval(
        "INSERT INTO reservations (reservation_id, status, expires_at) "
        "VALUES ($1, 'ACTIVE', now() + make_interval(secs => $2)) RETURNING expires_at",
        reservation_id, ttl_s)
    for sku in sorted(lines):
        for shard, q in await _reserve_sku(conn, sku, lines[sku]):
            await conn.execute(
                "INSERT INTO reservation_lines (reservation_id, sku, shard, qty) VALUES ($1,$2,$3,$4)",
                reservation_id, sku, shard, q)
    return expires_at


async def _lines(conn: asyncpg.Connection, reservation_id: uuid.UUID) -> list[asyncpg.Record]:
    return await conn.fetch(
        "SELECT sku, shard, qty FROM reservation_lines WHERE reservation_id = $1 ORDER BY sku, shard",
        reservation_id)


async def release(conn: asyncpg.Connection, reservation_id: uuid.UUID,
                  from_statuses: tuple[str, ...], to_status: str,
                  only_if_expired: bool = False) -> bool:
    """Return held units to the pool exactly once.
    The status CAS guarantees a second caller (other replica, retry, reaper) is a no-op."""
    ok = await conn.fetchval(
        f"""UPDATE reservations SET status = $3, updated_at = now()
             WHERE reservation_id = $1 AND status = ANY($2::text[])
             {"AND expires_at <= now()" if only_if_expired else ""}
            RETURNING true""",
        reservation_id, list(from_statuses), to_status)
    if not ok:
        return False
    for ln in await _lines(conn, reservation_id):
        await conn.execute(
            "UPDATE sku_pool SET reserved = reserved - $3 WHERE sku = $1 AND shard = $2",
            ln["sku"], ln["shard"], ln["qty"])
    return True


async def mark_checked_out(conn: asyncpg.Connection, reservation_id: uuid.UUID) -> bool:
    """ACTIVE -> CHECKED_OUT, only if not yet expired. Races the reaper via the same CAS."""
    return bool(await conn.fetchval(
        "UPDATE reservations SET status = 'CHECKED_OUT', updated_at = now() "
        "WHERE reservation_id = $1 AND status = 'ACTIVE' AND expires_at > now() RETURNING true",
        reservation_id))


async def reap_expired(pool: asyncpg.Pool, max_batch: int = 200) -> int:
    """Expire overdue holds. One hold per transaction keeps lock order simple; SKIP LOCKED
    lets every replica run this concurrently without double-releasing."""
    n = 0
    while n < max_batch:
        async with pool.acquire() as conn, conn.transaction():
            rid = await conn.fetchval(
                "SELECT reservation_id FROM reservations "
                "WHERE status = 'ACTIVE' AND expires_at <= now() "
                "ORDER BY expires_at LIMIT 1 FOR UPDATE SKIP LOCKED")
            if rid is None:
                return n
            await release(conn, rid, ("ACTIVE",), "EXPIRED", only_if_expired=True)
        n += 1
    return n


async def node_offers(conn: asyncpg.Connection, skus: list[str], ship_to: tuple[float, float],
                      for_update: bool) -> list[NodeOffer]:
    """Online-usable stock per node for `skus`, with distance to ship_to.
    for_update=True locks the rows in (sku, node) order: allocators never deadlock each other,
    and a concurrent allocation cannot spend the units this plan is counting on."""
    rows = await conn.fetch(
        f"""SELECT ns.node_id, ns.sku, ns.on_hand - ns.safety_stock - ns.allocated AS avail,
                   n.x_km, n.y_km
              FROM node_stock ns JOIN nodes n USING (node_id)
             WHERE ns.sku = ANY($1::text[]) AND ns.allocated < ns.on_hand - ns.safety_stock
             ORDER BY ns.sku, ns.node_id
             {"FOR UPDATE OF ns" if for_update else ""}""", sorted(skus))
    by_node: dict[str, tuple[float, dict[str, int]]] = {}
    for r in rows:
        if r["avail"] <= 0:  # changed under us while we waited for the lock
            continue
        dist = round(math.hypot(r["x_km"] - ship_to[0], r["y_km"] - ship_to[1]), 3)
        by_node.setdefault(r["node_id"], (dist, {}))[1][r["sku"]] = r["avail"]
    return [NodeOffer(n, d, av) for n, (d, av) in by_node.items()]


ALL_TABLES = ("allocations, order_lines, saga_events, orders, reservation_lines, reservations, "
              "idempotency_keys, sku_pool, node_stock, nodes, products")


async def load_stock(conn: asyncpg.Connection, nodes: list[dict], stock: list[dict],
                     shards: int = 1, prices: dict[str, int] | None = None,
                     default_price_minor: int = 1000) -> None:
    """(Re)initialise inventory. The pool is derived from node stock, so the two levels
    agree by construction: sellable(sku) = sum over nodes of max(on_hand - safety, 0)."""
    await conn.execute(f"TRUNCATE {ALL_TABLES}")
    skus = sorted({s["sku"] for s in stock})
    await conn.executemany("INSERT INTO products VALUES ($1, $2)",
                           [(s, (prices or {}).get(s, default_price_minor)) for s in skus])
    await conn.executemany("INSERT INTO nodes VALUES ($1,$2,$3,$4)",
                           [(n["node_id"], n["kind"], n["x_km"], n["y_km"]) for n in nodes])
    await conn.executemany(
        "INSERT INTO node_stock (sku, node_id, on_hand, safety_stock) VALUES ($1,$2,$3,$4)",
        [(s["sku"], s["node_id"], s["on_hand"], s.get("safety_stock", 0)) for s in stock])
    await conn.execute(
        """INSERT INTO sku_pool (sku, shard, sellable)
           SELECT t.sku, g.shard,
                  t.total / $1 + CASE WHEN g.shard < t.total % $1 THEN 1 ELSE 0 END
             FROM (SELECT sku, SUM(GREATEST(on_hand - safety_stock, 0))::int AS total
                     FROM node_stock GROUP BY sku) t
            CROSS JOIN generate_series(0, $1 - 1) AS g(shard)""", shards)


async def sku_summary(conn: asyncpg.Connection, sku: str) -> dict | None:
    row = await conn.fetchrow(
        "SELECT SUM(sellable)::int sellable, SUM(reserved)::int reserved, SUM(sold)::int sold, "
        "COUNT(*)::int shards FROM sku_pool WHERE sku = $1", sku)
    if row["shards"] == 0:
        return None
    nodes = await conn.fetch(
        "SELECT node_id, on_hand, safety_stock, allocated FROM node_stock WHERE sku = $1 ORDER BY node_id", sku)
    return {"sku": sku, "sellable": row["sellable"], "reserved": row["reserved"], "sold": row["sold"],
            "available": row["sellable"] - row["reserved"] - row["sold"], "shards": row["shards"],
            "nodes": [dict(n) for n in nodes]}
