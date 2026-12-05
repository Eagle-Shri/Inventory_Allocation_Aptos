"""Reservation core under concurrency: the tests try to break zero-oversell."""
import asyncio
import random
import uuid

import pytest

from app import inventory
from app.inventory import OutOfStock
from tests.conftest import pool_totals

NODES = [{"node_id": "W1", "kind": "WAREHOUSE", "x_km": 0, "y_km": 0},
         {"node_id": "S7", "kind": "STORE", "x_km": 5, "y_km": 0}]


async def seed(pool, stock, shards=1):
    async with pool.acquire() as c, c.transaction():
        await inventory.load_stock(c, NODES, stock, shards)


async def try_reserve(pool, lines, ttl=300):
    rid = uuid.uuid4()
    try:
        async with pool.acquire() as c, c.transaction():
            await inventory.reserve(c, rid, lines, ttl)
        return rid
    except OutOfStock:
        return None


async def test_hold_and_expiry_without_api_call(pool):
    await seed(pool, [{"sku": "A", "node_id": "W1", "on_hand": 10}])
    assert await try_reserve(pool, {"A": 3}, ttl=1)
    assert await pool_totals(pool, "A") == {"sellable": 10, "reserved": 3, "sold": 0, "available": 7}
    await asyncio.sleep(1.2)
    assert await inventory.reap_expired(pool) == 1
    assert await pool_totals(pool, "A") == {"sellable": 10, "reserved": 0, "sold": 0, "available": 10}


async def test_safety_stock_is_never_offered_online(pool):
    # S7: 3 on hand, safety 2 -> 1 sellable. W1: 0 -> total online = 1.
    await seed(pool, [{"sku": "A", "node_id": "S7", "on_hand": 3, "safety_stock": 2}])
    assert await try_reserve(pool, {"A": 2}) is None
    assert await try_reserve(pool, {"A": 1})


@pytest.mark.parametrize("shards", [1, 4])
async def test_last_unit_race(pool, shards):
    await seed(pool, [{"sku": "B", "node_id": "W1", "on_hand": 1}], shards)
    results = await asyncio.gather(*[try_reserve(pool, {"B": 1}) for _ in range(50)])
    assert sum(r is not None for r in results) == 1
    assert (await pool_totals(pool, "B"))["reserved"] == 1


async def test_multi_shard_fallback_draws_across_shards(pool):
    await seed(pool, [{"sku": "A", "node_id": "W1", "on_hand": 4}], shards=4)  # 1 unit per shard
    rid = await try_reserve(pool, {"A": 3})
    assert rid
    async with pool.acquire() as c:
        assert await c.fetchval("SELECT COUNT(*) FROM reservation_lines WHERE reservation_id=$1", rid) == 3


async def test_failed_cart_rolls_back_earlier_skus(pool):
    await seed(pool, [{"sku": "A", "node_id": "W1", "on_hand": 5},
                      {"sku": "B", "node_id": "W1", "on_hand": 0}])
    assert await try_reserve(pool, {"A": 2, "B": 1}) is None
    assert (await pool_totals(pool, "A"))["reserved"] == 0


@pytest.mark.parametrize("shards", [1, 3])
async def test_concurrent_multi_sku_carts_never_oversell_or_deadlock(pool, shards):
    skus = [f"K{i}" for i in range(5)]
    await seed(pool, [{"sku": s, "node_id": "W1", "on_hand": 20} for s in skus], shards)
    rng = random.Random(7)
    carts = [{s: rng.randint(1, 3) for s in rng.sample(skus, rng.randint(1, 4))} for _ in range(300)]
    results = await asyncio.gather(*[try_reserve(pool, c) for c in carts])
    granted = [c for c, r in zip(carts, results) if r]
    for s in skus:
        t = await pool_totals(pool, s)
        assert t["reserved"] == sum(c.get(s, 0) for c in granted)
        assert t["reserved"] <= 20 and t["available"] >= 0


async def test_busy_shards_never_cause_false_out_of_stock(pool):
    # Exactly as many units as requests: every one must succeed even though, under this
    # contention, most callers find all 16 shards locked at the moment they arrive.
    await seed(pool, [{"sku": "HOT", "node_id": "W1", "on_hand": 200}], shards=16)
    results = await asyncio.gather(*[try_reserve(pool, {"HOT": 1}) for _ in range(200)])
    assert all(results)
    assert await pool_totals(pool, "HOT") == {"sellable": 200, "reserved": 200, "sold": 0, "available": 0}
    assert await try_reserve(pool, {"HOT": 1}) is None


async def test_two_reapers_release_each_hold_exactly_once(pool):
    await seed(pool, [{"sku": "A", "node_id": "W1", "on_hand": 50}], shards=2)
    for _ in range(40):
        assert await try_reserve(pool, {"A": 1}, ttl=1)
    await asyncio.sleep(1.2)
    reaped = await asyncio.gather(*[inventory.reap_expired(pool) for _ in range(4)])
    assert sum(reaped) == 40
    assert await pool_totals(pool, "A") == {"sellable": 50, "reserved": 0, "sold": 0, "available": 50}


async def test_checkout_vs_expiry_race_has_one_winner(pool):
    await seed(pool, [{"sku": "A", "node_id": "W1", "on_hand": 5}])
    rid = await try_reserve(pool, {"A": 1}, ttl=1)
    await asyncio.sleep(1.1)
    async with pool.acquire() as c:  # expired: checkout must lose even before the reaper runs
        assert not await inventory.mark_checked_out(c, rid)
    assert await inventory.reap_expired(pool) == 1
    assert (await pool_totals(pool, "A"))["reserved"] == 0
