"""HTTP-level behaviour of POST /reservations, including idempotent replay."""
import asyncio

import httpx
import pytest

from app import inventory
from app.main import create_app

NODES = [{"node_id": "W1", "kind": "WAREHOUSE", "x_km": 0, "y_km": 0}]


@pytest.fixture
async def client(pool, _test_database):
    app = create_app(_test_database, start_workers=False)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                     base_url="http://test") as c:
            yield c


async def seed(pool, units):
    async with pool.acquire() as c, c.transaction():
        await inventory.load_stock(c, NODES, [{"sku": "A", "node_id": "W1", "on_hand": units}])


def reserve(client, key, qty=1):
    return client.post("/reservations", json={"lines": [{"sku": "A", "qty": qty}]},
                       headers={"Idempotency-Key": key})


async def test_reserve_then_inventory_reflects_hold(client, pool):
    await seed(pool, 10)
    r = await reserve(client, "k1", 3)
    assert r.status_code == 201 and r.json()["status"] == "ACTIVE"
    inv = (await client.get("/inventory/A")).json()
    assert (inv["available"], inv["reserved"]) == (7, 3)


async def test_missing_idempotency_key_is_rejected(client, pool):
    await seed(pool, 10)
    r = await client.post("/reservations", json={"lines": [{"sku": "A", "qty": 1}]})
    assert r.status_code == 400


async def test_replay_returns_identical_response_and_holds_once(client, pool):
    await seed(pool, 10)
    first = await reserve(client, "k1", 2)
    again = await reserve(client, "k1", 2)
    assert again.status_code == first.status_code and again.json() == first.json()
    assert again.headers["Idempotent-Replayed"] == "true"
    assert (await client.get("/inventory/A")).json()["reserved"] == 2


async def test_concurrent_replays_create_one_reservation(client, pool):
    await seed(pool, 10)
    rs = await asyncio.gather(*[reserve(client, "same-key", 1) for _ in range(25)])
    assert {r.status_code for r in rs} == {201}
    assert len({r.json()["reservation_id"] for r in rs}) == 1
    assert (await client.get("/inventory/A")).json()["reserved"] == 1


async def test_out_of_stock_answer_is_replayed_even_after_stock_frees_up(client, pool):
    await seed(pool, 1)
    assert (await reserve(client, "winner")).status_code == 201
    lost = await reserve(client, "loser")
    assert lost.status_code == 409 and lost.json()["error"] == "OUT_OF_STOCK"
    await pool.execute("UPDATE reservations SET expires_at = now() - interval '1 s'")
    await inventory.reap_expired(pool)
    again = await reserve(client, "loser")
    assert (again.status_code, again.json()) == (409, lost.json())


async def test_key_reused_with_different_body_is_422(client, pool):
    await seed(pool, 10)
    await reserve(client, "k1", 1)
    assert (await reserve(client, "k1", 2)).status_code == 422


async def test_last_unit_race_over_http(client, pool):
    await seed(pool, 1)
    rs = await asyncio.gather(*[reserve(client, f"race-{i}") for i in range(30)])
    codes = sorted(r.status_code for r in rs)
    assert codes.count(201) == 1 and codes.count(409) == 29
