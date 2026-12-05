"""Checkout saga: undo on decline, payment 'unknown', crash recovery, zombie fencing,
and money/stock invariants under concurrency."""
import asyncio
import random
import uuid

import httpx
import pytest

from app import inventory
from app.main import create_app
from app.saga import Checkout
from tests.conftest import pool_totals
from tests.fake_payments import FakePayments

# The "fewest shipments" example from the problem statement (customer at the origin).
NODES = [{"node_id": "W1", "kind": "WAREHOUSE", "x_km": 10, "y_km": 0},
         {"node_id": "S7", "kind": "STORE", "x_km": 0, "y_km": 5},
         {"node_id": "W2", "kind": "WAREHOUSE", "x_km": 40, "y_km": 0}]
STOCK = [{"sku": "A", "node_id": "W1", "on_hand": 5}, {"sku": "B", "node_id": "W1", "on_hand": 5},
         {"sku": "C", "node_id": "S7", "on_hand": 5},
         {"sku": "A", "node_id": "W2", "on_hand": 5}, {"sku": "B", "node_id": "W2", "on_hand": 5},
         {"sku": "C", "node_id": "W2", "on_hand": 5}]
HOME = (0.0, 0.0)


class Crash(BaseException):
    """Simulated kill -9: unwinds without running any further saga code."""


def make_saga(pool, payments, replica="r1", **kw):
    cfg = dict(replica=replica, lease_s=15, reservation_ttl_s=300, reconcile_after_s=0,
               give_up_s=120, alloc_budget=20_000)
    cfg.update(kw)
    return Checkout(pool, payments, **cfg)


async def seed(pool, nodes=NODES, stock=STOCK, shards=1):
    async with pool.acquire() as c, c.transaction():
        await inventory.load_stock(c, nodes, stock, shards, prices={"A": 1000, "B": 2000, "C": 500})


async def checkout(saga, lines, token="tok_ok", ship_to=HOME):
    oid = uuid.uuid4()
    code, body = await saga.start(oid, uuid.uuid4(), lines, ship_to, token)
    return oid, code, body


async def settle(*sagas, rounds=40):
    for _ in range(rounds):
        if sum([await s.recover() for s in sagas]) == 0:
            open_ = await sagas[0].pool.fetchval(
                "SELECT COUNT(*) FROM orders WHERE state IN ('PENDING_PAYMENT','PAYMENT_UNKNOWN','PAID')")
            if open_ == 0:
                return
            await asyncio.sleep(0.05)
    raise AssertionError("sagas did not settle")


async def expire_leases(pool):
    await pool.execute("UPDATE orders SET lease_until = now() WHERE lease_owner IS NOT NULL")


# --- happy path & allocation -----------------------------------------------------

async def test_confirmed_order_ships_in_one_shipment_from_far_node(pool):
    await seed(pool)
    saga = make_saga(pool, FakePayments())
    oid, code, body = await checkout(saga, {"A": 1, "B": 1, "C": 1})
    assert code == 201 and body["state"] == "CONFIRMED"
    assert body["amount_minor"] == 1000 + 2000 + 500
    assert [s["node_id"] for s in body["shipments"]] == ["W2"]
    for sku in "ABC":
        assert await pool_totals(pool, sku) == {"sellable": 10, "reserved": 0, "sold": 1, "available": 9}
    expl = await pool.fetchval("SELECT allocation_explain FROM orders WHERE order_id=$1", oid)
    assert expl["greedy_baseline"]["shipments"] == 2 and expl["shipments"] == 1


async def test_safety_stock_node_is_skipped(pool):
    nodes = NODES[:2]
    stock = [{"sku": "A", "node_id": "S7", "on_hand": 3, "safety_stock": 2},
             {"sku": "A", "node_id": "W1", "on_hand": 5}]
    await seed(pool, nodes, stock)
    _, code, body = await checkout(make_saga(pool, FakePayments()), {"A": 2})
    assert code == 201 and [s["node_id"] for s in body["shipments"]] == ["W1"]


# --- payment outcomes ------------------------------------------------------------

async def test_decline_releases_stock_and_allocates_nothing(pool):
    await seed(pool)
    oid, code, body = await checkout(make_saga(pool, FakePayments()), {"A": 2}, "tok_decline")
    assert code == 402 and body["state"] == "PAYMENT_DECLINED"
    assert await pool_totals(pool, "A") == {"sellable": 10, "reserved": 0, "sold": 0, "available": 10}
    assert await pool.fetchval("SELECT COUNT(*) FROM allocations") == 0
    assert await pool.fetchval("SELECT status FROM reservations r JOIN orders o USING (reservation_id) "
                               "WHERE o.order_id=$1", oid) == "RELEASED"


async def test_unknown_holds_stock_then_reconciles_to_charged_without_recharging(pool):
    await seed(pool)
    pay = FakePayments()
    saga = make_saga(pool, pay)
    oid, code, body = await checkout(saga, {"A": 1}, "tok_timeout_charged")
    assert code == 202 and body["state"] == "PAYMENT_UNKNOWN"
    assert (await pool_totals(pool, "A"))["reserved"] == 1          # NOT released
    await settle(saga)
    assert (await saga.render(oid))["state"] == "CONFIRMED"
    assert pay.charge_calls[str(oid)] == 1                            # status query resolved it


async def test_unknown_never_reached_provider_is_resent_with_same_id(pool):
    await seed(pool)
    pay = FakePayments()
    saga = make_saga(pool, pay)
    oid, code, _ = await checkout(saga, {"A": 1}, "tok_lost_once")
    assert code == 202
    await settle(saga)
    assert (await saga.render(oid))["state"] == "CONFIRMED"
    assert pay.ledger == {str(oid): "CHARGED"} and pay.charge_calls[str(oid)] == 2


async def test_unknown_past_deadline_is_voided_and_released(pool):
    await seed(pool)
    pay = FakePayments()
    saga = make_saga(pool, pay, give_up_s=0)
    oid, code, _ = await checkout(saga, {"A": 1}, "tok_timeout_lost")
    assert code == 202
    await settle(saga)
    assert (await saga.render(oid))["state"] == "FAILED"
    assert (await pool_totals(pool, "A"))["reserved"] == 0
    assert pay.ledger[str(oid)] == "VOIDED"                           # a late charge is now fenced
    assert await pay.charge(str(oid), 1000, "tok_ok") == "VOIDED"


# --- crash recovery & fencing ----------------------------------------------------

async def test_crash_after_payment_before_allocation_is_finished_by_other_replica(pool):
    await seed(pool)
    pay = FakePayments()
    r1, r2 = make_saga(pool, pay, "r1"), make_saga(pool, pay, "r2")

    async def die(*_):
        raise Crash
    r1._allocate = die
    with pytest.raises(Crash):
        await checkout(r1, {"A": 1, "B": 1})
    oid = await pool.fetchval("SELECT order_id FROM orders")
    assert await pool.fetchval("SELECT state FROM orders") == "PAID"
    assert await r2.recover() == 0                                    # lease still valid: hands off
    await expire_leases(pool)
    await settle(r2)
    assert (await r2.render(oid))["state"] == "CONFIRMED"
    assert pay.charge_calls[str(oid)] == 1
    assert await pool.fetchval("SELECT replica FROM saga_events WHERE to_state='CONFIRMED'") == "r2"


async def test_crash_after_charge_sent_but_before_outcome_recorded(pool):
    await seed(pool)
    pay = FakePayments()
    real_charge = pay.charge

    async def charge_then_die(*a):
        await real_charge(*a)   # the provider charged the card...
        raise Crash             # ...but this replica died before persisting the result

    r1 = make_saga(pool, pay, "r1")
    r1.payments = type("P", (), {"charge": staticmethod(charge_then_die),
                                 "status": pay.status, "cancel": pay.cancel})()
    with pytest.raises(Crash):
        await checkout(r1, {"A": 1})
    row = await pool.fetchrow("SELECT order_id, state, attempts FROM orders")
    assert (row["state"], row["attempts"]) == ("PENDING_PAYMENT", 1)
    await expire_leases(pool)
    await settle(make_saga(pool, pay, "r2"))
    assert (await r1.render(row["order_id"]))["state"] == "CONFIRMED"
    assert pay.charge_calls[str(row["order_id"])] == 1                # reconciled, not re-charged


async def test_zombie_replica_cannot_apply_a_stale_step(pool):
    await seed(pool)
    pay = FakePayments()
    r1, r2 = make_saga(pool, pay, "r1"), make_saga(pool, pay, "r2")
    real_allocate = r1._allocate

    async def die(*_):
        raise Crash
    r1._allocate = die
    with pytest.raises(Crash):
        await checkout(r1, {"A": 1})
    oid, zombie_owner = await pool.fetchrow("SELECT order_id, lease_owner FROM orders")
    await expire_leases(pool)
    await settle(r2)
    await real_allocate(oid, zombie_owner)                            # r1 "wakes up" late
    assert await pool.fetchval("SELECT SUM(qty) FROM allocations") == 1
    assert (await pool_totals(pool, "A"))["sold"] == 1


async def test_stale_owner_cannot_transition_while_new_owner_holds_same_state(pool):
    # Both replicas see PAYMENT_UNKNOWN. r2 owns the lease now; r1 is a zombie that
    # still believes it owns the saga and acts on a stale "declined" answer. Only the
    # lease check (not the state check) can stop it from releasing paid-for stock.
    await seed(pool)
    pay = FakePayments()
    r1, r2 = make_saga(pool, pay, "r1"), make_saga(pool, pay, "r2")
    oid, code, _ = await checkout(r1, {"A": 1}, "tok_timeout_charged")
    assert code == 202
    await pool.execute("UPDATE orders SET lease_owner = 'r2/current', "
                       "lease_until = now() + interval '1 min'")
    assert not await r1._apply_payment(oid, "r1/zombie", "PAYMENT_UNKNOWN", "DECLINED", 1)
    assert await pool.fetchval("SELECT state FROM orders") == "PAYMENT_UNKNOWN"
    assert (await pool_totals(pool, "A"))["reserved"] == 1


# --- reservation edge cases --------------------------------------------------------

async def test_checkout_of_expired_or_reused_reservation(pool):
    await seed(pool)
    saga = make_saga(pool, FakePayments())
    expired, live = uuid.uuid4(), uuid.uuid4()
    async with pool.acquire() as c, c.transaction():
        await inventory.reserve(c, expired, {"A": 1}, 300)
        await inventory.reserve(c, live, {"A": 1}, 300)
    await pool.execute("UPDATE reservations SET expires_at = now() WHERE reservation_id=$1", expired)
    assert (await saga.start(uuid.uuid4(), expired, None, HOME, "tok_ok"))[0] == 410
    assert (await saga.start(uuid.uuid4(), live, None, HOME, "tok_ok"))[0] == 201
    code, body = await saga.start(uuid.uuid4(), live, None, HOME, "tok_ok")
    assert (code, body["error"]) == (409, "RESERVATION_ALREADY_CHECKED_OUT")


async def test_last_unit_checkout_race_across_two_replicas(pool):
    await seed(pool, NODES[:1], [{"sku": "B", "node_id": "W1", "on_hand": 1}])
    pay = FakePayments()
    r1, r2 = make_saga(pool, pay, "r1"), make_saga(pool, pay, "r2")
    results = await asyncio.gather(checkout(r1, {"B": 1}), checkout(r2, {"B": 1}))
    assert sorted(code for _, code, _ in results) == [201, 409]
    assert (await pool_totals(pool, "B"))["sold"] == 1


# --- invariants under concurrency + chaos ------------------------------------------

@pytest.mark.parametrize("shards", [1, 4])
async def test_concurrent_checkouts_keep_stock_and_money_consistent(pool, shards):
    nodes = [{"node_id": f"N{i}", "kind": "STORE", "x_km": i * 7.0, "y_km": (i * 13) % 50}
             for i in range(8)]
    rng = random.Random(1)
    stock = [{"sku": s, "node_id": n["node_id"], "on_hand": rng.randint(0, 6),
              "safety_stock": rng.randint(0, 2)} for s in "ABCD" for n in nodes]
    await seed(pool, nodes, stock, shards)
    initial = {s: await pool_totals(pool, s) for s in "ABCD"}
    pay = FakePayments(seed=3)
    r1, r2 = make_saga(pool, pay, "r1"), make_saga(pool, pay, "r2")
    carts = [{s: rng.randint(1, 2) for s in rng.sample("ABCD", rng.randint(1, 3))} for _ in range(150)]
    results = await asyncio.gather(*[
        checkout(r1 if i % 2 else r2, c, "tok_random", (rng.uniform(0, 50), rng.uniform(0, 50)))
        for i, c in enumerate(carts)])
    assert {code for _, code, _ in results} <= {201, 202, 402, 409}
    await settle(r1, r2)

    confirmed = await pool.fetch("SELECT order_id, amount_minor FROM orders WHERE state='CONFIRMED'")
    for s in "ABCD":
        t = await pool_totals(pool, s)
        assert t["reserved"] == 0
        assert t["sold"] + t["available"] == initial[s]["sellable"]
        sold_lines = await pool.fetchval(
            "SELECT COALESCE(SUM(l.qty),0) FROM order_lines l JOIN orders o USING (order_id) "
            "WHERE o.state='CONFIRMED' AND l.sku=$1", s)
        allocated = await pool.fetchval("SELECT SUM(allocated) FROM node_stock WHERE sku=$1", s)
        assert t["sold"] == sold_lines == allocated
    assert await pool.fetchval(
        "SELECT COUNT(*) FROM node_stock WHERE allocated > GREATEST(on_hand - safety_stock, 0)") == 0
    # Money: charged at the provider <=> confirmed order, and amounts match.
    charged = {pid for pid, st in pay.ledger.items() if st == "CHARGED"}
    assert charged == {str(r["order_id"]) for r in confirmed}
    assert all(pay.amounts[str(r["order_id"])] == r["amount_minor"] for r in confirmed)


# --- HTTP idempotency of checkout ----------------------------------------------------

async def test_checkout_replays_return_same_order_and_create_one(pool, _test_database):
    await seed(pool)
    app = create_app(_test_database, start_workers=False, payments=FakePayments())
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            req = {"lines": [{"sku": "A", "qty": 1}], "ship_to": {"x_km": 0, "y_km": 0},
                   "card_token": "tok_ok"}
            rs = await asyncio.gather(*[c.post("/checkout", json=req, headers={"Idempotency-Key": "k-77"})
                                        for _ in range(10)])
            assert {r.status_code for r in rs} == {201}
            assert len({r.json()["order_id"] for r in rs}) == 1
            explain = await c.get(f"/orders/{rs[0].json()['order_id']}/allocation")
            assert explain.status_code == 200 and explain.json()["shipments"] == 1
    assert await pool.fetchval("SELECT COUNT(*) FROM orders") == 1
