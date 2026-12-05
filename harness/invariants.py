"""Invariant checker: reads Postgres + the payment ledger directly, never trusts the API.

    python harness/invariants.py [--final]

Always:
  I1  per SKU:        sold + reserved + available == initial online units (from dataset.json)
  I2  per SKU:        sold == units in CONFIRMED order lines;  reserved == units in live holds
  I3  per SKU x node: on_hand unchanged; allocated == allocations of CONFIRMED orders
  I4  per SKU x node: allocated <= on_hand - safety_stock (no node below safety stock)
  I5  per SKU:        sum of node allocations == pool sold
  I6  per order:      CONFIRMED <=> allocated exactly its lines; nothing else is allocated
  I7  money:          provider CHARGED == CONFIRMED orders, same amounts; nothing else charged
With --final (system quiesced):
  F1  reserved == 0 everywhere;  F2  no open sagas;  F3  no ACTIVE/CHECKED_OUT holds
"""
import argparse
import asyncio
import json
import os
import sys
from collections import defaultdict

import asyncpg
import httpx

from common import DB, OUT, PAYMENT


async def check(final: bool) -> list[str]:
    ds = json.load(open(os.path.join(OUT, "dataset.json")))
    initial_online = defaultdict(int)
    initial_node = {}
    for s in ds["stock"]:
        initial_online[s["sku"]] += max(s["on_hand"] - s["safety_stock"], 0)
        initial_node[(s["sku"], s["node_id"])] = s

    conn = await asyncpg.connect(DB)
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):  # one snapshot
            pool = {r["sku"]: r for r in await conn.fetch(
                "SELECT sku, SUM(sellable)::int sellable, SUM(reserved)::int reserved, SUM(sold)::int sold "
                "FROM sku_pool GROUP BY sku")}
            confirmed_units = dict(await conn.fetch(
                "SELECT l.sku, SUM(l.qty)::int FROM order_lines l JOIN orders o USING (order_id) "
                "WHERE o.state = 'CONFIRMED' GROUP BY l.sku"))
            held_units = dict(await conn.fetch(
                "SELECT rl.sku, SUM(rl.qty)::int FROM reservation_lines rl JOIN reservations r USING (reservation_id) "
                "WHERE r.status IN ('ACTIVE', 'CHECKED_OUT') GROUP BY rl.sku"))
            nodes = await conn.fetch("SELECT sku, node_id, on_hand, safety_stock, allocated FROM node_stock")
            alloc_confirmed = {(r["sku"], r["node_id"]): r["q"] for r in await conn.fetch(
                "SELECT a.sku, a.node_id, SUM(a.qty)::int q FROM allocations a JOIN orders o USING (order_id) "
                "WHERE o.state = 'CONFIRMED' GROUP BY a.sku, a.node_id")}
            bad_orders = await conn.fetch(
                """SELECT o.order_id, o.state FROM orders o
                     LEFT JOIN (SELECT order_id, sku, SUM(qty) q FROM allocations GROUP BY order_id, sku) a
                            ON a.order_id = o.order_id
                     LEFT JOIN order_lines l ON l.order_id = o.order_id AND l.sku = a.sku
                    WHERE (o.state = 'CONFIRMED' AND (a.q IS NULL OR l.qty IS DISTINCT FROM a.q))
                       OR (o.state <> 'CONFIRMED' AND a.q IS NOT NULL)""")
            confirmed_unallocated = await conn.fetchval(
                "SELECT COUNT(*) FROM orders o WHERE state = 'CONFIRMED' AND "
                "(SELECT COALESCE(SUM(qty),0) FROM allocations WHERE order_id = o.order_id) <> "
                "(SELECT SUM(qty) FROM order_lines WHERE order_id = o.order_id)")
            orders = {str(r["order_id"]): r for r in await conn.fetch("SELECT order_id, state, amount_minor FROM orders")}
            open_sagas = await conn.fetchval("SELECT COUNT(*) FROM orders WHERE state IN "
                                             "('PENDING_PAYMENT','PAYMENT_UNKNOWN','PAID')")
            live_holds = await conn.fetchval("SELECT COUNT(*) FROM reservations WHERE status IN ('ACTIVE','CHECKED_OUT')")
    finally:
        await conn.close()

    errors: list[str] = []
    for sku, init in initial_online.items():
        p = pool.get(sku)
        if p is None:
            errors.append(f"I1 {sku}: missing from pool"); continue
        avail = p["sellable"] - p["reserved"] - p["sold"]
        if p["sellable"] != init or avail < 0 or p["sold"] + p["reserved"] + avail != init:
            errors.append(f"I1 {sku}: sold {p['sold']} + reserved {p['reserved']} + available {avail} != initial {init}")
        if p["sold"] != confirmed_units.get(sku, 0):
            errors.append(f"I2 {sku}: pool sold {p['sold']} != confirmed order units {confirmed_units.get(sku, 0)}")
        if p["reserved"] != held_units.get(sku, 0):
            errors.append(f"I2 {sku}: pool reserved {p['reserved']} != live hold units {held_units.get(sku, 0)}")
        if final and p["reserved"] != 0:
            errors.append(f"F1 {sku}: reserved {p['reserved']} != 0")

    node_sold = defaultdict(int)
    for n in nodes:
        k = (n["sku"], n["node_id"])
        init = initial_node.get(k)
        if init is None or n["on_hand"] != init["on_hand"]:
            errors.append(f"I3 {k}: on_hand changed or unknown row")
        if n["allocated"] != alloc_confirmed.get(k, 0):
            errors.append(f"I3 {k}: allocated {n['allocated']} != confirmed allocations {alloc_confirmed.get(k, 0)}")
        if n["allocated"] > max(n["on_hand"] - n["safety_stock"], 0):
            errors.append(f"I4 {k}: allocated {n['allocated']} dips into safety stock "
                          f"(on_hand {n['on_hand']}, safety {n['safety_stock']})")
        node_sold[n["sku"]] += n["allocated"]
    for sku, p in pool.items():
        if node_sold[sku] != p["sold"]:
            errors.append(f"I5 {sku}: node allocations {node_sold[sku]} != pool sold {p['sold']}")
    for r in bad_orders[:10]:
        errors.append(f"I6 order {r['order_id']} ({r['state']}): allocation does not match its lines")
    if confirmed_unallocated:
        errors.append(f"I6 {confirmed_unallocated} CONFIRMED orders not fully allocated")

    ledger = httpx.get(f"{PAYMENT}/ledger", timeout=30).json()
    charged = {pid: v for pid, v in ledger.items() if v["status"] == "CHARGED"}
    confirmed = {oid: o for oid, o in orders.items() if o["state"] == "CONFIRMED"}
    for oid in charged.keys() - confirmed.keys():
        st = orders[oid]["state"] if oid in orders else "no such order"
        if not (oid in orders and orders[oid]["state"] in ("PAID", "PAYMENT_UNKNOWN", "PENDING_PAYMENT") and not final):
            errors.append(f"I7 charged but not confirmed: {oid} ({st})")
    for oid in confirmed.keys() - charged.keys():
        errors.append(f"I7 confirmed but not charged: {oid}")
    for oid in confirmed.keys() & charged.keys():
        if charged[oid]["amount_minor"] != confirmed[oid]["amount_minor"]:
            errors.append(f"I7 amount mismatch {oid}: charged {charged[oid]['amount_minor']} "
                          f"vs order {confirmed[oid]['amount_minor']}")
    if final and open_sagas:
        errors.append(f"F2 {open_sagas} sagas still open")
    if final and live_holds:
        errors.append(f"F3 {live_holds} holds still ACTIVE/CHECKED_OUT")

    by_state = defaultdict(int)
    for o in orders.values():
        by_state[o["state"]] += 1
    sold, reserved = sum(p["sold"] for p in pool.values()), sum(p["reserved"] for p in pool.values())
    print(f"  orders by state: {dict(sorted(by_state.items()))}")
    print(f"  units: initial {sum(initial_online.values())}, sold {sold}, reserved {reserved}; "
          f"charged at provider: {len(charged)} orders, "
          f"{sum(v['amount_minor'] for v in charged.values())} minor units")
    return errors


def main(final: bool) -> int:
    errors = asyncio.run(check(final))
    for e in errors[:50]:
        print("  VIOLATION", e)
    print(f"  invariants ({'final' if final else 'live'}): "
          f"{'ALL HOLD' if not errors else f'{len(errors)} VIOLATIONS'}")
    return 1 if errors else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--final", action="store_true")
    sys.exit(main(ap.parse_args().final))
