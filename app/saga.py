r"""Checkout saga: confirm reservation -> charge -> allocate -> confirm.

Persisted state = the `orders` row (state, lease_owner, lease_until, attempts,
next_attempt_at). Nothing about a saga lives only in memory.

    PENDING_PAYMENT --CHARGED--> PAID --allocate--> CONFIRMED
         |   \--DECLINED--> PAYMENT_DECLINED   (undo: release hold)
         \--no answer--> PAYMENT_UNKNOWN --reconcile--> PAID | PAYMENT_DECLINED | FAILED

Who resumes: whoever holds the lease. The request handler holds it first; if its
replica dies (kill -9) the lease expires and any replica's recoverer claims it
(SKIP LOCKED) and continues from the persisted state.

Fencing: every transition is
    UPDATE orders ... WHERE order_id = $id AND state = $expected AND lease_owner = $me
so a replica that lost its lease (paused, partitioned) cannot apply a stale step.
External side effects are made safe to repeat instead: the provider deduplicates
charges by payment_id (= order id), so a double "charge" can never double-charge.
"""
from __future__ import annotations

import asyncio
import uuid

import asyncpg

from app import inventory, payments as pay
from app.allocator import Unfulfillable, explain, optimal_plan
from app.db import retry_tx
from app.inventory import OutOfStock
from app.reservations import out_of_stock_body

OPEN_STATES = ["PENDING_PAYMENT", "PAYMENT_UNKNOWN", "PAID"]
ABANDONED = "ABANDONED"  # internal outcome: payment fenced off (voided/refunded) -> fail + release


class Rejected(Exception):
    def __init__(self, code: int, body: dict):
        super().__init__(body)
        self.code, self.body = code, body


class _LostLease(Exception):
    """Our CAS failed: someone else owns this saga now. Roll back and stop."""


class Checkout:
    def __init__(self, pool: asyncpg.Pool, payments: pay.PaymentProvider, *, replica: str,
                 lease_s: int, reservation_ttl_s: int, reconcile_after_s: float,
                 give_up_s: float, alloc_budget: int):
        self.pool, self.payments, self.replica = pool, payments, replica
        self.lease_s, self.ttl_s = lease_s, reservation_ttl_s
        self.reconcile_after_s, self.give_up_s = reconcile_after_s, give_up_s
        self.alloc_budget = alloc_budget

    def _owner(self) -> str:
        return f"{self.replica}/{uuid.uuid4().hex[:12]}"

    # ------------------------------------------------------------------ entry point
    async def start(self, order_id: uuid.UUID, reservation_id: uuid.UUID,
                    inline_lines: dict[str, int] | None, ship_to: tuple[float, float],
                    card_token: str) -> tuple[int, dict]:
        """Idempotent by order_id (derived from the Idempotency-Key by the caller)."""
        owner = self._owner()
        try:
            created = await retry_tx(self.pool, lambda c: self._create(
                c, order_id, reservation_id, inline_lines, ship_to, card_token, owner))
        except Rejected as e:
            return e.code, e.body
        except OutOfStock as e:
            return 409, out_of_stock_body(e)
        except asyncpg.UniqueViolationError:
            created = False  # a concurrent re-run of the same key created it first
        if created:
            await self.drive(order_id, owner)
        return await self.response(order_id)

    async def _create(self, conn, order_id, reservation_id, inline_lines, ship_to, card_token,
                      owner) -> bool:
        if await conn.fetchval("SELECT true FROM orders WHERE order_id = $1", order_id):
            return False
        if inline_lines:  # one-shot checkout: hold and check out in the same transaction
            await inventory.reserve(conn, reservation_id, inline_lines, self.ttl_s)
        if not await inventory.mark_checked_out(conn, reservation_id):
            status = await conn.fetchval(
                "SELECT status FROM reservations WHERE reservation_id = $1", reservation_id)
            if status is None:
                raise Rejected(404, {"error": "RESERVATION_NOT_FOUND"})
            if status in ("ACTIVE", "EXPIRED", "RELEASED"):  # ACTIVE here = expired, not yet reaped
                raise Rejected(410, {"error": "RESERVATION_EXPIRED"})
            raise Rejected(409, {"error": "RESERVATION_ALREADY_CHECKED_OUT"})
        lines = await conn.fetch(
            "SELECT rl.sku, SUM(rl.qty)::int qty, p.price_minor FROM reservation_lines rl "
            "JOIN products p USING (sku) WHERE rl.reservation_id = $1 "
            "GROUP BY rl.sku, p.price_minor ORDER BY rl.sku", reservation_id)
        amount = sum(ln["qty"] * ln["price_minor"] for ln in lines)
        await conn.execute(
            """INSERT INTO orders (order_id, reservation_id, state, amount_minor, ship_x_km, ship_y_km,
                                   card_token, lease_owner, lease_until)
               VALUES ($1, $2, 'PENDING_PAYMENT', $3, $4, $5, $6, $7, now() + make_interval(secs => $8))""",
            order_id, reservation_id, amount, ship_to[0], ship_to[1], card_token, owner, self.lease_s)
        await conn.executemany(
            "INSERT INTO order_lines (order_id, sku, qty, unit_price_minor) VALUES ($1, $2, $3, $4)",
            [(order_id, ln["sku"], ln["qty"], ln["price_minor"]) for ln in lines])
        await self._event(conn, order_id, None, "PENDING_PAYMENT", {"amount_minor": amount})
        return True

    # ------------------------------------------------------------------ transitions
    async def _event(self, conn, order_id, frm, to, detail=None):
        await conn.execute("INSERT INTO saga_events (order_id, from_state, to_state, replica, detail) "
                           "VALUES ($1, $2, $3, $4, $5)", order_id, frm, to, self.replica, detail)

    async def _transition(self, conn, order_id, owner, frm, to, *, detail=None, park_s=None,
                          attempts_inc=0, explain_json=None) -> None:
        """CAS state frm -> to. park_s=None keeps the lease (we continue driving);
        park_s=N releases it and schedules the next attempt N seconds from now."""
        ok = await conn.fetchval(
            """UPDATE orders SET state = $4, updated_at = now(), attempts = attempts + $5,
                      allocation_explain = COALESCE($6, allocation_explain),
                      lease_owner     = CASE WHEN $7::float8 IS NULL THEN lease_owner ELSE NULL END,
                      lease_until     = CASE WHEN $7::float8 IS NULL
                                             THEN now() + make_interval(secs => $8) ELSE now() END,
                      next_attempt_at = now() + make_interval(secs => COALESCE($7::float8, 0))
                WHERE order_id = $1 AND state = $2 AND lease_owner = $3
               RETURNING true""",
            order_id, frm, owner, to, attempts_inc, explain_json, park_s, self.lease_s)
        if not ok:
            raise _LostLease
        if frm != to:
            await self._event(conn, order_id, frm, to, detail)

    async def _tx(self, fn) -> bool:
        try:
            await retry_tx(self.pool, fn)
            return True
        except _LostLease:
            return False

    # ------------------------------------------------------------------ the driver
    async def drive(self, order_id: uuid.UUID, owner: str) -> None:
        """Advance the saga as far as possible while we hold the lease."""
        for _ in range(6):  # at most: charge, (unknown), paid, allocate
            o = await self.pool.fetchrow(
                "SELECT state, attempts, lease_owner, amount_minor, card_token, "
                "       now() - created_at > make_interval(secs => $2) AS too_old "
                "FROM orders WHERE order_id = $1", order_id, self.give_up_s)
            if o is None or o["lease_owner"] != owner:
                return
            state = o["state"]
            if state == "PENDING_PAYMENT" and o["attempts"] == 0:
                # Record the attempt BEFORE the external call. If we crash after this,
                # attempts > 0 tells the recoverer the charge may have been sent.
                if not await self._tx(lambda c: self._transition(c, order_id, owner, state, state,
                                                                 attempts_inc=1)):
                    return
                outcome = await self.payments.charge(str(order_id), o["amount_minor"], o["card_token"])
            elif state in ("PENDING_PAYMENT", "PAYMENT_UNKNOWN"):
                outcome = await self._reconcile(order_id, o)
            elif state == "PAID":
                await self._allocate(order_id, owner)
                continue
            else:
                return  # terminal
            if not await self._apply_payment(order_id, owner, state, outcome, o["attempts"]):
                return

    async def _reconcile(self, order_id, o) -> str:
        """Turn 'unknown' into a definite answer, or stay unknown and retry later."""
        pid = str(order_id)
        s = await self.payments.status(pid)
        if s in (pay.CHARGED, pay.DECLINED):
            return s
        if s in (pay.VOIDED, pay.REFUNDED):
            return ABANDONED
        if s == pay.NOT_FOUND:
            if o["too_old"]:
                # Fence the id so a late in-flight charge is rejected, then give up.
                c = await self.payments.cancel(pid)
                return ABANDONED if c in (pay.VOIDED, pay.REFUNDED) else pay.UNKNOWN
            # Provider never saw it: re-sending with the same id is safe (dedup by id).
            return await self.payments.charge(pid, o["amount_minor"], o["card_token"])
        return pay.UNKNOWN  # provider unreachable: keep holding stock, retry later

    async def _apply_payment(self, order_id, owner, frm, outcome, attempts) -> bool:
        """Returns True if the caller should keep driving."""
        if outcome == pay.CHARGED:
            return await self._tx(lambda c: self._transition(c, order_id, owner, frm, "PAID"))
        if outcome in (pay.DECLINED, ABANDONED):
            to = "PAYMENT_DECLINED" if outcome == pay.DECLINED else "FAILED"

            async def undo(c):
                await self._transition(c, order_id, owner, frm, to, park_s=0, detail={"payment": outcome})
                rid = await c.fetchval("SELECT reservation_id FROM orders WHERE order_id = $1", order_id)
                await inventory.release(c, rid, ("CHECKED_OUT",), "RELEASED")
            await self._tx(undo)
            return False
        # UNKNOWN: park with exponential backoff; the recoverer (any replica) resumes it.
        delay = min(self.reconcile_after_s * 2 ** min(attempts, 4), 30)
        await self._tx(lambda c: self._transition(c, order_id, owner, frm, "PAYMENT_UNKNOWN",
                                                  park_s=delay, attempts_inc=1,
                                                  detail={"payment": outcome}))
        return False

    async def _allocate(self, order_id, owner) -> None:
        async def tx(conn):
            o = await conn.fetchrow(
                "SELECT reservation_id, ship_x_km, ship_y_km FROM orders "
                "WHERE order_id = $1 AND state = 'PAID' AND lease_owner = $2 FOR UPDATE",
                order_id, owner)
            if o is None:
                raise _LostLease
            need = {r["sku"]: r["qty"] for r in await conn.fetch(
                "SELECT sku, qty FROM order_lines WHERE order_id = $1", order_id)}
            offers = await inventory.node_offers(conn, sorted(need), (o["ship_x_km"], o["ship_y_km"]),
                                                 for_update=True)
            plan = optimal_plan(need, offers, self.alloc_budget)  # Unfulfillable -> rollback
            for node, lines in sorted(plan.shipments.items()):
                for sku, q in sorted(lines.items()):
                    await conn.execute("INSERT INTO allocations VALUES ($1, $2, $3, $4)",
                                       order_id, node, sku, q)
                    await conn.execute("UPDATE node_stock SET allocated = allocated + $3 "
                                       "WHERE sku = $1 AND node_id = $2", sku, node, q)
            for ln in await conn.fetch("SELECT sku, shard, qty FROM reservation_lines "
                                       "WHERE reservation_id = $1 ORDER BY sku, shard", o["reservation_id"]):
                await conn.execute("UPDATE sku_pool SET reserved = reserved - $3, sold = sold + $3 "
                                   "WHERE sku = $1 AND shard = $2", ln["sku"], ln["shard"], ln["qty"])
            committed = await conn.fetchval(
                "UPDATE reservations SET status = 'COMMITTED', updated_at = now() "
                "WHERE reservation_id = $1 AND status = 'CHECKED_OUT' RETURNING true", o["reservation_id"])
            assert committed, "reservation must be CHECKED_OUT while its order is PAID"
            await self._transition(conn, order_id, owner, "PAID", "CONFIRMED", park_s=0,
                                   explain_json=explain(plan, need, offers),
                                   detail={"shipments": plan.n_shipments, "optimal": plan.optimal})

        try:
            await self._tx(tx)
        except Unfulfillable as e:
            # Unreachable while the pool invariant holds (sold+reserved <= sellable per SKU
            # guarantees a feasible split). Still: undo payment, release hold, fail loudly.
            await self.payments.cancel(str(order_id))

            async def fail(c):
                await self._transition(c, order_id, owner, "PAID", "FAILED", park_s=0,
                                       detail={"error": f"unfulfillable: {e}"})
                rid = await c.fetchval("SELECT reservation_id FROM orders WHERE order_id = $1", order_id)
                await inventory.release(c, rid, ("CHECKED_OUT",), "RELEASED")
            await self._tx(fail)

    # ------------------------------------------------------------------ recovery
    async def recover(self, batch: int = 20) -> int:
        """Claim sagas whose lease expired and are due, then drive them. Run by every replica."""
        owner = self._owner()
        ids = await self.pool.fetch(
            """WITH due AS (
                   SELECT order_id FROM orders
                    WHERE state = ANY($2::text[]) AND lease_until <= now() AND next_attempt_at <= now()
                    ORDER BY next_attempt_at LIMIT $3
                      FOR UPDATE SKIP LOCKED)
               UPDATE orders o SET lease_owner = $1, lease_until = now() + make_interval(secs => $4)
                 FROM due WHERE o.order_id = due.order_id
               RETURNING o.order_id""", owner, OPEN_STATES, batch, self.lease_s)
        await asyncio.gather(*(self.drive(r["order_id"], owner) for r in ids))
        return len(ids)

    # ------------------------------------------------------------------ read side
    async def response(self, order_id: uuid.UUID) -> tuple[int, dict]:
        body = await self.render(order_id)
        if body is None:
            return 404, {"error": "ORDER_NOT_FOUND"}
        code = {"CONFIRMED": 201, "PAYMENT_DECLINED": 402, "FAILED": 409}.get(body["state"], 202)
        if code in (402, 409):
            body = {"error": body["state"], **body}
        return code, body

    async def render(self, order_id: uuid.UUID) -> dict | None:
        async with self.pool.acquire() as conn:
            o = await conn.fetchrow("SELECT order_id, reservation_id, state, amount_minor FROM orders "
                                    "WHERE order_id = $1", order_id)
            if o is None:
                return None
            lines = await conn.fetch("SELECT sku, qty, unit_price_minor FROM order_lines "
                                     "WHERE order_id = $1 ORDER BY sku", order_id)
            allocs = await conn.fetch("SELECT node_id, sku, qty FROM allocations "
                                      "WHERE order_id = $1 ORDER BY node_id, sku", order_id)
        shipments: dict[str, list] = {}
        for a in allocs:
            shipments.setdefault(a["node_id"], []).append({"sku": a["sku"], "qty": a["qty"]})
        return {"order_id": str(o["order_id"]), "reservation_id": str(o["reservation_id"]),
                "state": o["state"], "amount_minor": o["amount_minor"],
                "lines": [dict(ln) for ln in lines],
                "shipments": [{"node_id": n, "lines": ls} for n, ls in shipments.items()]}
