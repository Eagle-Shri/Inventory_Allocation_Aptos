"""HTTP layer: validation, Idempotency-Key plumbing and status codes only.
Business logic lives in reservations.py / inventory.py (and saga.py from phase 4)."""
from __future__ import annotations

import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from typing import Literal

from pydantic import BaseModel, Field

from app import db, idempotency, inventory, reservations
from app.allocator import Unfulfillable, greedy_nearest_per_line, optimal_plan
from app.payments import HttpPaymentProvider, PaymentProvider
from app.saga import Checkout
from app.config import settings
from app.workers import loop_forever

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


class Line(BaseModel):
    sku: str = Field(min_length=1, max_length=64)
    qty: int = Field(gt=0, le=1000)


class ReservationIn(BaseModel):
    lines: list[Line] = Field(min_length=1, max_length=50)

    def merged(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for ln in self.lines:
            out[ln.sku] = out.get(ln.sku, 0) + ln.qty
        return out


class ShipTo(BaseModel):
    x_km: float
    y_km: float


class CheckoutIn(BaseModel):
    """Either check out an existing hold (reservation_id) or hold+checkout in one call (lines)."""
    reservation_id: uuid.UUID | None = None
    lines: list[Line] | None = Field(None, min_length=1, max_length=50)
    ship_to: ShipTo
    card_token: str = Field("tok_random", max_length=64)


class PlanIn(BaseModel):
    lines: list[Line] = Field(min_length=1, max_length=50)
    ship_to: ShipTo
    strategy: Literal["optimal", "greedy"] = "optimal"


class SeedNode(BaseModel):
    node_id: str
    kind: str
    x_km: float
    y_km: float


class SeedStock(BaseModel):
    sku: str
    node_id: str
    on_hand: int = Field(ge=0)
    safety_stock: int = Field(0, ge=0)


class SeedIn(BaseModel):
    nodes: list[SeedNode]
    stock: list[SeedStock]
    shards: int = Field(1, ge=1, le=64)
    prices: dict[str, int] | None = None


def _require_key(key: str | None) -> str:
    if not key or len(key) > 200:
        raise HTTPException(400, {"error": "IDEMPOTENCY_KEY_REQUIRED"})
    return key


def create_app(database_url: str | None = None, start_workers: bool = True,
               payments: PaymentProvider | None = None, **saga_overrides) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.pool = await db.create_pool(database_url)
        await db.migrate(app.state.pool)
        provider = payments or HttpPaymentProvider(settings.payment_url, settings.payment_timeout_s)
        saga_cfg = dict(replica=settings.replica_id, lease_s=settings.saga_lease_s,
                        reservation_ttl_s=settings.reservation_ttl_s,
                        reconcile_after_s=settings.reconcile_after_s,
                        give_up_s=settings.unknown_give_up_s, alloc_budget=settings.alloc_budget)
        saga_cfg.update(saga_overrides)
        app.state.checkout = Checkout(app.state.pool, provider, **saga_cfg)
        tasks = []
        if start_workers:
            tasks.append(asyncio.create_task(loop_forever(
                "expiry-reaper", settings.worker_interval_s,
                lambda: inventory.reap_expired(app.state.pool))))
            tasks.append(asyncio.create_task(loop_forever(
                "saga-recoverer", settings.worker_interval_s, app.state.checkout.recover)))
        yield
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if payments is None:
            await provider.aclose()
        await app.state.pool.close()

    app = FastAPI(title="Inventory reservation & allocation", lifespan=lifespan)

    async def idempotent(request: Request, scope: str, key: str, body: dict, handler):
        try:
            code, resp, replayed = await idempotency.run(
                request.app.state.pool, scope, key, body, handler,
                owner=settings.replica_id, lease_s=settings.idem_lease_s)
        except idempotency.IdempotencyMismatch:
            return JSONResponse({"error": "IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_BODY"}, 422)
        except idempotency.StillInProgress:
            return JSONResponse({"error": "IDEMPOTENCY_KEY_IN_PROGRESS"}, 409)
        return JSONResponse(resp, code, headers={"Idempotent-Replayed": str(replayed).lower(),
                                                 "X-Replica": settings.replica_id})

    @app.get("/healthz")
    async def healthz(request: Request):
        await request.app.state.pool.fetchval("SELECT 1")
        return {"status": "ok", "replica": settings.replica_id}

    @app.post("/reservations")
    async def create_reservation(body: ReservationIn, request: Request,
                                 idempotency_key: str | None = Header(None)):
        key = _require_key(idempotency_key)
        rid = idempotency.derive_id("reservation", key)
        lines = body.merged()
        return await idempotent(
            request, "POST /reservations", key, body.model_dump(),
            lambda: reservations.create(request.app.state.pool, rid, lines, settings.reservation_ttl_s))

    @app.get("/reservations/{reservation_id}")
    async def get_reservation(reservation_id: uuid.UUID, request: Request):
        async with request.app.state.pool.acquire() as conn:
            r = await reservations.render(conn, reservation_id)
        if r is None:
            raise HTTPException(404, {"error": "NOT_FOUND"})
        return r

    @app.post("/checkout")
    async def checkout(body: CheckoutIn, request: Request,
                       idempotency_key: str | None = Header(None)):
        key = _require_key(idempotency_key)
        if (body.reservation_id is None) == (body.lines is None):
            raise HTTPException(422, {"error": "GIVE_EXACTLY_ONE_OF_reservation_id_OR_lines"})
        order_id = idempotency.derive_id("order", key)
        rid = body.reservation_id or idempotency.derive_id("checkout-reservation", key)
        inline = ReservationIn(lines=body.lines).merged() if body.lines else None
        saga: Checkout = request.app.state.checkout
        return await idempotent(
            request, "POST /checkout", key, body.model_dump(mode="json"),
            lambda: saga.start(order_id, rid, inline, (body.ship_to.x_km, body.ship_to.y_km),
                               body.card_token))

    @app.get("/orders/{order_id}")
    async def get_order(order_id: uuid.UUID, request: Request):
        code, body = await request.app.state.checkout.response(order_id)
        if code == 404:
            raise HTTPException(404, body)
        return body

    @app.get("/orders/{order_id}/allocation")
    async def explain_allocation(order_id: uuid.UUID, request: Request):
        """Level 3: 'why this node' for a confirmed order."""
        row = await request.app.state.pool.fetchrow(
            "SELECT state, allocation_explain FROM orders WHERE order_id = $1", order_id)
        if row is None:
            raise HTTPException(404, {"error": "ORDER_NOT_FOUND"})
        if row["allocation_explain"] is None:
            raise HTTPException(409, {"error": "NOT_ALLOCATED", "state": row["state"]})
        return row["allocation_explain"]

    @app.post("/allocation/plan")
    async def plan_allocation(body: PlanIn, request: Request):
        """Read-only dry run of the allocator on current stock (no locks, no writes, so no
        Idempotency-Key). Used by the harness to compare against the greedy baseline."""
        need = ReservationIn(lines=body.lines).merged()
        async with request.app.state.pool.acquire() as conn:
            offers = await inventory.node_offers(conn, sorted(need), (body.ship_to.x_km, body.ship_to.y_km),
                                                 for_update=False)
        t0 = time.perf_counter()
        try:
            plan = (optimal_plan(need, offers, settings.alloc_budget) if body.strategy == "optimal"
                    else greedy_nearest_per_line(need, offers))
        except Unfulfillable as e:
            raise HTTPException(409, {"error": "UNFULFILLABLE", "detail": str(e)})
        return {"strategy": plan.strategy, "shipments": plan.n_shipments,
                "total_distance_km": plan.distance_km, "optimal": plan.optimal,
                "expansions": plan.expansions, "elapsed_ms": round((time.perf_counter() - t0) * 1000, 3),
                "plan": plan.shipments}

    @app.post("/admin/seed")
    async def admin_seed(body: SeedIn, request: Request):
        """Harness-only: wipe and load inventory. Disabled unless ADMIN_ENABLED=1.
        Exempt from Idempotency-Key on purpose: it is a destructive test reset, not a
        business write, and it truncates the idempotency table itself."""
        if not settings.admin_enabled:
            raise HTTPException(404)
        async with request.app.state.pool.acquire() as conn, conn.transaction():
            await inventory.load_stock(conn, [n.model_dump() for n in body.nodes],
                                       [s.model_dump() for s in body.stock], body.shards, body.prices)
        return {"nodes": len(body.nodes), "stock_rows": len(body.stock), "shards": body.shards}

    @app.get("/inventory/{sku}")
    async def get_inventory(sku: str, request: Request):
        async with request.app.state.pool.acquire() as conn:
            s = await inventory.sku_summary(conn, sku)
        if s is None:
            raise HTTPException(404, {"error": "UNKNOWN_SKU"})
        return s

    return app


app = create_app()
