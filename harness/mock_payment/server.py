"""Mock payment provider (harness, not application code).

Behaviour per POST /charges (idempotent by payment_id):
  * 80% CHARGED, 15% DECLINED, 5% TIMEOUT (configurable)
  * a TIMEOUT sleeps past the client's timeout, so the caller sees no answer. Half of
    timeouts DID charge before stalling ("timeout_charged"), half never reached the
    ledger ("timeout_lost"), which is exactly the ambiguity the saga must resolve.
Deterministic card tokens force an outcome for tests and demos:
  tok_ok, tok_decline, tok_timeout_charged, tok_timeout_lost (anything else = random)

cancel(id): CHARGED -> REFUNDED, unseen -> VOIDED (a later charge with that id is rejected).
State is in memory: restarting the mock forgets charges (documented harness limit).
"""
import asyncio
import os
import random

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

DECLINE_RATE = float(os.getenv("DECLINE_RATE", "0.15"))
TIMEOUT_RATE = float(os.getenv("TIMEOUT_RATE", "0.05"))
STALL_S = float(os.getenv("STALL_S", "5"))
rng = random.Random(int(os.getenv("SEED", "42")))

app = FastAPI(title="mock-payment")
ledger: dict[str, dict] = {}   # payment_id -> {status, amount_minor}
stats = {"charge_calls": 0, "status_calls": 0, "cancel_calls": 0}


class ChargeIn(BaseModel):
    payment_id: str
    amount_minor: int
    card_token: str = "tok_random"


def _decide(token: str) -> str:
    forced = {"tok_ok": "CHARGED", "tok_decline": "DECLINED",
              "tok_timeout_charged": "TIMEOUT_CHARGED", "tok_timeout_lost": "TIMEOUT_LOST"}
    if token in forced:
        return forced[token]
    r = rng.random()
    if r < TIMEOUT_RATE:
        return rng.choice(["TIMEOUT_CHARGED", "TIMEOUT_LOST"])
    return "DECLINED" if r < TIMEOUT_RATE + DECLINE_RATE else "CHARGED"


@app.post("/charges")
async def charge(body: ChargeIn):
    stats["charge_calls"] += 1
    if body.payment_id in ledger:  # idempotent replay, including VOIDED fencing
        return ledger[body.payment_id]
    outcome = _decide(body.card_token)
    if outcome == "TIMEOUT_LOST":
        await asyncio.sleep(STALL_S)
        raise HTTPException(504, "gateway timeout")  # client has long given up
    status = "CHARGED" if outcome == "TIMEOUT_CHARGED" else outcome
    ledger[body.payment_id] = {"status": status, "amount_minor": body.amount_minor}
    if outcome == "TIMEOUT_CHARGED":
        await asyncio.sleep(STALL_S)
    return ledger[body.payment_id]


@app.get("/charges/{payment_id}")
async def get_charge(payment_id: str):
    stats["status_calls"] += 1
    if payment_id not in ledger:
        raise HTTPException(404, "unknown payment")
    return ledger[payment_id]


@app.post("/charges/{payment_id}/cancel")
async def cancel(payment_id: str):
    stats["cancel_calls"] += 1
    cur = ledger.get(payment_id)
    if cur is None:
        ledger[payment_id] = {"status": "VOIDED", "amount_minor": 0}
    elif cur["status"] == "CHARGED":
        cur["status"] = "REFUNDED"
    return ledger[payment_id]


@app.get("/stats")
async def get_stats():
    by_status: dict[str, int] = {}
    for v in ledger.values():
        by_status[v["status"]] = by_status.get(v["status"], 0) + 1
    return {**stats, "ledger": by_status,
            "charged_minor": sum(v["amount_minor"] for v in ledger.values() if v["status"] == "CHARGED")}


@app.get("/ledger")
async def get_ledger():
    """Full ledger, so the invariant checker can reconcile money against confirmed orders."""
    return ledger


@app.post("/reset")
async def reset():
    ledger.clear()
    for k in stats:
        stats[k] = 0
    return {"status": "reset"}


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}
