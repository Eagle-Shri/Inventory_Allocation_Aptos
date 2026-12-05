"""Payment provider client.

Contract (implemented by harness/mock_payment):
  POST /charges            {payment_id, amount_minor, card_token} -> {status: CHARGED|DECLINED}
                           idempotent by payment_id: a repeat returns the first outcome
  GET  /charges/{id}       -> {status: CHARGED|DECLINED|VOIDED|REFUNDED} or 404 (never seen)
  POST /charges/{id}/cancel -> refunds a charge, or VOIDS an unseen id so that a late,
                           still-in-flight charge with this id is rejected (fencing)

We use the order id as payment_id, so retrying a charge can never double-charge.
Anything that is not a clear answer (timeout, connection error, 5xx) is UNKNOWN.
"""
from __future__ import annotations

from typing import Protocol

import httpx

CHARGED, DECLINED, UNKNOWN = "CHARGED", "DECLINED", "UNKNOWN"
NOT_FOUND, VOIDED, REFUNDED = "NOT_FOUND", "VOIDED", "REFUNDED"


class PaymentProvider(Protocol):
    async def charge(self, payment_id: str, amount_minor: int, card_token: str) -> str: ...
    async def status(self, payment_id: str) -> str: ...
    async def cancel(self, payment_id: str) -> str: ...


class HttpPaymentProvider:
    def __init__(self, base_url: str, timeout_s: float):
        self._client = httpx.AsyncClient(base_url=base_url, timeout=timeout_s)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _call(self, method: str, path: str, **kw) -> str:
        try:
            r = await self._client.request(method, path, **kw)
        except httpx.HTTPError:  # timeout or connection failure: outcome unknown
            return UNKNOWN
        if r.status_code == 404:
            return NOT_FOUND
        if r.status_code >= 500:
            return UNKNOWN
        return r.json().get("status", UNKNOWN)

    async def charge(self, payment_id: str, amount_minor: int, card_token: str) -> str:
        return await self._call("POST", "/charges", json={
            "payment_id": payment_id, "amount_minor": amount_minor, "card_token": card_token})

    async def status(self, payment_id: str) -> str:
        return await self._call("GET", f"/charges/{payment_id}")

    async def cancel(self, payment_id: str) -> str:
        return await self._call("POST", f"/charges/{payment_id}/cancel")
