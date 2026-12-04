"""Idempotency-Key handling for every write endpoint.

Protocol (one row per (scope, key) in idempotency_keys):
  1. Claim: INSERT ... ON CONFLICT DO NOTHING as IN_PROGRESS with a lease.
  2. Owner runs the handler and stores (code, body) as DONE.
  3. Anyone else with the same key:
       - different request body       -> IdempotencyMismatch (HTTP 422)
       - DONE                          -> return the stored response verbatim
       - IN_PROGRESS, lease valid      -> wait (poll) for the owner to finish
       - IN_PROGRESS, lease expired    -> owner presumed dead (kill -9): take the key
                                          over with a CAS and run the handler again.
Re-running is safe because handlers are themselves idempotent: they derive their
entity ids from the key (uuid5), so a second run finds and returns the first run's
work instead of repeating it.

If the handler raises (bug, DB outage), the claim is deleted so a client retry can
run again; errors that were never answered are not cached.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from typing import Awaitable, Callable

import asyncpg

_NS = uuid.UUID("6f1c5e1e-8d1b-4c43-9a59-6b8f3f0c2a11")
Handler = Callable[[], Awaitable[tuple[int, dict]]]


class IdempotencyMismatch(Exception):
    """Same key reused with a different request body."""


class StillInProgress(Exception):
    """The original call is still running after we waited `wait_s`."""


def derive_id(scope: str, key: str) -> uuid.UUID:
    """Deterministic entity id for a key: lets a re-run find the first run's rows."""
    return uuid.uuid5(_NS, f"{scope}:{key}")


def request_hash(body: dict) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


async def run(pool: asyncpg.Pool, scope: str, key: str, body: dict, handler: Handler, *,
              owner: str, lease_s: int, wait_s: float = 60.0) -> tuple[int, dict, bool]:
    """Returns (status_code, response_body, replayed)."""
    owner = f"{owner}/{uuid.uuid4().hex[:12]}"  # unique per call, not per replica
    h = request_hash(body)
    claimed = await pool.fetchval(
        """INSERT INTO idempotency_keys (scope, key, request_hash, status, owner, lease_until)
           VALUES ($1, $2, $3, 'IN_PROGRESS', $4, now() + make_interval(secs => $5))
           ON CONFLICT DO NOTHING RETURNING true""", scope, key, h, owner, lease_s)

    delay, waited = 0.02, 0.0
    while not claimed:
        row = await pool.fetchrow(
            "SELECT request_hash, status, response_code, response_body, lease_until <= now() AS expired "
            "FROM idempotency_keys WHERE scope = $1 AND key = $2", scope, key)
        if row is None:  # owner's handler failed and released the claim: try to claim again
            return await run(pool, scope, key, body, handler, owner=owner, lease_s=lease_s,
                             wait_s=max(wait_s - waited, 0))
        if row["request_hash"] != h:
            raise IdempotencyMismatch(key)
        if row["status"] == "DONE":
            return row["response_code"], row["response_body"], True
        if row["expired"]:
            claimed = await pool.fetchval(
                """UPDATE idempotency_keys SET owner = $3, lease_until = now() + make_interval(secs => $4)
                    WHERE scope = $1 AND key = $2 AND status = 'IN_PROGRESS' AND lease_until <= now()
                   RETURNING true""", scope, key, owner, lease_s)
            continue
        if waited >= wait_s:
            raise StillInProgress(key)
        await asyncio.sleep(delay)
        waited += delay
        delay = min(delay * 2, 0.25)

    try:
        code, resp = await handler()
    except BaseException:
        await pool.execute("DELETE FROM idempotency_keys WHERE scope = $1 AND key = $2 "
                           "AND owner = $3 AND status = 'IN_PROGRESS'", scope, key, owner)
        raise
    stored = await pool.fetchval(
        """UPDATE idempotency_keys SET status = 'DONE', response_code = $4, response_body = $5
            WHERE scope = $1 AND key = $2 AND owner = $3 AND status = 'IN_PROGRESS'
           RETURNING true""", scope, key, owner, code, resp)
    if not stored:
        # We were too slow and someone took the key over. Their stored answer wins so that
        # every caller observes one response. (Both runs did the same idempotent work.)
        row = await pool.fetchrow("SELECT status, response_code, response_body FROM idempotency_keys "
                                  "WHERE scope = $1 AND key = $2", scope, key)
        if row and row["status"] == "DONE":
            return row["response_code"], row["response_body"], True
    return code, resp, False
