"""Idempotency protocol: replays during, after, and across a crashed first call."""
import asyncio

import pytest

from app import idempotency
from app.idempotency import IdempotencyMismatch

SCOPE = "test"


def counting_handler(delay=0.0, code=201):
    calls = {"n": 0}

    async def handler():
        calls["n"] += 1
        n = calls["n"]
        await asyncio.sleep(delay)
        return code, {"result": "ok", "run": n}
    return handler, calls


async def call(pool, key, body, handler, owner="r1", lease_s=30, wait_s=10):
    return await idempotency.run(pool, SCOPE, key, body, handler,
                                 owner=owner, lease_s=lease_s, wait_s=wait_s)


async def test_replay_while_first_call_is_running_waits_for_its_result(pool):
    handler, calls = counting_handler(delay=0.3)
    results = await asyncio.gather(*[call(pool, "k-77", {"a": 1}, handler, owner=f"r{i % 2}")
                                     for i in range(20)])
    assert calls["n"] == 1
    assert {(c, r["run"]) for c, r, _ in results} == {(201, 1)}
    assert sum(not replayed for _, _, replayed in results) == 1


async def test_done_response_is_replayed_verbatim_even_for_errors(pool):
    handler, calls = counting_handler(code=409)
    first = await call(pool, "k1", {"a": 1}, handler)
    again = await call(pool, "k1", {"a": 1}, handler)
    assert first[:2] == again[:2] == (409, {"result": "ok", "run": 1})
    assert again[2] is True and calls["n"] == 1


async def test_same_key_different_body_is_rejected(pool):
    handler, _ = counting_handler()
    await call(pool, "k1", {"a": 1}, handler)
    with pytest.raises(IdempotencyMismatch):
        await call(pool, "k1", {"a": 2}, handler)


async def test_crashed_owner_is_taken_over_after_lease_expiry(pool):
    # Simulate kill -9: a claim exists, IN_PROGRESS, whose owner will never finish.
    await pool.execute(
        "INSERT INTO idempotency_keys (scope, key, request_hash, status, owner, lease_until) "
        "VALUES ($1, 'k-dead', $2, 'IN_PROGRESS', 'dead-replica', now() + interval '300 ms')",
        SCOPE, idempotency.request_hash({"a": 1}))
    handler, calls = counting_handler()
    code, body, replayed = await call(pool, "k-dead", {"a": 1}, handler)
    assert (code, body["run"], replayed) == (201, 1, False)
    assert calls["n"] == 1


async def test_handler_failure_is_not_cached_and_retry_runs_again(pool):
    attempts = {"n": 0}

    async def flaky():
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("db blip")
        return 201, {"ok": True}

    with pytest.raises(RuntimeError):
        await call(pool, "k-flaky", {"a": 1}, flaky)
    assert (await call(pool, "k-flaky", {"a": 1}, flaky))[:2] == (201, {"ok": True})


async def test_slow_owner_loses_to_takeover_and_both_callers_see_one_answer(pool):
    # Owner's lease (0.2 s) expires mid-handler; a second caller takes over and finishes
    # first. The slow owner must then report the stored answer, not its own.
    slow, _ = counting_handler(delay=0.6)
    fast, _ = counting_handler(delay=0.0)
    first = asyncio.create_task(call(pool, "k-slow", {"a": 1}, slow, lease_s=0.2))
    await asyncio.sleep(0.35)
    second = await call(pool, "k-slow", {"a": 1}, fast, lease_s=30)
    assert (await first)[:2] == second[:2]
