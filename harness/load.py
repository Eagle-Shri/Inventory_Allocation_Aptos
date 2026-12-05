"""Load + chaos + replay.

    python harness/load.py --checkouts 5000 --abandon 200 --kill api1 --kill-at 0.4 --replays 500

* Fires one-shot checkouts (hold + pay + allocate) through nginx, with Zipf-like SKU
  popularity so a few SKUs are hot, like a flash sale. Payment outcomes are random
  (mock: 15% decline, 5% timeout).
* Abandoned carts: plain reservations never checked out. They must expire on their own.
* Chaos: `docker kill -s KILL` one replica after a fraction of requests were sent,
  then restart it after --restart-after seconds.
* Replay: re-sends N random already-answered keys and requires byte-identical responses
  and no new orders.
"""
import argparse
import asyncio
import json
import os
import random
import subprocess
import time
import uuid
from collections import Counter

import aiohttp
import asyncpg

from common import CONTAINER, DB, LB, OUT


def make_cart(rng: random.Random, skus: list[str], weights: list[float]) -> list[dict]:
    chosen = set()
    for _ in range(rng.choice([1, 1, 2, 2, 3])):
        chosen.add(rng.choices(skus, weights)[0])
    return [{"sku": s, "qty": rng.choice([1, 1, 1, 2])} for s in sorted(chosen)]


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else 0.0


async def run_load(n: int, concurrency: int, abandon: int, kill: str | None, kill_at: float,
                   restart_after: float, seed: int) -> dict:
    ds = json.load(open(os.path.join(OUT, "dataset.json")))
    skus = sorted(ds["prices"])
    weights = [1 / (i + 1) ** 0.8 for i in range(len(skus))]  # hot SKUs first
    rng = random.Random(seed)
    jobs = [("reservation", f"abandon-{seed}-{i}", {"lines": [{"sku": rng.choices(skus, weights)[0], "qty": 1}]})
            for i in range(abandon)]
    jobs += [("checkout", f"co-{seed}-{i}", {
        "lines": make_cart(rng, skus, weights),
        "ship_to": {"x_km": rng.uniform(0, 600), "y_km": rng.uniform(0, 600)},
        "card_token": "tok_random"}) for i in range(n)]
    rng.shuffle(jobs)

    results: dict[str, dict] = {}
    sent = 0
    sem = asyncio.Semaphore(concurrency)
    chaos_log: list[str] = []

    # aiohttp, not httpx: httpx's pool collapses at ~200 concurrent requests (measured p95
    # 4.6 s on a trivial endpoint vs 0.22 s with aiohttp), which would benchmark the client.
    async with aiohttp.ClientSession(LB, timeout=aiohttp.ClientTimeout(total=120),
                                     connector=aiohttp.TCPConnector(limit=concurrency)) as client:
        async def one(kind, key, body):
            nonlocal sent
            async with sem:
                sent += 1
                t0 = time.perf_counter()
                path = "/checkout" if kind == "checkout" else "/reservations"
                try:
                    async with client.post(path, json=body, headers={"Idempotency-Key": key}) as r:
                        results[key] = {"kind": kind, "body": body, "status": r.status,
                                        "response": await r.json(), "ms": (time.perf_counter() - t0) * 1000,
                                        "replica": r.headers.get("X-Replica")}
                except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                    results[key] = {"kind": kind, "body": body, "status": None, "error": type(e).__name__,
                                    "ms": (time.perf_counter() - t0) * 1000}

        async def chaos():
            if not kill:
                return
            while sent < kill_at * len(jobs):
                await asyncio.sleep(0.05)
            k = subprocess.run(["docker", "kill", "-s", "KILL", CONTAINER[kill]], capture_output=True, text=True)
            if k.returncode != 0:  # never let a chaos run pass without the chaos
                raise RuntimeError(f"kill -9 {CONTAINER[kill]} failed: {k.stderr.strip()}")
            chaos_log.append(f"t+{time.perf_counter() - start:.1f}s kill -9 {kill} after {sent} requests sent")
            await asyncio.sleep(restart_after)
            subprocess.run(["docker", "start", CONTAINER[kill]], capture_output=True)
            chaos_log.append(f"t+{time.perf_counter() - start:.1f}s restarted {kill}")

        start = time.perf_counter()
        await asyncio.gather(chaos(), *(one(*j) for j in jobs))
        wall = time.perf_counter() - start

    with open(os.path.join(OUT, "load_results.json"), "w") as f:
        json.dump(results, f)
    co = [r for r in results.values() if r["kind"] == "checkout"]
    codes = Counter(r["status"] for r in co)
    lat = [r["ms"] for r in co if r["status"]]
    print(f"  {len(co)} checkouts + {abandon} abandoned carts in {wall:.1f}s "
          f"({len(results) / wall:.0f} req/s, concurrency {concurrency})")
    print(f"  checkout status codes: {dict(sorted(codes.items(), key=str))}")
    print(f"  latency ms p50 {pct(lat, .5):.0f}  p95 {pct(lat, .95):.0f}  p99 {pct(lat, .99):.0f}")
    print(f"  served by: {dict(Counter(r.get('replica') for r in co))}")
    for line in chaos_log:
        print(f"  chaos: {line}")
    return results


async def replay(results: dict, n: int, seed: int) -> list[str]:
    answered = [k for k, r in results.items() if r["status"] is not None]
    keys = random.Random(seed).sample(answered, min(n, len(answered)))
    conn = await asyncpg.connect(DB)
    before = await conn.fetchval("SELECT COUNT(*) FROM orders")
    errors = []
    async with aiohttp.ClientSession(LB, timeout=aiohttp.ClientTimeout(total=120)) as client:
        async def one(key):
            r0 = results[key]
            path = "/checkout" if r0["kind"] == "checkout" else "/reservations"
            async with client.post(path, json=r0["body"], headers={"Idempotency-Key": key}) as r:
                got = (r.status, await r.json())
            if got != (r0["status"], r0["response"]):
                errors.append(f"replay {key}: {r0['status']} -> {got[0]}")
        sem = asyncio.Semaphore(50)

        async def guarded(k):
            async with sem:
                await one(k)
        await asyncio.gather(*(guarded(k) for k in keys))
    after = await conn.fetchval("SELECT COUNT(*) FROM orders")
    await conn.close()
    if after != before:
        errors.append(f"replay created {after - before} new orders")
    print(f"  replayed {len(keys)} keys: {len(keys) - len([e for e in errors if e.startswith('replay ')])} identical; "
          f"orders before {before}, after {after}")
    return errors


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--checkouts", type=int, default=5000)
    ap.add_argument("--concurrency", type=int, default=200)
    ap.add_argument("--abandon", type=int, default=200)
    ap.add_argument("--kill", choices=["api1", "api2"])
    ap.add_argument("--kill-at", type=float, default=0.4)
    ap.add_argument("--restart-after", type=float, default=20)
    ap.add_argument("--replays", type=int, default=500)
    ap.add_argument("--seed", type=int, default=uuid.uuid4().int % 10_000)
    a = ap.parse_args()
    res = asyncio.run(run_load(a.checkouts, a.concurrency, a.abandon, a.kill, a.kill_at, a.restart_after, a.seed))
    errs = asyncio.run(replay(res, a.replays, a.seed))
    for e in errs[:20]:
        print("  VIOLATION", e)
