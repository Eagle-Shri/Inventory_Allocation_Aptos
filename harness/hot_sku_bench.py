"""Level 3: hot-SKU throughput with 1 vs N pool shards.

    python harness/hot_sku_bench.py [--requests 4000] [--concurrency 200] [--shards 1 4 16]

One SKU, deep stock (no stock-outs), every request reserves 1 unit of it: the only thing
that can limit throughput is contention on that SKU's counter row(s). Re-seeds the DB.
"""
import argparse
import asyncio
import json
import os
import time

import aiohttp
import httpx

from common import LB, OUT


def dataset(shards: int) -> dict:
    nodes = [{"node_id": f"W{i}", "kind": "WAREHOUSE", "x_km": i * 100.0, "y_km": 0.0} for i in range(5)]
    stock = [{"sku": "HOT", "node_id": n["node_id"], "on_hand": 20_000, "safety_stock": 0} for n in nodes]
    return {"nodes": nodes, "stock": stock, "shards": shards}


async def fire(path: str, body_fn, n: int, concurrency: int, tag: str) -> dict:
    sem, lat, codes = asyncio.Semaphore(concurrency), [], {}
    async with aiohttp.ClientSession(LB, connector=aiohttp.TCPConnector(limit=concurrency),
                                     timeout=aiohttp.ClientTimeout(total=120)) as s:
        async def one(i):
            async with sem:
                t = time.perf_counter()
                async with s.post(path, json=body_fn(i), headers={"Idempotency-Key": f"{tag}-{i}"}) as r:
                    await r.read()
                    codes[r.status] = codes.get(r.status, 0) + 1
                lat.append((time.perf_counter() - t) * 1000)
        t0 = time.perf_counter()
        await asyncio.gather(*(one(i) for i in range(n)))
        wall = time.perf_counter() - t0
    lat.sort()
    return {"rps": round(n / wall), "p50_ms": round(lat[n // 2]), "p95_ms": round(lat[int(n * .95)]),
            "codes": codes}


async def main(n: int, concurrency: int, shard_counts: list[int]) -> list[dict]:
    rows = []
    for shards in shard_counts:
        httpx.post(f"{LB}/admin/seed", json=dataset(shards), timeout=60).raise_for_status()
        res = await fire("/reservations", lambda i: {"lines": [{"sku": "HOT", "qty": 1}]},
                         n, concurrency, f"hot-{shards}-{time.time_ns()}")
        sold = httpx.get(f"{LB}/inventory/HOT").json()
        assert sold["reserved"] == res["codes"].get(201, 0), "reserved units must equal 201s"
        rows.append({"shards": shards, **res})
        print(f"  shards={shards:<3} {res['rps']:>5} req/s   p50 {res['p50_ms']:>4} ms   "
              f"p95 {res['p95_ms']:>5} ms   {res['codes']}")
    with open(os.path.join(OUT, "hot_sku_bench.json"), "w") as f:
        json.dump(rows, f, indent=2)
    return rows


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--requests", type=int, default=4000)
    ap.add_argument("--concurrency", type=int, default=200)
    ap.add_argument("--shards", type=int, nargs="+", default=[1, 4, 16])
    a = ap.parse_args()
    asyncio.run(main(a.requests, a.concurrency, a.shards))
