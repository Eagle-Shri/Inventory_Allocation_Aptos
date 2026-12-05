"""Split-shipment benchmark: our allocator vs. the greedy "nearest node per line" baseline.

    python harness/alloc_bench.py [--orders 1000] [--seed 11]

WARNING: re-seeds inventory (wipes the DB). Run it after the DoD invariant check.

Test set: 5 warehouses carrying ~60% of 30 SKUs in depth, 200 stores carrying ~6 SKUs each
(a few units, with safety stock). Orders have 2-5 distinct lines. Stores are near the
customer and carry part of a basket, which is exactly the trap greedy falls into.
Both strategies are called through POST /allocation/plan (read-only) on the same stock.
"""
import argparse
import asyncio
import json
import os
import random
import statistics

import httpx

from common import LB, OUT


def dataset(seed: int) -> dict:
    rng = random.Random(seed)
    skus = [f"B-{i:02d}" for i in range(30)]
    nodes = [{"node_id": f"W{i + 1}", "kind": "WAREHOUSE", "x_km": rng.uniform(0, 600),
              "y_km": rng.uniform(0, 600)} for i in range(5)]
    nodes += [{"node_id": f"S{i + 1:03d}", "kind": "STORE", "x_km": rng.uniform(0, 600),
               "y_km": rng.uniform(0, 600)} for i in range(200)]
    stock = []
    for w in nodes[:5]:
        for s in rng.sample(skus, 18):
            stock.append({"sku": s, "node_id": w["node_id"], "on_hand": 50, "safety_stock": 0})
    for st in nodes[5:]:
        for s in rng.sample(skus, 6):
            stock.append({"sku": s, "node_id": st["node_id"], "on_hand": rng.randint(2, 4), "safety_stock": 1})
    return {"nodes": nodes, "stock": stock, "shards": 1}


async def run(n_orders: int, seed: int) -> dict:
    ds = dataset(seed)
    skus = sorted({s["sku"] for s in ds["stock"]})
    async with httpx.AsyncClient(base_url=LB, timeout=60) as c:
        (await c.post("/admin/seed", json=ds)).raise_for_status()
        rng = random.Random(seed + 1)
        orders = [{"lines": [{"sku": s, "qty": 1} for s in rng.sample(skus, rng.randint(2, 5))],
                   "ship_to": {"x_km": rng.uniform(0, 600), "y_km": rng.uniform(0, 600)}}
                  for _ in range(n_orders)]
        sem = asyncio.Semaphore(32)

        async def plan(o, strategy):
            async with sem:
                r = await c.post("/allocation/plan", json={**o, "strategy": strategy})
                return r.json() if r.status_code == 200 else None

        opt = await asyncio.gather(*(plan(o, "optimal") for o in orders))
        greedy = await asyncio.gather(*(plan(o, "greedy") for o in orders))

    pairs = [(g, o) for g, o in zip(greedy, opt) if g and o]
    worse = sum((o["shipments"], o["total_distance_km"]) > (g["shipments"], g["total_distance_km"] + 1e-6)
                for g, o in pairs)
    lat = sorted(o["elapsed_ms"] for _, o in pairs)

    def summary(rs):
        return {"split_rate": sum(r["shipments"] > 1 for r in rs) / len(rs),
                "avg_shipments": statistics.mean(r["shipments"] for r in rs),
                "avg_distance_km": statistics.mean(r["total_distance_km"] for r in rs)}

    g, o = summary([p[0] for p in pairs]), summary([p[1] for p in pairs])
    report = {"orders": len(pairs), "greedy": g, "optimal": o,
              "optimal_worse_than_greedy": worse,
              "optimal_proven": sum(p[1]["optimal"] for p in pairs),
              "plan_ms": {"p50": lat[len(lat) // 2], "p95": lat[int(len(lat) * .95)], "max": lat[-1]}}
    with open(os.path.join(OUT, "alloc_bench.json"), "w") as f:
        json.dump(report, f, indent=2)
    print(f"  {len(pairs)} orders, 2-5 lines each")
    print(f"  {'':22}{'split rate':>12}{'avg shipments':>15}{'avg distance km':>17}")
    for name, s in (("greedy (baseline)", g), ("branch-and-bound", o)):
        print(f"  {name:22}{s['split_rate']:>11.1%}{s['avg_shipments']:>15.2f}{s['avg_distance_km']:>17.0f}")
    print(f"  proven optimal: {report['optimal_proven']}/{len(pairs)}; worse than greedy on any order: {worse}")
    print(f"  planning time ms: p50 {report['plan_ms']['p50']:.2f}, p95 {report['plan_ms']['p95']:.2f}, "
          f"max {report['plan_ms']['max']:.2f}")
    return report


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--orders", type=int, default=1000)
    ap.add_argument("--seed", type=int, default=11)
    a = ap.parse_args()
    r = asyncio.run(run(a.orders, a.seed))
    strictly_better = r["optimal"]["split_rate"] < r["greedy"]["split_rate"]
    print(f"  Level 2 (strictly below greedy): {'PASS' if strictly_better else 'FAIL'}")
