"""Flash-sale dataset: 5 warehouses + 200 stores, 50 scarce SKUs, ~1,200 online units.

    python harness/datagen.py [--seed 7] [--units 1200]   # writes out/dataset.json and seeds the API

Shape: warehouses hold ~70% of each SKU; stores hold a few units each, with safety stock
(1-2) that online orders must not touch. Coordinates are on a 600 x 600 km grid.
"""
import argparse
import json
import os
import random

import httpx

from common import LB, OUT


def generate(seed: int = 7, units: int = 1200, n_skus: int = 50, n_stores: int = 200,
             shards: int = 1) -> dict:
    rng = random.Random(seed)
    nodes = [{"node_id": f"W{i + 1}", "kind": "WAREHOUSE",
              "x_km": rng.uniform(0, 600), "y_km": rng.uniform(0, 600)} for i in range(5)]
    nodes += [{"node_id": f"S{i + 1:03d}", "kind": "STORE",
               "x_km": rng.uniform(0, 600), "y_km": rng.uniform(0, 600)} for i in range(n_stores)]
    skus = [f"SKU-{i + 1:02d}" for i in range(n_skus)]
    per_sku = units // n_skus
    stock = []
    for sku in skus:
        wh_units = int(per_sku * 0.7)
        for w in rng.sample(nodes[:5], 3):                        # 3 of 5 warehouses carry it
            stock.append({"sku": sku, "node_id": w["node_id"], "on_hand": wh_units // 3, "safety_stock": 0})
        store_online = per_sku - (wh_units // 3) * 3
        for s in rng.sample(nodes[5:], store_online):             # 1 online unit per store...
            safety = rng.randint(1, 2)
            stock.append({"sku": sku, "node_id": s["node_id"], "on_hand": 1 + safety, "safety_stock": safety})
    prices = {s: rng.choice([1999, 2999, 4999, 7999]) for s in skus}
    return {"nodes": nodes, "stock": stock, "shards": shards, "prices": prices}


def online_units(ds: dict) -> int:
    return sum(max(s["on_hand"] - s["safety_stock"], 0) for s in ds["stock"])


def seed_api(ds: dict) -> None:
    httpx.post(f"{LB}/admin/seed", json=ds, timeout=60).raise_for_status()
    with open(os.path.join(OUT, "dataset.json"), "w") as f:
        json.dump(ds, f)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--units", type=int, default=1200)
    ap.add_argument("--shards", type=int, default=1)
    a = ap.parse_args()
    ds = generate(a.seed, a.units, shards=a.shards)
    seed_api(ds)
    print(f"seeded {len(ds['nodes'])} nodes, {len(ds['stock'])} stock rows, "
          f"{online_units(ds)} online-sellable units across {len(ds['prices'])} SKUs")
