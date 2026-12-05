"""Definition-of-Done run, end to end:

    python harness/run_dod.py                 # full: 5,000 checkouts, kill api1, wait for expiry
    python harness/run_dod.py --quick         # 1,000 checkouts, no 6-minute wait (dev loop)

1. reset the payment ledger, generate + seed the flash-sale dataset (~1,200 units)
2. 5,000 concurrent checkouts + abandoned carts; kill -9 one replica mid-run
3. replay 500 random idempotency keys: identical responses, no new orders
4. live invariant check
5. wait (up to 6 min) until reserved == 0 and every saga has settled; final invariant check
6. allocation benchmark vs greedy (re-seeds the DB)
"""
import argparse
import asyncio
import sys
import time

import asyncpg
import httpx

import alloc_bench
import datagen
import invariants
import load
from common import DB, PAYMENT


async def wait_quiescent(limit_s: float) -> float:
    conn = await asyncpg.connect(DB)
    t0 = time.time()
    try:
        while True:
            reserved = await conn.fetchval("SELECT COALESCE(SUM(reserved),0) FROM sku_pool")
            open_ = await conn.fetchval("SELECT COUNT(*) FROM orders WHERE state IN "
                                        "('PENDING_PAYMENT','PAYMENT_UNKNOWN','PAID')")
            waited = time.time() - t0
            print(f"\r  t+{waited:5.0f}s  reserved units {reserved:4d}  open sagas {open_:3d}", end="", flush=True)
            if (reserved == 0 and open_ == 0) or waited > limit_s:
                print()
                return waited
            await asyncio.sleep(5)
    finally:
        await conn.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--kill", default="api1", choices=["api1", "api2", "none"])
    ap.add_argument("--seed", type=int, default=2027)
    ap.add_argument("--shards", type=int, default=4, help="pool shards per SKU (hot-SKU handling)")
    a = ap.parse_args()
    n, abandon = (1000, 50) if a.quick else (5000, 200)
    failures = []

    print("[1] dataset")
    httpx.post(f"{PAYMENT}/reset").raise_for_status()
    ds = datagen.generate(seed=7, shards=a.shards)
    datagen.seed_api(ds)
    print(f"  {len(ds['nodes'])} nodes, {datagen.online_units(ds)} online-sellable units, 50 SKUs, "
          f"{a.shards} shards per SKU")

    print(f"[2] load: {n} checkouts, {abandon} abandoned carts, kill -9 {a.kill} at 40%")
    results = asyncio.run(load.run_load(n, 200, abandon, None if a.kill == "none" else a.kill,
                                        0.4, 20, a.seed))
    lost = [k for k, r in results.items() if r["status"] is None]
    if lost:
        print(f"  note: {len(lost)} requests got no HTTP answer (connection cut by the kill); "
              f"they are excluded from replay but their effects are still checked by the invariants")

    print("[3] replay 500 idempotency keys")
    failures += asyncio.run(load.replay(results, 500, a.seed))

    print("[4] invariants while the system is still settling")
    if invariants.main(final=False):
        failures.append("live invariants")

    print("[5] wait for expiry + saga settlement (DoD: within 6 minutes)")
    waited = asyncio.run(wait_quiescent(30 if a.quick else 6 * 60))
    if invariants.main(final=not a.quick):
        failures.append("final invariants")
    if not a.quick and waited > 6 * 60:
        failures.append("not quiescent within 6 minutes")

    print("[6] allocation benchmark (re-seeds the DB)")
    rep = asyncio.run(alloc_bench.run(1000, 11))
    if not rep["optimal"]["split_rate"] < rep["greedy"]["split_rate"]:
        failures.append("allocation not strictly better than greedy")

    for f in failures:
        print("  VIOLATION", f)
    print(f"\nDoD RESULT: {'PASS' if not failures else 'FAIL'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
