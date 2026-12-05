# Harness

Everything that is not application code: the data generator, mock external service, load
script, chaos, and the invariant checker. It talks to the system only from the outside,
over HTTP for traffic and over a direct read-only Postgres connection for invariants.

```bash
pip install -r harness/requirements.txt
docker compose up -d --build
cd harness
python smoke.py              # worked examples from the problem statement (~10 s)
python run_dod.py --quick    # 1,000 checkouts, no chaos wait (~1 min)
python run_dod.py            # full Definition of Done (~8 min, kills api1 mid-run)
```

| File | What it does |
|---|---|
| `mock_payment/` | Payment provider: 15% decline, 5% timeout (half of those did charge), idempotent by `payment_id`, `cancel` voids unseen ids. `/ledger` exposes every charge for the money check. |
| `datagen.py` | Flash-sale dataset: 5 warehouses + 200 stores, 50 SKUs, 1,200 online-sellable units, safety stock on stores. Deterministic seed. |
| `load.py` | N concurrent one-shot checkouts with Zipf-skewed SKU popularity, abandoned carts, optional `kill -9` of a replica, and replay of answered idempotency keys. |
| `invariants.py` | I1–I7 + F1–F3 (see the docstring). Reads one repeatable-read snapshot, so the check itself is consistent. |
| `alloc_bench.py` | 1,000 multi-line orders planned with both strategies on identical stock; prints the split-shipment rate. Re-seeds the DB. |
| `run_dod.py` | All of the above in DoD order; exits non-zero on any violation. |

Notes
- The load client is **aiohttp**. httpx's connection pool collapsed at 200 concurrent requests (p95 4.6 s on `/healthz` vs 0.22 s with aiohttp), which would have benchmarked the client instead of the system.
- `docker kill` does not trigger Docker's restart policy, so `load.py` restarts the killed replica itself after `--restart-after` seconds.
- The mock keeps its ledger in memory; `run_dod.py` resets it at the start of each run.
