# Omnichannel Inventory Reservation and Allocation

**Project:** Aptos P1

This project demonstrates how an online retailer can reserve inventory, process payments, and choose fulfilment locations without overselling stock—even when multiple API replicas handle requests at the same time.

The implementation focuses on three outcomes:

1. **Protect inventory:** prevent two replicas from reserving the same units.
2. **Protect payments:** avoid charging an order twice, including when a payment request times out or an API replica stops unexpectedly.
3. **Reduce split shipments:** fulfil an order from as few locations as possible. When two plans use the same number of locations, prefer the plan with the shorter total distance.

The system uses two API replicas, PostgreSQL, a mock payment provider, and an allocation optimiser.

For the technical design, see [docs/DESIGN.md](docs/DESIGN.md). For development issues and the tests used to catch them, see [docs/ENGINEERING_NOTES.md](docs/ENGINEERING_NOTES.md).

---

## 1. Run the project

### Start the services

From the project root, run:

```bash
docker compose up --build -d
```

This starts:

- PostgreSQL 16
- The mock payment service
- API replica 1 and API replica 2
- Nginx, which distributes requests between the replicas

The first build may take about a minute.

### Service ports

| Service | Host port |
|---|---:|
| Nginx / API entry point | `8080` |
| API replica 1 | `8001` |
| API replica 2 | `8002` |
| Mock payment service | `9000` |
| PostgreSQL | `5433` |

PostgreSQL uses host port `5433` to avoid conflicting with a local PostgreSQL installation.

### Install test dependencies and run checks

```bash
pip install -r requirements-dev.txt -r harness/requirements.txt
```

Run the example requests:

```bash
python harness/smoke.py
```

Run the automated test suite:

```bash
python -m pytest
```

The suite contains 49 tests and requires the PostgreSQL container. It uses the `aptos_test` database.

Run the full Definition of Done (DoD) test:

```bash
cd harness
python run_dod.py
```

The full run takes approximately eight minutes. It includes a failure simulation in which API replica 1 is terminated during checkout.

---

## 2. How to use the API

### Idempotency requirement

Every write request must include an `Idempotency-Key` header. This key identifies one logical operation.

If a client sends the same request again with the same key, the API returns the original response instead of creating another order or repeating the operation. If the first request is still running, the replay waits for it to finish. Reusing a key with a different request body returns `422`.

### Endpoints

| Endpoint | Purpose |
|---|---|
| `POST /reservations` | Reserve the requested quantities for five minutes. Returns `201` when successful or `409 OUT_OF_STOCK` when stock is insufficient. |
| `POST /checkout` | Starts checkout and payment processing. Accepts either a reservation ID or order lines, together with a shipping destination. |
| `GET /orders/{id}` | Returns the order status and its shipments. |
| `GET /orders/{id}/allocation` | Explains the allocation decision, including selected locations, alternatives considered, the greedy comparison, and search statistics. |
| `POST /allocation/plan` | Produces a read-only allocation plan for the current stock. Supports `optimal` and `greedy` strategies. |
| `GET /inventory/{sku}` | Returns inventory totals for a SKU, including stock at individual locations. |
| `POST /admin/seed` | Clears and loads inventory for the test harness. Available when `ADMIN_ENABLED=1`. |

### Checkout responses

The checkout endpoint can return:

| HTTP status | Meaning |
|---|---|
| `201 CONFIRMED` | Payment succeeded and inventory was allocated. |
| `402 PAYMENT_DECLINED` | The payment provider declined the payment. |
| `202 PAYMENT_UNKNOWN` | The provider did not return a definite answer. The system will check the payment status in the background. |
| `409` | The requested stock is unavailable or the reservation has already been checked out. |
| `410` | The reservation has expired. |

### Example checkout request

```bash
curl -s -X POST localhost:8080/checkout \
  -H 'Idempotency-Key: k-77' \
  -H 'Content-Type: application/json' \
  -d '{"lines":[{"sku":"A","qty":1}],"ship_to":{"x_km":0,"y_km":0},"card_token":"tok_ok"}'
```

The mock payment provider supports tokens that make specific outcomes reproducible:

| Token | Simulated outcome |
|---|---|
| `tok_ok` | Payment succeeds. |
| `tok_decline` | Payment is declined. |
| `tok_timeout_charged` | Payment is charged, but the response times out. |
| `tok_timeout_lost` | The request times out without a recorded charge. |

Any other token produces a random result: 15% decline and 5% timeout.

---

## 3. Test results

The following results were recorded using the project harness on a laptop running Docker Desktop.

| Test | Result |
|---|---|
| 5,000 concurrent checkouts across 50 SKUs and 1,200 units, while terminating API replica 1 at 40% progress | All checked inventory, safety-stock, allocation, and payment-ledger invariants held in two full runs (1-shard and 4-shard configurations). One of 5,200 requests was in flight when the replica was terminated and received no HTTP response. Its effects were covered by the invariants; replaying its idempotency key returns the result. |
| Replay 500 idempotency keys | All 500 replays returned identical responses; no additional orders were created. |
| Release of stock held by the killed checkout and 200 abandoned carts | Reserved stock reached zero at 286 seconds and 291 seconds. The DoD limit is six minutes. |
| Allocation compared with the greedy strategy | Split-shipment rate: **35.0%** with branch-and-bound versus **96.7%** with greedy allocation. Average shipments: **1.35** versus **3.01** per order. All 1,000 measured plans were proven optimal; planning p95 was 1.6 ms. |
| 4,000 concurrent holds for a popular SKU | With 16 shards: **491–505 requests/second**, compared with 183–249 requests/second with one shard. Median latency fell from 931 ms to 278 ms. |

These are results from the stated test environment, not production-capacity guarantees.

---

## 4. Project structure

```text
app/
  allocator.py       Allocation optimiser
  inventory.py       Inventory counters and locking
  saga.py            Checkout workflow
  idempotency.py     Duplicate-request handling
  reservations.py    Reservation creation and expiry
  payments.py        Payment-provider integration
  main.py            HTTP API
  schema.sql         Database schema

tests/               Automated tests
harness/
  mock_payment/      Mock payment provider
  datagen/           Test data generation
  load/              Load, replay, and chaos tests
  invariants/         Invariant checks
  alloc_bench/        Allocation benchmarks
  hot_sku_bench/      Popular-SKU benchmark
  run_dod.py          Full Definition of Done run

deploy/
  nginx.conf          Request routing configuration

docs/
  DESIGN.md
  ENGINEERING_NOTES.md
```

---

## 5. Configuration

The following environment variables are used by `api1` and `api2`.

| Variable | Default | Description |
|---|---:|---|
| `RESERVATION_TTL_S` | `300` | How long a reservation remains active, in seconds. |
| `SAGA_LEASE_S` | `15` | How long another replica waits before taking over a checkout workflow owned by a failed replica. |
| `IDEM_LEASE_S` | `10` | How long a replay waits before it can take over an idempotency key from a failed request owner. |
| `PAYMENT_TIMEOUT_S` | `2` | A provider response taking longer than this is treated as unknown. |
| `RECONCILE_AFTER_S` | `3` | Initial delay before checking an unknown payment again. |
| `UNKNOWN_GIVE_UP_S` | `120` | Time after which an unresolved payment is cancelled and the reservation is released. |
| `ALLOC_BUDGET` | `20000` | Maximum number of branch-and-bound search expansions. |

The number of inventory shards per SKU is set when stock is loaded. Use `"shards": N` in `/admin/seed` or `--shards` in the harness.

---

## 6. Current limitations

- **Single PostgreSQL primary:** the database is a single point of failure. High availability and automatic failover are not implemented.
- **Allocation contention:** allocation locks the relevant location-stock rows while the optimiser runs. Requests allocating the same popular SKU can therefore wait for one another. Sharding improves reservation throughput, not allocation throughput.
- **Payment-provider outages:** an order with an unknown payment result keeps its stock reserved until the provider can be checked or the payment can be cancelled. A prolonged provider outage can delay stock release.
- **Fixed shard count:** shards are configured when inventory is seeded. Online re-sharding is not supported, and stock fragmentation can make the fallback reservation path slower.
- **Simplified distance model:** distance is straight-line distance, not road or carrier distance. The optimiser first minimises the number of shipments and only then minimises distance; it will not choose an extra shipment just to save distance.
- **Test deployment capacity:** the measured throughput comes from one Uvicorn worker per API replica on Docker Desktop. The flash-sale test measured about 190 checkouts per second through Nginx.
- **In-memory mock payment ledger:** restarting the mock payment service clears its recorded charges.

---

## 7. Potential next steps

1. Move popular-SKU allocation away from the synchronous checkout path, for example by using a queue per SKU or allocating from per-shard location partitions.
2. Add a transactional outbox for payment compensation actions such as refunds and cancellations, so they can be retried after provider outages.
3. Add PostgreSQL high availability and test database failover through the harness.
4. Explore joint allocation of orders within a flash-sale window instead of optimising each order independently.
5. Add operational dashboards and metrics for checkout states, reconciliation delays, and database lock waits.
6. Run the full test harness in CI on every push and add property-based tests for the checkout state machine.
