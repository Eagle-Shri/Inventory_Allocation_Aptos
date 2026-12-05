# System Design: Omnichannel Inventory Reservation and Allocation

**Project:** Aptos P1

## 1. Problem and design goals

An online order may contain several products, and each product may be available at multiple fulfilment locations. The system must reserve stock, collect payment, and select locations without selling the same unit twice.

The design addresses five challenges:

1. **Concurrent reservations:** two API replicas must not reserve the same inventory.
2. **Uncertain payment results:** a timeout does not tell us whether the provider charged the customer.
3. **Reliable recovery:** a checkout must continue if the API replica handling it stops unexpectedly.
4. **Safe retries:** repeating a request must not create another order or charge.
5. **Efficient fulfilment:** the system should use the fewest locations possible, then minimise total distance.

### Scope and assumptions

- Prices come from a server-side product catalogue.
- Money is stored as integer minor units (for example, paise or cents).
- Distance is straight-line distance from a fulfilment location to the delivery destination.
- Each location used for an order counts as one shipment.
- A product line may be split across locations.
- An order is fulfilled in full or not at all.
- Inventory is loaded initially; replenishment and in-store sales are outside this project’s scope.
- Sellable stock at a location is `max(on_hand - safety_stock, 0)`.

## 2. Architecture

```text
                         ┌──────────────┐
                         │ Client /     │
                         │ Test Harness │
                         └──────┬───────┘
                                │
                         ┌──────▼───────┐
                         │ Nginx :8080  │
                         └───┬──────┬───┘
                             │      │
                      ┌──────▼─┐  ┌─▼──────┐
                      │  API 1 │  │  API 2 │
                      └───┬────┘  └────┬───┘
                          │            │
              ┌───────────▼────────────▼──────────┐
              │           PostgreSQL 16           │
              │ Orders, inventory, reservations,  │
              │ idempotency keys and audit events │
              └───────────────────────────────────┘
                          │
                  ┌───────▼────────┐
                  │ Mock Payment   │
                  │ Provider        │
                  └────────────────┘
```

Each API replica runs the HTTP application and two background processes:

- **Reservation expiry worker:** finds expired reservations and releases their stock. It uses `SKIP LOCKED` so replicas can process different rows without claiming the same work.
- **Checkout recovery worker:** finds checkout workflows whose leases have expired and takes over unfinished work.

The API replicas are stateless. PostgreSQL stores the shared application state, so a replica can be stopped without losing the persisted checkout workflow. Nginx can route a retry to the other replica. This is safe because write requests use idempotency keys.

The mock payment provider is a separate service used to simulate successful payments, declines, and timeouts.

## 3. Data model and inventory protection

The main tables are defined in `app/schema.sql`.

| Table | Responsibility |
|---|---|
| `sku_pool(sku, shard, sellable, reserved, sold)` | Tracks the online inventory counter for each SKU shard. |
| `node_stock(sku, node, on_hand, safety_stock, allocated)` | Tracks physical stock and allocated units at each fulfilment location. |
| `reservations`, `reservation_lines` | Stores temporary stock holds. Each reservation line records its shard and quantity so the hold can be released accurately. |
| `orders` | Stores checkout state, lease ownership, payment attempts, and the next retry time. |
| `allocations` | Records which locations will fulfil an order. |
| `saga_events` | Stores checkout workflow events for diagnosis and auditing. |
| `idempotency_keys` | Stores request ownership and the original response for safe retries. |
| `products` | Stores product and pricing information. |

Two database constraints protect inventory:

- `sku_pool`: `reserved + sold <= sellable`
- `node_stock`: `allocated <= on_hand - safety_stock`

### Two levels of inventory

The design separates the online reservation counter from physical stock at fulfilment locations.

**Level 1 — reserve against the SKU pool.** A reservation updates one shard for the requested SKU only if enough unreserved and unsold stock remains:

```sql
UPDATE sku_pool
SET reserved = reserved + q
WHERE sku = $1
  AND shard = $2
  AND sellable - reserved - sold >= q;
```

PostgreSQL row locks serialise concurrent updates to the same row. Different shards can be updated independently. The database constraint provides an additional safeguard against overselling.

**Level 2 — allocate physical stock after payment.** The allocator chooses the fulfilment locations and records the quantities taken from each one.

The inventory relationship is maintained per SKU:

```text
Σ (on_hand - safety_stock - allocated) = sellable - sold
sellable - sold >= reserved
```

This means the physical sellable stock not yet allocated is sufficient to cover the outstanding reservations. The allocation algorithm chooses how to fulfil the order; it does not create additional inventory.

### Lock ordering and deadlock prevention

Reservation transactions process SKU pool rows in SKU order. For each SKU, the implementation uses three attempts:

1. Try one available shard using `SKIP LOCKED`, which does not wait for a busy row.
2. If necessary, wait on one eligible shard rather than immediately locking every shard.
3. If stock is fragmented across shards, lock all relevant shards in ascending order.

Each attempt runs inside a PostgreSQL savepoint. This matters because a row lock can remain held even when a query's post-wait condition check fails. Rolling back the savepoint releases a lock left by an unsuccessful attempt.

Allocation locks `node_stock` rows in `(sku, node)` order before it updates the relevant pool rows. Consistent lock ordering reduces the risk of circular waits.

## 4. Checkout workflow and payment recovery

Checkout is implemented as a **saga**: a sequence of steps whose progress is saved in the database. This allows another API replica to continue if the original replica fails.

### Main checkout states

```text
                    payment charged
PENDING_PAYMENT ─────────────────────────► PAID
      │                                      │
      │ payment declined                    │ allocate stock
      ▼                                      ▼
PAYMENT_DECLINED                         CONFIRMED
      │
      └── release reservation


PENDING_PAYMENT
      │ no definite provider response
      ▼
PAYMENT_UNKNOWN
      │
      ├── provider reports CHARGED ─────► PAID ─► CONFIRMED
      ├── provider reports DECLINED ────► PAYMENT_DECLINED
      └── unresolved past deadline ─────► FAILED
                                           (cancel payment and
                                            release reservation)
```

### Normal checkout

1. The API validates the request and creates or finds the reservation.
2. It persists the order and its `PENDING_PAYMENT` state.
3. Before calling the payment provider, it records that a payment attempt may have been sent.
4. It calls the provider using the order ID as the payment ID.
5. If payment succeeds, the order moves to `PAID`.
6. The allocator selects fulfilment locations and writes the allocation.
7. In one database transaction, the system marks the reservation as committed, moves the reserved quantity to sold, and marks the order `CONFIRMED`.

If the provider declines the payment, the system marks the order `PAYMENT_DECLINED` and releases the reservation.

### Handling an unknown payment result

A timeout is ambiguous: the provider may have charged the customer even though the API did not receive the response. The system therefore records `PAYMENT_UNKNOWN` and keeps the inventory reserved while it checks the payment status.

The payment ID is the order ID. The provider deduplicates requests using this ID. The recovery worker checks `GET /charges/{id}`:

| Provider response | Recovery action |
|---|---|
| `CHARGED` | Continue to allocation. |
| `DECLINED` | Mark the payment declined and release the reservation. |
| `NOT_FOUND` | Retry the charge using the same payment ID. |
| Still unresolved after 120 seconds | Cancel the payment ID, then release the reservation and fail the order. |

The cancellation step is intended to prevent a late payment request from being accepted after the system has released the stock.

### Recovery after an API replica stops

The order row stores the workflow state, lease owner, lease expiry, attempt count, and next retry time.

- The request handler initially owns the lease.
- If that replica stops, the lease expires after 15 seconds.
- A recovery worker on either replica can claim the workflow using `SKIP LOCKED`.
- The worker resumes from the state stored in PostgreSQL.

Each state transition checks both the expected state and the current lease owner:

```sql
UPDATE orders
...
WHERE state = $expected
  AND lease_owner = $me;
```

This is a **fencing check**. It prevents an old, paused replica from applying a transition after another replica has taken ownership.

The system uses PostgreSQL `now()` for reservation expiry and lease calculations. This avoids relying on the clocks of individual API replicas.

### Idempotent client retries

Every write request must include an `Idempotency-Key`.

- The first request claims the key using `INSERT ... ON CONFLICT` and a 10-second lease.
- A concurrent replay waits for the original request and then receives the saved status and response body.
- If the original owner has failed, a replay can take over the key.
- Order and reservation IDs are generated deterministically using `uuid5(key)`, allowing safe recovery.
- Reusing the same key with a different request body returns `422`.

Together, the idempotency record and the persisted checkout workflow prevent a client retry from creating a second logical checkout.

## 5. Allocation algorithm

The allocation problem is not solved by simply choosing the nearest location for each product line. That approach can send different lines to different locations and create unnecessary shipments.

The objective is **lexicographic**:

1. Minimise the number of fulfilment locations.
2. Among plans using that minimum number of locations, minimise total distance.

The implementation uses **branch-and-bound with iterative deepening**.

### How it works

1. Start by searching for a plan that uses one location.
2. If no valid plan exists, increase the permitted number of locations and search again.
3. Within a search, choose the most constrained product line first.
4. Consider eligible locations in nearest-first order.
5. Prune a branch when its distance already exceeds the best known plan or when its remaining capacity cannot satisfy the order.
6. Use a greedy allocation as an initial upper bound, giving the search a valid plan to improve.

The first feasible location count is the minimum number of shipments. Distance is then used to choose the best plan at that count.

### Search limit

The search is bounded by `ALLOC_BUDGET`, which defaults to 20,000 expansions. The worst-case search is exponential, expressed in the implementation notes as `O(C^k)`. If the budget is exhausted, the allocator returns the best plan found so far (at least as good as the greedy starting plan) and marks it `optimal=false`.

The implementation is tested against a brute-force reference solver using property-based tests.

### Measured allocation results

The benchmark used 1,000 orders, each with 2–5 product lines, across 205 fulfilment locations.

| Strategy | Orders with split shipments | Average shipments per order | Average distance |
|---|---:|---:|---:|
| Greedy: nearest location per line | 96.7% | 3.01 | 153 km |
| Branch-and-bound | **35.0%** | **1.35** | 191 km |

All 1,000 branch-and-bound plans in this benchmark were proven optimal. Planning p95 was 1.6 ms.

The branch-and-bound plan has a higher average distance because distance is the second objective. The algorithm deliberately prioritises reducing the number of shipments.

## 6. Failure handling and test evidence

| Scenario | System response | Test evidence |
|---|---|---|
| API replica stops during checkout | Another replica takes over after the lease expires and resumes the saved workflow. | In a live test, API 2 confirmed API 1's order 16 seconds after API 1 was terminated, without a second charge. |
| Payment times out or provider is unavailable | Mark the payment unknown, retry reconciliation, and cancel/release after the configured deadline. | `test_saga.py` includes five payment tests. |
| Customer abandons a reservation | The expiry worker releases the reservation. | In the DoD run, 200 abandoned holds returned reserved stock to zero at 286 seconds. |
| Checkout races with reservation expiry | Conditional state updates allow only one operation to change the reservation. | Covered by `test_inventory.py`. |
| Many customers reserve the same SKU | Multiple pool shards reduce contention on the reservation counter. | 16 shards measured 491–505 requests/second versus 183–249 with one shard. |
| PostgreSQL becomes unavailable | Database-dependent writes fail. | High availability is outside the current project scope. |

### Performance note

Sharding improves the reservation path, but it does not remove contention from allocation. Allocation still locks the relevant physical stock rows while the optimiser runs. Requests allocating the same popular SKU can therefore be serialised.

## 7. Known limitations and out-of-scope work

The current implementation intentionally does not include:

- PostgreSQL high availability, automatic failover, or multi-region deployment.
- Partial fulfilment and back-orders.
- Road-network distance or carrier-specific shipping costs.
- Authentication and rate limiting.
- Joint optimisation across multiple orders. Orders are allocated independently, in the order they are processed.
- A transactional outbox for payment cancellation in the unfulfillable branch.

These are potential extensions rather than capabilities of the current implementation.

For the bugs discovered during development, mutation-testing results, load-generator investigation, and chaos-test improvements, see [ENGINEERING_NOTES.md](ENGINEERING_NOTES.md).
