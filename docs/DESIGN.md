# P1 — Omnichannel Inventory Reservation & Allocation: Design

> DRAFT written before implementation. Sections marked *(verify)* get measured numbers later.

## 1. The hard core (what actually makes this problem hard)
1. **Zero oversell across 2 replicas without a global inventory lock.**
2. **Payment "unknown"** (timeout) is a third outcome, not success or failure.
3. **Allocation is set-multicover**: nearest-node-per-line splits shipments.
4. **Crash mid-saga (kill -9)**: the saga state must be durable and resumable by *any* replica.
5. **Idempotency while the first call is still running** (and after its replica died).

## 2. Assumptions
- One currency, integer minor units. Prices are supplied with the order lines (no pricing engine).
- Distance = straight line between node and ship-to coordinates (km grid). A shipment = one node.
- Safety stock applies to online orders only; the online-sellable units of a node are `max(on_hand − safety, 0)`.
- A single order line may be split across nodes if needed (counted as extra shipments).
- Stock is loaded once by the data generator; replenishment/in-store sales are out of scope.

## 3. Components
```
 client/harness ──► nginx :8080 ──┬──► api1 (FastAPI) ──┐
                                  └──► api2 (FastAPI) ──┼──► Postgres 16 (single source of truth)
                                                        └──► mock-payment (harness/)
 each api replica also runs 2 background loops:
   • expiry reaper   – returns expired holds to the pool
   • saga recoverer  – resumes sagas whose lease expired; reconciles PAYMENT_UNKNOWN
```
Replicas are stateless; everything that matters is in Postgres, so killing a replica loses only in-flight HTTP responses.

## 4. Data model (see `app/schema.sql`)
| Table | Purpose |
|---|---|
| `sku_pool(sku, shard, sellable, reserved, sold)` | Online-sellable counter. `CHECK (reserved + sold <= sellable)`. |
| `node_stock(sku, node, on_hand, safety_stock, allocated)` | Physical stock. `CHECK (allocated <= on_hand − safety)`. |
| `reservations`, `reservation_lines(…, shard, qty)` | 5-min holds; lines remember the shard they drew from. |
| `orders` | **The saga record**: `state`, `lease_owner`, `lease_until`, `next_attempt_at`, `attempts`. |
| `allocations(order, node, sku, qty)` | Final node assignment. |
| `idempotency_keys(scope, key, hash, status, lease, response)` | Stored responses for replay. |
| `saga_events` | Append-only audit of every transition. |

## 5. Consistency model
**Two-level inventory.** Reservation only touches the per-SKU pool, never node rows:
```sql
UPDATE sku_pool SET reserved = reserved + $q
 WHERE sku = $sku AND shard = $s AND sellable - reserved - sold >= $q
```
This is a single-row atomic check-and-set. Postgres row locks serialise writers *of that SKU only*, so there is no global lock. A cart with many SKUs locks its rows in sorted `(sku, shard)` order, so it cannot deadlock.
**Why this is enough for allocation later:** per SKU, `Σ_nodes (on_hand − safety − allocated) = sellable − sold ≥ reserved`. Every reserved unit therefore has *some* node able to ship it, and allocation can never fail for lack of stock. It can only choose *how well* to ship.

**Allocation transaction** (after payment): lock the `node_stock` rows of the order's SKUs that still have capacity (`FOR UPDATE`, sorted). Run the optimiser on that locked snapshot, then write `allocations`, `node_stock.allocated += q`, `sku_pool reserved→sold`, `reservation COMMITTED` and `order CONFIRMED`, all in **one transaction**.

**Strong consistency, single Postgres primary.** I chose this deliberately: the invariant `sold + reserved + available = initial` must hold at every instant, so eventual consistency (for example, async counters) is the wrong tool. Its cost: Postgres is the single point of failure and the throughput ceiling, which is covered in §8.

**Time**: expiry and leases use `now()` from Postgres, so clock skew between replicas cannot cause early or late expiry.

## 6. Checkout saga
```
ACTIVE hold ──checkout──► PENDING_PAYMENT ──approved──► PAID ──allocate──► CONFIRMED
                              │  │                       ▲
                     declined │  │ timeout               │ provider says CHARGED
                              ▼  ▼                       │
              PAYMENT_DECLINED  PAYMENT_UNKNOWN ─────────┘
              (release hold)       │ provider says DECLINED / never charged before deadline
                                   ▼
                                FAILED (release hold, void/refund if needed)
```
- **Undo exactly what was done**: declined → release the shard units recorded in `reservation_lines`; allocation failure (should be impossible, see §5) → refund + release.
- **Payment "unknown"**: the order's id is the provider idempotency key. The reconciler does `GET /charges/{id}`:
  - CHARGED → continue to allocation
  - DECLINED → release and fail
  - NOT_FOUND → re-send the charge with the *same* key. This is safe because the provider deduplicates by key, and it turns "unknown" into a definite answer.
  
  Stock stays reserved while the state is unknown. After `UNKNOWN_GIVE_UP_S` we void and release, so no hold outlives the 6-minute DoD.
- **Crash recovery — what is persisted & who resumes**: every transition is a single-row compare-and-set, `UPDATE orders SET state=$next … WHERE order_id=$id AND state=$expected AND lease_owner=$me`. The request handler holds a lease of `SAGA_LEASE_S`. Every replica's recoverer polls with `FOR UPDATE SKIP LOCKED` for open sagas whose lease has expired and resumes them from the persisted state. A saga found in `PENDING_PAYMENT` after a crash is treated like `PAYMENT_UNKNOWN`, because we can't know whether the charge was sent. A "zombie" replica's late writes fail the CAS and are discarded.

## 7. Idempotency
`INSERT … ON CONFLICT DO NOTHING` claims `(scope, key)` as IN_PROGRESS with a lease.
- **Replay while running**: the replay polls until DONE and returns the stored code and body byte-for-byte.
- **Replay after the owner crashed**: once the lease has expired, the replay takes over the key with a CAS and re-runs the handler. The handler is itself idempotent: the order and reservation ids are derived deterministically from the key, so re-running finds and resumes the same saga instead of creating a second one.
- **Same key, different body**: 422.

## 8. Failure modes
| Failure | Effect | Handling |
|---|---|---|
| kill -9 replica mid-checkout | client loses response | saga lease expires → other replica resumes; client replays key → gets result |
| Payment timeout | unknown charge | `PAYMENT_UNKNOWN` + reconcile (§6) |
| Provider down | can't reconcile | retry with backoff; give-up deadline voids + releases |
| Abandoned cart | stock locked | reaper (every replica, `SKIP LOCKED`) expires holds at `expires_at` |
| Two replicas reap the same hold | double release | `SKIP LOCKED` + `WHERE status='ACTIVE'` CAS → only one wins |
| Checkout races expiry | both act | both are CAS on `reservations.status`; exactly one wins |
| Deadlock | txn aborted | sorted lock order; retry wrapper as backstop |
| Postgres down | all writes fail (503) | accepted: single primary is a deliberate scope cut |
| Hot SKU contention | throughput drop | shard the pool row (Level 3) *(verify: measured gain)* |

## 9. Allocation algorithm & cost
Iterative-deepening branch-and-bound on shipment count, branching on the most constrained SKU, nearest-first with a distance cut-off and a capacity bound. It is seeded by a greedy-cover upper bound and limited by an expansion budget (`ALLOC_BUDGET`, default 20 000). If the budget runs out, it returns the best plan found so far, marked `optimal=false`.
Verified against a brute-force oracle on random instances (`tests/test_allocator.py`). *(verify: split-shipment rate vs greedy on the harness set, p95 latency)*

## 10. Deliberately left out
- Multi-region and an HA Postgres setup. Read replicas wouldn't help, because every hot path is a write.
- Partial fulfilment and back-orders (an order is all-or-nothing).
- Real geo distance and carrier cost; per-unit shipping cost.
- Authentication, rate limiting, pricing and tax.
- Re-optimising allocation across *multiple* orders (allocation is per order, first come first served).
