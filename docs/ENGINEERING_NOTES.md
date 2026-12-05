# Engineering Notes: Issues Found and How They Were Fixed

**Project:** Aptos P1

This document records important defects and test-harness problems discovered during development. Each item explains what happened, why it happened, and what changed as a result.

## 1. Inventory and concurrency bugs

### 1.1 A reservation could update more than one shard

**Where it was found:** Phase 2, `test_concurrent_multi_sku_carts_never_oversell_or_deadlock[3]`

**What happened**

The fast reservation path selected a random shard through a subquery inside an `UPDATE ... FROM` statement. PostgreSQL's query planner could evaluate that subquery more than once. Because the selection used `random()`, different evaluations could select different shards.

As a result, one statement could increment two shard counters even though the reservation recorded only one. In the observed failure, the pool's reserved count was 20 while only 19 units had actually been granted.

The database `CHECK` constraint prevented an actual oversell, but the incorrect counter update caused inventory to appear reserved when it was not.

**Fix**

The shard selection was moved into a common table expression (CTE), so the selected shard is evaluated once. An additional assertion checks that no more than one shard row was updated.

### 1.2 A failed reservation attempt could retain a row lock

**Where it was found:** Phase 3, `test_concurrent_multi_sku_carts_never_oversell_or_deadlock[3]`

**What happened**

PostgreSQL logs showed a four-way deadlock involving the fallback reservation queries.

When `SELECT ... FOR UPDATE` encounters a row that another transaction has changed, PostgreSQL can lock the latest row version and re-check the query condition. If that condition no longer matches, the row is skipped, but the lock can remain held by the transaction.

A failed fast-path attempt could therefore retain a lock on a randomly selected shard. The fallback path then acquired other shard locks in ascending order, but the earlier lock could violate that order and contribute to a deadlock.

**Fix**

Each single-shard attempt now runs inside a PostgreSQL savepoint. If the attempt fails, rolling back to the savepoint releases any lock retained by that attempt before the next strategy runs.

### 1.3 Sharding initially did not improve throughput

**Where it was found:** Phase 7, `harness/hot_sku_bench.py`

**What happened**

Benchmarks initially showed similar throughput for 1, 4, and 16 shards: 142–214 requests per second.

Inspection of `pg_stat_activity` showed approximately 80 sessions waiting on tuple locks. Under heavy contention, the `SKIP LOCKED` fast path found all shards busy. Requests then fell through to the fallback path, which locked every shard and effectively serialised the workload.

**Fix**

A middle strategy was added. If the non-blocking attempt cannot find a free shard, the transaction waits on one eligible shard instead of immediately locking all shards. The lock-all-shards fallback is now reserved for cases where stock is genuinely fragmented.

**Result**

With 16 shards, the benchmark measured 491–505 requests per second, compared with 183–249 requests per second with one shard. The regression test `test_busy_shards_never_cause_false_out_of_stock` verifies that 200 concurrent requests against 200 available units across 16 shards all succeed.

---

## 2. Mutation testing of the checkout workflow

Mutation testing checks whether tests detect defects by deliberately introducing incorrect behaviour.

During Phase 4, four changes were introduced one at a time:

1. Remove the lease-owner fencing check.
2. Skip releasing the reservation when payment is declined.
3. Charge again without checking the provider during recovery.
4. Replace the branch-and-bound allocator with the greedy allocator.

The original tests caught three of the four changes. They did not catch removal of the lease fence.

**Why the lease-fence mutation was missed**

The original zombie-replica test only attempted a state transition after the order had already moved to a different state. The expected-state check alone prevented the stale transition, so the test did not prove that lease ownership was being checked.

**Fix**

The test `test_stale_owner_cannot_transition_while_new_owner_holds_same_state` was added. It verifies that an old owner cannot change an order while a new owner holds the lease, even when the order remains in the same state.

After this test was added, all four mutations were detected.

---

## 3. Load-generator investigation

**Where it was found:** Phase 6

An early load test reported a median latency (p50) of 1.7 seconds. However, PostgreSQL had at most one active query and the API containers were using only about 5% CPU.

This suggested that the load generator, rather than the application, was limiting the test.

The same workload was measured with different HTTP clients:

| Client | Concurrency | Throughput | p95 latency |
|---|---:|---:|---:|
| `httpx` | 200 | 217 requests/second | 4.6 s |
| `httpx` | 20 | 499 requests/second | 0.1 s |
| `aiohttp` | 200 | 1,339–1,601 requests/second | 0.22 s |

The results showed that the original harness client was the bottleneck at high concurrency. The load generator was changed to use `aiohttp`.

---

## 4. Chaos-test improvements

The chaos test terminates an API replica during checkout to verify that another replica can recover the workflow. Several issues in the test itself had to be corrected.

### 4.1 The replica was being killed before checkout started

**Problem**

The first test used a fixed sleep before terminating API 1. Depending on timing, the replica could be killed before it had started processing a checkout. Such a run did not prove recovery from a mid-checkout failure.

**Fix**

The test now polls PostgreSQL and waits until API 1 owns the checkout lease and the payment attempt count is `1`. Only then does it terminate the replica.

### 4.2 Docker did not restart the killed replica automatically

**Problem**

The test expected Docker's `unless-stopped` restart policy to restart a container terminated with `docker kill`. That command does not trigger the expected automatic restart behaviour.

**Fix**

The chaos script explicitly restarts the terminated replica.

### 4.3 The test could report success without killing a replica

**Problem**

During a clean-unzip check, the harness was found to use hard-coded container names such as `aptos_pro-api1-1`. Docker Compose derives container names from the project directory, so the names could differ when the submission was extracted into a folder such as `FullName_P1/`.

The kill command could fail without causing the DoD run to fail. This meant the test could report success even though no chaos had occurred.

**Fix**

The Compose project name is pinned using `name: aptos` in `docker-compose.yml`. The chaos step also checks the result of the kill operation and raises an error if the replica was not actually terminated.

### 4.4 The idempotency lease delayed recovery for too long

**Problem**

The idempotency lease was initially 30 seconds. A client replay could therefore wait 30 seconds for a failed request owner, even though the checkout workflow had recovered and settled after approximately 16 seconds. A normal checkout takes at most about three seconds in the measured setup.

**Fix**

The idempotency lease was reduced to 10 seconds so a replay can take over a failed request key sooner.

---

## 5. Summary

The development process exposed issues in three areas:

- **Database correctness:** shard selection and row-lock handling needed stronger safeguards.
- **Concurrency and performance:** the reservation fallback strategy needed to avoid unnecessary lock contention.
- **Test reliability:** the load and chaos harnesses needed to verify that they were measuring the application and actually inducing the intended failure.

The fixes were followed by regression tests, mutation tests, load benchmarks, and live replica-termination tests. The results and current system limitations are summarised in the project [README](../README.md) and [design document](DESIGN.md).
