"""Fulfilment-node selection (pure: no I/O, no clock, deterministic).

Objective, lexicographic:
  1. fewest shipments (= number of distinct nodes used)
  2. shortest total distance (sum of node -> customer distance, once per shipment)

This is a weighted set-multicover problem (NP-hard in general). Approach:

  * Seed an upper bound with a "greedy cover" (pick the node covering the most
    remaining units, nearest first). Always feasible if per-SKU totals suffice.
  * Iterative deepening on k = 1, 2, ... shipments. For each k, depth-first
    branch-and-bound:
      - branch on the MOST CONSTRAINED uncovered SKU (fewest nodes holding it);
        every feasible plan must include one of those nodes, so this is complete;
      - candidate nodes are visited nearest-first, so once the partial distance
        reaches the best known distance the rest of the siblings are cut;
      - capacity bound: if the remaining slots cannot hold the remaining units of
        some SKU even using the biggest nodes, prune.
    The first k that yields any plan is the minimum shipment count; the best
    distance found at that k is returned.
  * Search cost is bounded by `budget` node expansions. If the budget runs out we
    return the best plan found so far (never worse than the greedy-cover seed) and
    flag `optimal=False`. Worst case is O(C^k) for C candidate nodes, so the budget
    is what keeps latency predictable.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class NodeOffer:
    node_id: str
    distance_km: float
    available: dict[str, int]  # sku -> units usable for ONLINE orders (net of safety stock)


@dataclass
class Plan:
    shipments: dict[str, dict[str, int]]  # node_id -> {sku: qty}
    distance_km: float
    strategy: str
    optimal: bool = True
    expansions: int = 0
    distances: dict[str, float] = field(default_factory=dict)

    @property
    def n_shipments(self) -> int:
        return len(self.shipments)


class Unfulfillable(Exception):
    """Total online-available units for some SKU are below the requested quantity."""


class _BudgetExhausted(Exception):
    pass


def _sorted_offers(offers: list[NodeOffer]) -> list[NodeOffer]:
    # Deterministic tie-break: distance, then node id.
    return sorted(offers, key=lambda o: (o.distance_km, o.node_id))


def _check_feasible(need: dict[str, int], offers: list[NodeOffer]) -> None:
    for sku, qty in need.items():
        total = sum(o.available.get(sku, 0) for o in offers)
        if total < qty:
            raise Unfulfillable(f"{sku}: need {qty}, online-available {total}")


def _assign(need: dict[str, int], chosen: list[NodeOffer], strategy: str,
            optimal: bool, expansions: int) -> Plan:
    """Split quantities over a chosen node set, nearest node first.
    Nodes that end up shipping nothing are dropped (they would only add cost)."""
    remaining = dict(need)
    shipments: dict[str, dict[str, int]] = {}
    for o in _sorted_offers(chosen):
        for sku in sorted(remaining):
            take = min(remaining[sku], o.available.get(sku, 0))
            if take > 0:
                shipments.setdefault(o.node_id, {})[sku] = take
                remaining[sku] -= take
    assert all(v == 0 for v in remaining.values()), "assignment must cover the order"
    dist = {o.node_id: o.distance_km for o in chosen if o.node_id in shipments}
    return Plan(shipments, round(sum(dist.values()), 6), strategy, optimal, expansions, dist)


def greedy_nearest_per_line(need: dict[str, int], offers: list[NodeOffer]) -> Plan:
    """The naive baseline: for each line, take units from the nearest node that has
    them. This is what splits shipments in the problem statement."""
    _check_feasible(need, offers)
    ordered = _sorted_offers(offers)
    shipments: dict[str, dict[str, int]] = {}
    for sku in sorted(need):
        left = need[sku]
        for o in ordered:
            take = min(left, o.available.get(sku, 0))
            if take > 0:
                shipments.setdefault(o.node_id, {})[sku] = take
                left -= take
            if left == 0:
                break
    dist = {o.node_id: o.distance_km for o in ordered if o.node_id in shipments}
    return Plan(shipments, round(sum(dist.values()), 6), "greedy_nearest", False, 0, dist)


def _greedy_cover(need: dict[str, int], offers: list[NodeOffer]) -> list[NodeOffer]:
    remaining = dict(need)
    chosen: list[NodeOffer] = []
    pool = _sorted_offers(offers)
    while any(remaining.values()):
        best, best_gain = None, 0
        for o in pool:
            if any(c.node_id == o.node_id for c in chosen):
                continue
            gain = sum(min(r, o.available.get(s, 0)) for s, r in remaining.items())
            if gain > best_gain:  # strict: nearest wins ties (pool is distance-sorted)
                best, best_gain = o, gain
        assert best is not None
        chosen.append(best)
        for s in remaining:
            remaining[s] = max(0, remaining[s] - best.available.get(s, 0))
    return chosen


def optimal_plan(need: dict[str, int], offers: list[NodeOffer], budget: int = 20_000) -> Plan:
    need = {s: q for s, q in need.items() if q > 0}
    offers = [o for o in _sorted_offers(offers)
              if any(o.available.get(s, 0) > 0 for s in need)]
    _check_feasible(need, offers)
    if not need:
        return Plan({}, 0.0, "branch_and_bound")

    seed = _greedy_cover(need, offers)
    seed_dist = sum(o.distance_km for o in seed)
    by_sku = {s: [o for o in offers if o.available.get(s, 0) > 0] for s in need}

    expansions = 0
    for k in range(1, len(seed) + 1):
        # At k == len(seed) the seed itself is a valid incumbent to beat on distance.
        best: tuple[float, list[NodeOffer]] | None = (seed_dist, list(seed)) if k == len(seed) else None
        chosen: list[NodeOffer] = []
        used: set[str] = set()

        def dfs(remaining: dict[str, int], dist: float) -> None:
            nonlocal best, expansions
            uncovered = [s for s, r in remaining.items() if r > 0]
            if not uncovered:
                if best is None or dist < best[0]:
                    best = (dist, list(chosen))
                return
            slots = k - len(chosen)
            if slots == 0:
                return
            # Capacity bound: the `slots` largest unchosen holdings must cover each SKU.
            for s in uncovered:
                caps = sorted((o.available[s] for o in by_sku[s] if o.node_id not in used), reverse=True)
                if sum(caps[:slots]) < remaining[s]:
                    return
            expansions += 1
            if expansions > budget:
                raise _BudgetExhausted
            pivot = min(uncovered, key=lambda s: (sum(1 for o in by_sku[s] if o.node_id not in used), s))
            for o in by_sku[pivot]:  # nearest-first
                if o.node_id in used:
                    continue
                nd = dist + o.distance_km
                if best is not None and nd >= best[0]:
                    break  # siblings are farther still
                chosen.append(o)
                used.add(o.node_id)
                dfs({s: max(0, r - o.available.get(s, 0)) for s, r in remaining.items()}, nd)
                used.discard(o.node_id)
                chosen.pop()

        try:
            dfs(need, 0.0)
        except _BudgetExhausted:
            fallback = best[1] if best is not None else seed
            return _assign(need, fallback, "branch_and_bound", False, expansions)
        if best is not None:
            return _assign(need, best[1], "branch_and_bound", True, expansions)
    raise AssertionError("unreachable: greedy seed is always feasible")


def explain(plan: Plan, need: dict[str, int], offers: list[NodeOffer]) -> dict:
    """Human-readable 'why this node' for the explanation API."""
    baseline = greedy_nearest_per_line(need, offers)
    chosen = set(plan.shipments)
    farthest = max(plan.distances.values(), default=0.0)
    passed_over = []
    for o in _sorted_offers(offers):
        if o.node_id in chosen or o.distance_km >= farthest:
            continue
        has = {s: min(q, o.available.get(s, 0)) for s, q in need.items() if o.available.get(s, 0) > 0}
        if not has:
            continue
        missing = sorted(s for s, q in need.items() if o.available.get(s, 0) < q)
        passed_over.append({
            "node": o.node_id, "distance_km": o.distance_km, "could_supply": has,
            "reason": f"nearer, but cannot fully supply {missing}; using it would not reduce shipments"
            if missing else "nearer, but not needed: the chosen set already covers the order",
        })
    return {
        "objective": "minimise shipments, then total distance",
        "chosen": [{"node": n, "distance_km": plan.distances[n], "ships": plan.shipments[n]}
                   for n in sorted(plan.shipments, key=lambda n: (plan.distances[n], n))],
        "shipments": plan.n_shipments, "total_distance_km": plan.distance_km,
        "search": {"strategy": plan.strategy, "optimal": plan.optimal, "expansions": plan.expansions},
        "greedy_baseline": {"shipments": baseline.n_shipments, "total_distance_km": baseline.distance_km},
        "nearer_nodes_passed_over": passed_over[:10],
    }
