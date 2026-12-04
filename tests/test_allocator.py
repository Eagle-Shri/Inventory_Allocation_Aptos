"""Allocator correctness. Pure tests: no database needed.

The property test compares branch-and-bound against a brute-force oracle that
enumerates every node subset, so "optimal" is checked, not assumed.
"""
from itertools import combinations

import pytest
from hypothesis import given, settings, strategies as st

from app.allocator import (NodeOffer, Unfulfillable, explain, greedy_nearest_per_line,
                           optimal_plan)


def offers_from(spec):
    return [NodeOffer(n, d, dict(av)) for n, d, av in spec]


def assert_valid(plan, need, offers):
    by_id = {o.node_id: o for o in offers}
    shipped = {}
    for node, lines in plan.shipments.items():
        assert lines, "a shipment must carry something"
        for sku, q in lines.items():
            assert 0 < q <= by_id[node].available.get(sku, 0), "never allocate beyond node stock"
            shipped[sku] = shipped.get(sku, 0) + q
    assert shipped == {s: q for s, q in need.items() if q > 0}


# --- Worked examples from the problem statement ---------------------------------

def test_fewest_shipments_beats_nearest_per_line():
    # W1 (10 km) has A,B; S7 (5 km) has C; W2 (40 km) has A,B,C -> ship all from W2.
    offers = offers_from([("W1", 10, {"A": 5, "B": 5}), ("S7", 5, {"C": 5}),
                          ("W2", 40, {"A": 5, "B": 5, "C": 5})])
    need = {"A": 1, "B": 1, "C": 1}
    greedy = greedy_nearest_per_line(need, offers)
    best = optimal_plan(need, offers)
    assert set(greedy.shipments) == {"W1", "S7"}
    assert best.shipments == {"W2": {"A": 1, "B": 1, "C": 1}}
    assert best.optimal
    assert_valid(best, need, offers)


def test_safety_stock_is_already_netted_out_by_caller():
    # S7 holds 3 of A with safety 2 -> only 1 is offered online. 2 units must come elsewhere.
    offers = offers_from([("S7", 5, {"A": 3 - 2}), ("W1", 30, {"A": 10})])
    plan = optimal_plan({"A": 2}, offers)
    assert plan.shipments == {"W1": {"A": 2}}


def test_tie_on_shipments_picks_shorter_distance():
    offers = offers_from([("FAR", 90, {"A": 1, "B": 1}), ("NEAR", 20, {"A": 1, "B": 1})])
    assert optimal_plan({"A": 1, "B": 1}, offers).shipments == {"NEAR": {"A": 1, "B": 1}}


def test_exact_tie_is_deterministic_by_node_id():
    offers = offers_from([("Z", 10, {"A": 1}), ("M", 10, {"A": 1})])
    for _ in range(50):
        assert list(optimal_plan({"A": 1}, offers).shipments) == ["M"]


def test_line_split_across_nodes_when_no_node_has_enough():
    offers = offers_from([("N1", 5, {"A": 2}), ("N2", 6, {"A": 2}), ("N3", 7, {"A": 9})])
    plan = optimal_plan({"A": 4}, offers)
    assert plan.shipments == {"N3": {"A": 4}}  # one shipment beats a 2-way split


def test_unfulfillable_raises():
    with pytest.raises(Unfulfillable):
        optimal_plan({"A": 3}, offers_from([("N1", 1, {"A": 2})]))


def test_budget_exhaustion_falls_back_but_stays_valid():
    # Many nodes, each holding one SKU: forces a wide search with a tiny budget.
    skus = [f"S{i}" for i in range(6)]
    offers = [NodeOffer(f"N{i:02d}", float(i), {skus[i % 6]: 1}) for i in range(60)]
    need = {s: 1 for s in skus}
    plan = optimal_plan(need, offers, budget=3)
    assert not plan.optimal
    assert_valid(plan, need, offers)


def test_greedy_cover_trap():
    # Greedy-cover grabs BIG (covers 4 units) first and then needs 2 more nodes;
    # the optimum is the 2 nodes L and R.
    offers = offers_from([("BIG", 1, {"A": 2, "B": 2}), ("L", 5, {"A": 3, "C": 3}),
                          ("R", 6, {"B": 3, "D": 3}), ("X", 7, {"C": 1}), ("Y", 8, {"D": 1})])
    need = {"A": 2, "B": 2, "C": 1, "D": 1}
    plan = optimal_plan(need, offers)
    assert plan.n_shipments == 2 and set(plan.shipments) == {"L", "R"}


def test_explain_mentions_passed_over_nearer_nodes():
    offers = offers_from([("W1", 10, {"A": 5, "B": 5}), ("S7", 5, {"C": 5}),
                          ("W2", 40, {"A": 5, "B": 5, "C": 5})])
    need = {"A": 1, "B": 1, "C": 1}
    out = explain(optimal_plan(need, offers), need, offers)
    assert out["greedy_baseline"]["shipments"] == 2
    assert {p["node"] for p in out["nearer_nodes_passed_over"]} == {"W1", "S7"}


# --- Property test against a brute-force oracle ---------------------------------

def brute_force(need, offers):
    for k in range(1, len(offers) + 1):
        best = None
        for combo in combinations(offers, k):
            if all(sum(o.available.get(s, 0) for o in combo) >= q for s, q in need.items()):
                d = sum(o.distance_km for o in combo)
                best = d if best is None else min(best, d)
        if best is not None:
            return k, best
    return None


node_st = st.tuples(
    st.integers(1, 100),
    st.dictionaries(st.sampled_from("ABCD"), st.integers(0, 3), max_size=4),
)


@settings(max_examples=300, deadline=None)
@given(nodes=st.lists(node_st, min_size=1, max_size=7),
       need=st.dictionaries(st.sampled_from("ABCD"), st.integers(1, 3), min_size=1, max_size=4))
def test_matches_brute_force_and_never_worse_than_greedy(nodes, need):
    offers = [NodeOffer(f"N{i}", float(d), av) for i, (d, av) in enumerate(nodes)]
    oracle = brute_force(need, offers)
    if oracle is None:
        with pytest.raises(Unfulfillable):
            optimal_plan(need, offers)
        return
    plan = optimal_plan(need, offers)
    assert_valid(plan, need, offers)
    assert plan.optimal
    assert (plan.n_shipments, plan.distance_km) == (oracle[0], pytest.approx(oracle[1]))
    g = greedy_nearest_per_line(need, offers)
    assert (plan.n_shipments, plan.distance_km) <= (g.n_shipments, g.distance_km + 1e-9)
