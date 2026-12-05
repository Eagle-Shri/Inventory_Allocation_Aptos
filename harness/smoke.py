"""Smoke test against the running stack: the worked examples from the problem statement.

    python harness/smoke.py            # needs `docker compose up` first
Talks to nginx (:8080) and directly to each replica (:8001, :8002) to force cross-replica races.
"""
import concurrent.futures as cf
import sys
import time
import uuid

import httpx

LB, R1, R2 = "http://127.0.0.1:8080", "http://127.0.0.1:8001", "http://127.0.0.1:8002"
HOME = {"x_km": 0, "y_km": 0}
failures = 0


def check(name, cond, detail=""):
    global failures
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f"  ({detail})" if detail and not cond else ""))
    failures += 0 if cond else 1


def seed(c, nodes, stock):
    r = c.post(f"{LB}/admin/seed", json={"nodes": nodes, "stock": stock, "prices": {"A": 1000}})
    r.raise_for_status()


def post(c, url, path, body, key=None):
    return c.post(url + path, json=body, headers={"Idempotency-Key": key or str(uuid.uuid4())})


def inv(c, sku):
    return c.get(f"{LB}/inventory/{sku}").json()


def wait_state(c, order_id, states, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        st = c.get(f"{LB}/orders/{order_id}").json()["state"]
        if st in states:
            return st
        time.sleep(0.5)
    return st


def main():
    c = httpx.Client(timeout=30)
    nodes = [{"node_id": "W1", "kind": "WAREHOUSE", "x_km": 10, "y_km": 0},
             {"node_id": "S7", "kind": "STORE", "x_km": 0, "y_km": 5},
             {"node_id": "W2", "kind": "WAREHOUSE", "x_km": 40, "y_km": 0}]

    print("replicas behind nginx")
    seen = {c.get(f"{LB}/healthz").json()["replica"] for _ in range(6)}
    check("both replicas serve traffic", seen == {"api1", "api2"}, str(seen))

    print("hold and expiry (hold part; expiry is 5 min, covered by tests and the chaos run)")
    seed(c, nodes, [{"sku": "A", "node_id": "W1", "on_hand": 10}])
    r = post(c, LB, "/reservations", {"lines": [{"sku": "A", "qty": 3}]})
    a = inv(c, "A")
    check("201 and 7 available / 3 reserved", r.status_code == 201 and (a["available"], a["reserved"]) == (7, 3))

    print("fewest shipments")
    seed(c, nodes, [{"sku": s, "node_id": n, "on_hand": 5} for s, n in
                    [("A", "W1"), ("B", "W1"), ("C", "S7"), ("A", "W2"), ("B", "W2"), ("C", "W2")]])
    r = post(c, LB, "/checkout", {"lines": [{"sku": s, "qty": 1} for s in "ABC"], "ship_to": HOME,
                                  "card_token": "tok_ok"})
    ships = [s["node_id"] for s in r.json().get("shipments", [])]
    check("one shipment from W2", r.status_code == 201 and ships == ["W2"], f"{r.status_code} {ships}")
    why = c.get(f"{LB}/orders/{r.json()['order_id']}/allocation").json()
    check("explanation API names the passed-over nodes",
          {p["node"] for p in why["nearer_nodes_passed_over"]} == {"W1", "S7"})

    print("safety stock")
    seed(c, nodes, [{"sku": "A", "node_id": "S7", "on_hand": 3, "safety_stock": 2},
                    {"sku": "A", "node_id": "W1", "on_hand": 5}])
    r = post(c, LB, "/checkout", {"lines": [{"sku": "A", "qty": 2}], "ship_to": HOME, "card_token": "tok_ok"})
    check("2 units come from W1, not S7", [s["node_id"] for s in r.json()["shipments"]] == ["W1"])

    print("payment declined")
    before = inv(c, "A")["available"]
    r = post(c, LB, "/checkout", {"lines": [{"sku": "A", "qty": 1}], "ship_to": HOME, "card_token": "tok_decline"})
    check("402 PAYMENT_DECLINED, stock back to prior level",
          r.status_code == 402 and r.json()["state"] == "PAYMENT_DECLINED" and inv(c, "A")["available"] == before)

    print("payment unknown")
    r = post(c, LB, "/checkout", {"lines": [{"sku": "A", "qty": 1}], "ship_to": HOME,
                                  "card_token": "tok_timeout_charged"})
    a = inv(c, "A")
    check("202 PAYMENT_UNKNOWN and stock still held",
          r.status_code == 202 and r.json()["state"] == "PAYMENT_UNKNOWN" and a["reserved"] == 1)
    check("reconciled to CONFIRMED", wait_state(c, r.json()["order_id"], {"CONFIRMED"}) == "CONFIRMED")

    print("last-unit race across replicas")
    seed(c, nodes, [{"sku": "B", "node_id": "W1", "on_hand": 1}])
    body = {"lines": [{"sku": "B", "qty": 1}], "ship_to": HOME, "card_token": "tok_ok"}
    with cf.ThreadPoolExecutor(2) as ex:
        codes = sorted(f.result().status_code for f in
                       [ex.submit(post, httpx.Client(timeout=30), u, "/checkout", body) for u in (R1, R2)])
    check("one 201, one 409", codes == [201, 409], str(codes))
    check("sold = 1", inv(c, "B")["sold"] == 1)

    print("idempotent replay across replicas")
    seed(c, nodes, [{"sku": "A", "node_id": "W1", "on_hand": 5}])
    body = {"lines": [{"sku": "A", "qty": 1}], "ship_to": HOME, "card_token": "tok_ok"}
    first, again = post(c, R1, "/checkout", body, "k-77"), post(c, R2, "/checkout", body, "k-77")
    check("same status and body from the other replica",
          (first.status_code, first.json()) == (again.status_code, again.json()))
    check("only one order's worth of stock sold", inv(c, "A")["sold"] == 1)

    print(f"\n{'ALL PASSED' if failures == 0 else f'{failures} FAILED'}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
