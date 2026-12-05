"""Shared harness settings. The harness talks to the system from the outside: HTTP for
traffic, and a direct Postgres connection for checking invariants independently of the API."""
import os

LB = os.getenv("LB_URL", "http://127.0.0.1:8080")
REPLICAS = {"api1": "http://127.0.0.1:8001", "api2": "http://127.0.0.1:8002"}
PAYMENT = os.getenv("PAYMENT_URL", "http://127.0.0.1:9000")
DB = os.getenv("HARNESS_DB", "postgresql://aptos:aptos@127.0.0.1:5433/aptos")
CONTAINER = {"api1": "aptos-api1-1", "api2": "aptos-api2-1"}  # compose `name: aptos`
OUT = os.path.join(os.path.dirname(__file__), "out")
os.makedirs(OUT, exist_ok=True)
