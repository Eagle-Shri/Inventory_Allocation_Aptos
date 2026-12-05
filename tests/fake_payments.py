"""Scripted in-process payment provider for tests (same contract as harness/mock_payment)."""
import random
from collections import Counter

from app.payments import CHARGED, DECLINED, NOT_FOUND, REFUNDED, UNKNOWN, VOIDED


class FakePayments:
    def __init__(self, seed: int = 0):
        self.ledger: dict[str, str] = {}
        self.amounts: dict[str, int] = {}
        self.charge_calls: Counter = Counter()
        self.rng = random.Random(seed)
        self._lost_once: set[str] = set()

    async def charge(self, pid: str, amount: int, token: str) -> str:
        self.charge_calls[pid] += 1
        if pid in self.ledger:  # dedup by payment id (also enforces VOIDED fencing)
            return self.ledger[pid]
        if token == "tok_random":
            r = self.rng.random()
            token = ("tok_timeout_charged" if r < 0.025 else "tok_lost_once" if r < 0.05
                     else "tok_decline" if r < 0.20 else "tok_ok")
        if token == "tok_lost_once" and pid not in self._lost_once:
            self._lost_once.add(pid)
            return UNKNOWN                      # request lost before reaching the ledger
        if token == "tok_timeout_lost":
            return UNKNOWN                      # lost every time
        status = DECLINED if token == "tok_decline" else CHARGED
        self.ledger[pid], self.amounts[pid] = status, amount
        return UNKNOWN if token == "tok_timeout_charged" else status

    async def status(self, pid: str) -> str:
        return self.ledger.get(pid, NOT_FOUND)

    async def cancel(self, pid: str) -> str:
        cur = self.ledger.get(pid)
        if cur is None:
            self.ledger[pid] = VOIDED
        elif cur == CHARGED:
            self.ledger[pid] = REFUNDED
        return self.ledger[pid]
