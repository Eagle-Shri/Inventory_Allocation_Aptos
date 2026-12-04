"""Background loops run by EVERY replica. They coordinate only through Postgres
(SKIP LOCKED + status CAS), so running N copies is safe and needs no leader election."""
from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable

log = logging.getLogger("workers")


async def loop_forever(name: str, interval_s: float, step: Callable[[], Awaitable[int]]) -> None:
    while True:
        try:
            n = await step()
            if n:
                log.info("%s processed %d", name, n)
        except asyncio.CancelledError:
            raise
        except Exception:  # keep the loop alive; the next tick retries
            log.exception("%s failed", name)
        await asyncio.sleep(interval_s)
