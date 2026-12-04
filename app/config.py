import os
import socket
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv("DATABASE_URL", "postgresql://aptos:aptos@127.0.0.1:5433/aptos")
    payment_url: str = os.getenv("PAYMENT_URL", "http://localhost:9000")
    replica_id: str = os.getenv("REPLICA_ID", socket.gethostname())
    reservation_ttl_s: int = int(os.getenv("RESERVATION_TTL_S", "300"))   # 5-minute hold
    payment_timeout_s: float = float(os.getenv("PAYMENT_TIMEOUT_S", "2.0"))
    saga_lease_s: int = int(os.getenv("SAGA_LEASE_S", "15"))              # crash takeover delay
    idem_lease_s: int = int(os.getenv("IDEM_LEASE_S", "10"))
    reconcile_after_s: int = int(os.getenv("RECONCILE_AFTER_S", "3"))
    unknown_give_up_s: int = int(os.getenv("UNKNOWN_GIVE_UP_S", "120"))   # must be < 6 min DoD
    alloc_budget: int = int(os.getenv("ALLOC_BUDGET", "20000"))
    worker_interval_s: float = float(os.getenv("WORKER_INTERVAL_S", "1.0"))
    db_pool_max: int = int(os.getenv("DB_POOL_MAX", "20"))
    admin_enabled: bool = os.getenv("ADMIN_ENABLED", "0") == "1"


settings = Settings()
