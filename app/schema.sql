-- Applied at startup by every replica under a Postgres advisory lock (idempotent DDL).
-- All timestamps come from the database clock (now()), never from replica clocks.

CREATE TABLE IF NOT EXISTS nodes (
    node_id  TEXT PRIMARY KEY,
    kind     TEXT NOT NULL CHECK (kind IN ('WAREHOUSE', 'STORE')),
    x_km     DOUBLE PRECISION NOT NULL,
    y_km     DOUBLE PRECISION NOT NULL
);

-- Catalogue price, so the order amount is computed server-side (never trusted from clients).
CREATE TABLE IF NOT EXISTS products (
    sku          TEXT PRIMARY KEY,
    price_minor  BIGINT NOT NULL CHECK (price_minor >= 0)
);

-- Physical stock per node. `allocated` = units sold and assigned to this node.
-- The CHECK is the last line of defence: a node can never be allocated into its safety stock.
CREATE TABLE IF NOT EXISTS node_stock (
    sku           TEXT NOT NULL,
    node_id       TEXT NOT NULL REFERENCES nodes,
    on_hand       INT  NOT NULL CHECK (on_hand >= 0),
    safety_stock  INT  NOT NULL DEFAULT 0 CHECK (safety_stock >= 0),
    allocated     INT  NOT NULL DEFAULT 0,
    PRIMARY KEY (sku, node_id),
    CHECK (allocated >= 0 AND allocated <= GREATEST(on_hand - safety_stock, 0))
);

-- Online-sellable pool per SKU, split into shards (1 shard by default; more for hot SKUs).
-- sellable = SUM over nodes of max(on_hand - safety_stock, 0), divided across shards.
-- Invariant (DB-enforced): sold + reserved <= sellable  ==> zero oversell.
-- available = sellable - reserved - sold.
CREATE TABLE IF NOT EXISTS sku_pool (
    sku       TEXT NOT NULL,
    shard     INT  NOT NULL,
    sellable  INT  NOT NULL CHECK (sellable >= 0),
    reserved  INT  NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    sold      INT  NOT NULL DEFAULT 0 CHECK (sold >= 0),
    PRIMARY KEY (sku, shard),
    CHECK (reserved + sold <= sellable)
);

CREATE TABLE IF NOT EXISTS reservations (
    reservation_id  UUID PRIMARY KEY,
    status          TEXT NOT NULL CHECK (status IN
                      ('ACTIVE', 'CHECKED_OUT', 'COMMITTED', 'RELEASED', 'EXPIRED')),
    expires_at      TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Partial index keeps the expiry reaper cheap: it only ever scans live holds.
CREATE INDEX IF NOT EXISTS reservations_active_expiry
    ON reservations (expires_at) WHERE status = 'ACTIVE';

-- Which pool shard each reserved unit came from, so release/commit undo exactly that.
CREATE TABLE IF NOT EXISTS reservation_lines (
    reservation_id  UUID NOT NULL REFERENCES reservations ON DELETE CASCADE,
    sku             TEXT NOT NULL,
    shard           INT  NOT NULL,
    qty             INT  NOT NULL CHECK (qty > 0),
    PRIMARY KEY (reservation_id, sku, shard)
);

-- The order row IS the persisted saga: state + lease + retry schedule.
CREATE TABLE IF NOT EXISTS orders (
    order_id         UUID PRIMARY KEY,
    reservation_id   UUID NOT NULL UNIQUE REFERENCES reservations,  -- one order per hold
    state            TEXT NOT NULL CHECK (state IN
                       ('PENDING_PAYMENT', 'PAYMENT_UNKNOWN', 'PAID',
                        'CONFIRMED', 'PAYMENT_DECLINED', 'FAILED')),
    amount_minor     BIGINT NOT NULL CHECK (amount_minor >= 0),
    ship_x_km        DOUBLE PRECISION NOT NULL,
    ship_y_km        DOUBLE PRECISION NOT NULL,
    card_token       TEXT NOT NULL,
    lease_owner      TEXT,
    lease_until      TIMESTAMPTZ NOT NULL DEFAULT now(),
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts         INT NOT NULL DEFAULT 0,
    last_error       TEXT,
    allocation_explain JSONB,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_open_sagas
    ON orders (next_attempt_at)
    WHERE state IN ('PENDING_PAYMENT', 'PAYMENT_UNKNOWN', 'PAID');

CREATE TABLE IF NOT EXISTS order_lines (
    order_id          UUID NOT NULL REFERENCES orders,
    sku               TEXT NOT NULL,
    qty               INT  NOT NULL CHECK (qty > 0),
    unit_price_minor  BIGINT NOT NULL CHECK (unit_price_minor >= 0),
    PRIMARY KEY (order_id, sku)
);

CREATE TABLE IF NOT EXISTS allocations (
    order_id  UUID NOT NULL REFERENCES orders,
    node_id   TEXT NOT NULL REFERENCES nodes,
    sku       TEXT NOT NULL,
    qty       INT  NOT NULL CHECK (qty > 0),
    PRIMARY KEY (order_id, node_id, sku)
);

-- Append-only audit of saga transitions (debugging + design-doc evidence).
CREATE TABLE IF NOT EXISTS saga_events (
    id        BIGSERIAL PRIMARY KEY,
    order_id  UUID NOT NULL,
    from_state TEXT,
    to_state  TEXT NOT NULL,
    replica   TEXT NOT NULL,
    detail    JSONB,
    at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Idempotency: one row per (scope, key). IN_PROGRESS rows carry a lease so a crashed
-- owner's key can be taken over; DONE rows return the stored response verbatim.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope          TEXT NOT NULL,
    key            TEXT NOT NULL,
    request_hash   TEXT NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'DONE')),
    owner          TEXT NOT NULL,
    lease_until    TIMESTAMPTZ NOT NULL,
    response_code  INT,
    response_body  JSONB,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key)
);
