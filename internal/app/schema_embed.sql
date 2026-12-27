-- Tomato Live schema. Applied idempotently at boot (see store.go).

CREATE TABLE IF NOT EXISTS users (
    id            uuid PRIMARY KEY,
    email         text UNIQUE NOT NULL,
    password_hash text NOT NULL DEFAULT '',
    role          text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
    name          text NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS restaurants (
    id               uuid PRIMARY KEY,
    user_id          uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name             text NOT NULL,
    lat              double precision NOT NULL,
    lng              double precision NOT NULL,
    avg_prep_minutes int NOT NULL DEFAULT 10,
    created_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS restaurants_user_idx ON restaurants (user_id);

CREATE TABLE IF NOT EXISTS riders (
    id            uuid PRIMARY KEY,
    user_id       uuid NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name          text NOT NULL DEFAULT '',
    capacity      int NOT NULL DEFAULT 2 CHECK (capacity > 0),
    active_orders int NOT NULL DEFAULT 0 CHECK (active_orders >= 0),
    status        text NOT NULL DEFAULT 'OFFLINE' CHECK (status IN ('ONLINE','OFFLINE')),
    last_seen_at  timestamptz,
    lat           double precision,
    lng           double precision,
    created_at    timestamptz NOT NULL DEFAULT now(),
    -- A rider can never hold more orders than they can carry. Enforced by the
    -- database itself, not only by application logic (M4).
    CONSTRAINT riders_capacity_not_exceeded CHECK (active_orders <= capacity)
);
CREATE INDEX IF NOT EXISTS riders_user_idx ON riders (user_id);
CREATE INDEX IF NOT EXISTS riders_available_idx ON riders (status, active_orders);

CREATE TABLE IF NOT EXISTS orders (
    id                uuid PRIMARY KEY,
    customer_id       uuid NOT NULL REFERENCES users(id),
    restaurant_id     uuid NOT NULL REFERENCES restaurants(id),
    rider_id          uuid REFERENCES riders(id),
    status            text NOT NULL CHECK (status IN
                        ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
    total             numeric(10,2) NOT NULL CHECK (total >= 0),
    items             jsonb NOT NULL DEFAULT '[]'::jsonb,
    payment_status    text NOT NULL DEFAULT 'PENDING'
                        CHECK (payment_status IN ('PENDING','PAID','FAILED','MISMATCH')),
    dropoff_lat       double precision NOT NULL,
    dropoff_lng       double precision NOT NULL,
    dropoff_address   text NOT NULL DEFAULT '',
    dispatch_attempts int NOT NULL DEFAULT 0,
    dispatch_state    text NOT NULL DEFAULT 'IDLE'
                        CHECK (dispatch_state IN ('IDLE','SEARCHING','ASSIGNED','FAILED')),
    cancel_reason     text,
    batch_id          uuid,
    ready_at          timestamptz,
    assigned_at       timestamptz,
    picked_up_at      timestamptz,
    delivered_at      timestamptz,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_status_idx ON orders (status);
CREATE INDEX IF NOT EXISTS orders_rider_idx ON orders (rider_id) WHERE rider_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS orders_customer_idx ON orders (customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS orders_restaurant_idx ON orders (restaurant_id, created_at DESC);

CREATE TABLE IF NOT EXISTS order_events (
    id          bigserial PRIMARY KEY,
    order_id    uuid NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    type        text NOT NULL,
    from_status text,
    to_status   text,
    actor_id    uuid,
    actor_role  text,
    data        jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS order_events_order_idx ON order_events (order_id, id);

CREATE TABLE IF NOT EXISTS offers (
    id         uuid PRIMARY KEY,
    order_id   uuid NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    rider_id   uuid NOT NULL REFERENCES riders(id) ON DELETE CASCADE,
    status     text NOT NULL DEFAULT 'PENDING'
                 CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','DECLINED','CANCELLED')),
    distance_m double precision,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    decided_at timestamptz
);
-- An order can have at most one live offer, and a rider at most one live offer.
-- These two partial unique indexes are the backstop against double assignment
-- even if two dispatch workers run the same order at the same time (M4).
CREATE UNIQUE INDEX IF NOT EXISTS offers_one_pending_per_order
    ON offers (order_id) WHERE status = 'PENDING';
CREATE UNIQUE INDEX IF NOT EXISTS offers_one_pending_per_rider
    ON offers (rider_id) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS offers_rider_status_idx ON offers (rider_id, status);
CREATE INDEX IF NOT EXISTS offers_expiry_idx ON offers (expires_at) WHERE status = 'PENDING';
-- A rider may only ever be offered a given order once.
CREATE UNIQUE INDEX IF NOT EXISTS offers_order_rider_unique ON offers (order_id, rider_id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    key           text NOT NULL,
    user_id       uuid NOT NULL,
    request_hash  text NOT NULL,
    status_code   int,
    response_body jsonb,
    order_id      uuid,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (key, user_id)
);
CREATE INDEX IF NOT EXISTS idempotency_created_idx ON idempotency_keys (created_at);

CREATE TABLE IF NOT EXISTS payment_events (
    event_id    text PRIMARY KEY,
    order_id    uuid,
    type        text NOT NULL,
    amount      numeric(10,2),
    outcome     text NOT NULL,
    raw         jsonb,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS rider_pings (
    rider_id    uuid NOT NULL,
    lat         double precision NOT NULL,
    lng         double precision NOT NULL,
    speed_kmh   double precision,
    heading     double precision,
    recorded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS rider_pings_idx ON rider_pings (rider_id, recorded_at DESC);
