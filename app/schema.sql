CREATE TABLE IF NOT EXISTS users (
  id text PRIMARY KEY,
  role text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
  name text NOT NULL DEFAULT '',
  email text UNIQUE,
  password_hash text,
  lat double precision,
  lng double precision,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS riders (
  id text PRIMARY KEY REFERENCES users(id),
  capacity int NOT NULL DEFAULT 2 CHECK (capacity >= 1),
  last_seen_at timestamptz
);

CREATE TABLE IF NOT EXISTS orders (
  id text PRIMARY KEY,
  customer_id text NOT NULL REFERENCES users(id),
  restaurant_id text NOT NULL REFERENCES users(id),
  rider_id text REFERENCES riders(id),
  status text NOT NULL DEFAULT 'PLACED'
    CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  payment_status text NOT NULL DEFAULT 'PENDING'
    CHECK (payment_status IN ('PENDING','PAID','FAILED','REFUNDED')),
  total numeric(12,2) NOT NULL CHECK (total >= 0),
  items jsonb NOT NULL DEFAULT '[]',
  pickup_lat double precision NOT NULL,
  pickup_lng double precision NOT NULL,
  drop_lat double precision NOT NULL,
  drop_lng double precision NOT NULL,
  version int NOT NULL DEFAULT 0,
  unassigned boolean NOT NULL DEFAULT false,
  dispatch_attempts int NOT NULL DEFAULT 0,
  delay_reason text,
  cancel_reason text,
  created_at timestamptz NOT NULL DEFAULT now(),
  accepted_at timestamptz,
  ready_at timestamptz,
  picked_up_at timestamptz,
  delivered_at timestamptz,
  cancelled_at timestamptz
);
CREATE INDEX IF NOT EXISTS orders_rider_active ON orders(rider_id) WHERE status IN ('READY','PICKED_UP');
CREATE INDEX IF NOT EXISTS orders_ready_unassigned ON orders(ready_at) WHERE status='READY' AND rider_id IS NULL;
CREATE INDEX IF NOT EXISTS orders_customer ON orders(customer_id, created_at DESC);

CREATE TABLE IF NOT EXISTS order_events (
  id bigserial PRIMARY KEY,
  order_id text NOT NULL REFERENCES orders(id),
  type text NOT NULL,
  payload jsonb NOT NULL DEFAULT '{}',
  at timestamptz NOT NULL DEFAULT now(),
  published boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS order_events_order ON order_events(order_id, id);
CREATE INDEX IF NOT EXISTS order_events_unpublished ON order_events(id) WHERE NOT published;

CREATE TABLE IF NOT EXISTS offers (
  id text PRIMARY KEY,
  order_id text NOT NULL REFERENCES orders(id),
  rider_id text NOT NULL REFERENCES riders(id),
  status text NOT NULL DEFAULT 'PENDING'
    CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','DECLINED','CANCELLED')),
  expires_at timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  resolved_at timestamptz
);
-- The database itself refuses two live offers / two winners for one order.
CREATE UNIQUE INDEX IF NOT EXISTS offers_one_pending_per_order ON offers(order_id) WHERE status = 'PENDING';
CREATE UNIQUE INDEX IF NOT EXISTS offers_one_accepted_per_order ON offers(order_id) WHERE status = 'ACCEPTED';
CREATE INDEX IF NOT EXISTS offers_rider_pending ON offers(rider_id) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS offers_order ON offers(order_id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
  key text NOT NULL,
  user_id text NOT NULL,
  request_hash text NOT NULL,
  status_code int NOT NULL,
  body jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (key, user_id)
);

CREATE TABLE IF NOT EXISTS payment_events (
  event_id text PRIMARY KEY,
  order_id text,
  type text NOT NULL,
  status text NOT NULL,
  payload_hash text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS rider_location_history (
  rider_id text NOT NULL,
  lat double precision NOT NULL,
  lng double precision NOT NULL,
  at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS rlh_rider_at ON rider_location_history(rider_id, at DESC);
