CREATE TABLE IF NOT EXISTS orders (
  id text PRIMARY KEY,
  user_id text NOT NULL,
  reservation_id text NOT NULL UNIQUE,
  store_id text NOT NULL,
  product_id text NOT NULL,
  qty integer NOT NULL CHECK (qty > 0),
  amount_cents integer NOT NULL CHECK (amount_cents >= 0),
  currency text NOT NULL,
  status text NOT NULL CHECK (status IN ('CREATED', 'PAYMENT_PENDING', 'CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUND_PENDING', 'REFUNDED')),
  failure_code text,
  payment_id text UNIQUE,
  payment_status text NOT NULL DEFAULT 'NONE' CHECK (payment_status IN ('NONE', 'PENDING', 'SUCCEEDED', 'FAILED')),
  refund_id text,
  refund_reason text,
  cancel_reason text,
  idempotency_key text NOT NULL,
  request_hash text NOT NULL,
  version bigint NOT NULL DEFAULT 1,
  payment_deadline timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  confirmed_at timestamptz,
  UNIQUE (user_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS orders_sweep_idx ON orders (status, payment_deadline) WHERE status IN ('CREATED', 'PAYMENT_PENDING', 'REFUND_PENDING');
CREATE INDEX IF NOT EXISTS orders_user_idx ON orders (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS payment_webhook_events (
  event_id text PRIMARY KEY,
  type text NOT NULL,
  payment_id text,
  order_id text,
  payload jsonb NOT NULL,
  outcome_applied boolean NOT NULL DEFAULT false,
  processing_result text,
  received_at timestamptz NOT NULL DEFAULT now(),
  processed_at timestamptz
);

CREATE TABLE IF NOT EXISTS outbox (
  id bigserial PRIMARY KEY,
  event_id text NOT NULL UNIQUE,
  topic text NOT NULL,
  key text NOT NULL,
  payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);

CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
