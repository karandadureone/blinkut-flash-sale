CREATE TABLE IF NOT EXISTS payment_intents (
  id text PRIMARY KEY,
  order_id text NOT NULL UNIQUE,
  idempotency_key text NOT NULL UNIQUE,
  amount_cents integer NOT NULL CHECK (amount_cents >= 0),
  currency text NOT NULL,
  outcome text NOT NULL CHECK (outcome IN ('succeeded', 'failed')),
  status text NOT NULL CHECK (status IN ('processing', 'succeeded', 'failed', 'canceled', 'refunded')),
  failure_code text,
  refund_id text,
  correlation_id text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
  id bigserial PRIMARY KEY,
  event_id text NOT NULL UNIQUE,
  payment_id text NOT NULL REFERENCES payment_intents (id),
  order_id text NOT NULL,
  type text NOT NULL CHECK (type IN ('payment.succeeded', 'payment.failed')),
  data jsonb NOT NULL,
  next_attempt_at timestamptz NOT NULL,
  attempts integer NOT NULL DEFAULT 0,
  delivered_at timestamptz,
  canceled boolean NOT NULL DEFAULT false,
  last_error text,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS webhook_deliveries_due_idx ON webhook_deliveries (next_attempt_at) WHERE delivered_at IS NULL AND canceled = false;
