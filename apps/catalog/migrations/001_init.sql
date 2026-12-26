CREATE TABLE IF NOT EXISTS products (
  store_id text NOT NULL,
  product_id text NOT NULL,
  name text NOT NULL,
  price_cents integer NOT NULL CHECK (price_cents >= 0),
  currency text NOT NULL,
  stock integer NOT NULL CHECK (stock >= 0),
  stock_version bigint NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS store_catalog_version (
  store_id text PRIMARY KEY,
  version bigint NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS processed_events (
  consumer text NOT NULL,
  event_id text NOT NULL,
  event_type text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- Append-only projection of confirmed sales, used for restock suggestions (sales velocity / days of cover).
CREATE TABLE IF NOT EXISTS sales_ledger (
  id bigserial PRIMARY KEY,
  event_id text NOT NULL UNIQUE,
  store_id text NOT NULL,
  product_id text NOT NULL,
  order_id text,
  qty integer NOT NULL CHECK (qty > 0),
  occurred_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS sales_ledger_lookup_idx ON sales_ledger (store_id, product_id, occurred_at);

