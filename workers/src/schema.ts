// SQLite schema for the single Durable Object that powers the Cloudflare Workers deployment.
// Inventory is the source of truth; the catalog projection, notifications, outbox, DLQ, PSP
// simulator state, request/log/metric stores and observation cache all live in this DO.

export const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stock (
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  name TEXT NOT NULL,
  price_cents INTEGER NOT NULL CHECK (price_cents >= 0),
  currency TEXT NOT NULL,
  on_hand INTEGER NOT NULL CHECK (on_hand >= 0),
  reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
  sold INTEGER NOT NULL DEFAULT 0 CHECK (sold >= 0),
  version INTEGER NOT NULL DEFAULT 1,
  epoch INTEGER NOT NULL DEFAULT 1,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (store_id, product_id),
  CHECK (reserved + sold <= on_hand)
);

CREATE TABLE IF NOT EXISTS reservations (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL CHECK (qty > 0),
  status TEXT NOT NULL CHECK (status IN ('RESERVED', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
  order_id TEXT,
  expires_at TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  release_reason TEXT
);
CREATE INDEX IF NOT EXISTS reservations_due_idx ON reservations (status, expires_at);
CREATE INDEX IF NOT EXISTS reservations_order_idx ON reservations (order_id);

CREATE TABLE IF NOT EXISTS reserve_idempotency (
  user_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  reservation_id TEXT NOT NULL,
  PRIMARY KEY (user_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS orders (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL,
  reservation_id TEXT NOT NULL UNIQUE,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL CHECK (qty > 0),
  amount_cents INTEGER NOT NULL CHECK (amount_cents >= 0),
  currency TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('CREATED', 'PAYMENT_PENDING', 'CONFIRMED', 'PAYMENT_FAILED', 'CANCELLED', 'REFUND_PENDING', 'REFUNDED')),
  failure_code TEXT,
  payment_id TEXT UNIQUE,
  payment_status TEXT NOT NULL DEFAULT 'NONE' CHECK (payment_status IN ('NONE', 'PENDING', 'SUCCEEDED', 'FAILED')),
  refund_id TEXT,
  refund_reason TEXT,
  cancel_reason TEXT,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  payment_deadline TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  confirmed_at TEXT,
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS orders_sweep_idx ON orders (status, payment_deadline);

CREATE TABLE IF NOT EXISTS payment_webhook_events (
  event_id TEXT PRIMARY KEY,
  type TEXT NOT NULL,
  payment_id TEXT NOT NULL,
  order_id TEXT NOT NULL,
  payload TEXT NOT NULL,
  outcome_applied INTEGER NOT NULL DEFAULT 0,
  processing_result TEXT,
  received_at TEXT NOT NULL,
  processed_at TEXT
);
CREATE INDEX IF NOT EXISTS payment_webhook_order_idx ON payment_webhook_events (order_id);

CREATE TABLE IF NOT EXISTS notifications (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  type TEXT NOT NULL,
  channel TEXT NOT NULL DEFAULT 'log',
  title TEXT NOT NULL,
  body TEXT NOT NULL,
  payload TEXT NOT NULL,
  created_at TEXT NOT NULL,
  UNIQUE (order_id, type)
);
CREATE INDEX IF NOT EXISTS notifications_user_idx ON notifications (user_id, created_at);

CREATE TABLE IF NOT EXISTS notification_processed_events (
  consumer TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  PRIMARY KEY (consumer, event_id)
);

CREATE TABLE IF NOT EXISTS catalog_products (
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  name TEXT NOT NULL,
  price_cents INTEGER NOT NULL,
  currency TEXT NOT NULL,
  stock INTEGER NOT NULL CHECK (stock >= 0),
  stock_version INTEGER NOT NULL,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS store_catalog_version (
  store_id TEXT PRIMARY KEY,
  version INTEGER NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS catalog_processed_events (
  consumer TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  PRIMARY KEY (consumer, event_id)
);

CREATE TABLE IF NOT EXISTS sales_ledger (
  event_id TEXT PRIMARY KEY,
  store_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  order_id TEXT,
  qty INTEGER NOT NULL,
  occurred_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS sales_ledger_store_idx ON sales_ledger (store_id, occurred_at);

CREATE TABLE IF NOT EXISTS catalog_cache (
  cache_key TEXT PRIMARY KEY,
  body TEXT NOT NULL,
  expires_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL,
  topic TEXT NOT NULL,
  key TEXT NOT NULL,
  payload TEXT NOT NULL,
  created_at TEXT NOT NULL,
  published_at TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT
);
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (published_at, id);
CREATE INDEX IF NOT EXISTS outbox_event_idx ON outbox (event_id);

CREATE TABLE IF NOT EXISTS dlq (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  dlq_topic TEXT NOT NULL,
  original_topic TEXT,
  original_key TEXT,
  original_event TEXT,
  consumer TEXT,
  error TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  failed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS psp_intents (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL UNIQUE,
  idempotency_key TEXT NOT NULL UNIQUE,
  amount_cents INTEGER NOT NULL,
  currency TEXT NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('succeeded', 'failed')),
  status TEXT NOT NULL CHECK (status IN ('processing', 'succeeded', 'failed', 'canceled', 'refunded')),
  failure_code TEXT,
  refund_id TEXT,
  correlation_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id TEXT NOT NULL,
  payment_id TEXT NOT NULL,
  order_id TEXT NOT NULL,
  type TEXT NOT NULL,
  data TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  next_attempt_at TEXT NOT NULL,
  delivered_at TEXT,
  canceled INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS webhook_deliveries_due_idx ON webhook_deliveries (delivered_at, canceled, next_attempt_at);

CREATE TABLE IF NOT EXISTS psp_config (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS rate_limit_buckets (
  key TEXT PRIMARY KEY,
  tokens REAL NOT NULL,
  ts INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS waiting_room_seats (
  scope TEXT NOT NULL,
  user_id TEXT NOT NULL,
  admitted_until_ms INTEGER,
  queue_score REAL,
  updated_at_ms INTEGER NOT NULL,
  PRIMARY KEY (scope, user_id)
);

CREATE TABLE IF NOT EXISTS logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  service TEXT NOT NULL,
  level TEXT NOT NULL,
  msg TEXT NOT NULL,
  correlation_id TEXT,
  order_id TEXT,
  event_id TEXT,
  route TEXT,
  status INTEGER,
  fields TEXT
);
CREATE INDEX IF NOT EXISTS logs_ts_idx ON logs (ts);
CREATE INDEX IF NOT EXISTS logs_order_idx ON logs (order_id);

CREATE TABLE IF NOT EXISTS requests (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  service TEXT NOT NULL,
  method TEXT NOT NULL,
  route TEXT NOT NULL,
  status INTEGER NOT NULL,
  duration_ms REAL NOT NULL,
  correlation_id TEXT,
  user_id TEXT,
  error_code TEXT
);
CREATE INDEX IF NOT EXISTS requests_ts_idx ON requests (ts);
CREATE INDEX IF NOT EXISTS requests_service_ts_idx ON requests (service, ts);

CREATE TABLE IF NOT EXISTS domain_metrics (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  name TEXT NOT NULL,
  service TEXT NOT NULL,
  labels TEXT NOT NULL,
  value REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS domain_metrics_name_ts_idx ON domain_metrics (name, ts);

CREATE TABLE IF NOT EXISTS metric_totals (
  name TEXT NOT NULL,
  service TEXT NOT NULL,
  labels TEXT NOT NULL,
  value REAL NOT NULL,
  PRIMARY KEY (name, service, labels)
);

-- Cumulative latency histogram kept outside the 3-day request-log retention window.
CREATE TABLE IF NOT EXISTS request_latency_totals (
  service TEXT NOT NULL,
  method TEXT NOT NULL,
  route TEXT NOT NULL,
  status INTEGER NOT NULL,
  buckets TEXT NOT NULL,
  count INTEGER NOT NULL,
  sum_ms REAL NOT NULL,
  PRIMARY KEY (service, method, route, status)
);
`;

export const ROUTE_SERVICES: Record<string, string> = {
  '/healthz': 'edge',
  '/readyz': 'edge',
  '/metrics': 'edge',
  '/mcp': 'ops-mcp',
};
