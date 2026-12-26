CREATE TABLE IF NOT EXISTS notifications (
  id text PRIMARY KEY,
  order_id text NOT NULL,
  user_id text NOT NULL,
  type text NOT NULL,
  channel text NOT NULL DEFAULT 'log',
  title text NOT NULL,
  body text NOT NULL,
  payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (order_id, type)
);

CREATE INDEX IF NOT EXISTS notifications_user_idx ON notifications (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS processed_events (
  consumer text NOT NULL,
  event_id text NOT NULL,
  event_type text NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
