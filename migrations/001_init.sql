CREATE TABLE IF NOT EXISTS plants (
  id BIGSERIAL PRIMARY KEY,
  code TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS warehouses (
  id BIGSERIAL PRIMARY KEY,
  plant_id BIGINT NOT NULL REFERENCES plants(id) ON DELETE RESTRICT,
  code TEXT NOT NULL,
  name TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (plant_id, code)
);

CREATE TABLE IF NOT EXISTS zones (
  id BIGSERIAL PRIMARY KEY,
  warehouse_id BIGINT NOT NULL REFERENCES warehouses(id) ON DELETE RESTRICT,
  code TEXT NOT NULL,
  name TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (warehouse_id, code)
);

CREATE TABLE IF NOT EXISTS bins (
  id BIGSERIAL PRIMARY KEY,
  zone_id BIGINT NOT NULL REFERENCES zones(id) ON DELETE RESTRICT,
  code TEXT NOT NULL UNIQUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inventory (
  bin_id BIGINT PRIMARY KEY REFERENCES bins(id) ON DELETE RESTRICT,
  product_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  quantity BIGINT NOT NULL CHECK (quantity > 0 AND quantity <= 9007199254740991),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS idempotency_records (
  transaction_id TEXT PRIMARY KEY,
  operation TEXT NOT NULL CHECK (operation IN ('RECEIVE', 'PICK', 'MOVE')),
  request_hash TEXT NOT NULL,
  canonical_payload JSONB NOT NULL,
  status_code INTEGER,
  response_body JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS inventory_transactions (
  id BIGSERIAL PRIMARY KEY,
  transaction_id TEXT NOT NULL UNIQUE REFERENCES idempotency_records(transaction_id) ON DELETE RESTRICT,
  operation TEXT NOT NULL CHECK (operation IN ('RECEIVE', 'PICK', 'MOVE')),
  status TEXT NOT NULL CHECK (status IN ('ACCEPTED', 'REJECTED')),
  reason_code TEXT,
  product_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  src_bin TEXT,
  dst_bin TEXT,
  quantity BIGINT NOT NULL CHECK (quantity > 0 AND quantity <= 9007199254740991),
  operator_id TEXT NOT NULL,
  order_id TEXT,
  client_ts TIMESTAMPTZ,
  recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_inv_txns_src_bin_id
  ON inventory_transactions (src_bin, id ASC)
  WHERE src_bin IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_inv_txns_dst_bin_id
  ON inventory_transactions (dst_bin, id ASC)
  WHERE dst_bin IS NOT NULL;

CREATE OR REPLACE FUNCTION prevent_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
  RAISE EXCEPTION 'inventory_transactions is append-only; % is not allowed', TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_inventory_transactions_immutable ON inventory_transactions;

CREATE TRIGGER trg_inventory_transactions_immutable
  BEFORE UPDATE OR DELETE ON inventory_transactions
  FOR EACH ROW
  EXECUTE FUNCTION prevent_ledger_mutation();

CREATE TABLE IF NOT EXISTS outbox_events (
  id BIGSERIAL PRIMARY KEY,
  transaction_id TEXT NOT NULL UNIQUE REFERENCES inventory_transactions(transaction_id) ON DELETE RESTRICT,
  event_type TEXT NOT NULL DEFAULT 'inventory_changed',
  payload JSONB NOT NULL,
  stream_seq BIGINT UNIQUE,
  dispatched_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
  ON outbox_events (id ASC)
  WHERE stream_seq IS NULL;

CREATE INDEX IF NOT EXISTS idx_outbox_stream_seq
  ON outbox_events (stream_seq ASC)
  WHERE stream_seq IS NOT NULL;
