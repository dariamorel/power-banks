ALTER TABLE orders ADD COLUMN settled_at timestamptz;
CREATE INDEX ix_orders_unsettled ON orders(updated_at) WHERE settled_at IS NULL;
