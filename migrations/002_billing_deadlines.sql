ALTER TABLE orders ADD COLUMN buyout_at timestamptz;
CREATE INDEX ix_orders_buyout ON orders(buyout_at) WHERE status='active';
CREATE INDEX ix_charges_pending_publish ON charges(published_at) WHERE status='pending';
