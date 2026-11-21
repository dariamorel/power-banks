ALTER TABLE offers ADD COLUMN buyout_limit bigint NOT NULL DEFAULT 300000 CHECK (buyout_limit > 0);
ALTER TABLE orders ADD COLUMN buyout_limit bigint NOT NULL DEFAULT 300000 CHECK (buyout_limit > 0);
UPDATE offers SET buyout_limit=COALESCE((SELECT (value::text)::bigint FROM configs WHERE key='max_debt_R'),300000);
UPDATE orders o SET buyout_limit=CASE WHEN o.bought_out AND o.total_amount>0 THEN o.total_amount
 WHEN o.buyout_at>o.started_at AND o.price_per_hour>0 THEN
 GREATEST(1,ROUND((EXTRACT(EPOCH FROM (o.buyout_at-o.started_at))-o.free_period_min*60)*o.price_per_hour/3600))::bigint
 ELSE f.buyout_limit END FROM offers f WHERE f.id=o.offer_id;
ALTER TABLE charges DROP CONSTRAINT charges_kind_check;
ALTER TABLE charges ADD CONSTRAINT charges_kind_check CHECK (kind IN ('hold','final','refund','compensation'));
ALTER TABLE charges DROP CONSTRAINT charges_status_check;
ALTER TABLE charges ADD CONSTRAINT charges_status_check CHECK (status IN ('pending','succeeded','failed','cancelled'));
ALTER TABLE charges ADD COLUMN next_check_at timestamptz;
CREATE INDEX ix_charges_next_check ON charges(next_check_at) WHERE status='pending';
CREATE INDEX ix_orders_user_history ON orders(user_id);
CREATE INDEX ix_orders_bank_history ON orders(powerbank_id,started_at DESC);
UPDATE orders SET settled_at=NULL WHERE status IN ('closed','bought_out');

UPDATE orders SET accrued_amount=total_amount WHERE status IN ('closed','bought_out');
