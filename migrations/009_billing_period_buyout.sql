-- Keep write-offs recorded by earlier deployments; new buyouts leave the balance payable.
ALTER TABLE orders ADD COLUMN waived_amount bigint NOT NULL DEFAULT 0 CHECK (waived_amount >= 0);
ALTER TABLE charges DROP CONSTRAINT charges_status_check;
ALTER TABLE charges ADD CONSTRAINT charges_status_check CHECK
    (status IN ('pending','succeeded','failed','cancelled','waived_pending'));

-- Old active deadlines predicted an intra-period crossing. The next billing slot opens a new check.
UPDATE orders SET buyout_at=NULL, next_charge_at=COALESCE(next_charge_at, started_at+make_interval(
    secs => COALESCE((SELECT (value::text)::double precision FROM configs WHERE key='billing_period'),1800)))
WHERE status='active' AND (buyout_at IS NOT NULL OR next_charge_at IS NULL);
