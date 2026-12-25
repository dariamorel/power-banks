ALTER TABLE charges ADD COLUMN processed_at timestamptz;
ALTER TABLE charges ADD COLUMN dispatch_started_at timestamptz;
UPDATE charges SET dispatch_started_at=published_at WHERE status='pending' AND kind='final';
ALTER TABLE orders ADD COLUMN return_awaits_payment boolean NOT NULL DEFAULT false;
CREATE INDEX ix_idempotency_keys_expiry ON idempotency_keys(expires_at);
