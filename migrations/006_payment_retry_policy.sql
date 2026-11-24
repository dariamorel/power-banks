ALTER TABLE orders ADD COLUMN debt_retry_count integer NOT NULL DEFAULT 0 CHECK (debt_retry_count >= 0);
ALTER TABLE orders ADD COLUMN next_debt_retry_at timestamptz;
ALTER TABLE charges ADD COLUMN post_return_retry boolean NOT NULL DEFAULT false;

-- One shared bucket per second, bounded by the configured observation window.
CREATE TABLE payment_outcome_windows (
 bucket_start timestamptz PRIMARY KEY,
 successes integer NOT NULL DEFAULT 0,
 failures integer NOT NULL DEFAULT 0
);
