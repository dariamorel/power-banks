ALTER TABLE orders ADD COLUMN issue_check_at timestamptz;
-- A station may already have executed a starting order from before this migration.
UPDATE orders SET issue_check_at=now() WHERE status='starting';

-- Older failed debits may predate per-order retry deadlines.
UPDATE orders o SET next_debt_retry_at=now()+make_interval(secs => COALESCE(
    (SELECT (value::text)::double precision FROM configs WHERE key='closed_debt_retry_interval'), 3600))
WHERE status IN ('closed','bought_out') AND settled_at IS NULL
  AND debt_retry_count=0 AND next_debt_retry_at IS NULL
  AND EXISTS (SELECT 1 FROM charges WHERE order_id=o.id AND kind='final'
              AND status='failed' AND failure_category IN ('insufficient_funds','temporary'));
