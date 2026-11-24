ALTER TABLE orders ADD COLUMN waived_amount bigint NOT NULL DEFAULT 0 CHECK (waived_amount >= 0);
ALTER TABLE charges DROP CONSTRAINT charges_status_check;
ALTER TABLE charges ADD CONSTRAINT charges_status_check CHECK
    (status IN ('pending','succeeded','failed','cancelled','waived_pending'));

-- Old active deadlines predicted an intra-period crossing. The next billing slot opens a new check.
UPDATE orders SET buyout_at=NULL, next_charge_at=COALESCE(next_charge_at, started_at+make_interval(
    secs => COALESCE((SELECT (value::text)::double precision FROM configs WHERE key='billing_period'),1800)))
WHERE status='active' AND (buyout_at IS NOT NULL OR next_charge_at IS NULL);
WITH paid AS (
    SELECT o.id, COALESCE(sum(CASE WHEN c.kind='final' THEN c.amount
        WHEN c.kind='compensation' THEN -c.amount ELSE 0 END),0) AS net
    FROM orders o LEFT JOIN charges c ON c.order_id=o.id AND c.status='succeeded'
    WHERE o.bought_out GROUP BY o.id
)
UPDATE orders o SET waived_amount=GREATEST(o.total_amount-paid.net,0),
    next_debt_retry_at=NULL FROM paid WHERE o.id=paid.id;
UPDATE charges c SET status=CASE WHEN c.status='pending' AND
    COALESCE(c.dispatch_started_at,c.published_at) IS NOT NULL THEN 'waived_pending'
    ELSE 'cancelled' END,next_check_at=NULL,next_retry_at=NULL
FROM orders o WHERE o.id=c.order_id AND o.bought_out AND c.kind IN ('hold','final')
    AND c.status IN ('pending','failed');

-- Refresh only the summaries affected by this write-off, preserving other rentals' balances.
UPDATE debts d SET total_amount=(
    SELECT COALESCE(sum(GREATEST(o.accrued_amount-o.waived_amount-p.net,0)),0)
    FROM orders o CROSS JOIN LATERAL (
        SELECT COALESCE(sum(CASE WHEN c.kind='final' THEN c.amount
            WHEN c.kind='compensation' THEN -c.amount ELSE 0 END),0) AS net
        FROM charges c WHERE c.order_id=o.id AND c.status='succeeded'
    ) p WHERE o.user_id=d.user_id
),updated_at=now() WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id=d.user_id AND o.bought_out);
