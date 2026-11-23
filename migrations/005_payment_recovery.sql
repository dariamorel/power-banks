ALTER TABLE charges ADD COLUMN failure_reason text;
ALTER TABLE charges ADD COLUMN failure_category text CHECK
 (failure_category IN ('insufficient_funds','temporary','permanent'));
UPDATE charges SET failure_category='permanent',failure_reason='UNCLASSIFIED_FAILURE',
 next_retry_at=NULL WHERE status='failed';
CREATE TABLE payment_delivery_control (
 id boolean PRIMARY KEY DEFAULT true CHECK (id),
 failures integer NOT NULL DEFAULT 0,
 generation bigint NOT NULL DEFAULT 0,
 paused_until timestamptz,
 probe_until timestamptz,
 recovering_until timestamptz,
 window_started timestamptz NOT NULL DEFAULT now(),
 requests integer NOT NULL DEFAULT 0
);
INSERT INTO payment_delivery_control(id) VALUES(true);
