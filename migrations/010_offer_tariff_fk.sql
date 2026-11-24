-- Preserve offers from older databases whose tariff snapshot is missing. The offer
-- keeps its own price; these placeholders are expired and cannot price a new rental.
INSERT INTO tariffs (id, price_per_hour, free_period_min, default_deposit, fetched_at)
SELECT DISTINCT o.tariff_id, 0, 0, 0, '-infinity'::timestamptz
FROM offers o WHERE NOT EXISTS (SELECT FROM tariffs t WHERE t.id=o.tariff_id)
ON CONFLICT (id) DO NOTHING;

ALTER TABLE offers ADD CONSTRAINT offers_tariff_fk FOREIGN KEY (tariff_id) REFERENCES tariffs(id);
