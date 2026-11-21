CREATE TABLE offers (
 id uuid PRIMARY KEY, user_id text NOT NULL, station_id text NOT NULL,
 tariff_id text NOT NULL, price_per_hour bigint NOT NULL CHECK (price_per_hour >= 0),
 free_period_min integer NOT NULL CHECK (free_period_min >= 0),
 deposit bigint NOT NULL CHECK (deposit >= 0),
 status text NOT NULL CHECK (status IN ('active','consumed','expired','cancelled')),
 created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL
);
CREATE TABLE orders (
 id uuid PRIMARY KEY, offer_id uuid NOT NULL UNIQUE REFERENCES offers(id),
 user_id text NOT NULL, powerbank_id text,
 start_station_id text NOT NULL, finish_station_id text,
 price_per_hour bigint NOT NULL, free_period_min integer NOT NULL, deposit bigint NOT NULL,
 status text NOT NULL CHECK (status IN ('starting','active','closed','failed','bought_out')),
 created_at timestamptz NOT NULL DEFAULT now(), started_at timestamptz, finished_at timestamptz,
 accrued_amount bigint NOT NULL DEFAULT 0 CHECK (accrued_amount >= 0),
 total_amount bigint NOT NULL DEFAULT 0 CHECK (total_amount >= 0),
 next_charge_at timestamptz, bought_out boolean NOT NULL DEFAULT false,
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX ux_orders_one_active_per_user ON orders(user_id)
 WHERE status IN ('starting','active');
CREATE UNIQUE INDEX ux_orders_one_active_per_powerbank ON orders(powerbank_id)
 WHERE status IN ('starting','active');
CREATE INDEX ix_orders_next_charge ON orders(next_charge_at) WHERE status='active';
CREATE TABLE charges (
 id uuid PRIMARY KEY, order_id uuid NOT NULL REFERENCES orders(id), user_id text NOT NULL,
 hold_id text, kind text NOT NULL CHECK (kind IN ('hold','final','refund')),
 amount bigint NOT NULL CHECK (amount >= 0), period_key text NOT NULL,
 status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','succeeded','failed')),
 attempts integer NOT NULL DEFAULT 1 CHECK (attempts > 0),
 next_retry_at timestamptz, published_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(order_id,kind,period_key)
);
CREATE INDEX ix_charges_recovery ON charges(status,next_retry_at);
CREATE TABLE debts (
 user_id text PRIMARY KEY, total_amount bigint NOT NULL DEFAULT 0 CHECK (total_amount >= 0),
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE idempotency_keys (
 user_id text NOT NULL, endpoint text NOT NULL, key text NOT NULL, request_hash text NOT NULL,
 response_code integer NOT NULL, response_body jsonb NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL,
 PRIMARY KEY(user_id,endpoint,key)
);
CREATE TABLE stations (id text PRIMARY KEY, tariff_id text, location text,
 status text, capacity integer, available_count integer,
 last_heartbeat_at timestamptz, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE powerbanks (id text PRIMARY KEY, station_id text, slot_index integer,
 status text, battery_pct integer, reserved_until timestamptz,
 updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE tariffs (id text PRIMARY KEY, price_per_hour bigint NOT NULL,
 free_period_min integer NOT NULL, default_deposit bigint NOT NULL,
 fetched_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE configs (key text PRIMARY KEY, value jsonb NOT NULL,
 updated_at timestamptz NOT NULL DEFAULT now());
