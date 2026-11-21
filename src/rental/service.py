"""Transactional use cases. A row lock serializes each rental's state changes."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from rental.domain import accrued, price


def utcnow():
    return datetime.now(timezone.utc)


class Problem(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code


def as_json(value):
    return json.loads(json.dumps(value, default=str))


class RentalService:
    def __init__(self, pool, sources):
        self.pool, self.sources = pool, sources

    async def lock_user(self, c, user):
        await c.execute("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", user)

    async def charge(self, c, order, kind, amount, period):
        return await c.fetchrow(
            """INSERT INTO charges
            (id,order_id,user_id,kind,amount,period_key) VALUES($1,$2,$3,$4,$5,$6)
            ON CONFLICT(order_id,kind,period_key) DO NOTHING RETURNING *""",
            uuid4(),
            order["id"],
            order["user_id"],
            kind,
            amount,
            period,
        )

    async def update_debt(self, c, user):
        await self.lock_user(c, user)
        # Derive debt rather than incrementing on each delivery/retry.
        await c.execute(
            """INSERT INTO debts(user_id,total_amount) SELECT $1,
            COALESCE(sum(GREATEST(o.accrued_amount-COALESCE(p.paid,0),0)),0)::bigint
            FROM orders o LEFT JOIN (SELECT order_id,sum(amount) paid FROM charges
              WHERE kind='final' AND status='succeeded' GROUP BY order_id) p ON p.order_id=o.id
            WHERE o.user_id=$1 ON CONFLICT(user_id) DO UPDATE
            SET total_amount=EXCLUDED.total_amount,updated_at=now()""",
            user,
        )

    async def create_offer(self, user, station_id, key):
        if not key or len(key) > 200:
            raise Problem(400, "IDEMPOTENCY_KEY_REQUIRED")
        request_hash = hashlib.sha256(station_id.encode()).hexdigest()
        # Check saved response before external calls, so retries also work during outages.
        async with self.pool.acquire() as c, c.transaction():
            await self.lock_user(c, user)
            old = await c.fetchrow(
                """SELECT * FROM idempotency_keys WHERE user_id=$1
                AND endpoint='offer' AND key=$2 AND expires_at>now()""",
                user,
                key,
            )
            if old:
                if old["request_hash"] != request_hash:
                    raise Problem(409, "IDEMPOTENCY_CONFLICT")
                return json.loads(old["response_body"])
        station, profile, tariff, config = await self.sources.offer_inputs(station_id, user)
        hourly, free, deposit = price(station, profile, tariff, config)
        if not any(not s["empty"] and s.get("charge", 0) > 0 for s in station["slots"]):
            raise Problem(503, "NO_POWERBANK")
        now = utcnow()
        async with self.pool.acquire() as c, c.transaction():
            await self.lock_user(c, user)
            old = await c.fetchrow(
                """SELECT * FROM idempotency_keys WHERE user_id=$1
                AND endpoint='offer' AND key=$2 AND expires_at>now()""",
                user,
                key,
            )
            if old:
                if old["request_hash"] != request_hash:
                    raise Problem(409, "IDEMPOTENCY_CONFLICT")
                return json.loads(old["response_body"])
            debt = await c.fetchval("SELECT total_amount FROM debts WHERE user_id=$1", user)
            if debt and debt >= config["max_debt_R"]:
                raise Problem(402, "DEBT_LIMIT_REACHED")
            if await c.fetchval(
                "SELECT 1 FROM orders WHERE user_id=$1 AND status IN ('starting','active')", user
            ):
                raise Problem(409, "ALREADY_HAS_ACTIVE_RENTAL")
            row = await c.fetchrow(
                """INSERT INTO offers
                (id,user_id,station_id,tariff_id,price_per_hour,free_period_min,deposit,status,created_at,expires_at)
                VALUES($1,$2,$3,$4,$5,$6,$7,'active',$8,$9) RETURNING *""",
                uuid4(),
                user,
                station_id,
                tariff["id"],
                hourly,
                free,
                deposit,
                now,
                now + timedelta(seconds=config["offer_ttl"]),
            )
            # Keep source snapshots for diagnostics and recovery; pricing is frozen in the offer.
            await c.execute(
                """INSERT INTO tariffs VALUES($1,$2,$3,$4,$5)
                ON CONFLICT(id) DO UPDATE SET price_per_hour=$2,free_period_min=$3,
                default_deposit=$4,fetched_at=$5""",
                tariff["id"],
                tariff["price_per_hour"],
                tariff["free_period_min"],
                tariff["default_deposit"],
                tariff["fetched_at"],
            )
            for name, value in config.items():
                await c.execute(
                    """INSERT INTO configs VALUES($1,$2::jsonb,now()) ON CONFLICT(key)
                    DO UPDATE SET value=$2::jsonb,updated_at=now()""",
                    name,
                    json.dumps(value),
                )
            result = as_json(dict(row) | {"pricing_mode": profile["pricing_mode"]})
            await c.execute(
                """INSERT INTO idempotency_keys
                (user_id,endpoint,key,request_hash,response_code,response_body,expires_at)
                VALUES($1,'offer',$2,$3,201,$4::jsonb,$5)
                ON CONFLICT(user_id,endpoint,key) DO UPDATE SET request_hash=$3,
                response_body=$4::jsonb,expires_at=$5""",
                user,
                key,
                request_hash,
                json.dumps(result),
                now + timedelta(days=1),
            )
            return result

    async def offer(self, user, offer_id, cancel=False):
        async with self.pool.acquire() as c, c.transaction():
            row = await c.fetchrow(
                "SELECT * FROM offers WHERE id=$1 AND user_id=$2 FOR UPDATE", offer_id, user
            )
            if not row:
                raise Problem(404, "OFFER_NOT_FOUND")
            if cancel:
                if row["status"] == "consumed":
                    raise Problem(409, "OFFER_ALREADY_USED")
                await c.execute("UPDATE offers SET status='cancelled' WHERE id=$1", offer_id)
                return None
            if row["expires_at"] <= utcnow() or row["status"] != "active":
                raise Problem(410, "OFFER_EXPIRED")
            return dict(row)

    async def start(self, user, offer_id):
        # Replays use the original order even if the offer has expired since acceptance.
        async with self.pool.acquire() as c:
            old = await c.fetchrow(
                "SELECT * FROM orders WHERE offer_id=$1 AND user_id=$2", offer_id, user
            )
            if old:
                return dict(old)
        async with self.pool.acquire() as c:
            offer = await c.fetchrow(
                "SELECT * FROM offers WHERE id=$1 AND user_id=$2", offer_id, user
            )
            if not offer:
                raise Problem(404, "OFFER_NOT_FOUND")
            old = await c.fetchrow(
                "SELECT * FROM orders WHERE offer_id=$1 AND user_id=$2", offer_id, user
            )
            if old:
                return dict(old)
        await self.sources.station(offer["station_id"])  # Stations is critical at acceptance too.
        async with self.pool.acquire() as c, c.transaction():
            await self.lock_user(c, user)
            row = await c.fetchrow(
                "SELECT * FROM offers WHERE id=$1 AND user_id=$2 FOR UPDATE", offer_id, user
            )
            old = await c.fetchrow("SELECT * FROM orders WHERE offer_id=$1", offer_id)
            if old:
                return dict(old)
            if row["status"] != "active" or row["expires_at"] <= utcnow():
                raise Problem(410, "OFFER_EXPIRED")
            if await c.fetchval(
                "SELECT 1 FROM orders WHERE user_id=$1 AND status IN ('starting','active')", user
            ):
                raise Problem(409, "ALREADY_HAS_ACTIVE_RENTAL")
            order = await c.fetchrow(
                """INSERT INTO orders(id,offer_id,user_id,start_station_id,
                price_per_hour,free_period_min,deposit,status) VALUES($1,$2,$3,$4,$5,$6,$7,'starting') RETURNING *""",
                uuid4(),
                offer_id,
                user,
                row["station_id"],
                row["price_per_hour"],
                row["free_period_min"],
                row["deposit"],
            )
            await c.execute("UPDATE offers SET status='consumed' WHERE id=$1", offer_id)
            await self.charge(c, order, "hold", order["deposit"], "deposit")
            return dict(order)

    async def info(self, user, order_id=None):
        config = await self.sources.config()
        async with self.pool.acquire() as c:
            if order_id:
                row = await c.fetchrow(
                    "SELECT * FROM orders WHERE id=$1 AND user_id=$2", order_id, user
                )
            else:
                row = await c.fetchrow(
                    "SELECT * FROM orders WHERE user_id=$1 AND status IN ('starting','active')",
                    user,
                )
            if not row:
                if order_id:
                    raise Problem(404, "ORDER_NOT_FOUND")
                return None
            row = dict(row)
            paid = await c.fetchval(
                "SELECT COALESCE(sum(amount),0) FROM charges WHERE order_id=$1 AND kind='final' AND status='succeeded'",
                row["id"],
            )
            unsettled = await c.fetchval(
                "SELECT count(*) FROM charges WHERE order_id=$1 AND status!='succeeded' AND NOT(kind='hold' AND status='failed')",
                row["id"],
            )
            refund = await c.fetchval(
                "SELECT 1 FROM charges WHERE order_id=$1 AND kind='refund' AND status='succeeded'",
                row["id"],
            )
            reserve_failed = await c.fetchval(
                "SELECT 1 FROM charges WHERE order_id=$1 AND kind='hold' AND status='failed'",
                row["id"],
            )
            payment_status = (
                "settled"
                if row["status"] in ("closed", "bought_out")
                and not unsettled
                and (refund or reserve_failed)
                else "pending"
            )
            amount = accrued(row, utcnow(), config["max_debt_R"])
            return row | {
                "accrued_amount": amount,
                "paid_amount": int(paid),
                "payment_status": payment_status,
                "debt": max(0, amount - int(paid)),
                "duration_seconds": max(
                    0, ((row["finished_at"] or utcnow()) - row["started_at"]).total_seconds()
                )
                if row["started_at"]
                else 0,
            }

    async def debt(self, user):
        config = await self.sources.config()
        async with self.pool.acquire() as c:
            rows = await c.fetch(
                """SELECT o.*,COALESCE(p.paid,0) paid FROM orders o LEFT JOIN
                (SELECT order_id,sum(amount) paid FROM charges WHERE kind='final' AND status='succeeded'
                GROUP BY order_id) p ON p.order_id=o.id WHERE o.user_id=$1""",
                user,
            )
            return sum(
                max(0, accrued(dict(o), utcnow(), config["max_debt_R"]) - int(o["paid"]))
                for o in rows
            )

    async def returned(self, station_id, powerbank_id, returned_at):
        config = await self.sources.config()
        async with self.pool.acquire() as c, c.transaction():
            order = await c.fetchrow(
                """SELECT * FROM orders WHERE powerbank_id=$1
                AND status IN ('active','closed','bought_out') ORDER BY created_at DESC LIMIT 1 FOR UPDATE""",
                powerbank_id,
            )
            if not order:
                raise Problem(404, "POWERBANK_NOT_FOUND")
            if order["status"] != "active":
                return {"order_id": order["id"], "status": order["status"]}
            if returned_at < order["started_at"] or returned_at > utcnow() + timedelta(seconds=5):
                raise Problem(400, "INVALID_RETURN_TIME")
            values = dict(order) | {"finished_at": returned_at}
            amount = accrued(values, returned_at, config["max_debt_R"])
            await c.execute(
                """UPDATE orders SET status='closed',finished_at=$2,finish_station_id=$3,
                accrued_amount=$4,total_amount=$4,next_charge_at=NULL,updated_at=now() WHERE id=$1""",
                order["id"],
                returned_at,
                station_id,
                amount,
            )
            await c.execute(
                "UPDATE powerbanks SET status='in_station',station_id=$2,updated_at=now() WHERE id=$1",
                powerbank_id,
                station_id,
            )
            await self.update_debt(c, order["user_id"])
            return {"order_id": order["id"], "status": "closed"}

    async def payment_result(self, result):
        config = await self.sources.config()
        try:
            charge_id, attempt = result["operation_id"].rsplit(":", 1)
            charge_id, attempt = UUID(charge_id), int(attempt)
        except (ValueError, KeyError):
            raise Problem(400, "INVALID_OPERATION_ID") from None
        async with self.pool.acquire() as c, c.transaction():
            order_id = await c.fetchval("SELECT order_id FROM charges WHERE id=$1", charge_id)
            if not order_id:
                raise Problem(404, "OPERATION_NOT_FOUND")
            # Always acquire order before charge: same order as scheduler/publisher.
            order = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
            charge = await c.fetchrow("SELECT * FROM charges WHERE id=$1 FOR UPDATE", charge_id)
            if charge["attempts"] != attempt or charge["status"] != "pending":
                return {"accepted": True}
            retry = (
                utcnow() + timedelta(seconds=config["retry_interval"])
                if result["status"] == "failed"
                else None
            )
            await c.execute(
                "UPDATE charges SET status=$2,next_retry_at=$3,hold_id=COALESCE($4,hold_id) WHERE id=$1",
                charge_id,
                result["status"],
                retry,
                result.get("hold_id"),
            )
            if (
                charge["kind"] == "hold"
                and result["status"] == "failed"
                and order["status"] == "starting"
            ):
                await c.execute("UPDATE orders SET status='failed' WHERE id=$1", order_id)
            if (
                charge["kind"] == "hold"
                and result["status"] == "succeeded"
                and order["status"] in ("failed", "closed", "bought_out")
            ):
                await self.charge(c, order, "refund", 0, "deposit")
            if order["started_at"]:
                cost = accrued(dict(order), utcnow(), config["max_debt_R"])
                await c.execute("UPDATE orders SET accrued_amount=$2 WHERE id=$1", order_id, cost)
            await self.update_debt(c, order["user_id"])
            await c.execute(
                """UPDATE orders o SET settled_at=now() WHERE o.id=$1
                AND o.status IN ('closed','failed','bought_out')
                AND NOT EXISTS(SELECT 1 FROM charges WHERE order_id=o.id AND
                  (status='pending' OR (kind IN ('final','refund') AND status='failed')))
                AND (NOT EXISTS(SELECT 1 FROM charges WHERE order_id=o.id AND kind='hold' AND status='succeeded')
                  OR EXISTS(SELECT 1 FROM charges WHERE order_id=o.id AND kind='refund' AND status='succeeded'))
                AND o.accrued_amount<=COALESCE((SELECT sum(amount) FROM charges
                    WHERE order_id=o.id AND kind='final' AND status='succeeded'),0)""",
                order_id,
            )
        return {"accepted": True}
