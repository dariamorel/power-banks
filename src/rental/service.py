"""Transactional use cases. A row lock serializes each rental's state changes."""

import hashlib
import json
import logging
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from rental.domain import accrued, price
from rental.payment_control import PaymentControl
from rental.payment_failures import failure_category

log = logging.getLogger(__name__)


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
        self.payment_control = PaymentControl(pool)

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

    async def net_paid(self, c, order_id):
        return int(
            await c.fetchval(
                """SELECT COALESCE(sum(CASE WHEN kind='final' THEN amount
            WHEN kind='compensation' THEN -amount ELSE 0 END),0)
            FROM charges WHERE order_id=$1 AND status='succeeded'""",
                order_id,
            )
        )

    async def update_debt(self, c, user):
        await self.lock_user(c, user)
        await c.execute(
            """INSERT INTO debts(user_id,total_amount) SELECT $1,
            COALESCE(sum(GREATEST(o.accrued_amount-o.waived_amount-p.paid,0)),0)::bigint
            FROM orders o CROSS JOIN LATERAL (
              SELECT COALESCE(sum(CASE WHEN kind='final' THEN amount
                 WHEN kind='compensation' THEN -amount ELSE 0 END),0) paid
              FROM charges WHERE order_id=o.id AND status='succeeded') p
            WHERE o.user_id=$1 ON CONFLICT(user_id) DO UPDATE
            SET total_amount=EXCLUDED.total_amount,updated_at=now()""",
            user,
        )

    async def charge_period_balance(self, c, order, paid):
        amount = order["accrued_amount"] - paid
        if amount > 0 and not await c.fetchval(
            """SELECT 1 FROM charges WHERE order_id=$1 AND kind='final'
               AND status IN ('pending','failed') LIMIT 1""",
            order["id"],
        ):
            await self.charge(c, order, "final", amount, f"accrued:{order['accrued_amount']}")

    async def finish_buyout_check(self, c, order, paid, decision_at, config):
        # Only the billing job opens a decision window. Use that period's frozen amount.
        debt = order["accrued_amount"] - paid
        if debt < order["buyout_limit"]:
            await c.execute("UPDATE orders SET buyout_at=NULL WHERE id=$1", order["id"])
            return dict(order, buyout_at=None)
        retry_at = decision_at + timedelta(seconds=config["closed_debt_retry_interval"])
        updated = await c.fetchrow(
            """UPDATE orders SET status='bought_out',bought_out=true,total_amount=accrued_amount,
               buyout_at=$2,finished_at=$2,next_charge_at=NULL,next_debt_retry_at=$3
               WHERE id=$1 RETURNING *""",
            order["id"],
            decision_at,
            retry_at,
        )
        # Failed debits switch to the closed-rental schedule. Pending attempts keep their ID.
        await c.execute(
            """UPDATE charges SET next_retry_at=$2 WHERE order_id=$1 AND kind='final'
               AND status='failed' AND failure_category IN ('insufficient_funds','temporary')""",
            order["id"],
            retry_at,
        )
        await c.execute("UPDATE powerbanks SET status='sold' WHERE id=$1", order["powerbank_id"])
        return dict(updated)

    async def reconcile_closed(self, c, order):
        if order["return_awaits_payment"] or order["status"] not in (
            "closed",
            "bought_out",
            "failed",
        ):
            return
        cost = order["total_amount"] - order["waived_amount"]
        paid = await self.net_paid(c, order["id"])
        # The return replaces unpaid periodic debits with one charge for the remaining balance.
        # If a debit may already have reached Payments, wait for its result first.
        await c.execute(
            """UPDATE charges SET status='cancelled',next_retry_at=NULL
            WHERE order_id=$1 AND kind='final' AND (
                (status='failed' AND amount>$2)
                OR ($3 AND period_key LIKE 'accrued:%' AND NOT post_return_retry AND (
                    (status='failed' AND failure_category IN ('insufficient_funds','temporary'))
                    OR (status='pending' AND dispatch_started_at IS NULL AND published_at IS NULL)
                ))
            )""",
            order["id"],
            max(0, cost - paid),
            order["status"] == "closed" and order["debt_retry_count"] == 0,
        )
        charges = await c.fetch("SELECT * FROM charges WHERE order_id=$1", order["id"])
        open_money = any(
            ch["kind"] in ("final", "compensation") and ch["status"] in ("pending", "failed")
            for ch in charges
        )
        if not open_money and paid != cost:
            kind = "compensation" if paid > cost else "final"
            await self.charge(c, order, kind, abs(paid - cost), f"settlement:{cost}:{paid}")
        hold = next(ch for ch in charges if ch["kind"] == "hold")
        if hold["status"] == "succeeded" and not open_money and paid == cost:
            await self.charge(c, order, "refund", 0, "deposit")
        # Equality matters: a paid excess must not be reported as settled.
        unsettled = await c.fetchval(
            """SELECT 1 FROM charges WHERE order_id=$1
            AND status IN ('pending','failed','waived_pending') AND NOT(kind='hold' AND status='failed')""",
            order["id"],
        )
        released = hold["status"] in ("failed", "cancelled") or await c.fetchval(
            "SELECT 1 FROM charges WHERE order_id=$1 AND kind='refund' AND status='succeeded'",
            order["id"],
        )
        await c.execute(
            "UPDATE orders SET settled_at=$2 WHERE id=$1",
            order["id"],
            utcnow() if paid == cost and not unsettled and released else None,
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
            debt = await self._debt(c, user)
            if debt >= config["max_debt_for_new_order"]:
                raise Problem(402, "DEBT_LIMIT_REACHED")
            if await c.fetchval(
                "SELECT 1 FROM orders WHERE user_id=$1 AND status IN ('starting','active')", user
            ):
                raise Problem(409, "ALREADY_HAS_ACTIVE_RENTAL")
            row = await c.fetchrow(
                """INSERT INTO offers
                (id,user_id,station_id,tariff_id,price_per_hour,free_period_min,deposit,status,created_at,expires_at,buyout_limit)
                VALUES($1,$2,$3,$4,$5,$6,$7,'active',$8,$9,$10) RETURNING *""",
                uuid4(),
                user,
                station_id,
                tariff["id"],
                hourly,
                free,
                deposit,
                now,
                now + timedelta(seconds=config["offer_ttl"]),
                config["max_debt_R"],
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
            offer = await c.fetchrow(
                """SELECT o.status,o.expires_at,o.station_id,r.id AS order_id FROM offers o
                LEFT JOIN orders r ON r.offer_id=o.id WHERE o.id=$1 AND o.user_id=$2""",
                offer_id,
                user,
            )
            if not offer:
                raise Problem(404, "OFFER_NOT_FOUND")
            if offer["order_id"]:
                return dict(await c.fetchrow("SELECT * FROM orders WHERE id=$1", offer["order_id"]))
            if offer["status"] != "active" or offer["expires_at"] <= utcnow():
                raise Problem(410, "OFFER_EXPIRED")
        config = await self.sources.config()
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
            debt = await self._debt(c, user)
            if debt >= config["max_debt_for_new_order"]:
                raise Problem(402, "DEBT_LIMIT_REACHED")
            order = await c.fetchrow(
                """INSERT INTO orders(id,offer_id,user_id,start_station_id,
                price_per_hour,free_period_min,deposit,status,buyout_limit) VALUES($1,$2,$3,$4,$5,$6,$7,'starting',$8) RETURNING *""",
                uuid4(),
                offer_id,
                user,
                row["station_id"],
                row["price_per_hour"],
                row["free_period_min"],
                row["deposit"],
                row["buyout_limit"],
            )
            await c.execute("UPDATE offers SET status='consumed' WHERE id=$1", offer_id)
            await self.charge(c, order, "hold", order["deposit"], "deposit")
            return dict(order)

    async def info(self, user, order_id=None):
        if order_id:
            condition = "o.user_id=$1 AND o.id=$2"
            args = (user, order_id)
        else:
            condition = "o.user_id=$1 AND o.status IN ('starting','active')"
            args = (user,)
        async with self.pool.acquire() as c:
            row = await c.fetchrow(
                f"""SELECT o.*, p.paid, p.failure, p.pending_final
                FROM orders o CROSS JOIN LATERAL (
                  SELECT COALESCE(sum(CASE kind WHEN 'final' THEN amount
                           WHEN 'compensation' THEN -amount END)
                           FILTER (WHERE status='succeeded'), 0)::bigint AS paid,
                         (array_agg(failure_reason ORDER BY created_at DESC)
                           FILTER (WHERE status='failed' AND failure_category='permanent'
                                   AND kind!='hold'))[1] AS failure,
                         bool_or(kind='final' AND status='pending') AS pending_final
                  FROM charges WHERE order_id=o.id
                ) p WHERE {condition}""",
                *args,
            )
        if not row:
            if order_id:
                raise Problem(404, "ORDER_NOT_FOUND")
            return None
        row = dict(row)
        paid = row.pop("paid")
        failure = row.pop("failure")
        pending_final = row.pop("pending_final")
        payment_status = (
            "settled" if row["settled_at"] else "requires_attention" if failure else "pending"
        )
        now = utcnow()
        amount = accrued(row, now)
        if (
            payment_status == "pending"
            and row["status"] in ("closed", "bought_out")
            and row["debt_retry_count"] > 0
            and row["next_debt_retry_at"] is None
            and amount - row["waived_amount"] > paid
            and not pending_final
        ):
            payment_status = "awaiting_manual_payment"
        return row | {
            "accrued_amount": amount,
            "paid_amount": paid,
            "payment_status": payment_status,
            "payment_failure_reason": failure,
            "debt": max(0, amount - row["waived_amount"] - paid),
            "duration_seconds": max(
                0, ((row["finished_at"] or now) - row["started_at"]).total_seconds()
            )
            if row["started_at"]
            else 0,
        }

    async def _debt(self, c, user):
        rows = await c.fetch(
            """SELECT o.*,p.paid FROM orders o CROSS JOIN LATERAL (
            SELECT COALESCE(sum(CASE WHEN kind='final' THEN amount
             WHEN kind='compensation' THEN -amount ELSE 0 END),0) paid
            FROM charges WHERE order_id=o.id AND status='succeeded') p WHERE o.user_id=$1""",
            user,
        )
        return sum(
            max(0, accrued(dict(o), utcnow()) - o["waived_amount"] - int(o["paid"])) for o in rows
        )

    async def debt(self, user):
        async with self.pool.acquire() as c:
            return await self._debt(c, user)

    async def pay_debt(self, user, key):
        if not key or len(key) > 200:
            raise Problem(400, "IDEMPOTENCY_KEY_REQUIRED")
        async with self.pool.acquire() as c, c.transaction():
            # Serialize button retries without taking the user lock before order locks.
            # Callbacks lock order -> user, so the opposite order would deadlock.
            await c.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "debt-payment:" + user
            )
            saved = await c.fetchval(
                """SELECT response_body FROM idempotency_keys WHERE user_id=$1
                AND endpoint='debt_payment' AND key=$2 AND expires_at>now()""",
                user,
                key,
            )
            if saved is not None:
                return json.loads(saved)
            # Lock rentals before charges, in the same order as the scheduler and callbacks.
            orders = await c.fetch(
                """SELECT id FROM orders o WHERE user_id=$1 AND EXISTS (
                    SELECT 1 FROM charges WHERE order_id=o.id AND kind='final' AND status='failed'
                    AND failure_category IN ('insufficient_funds','temporary'))
                ORDER BY id FOR UPDATE""",
                user,
            )
            for order in orders:
                await c.execute(
                    """UPDATE charges SET status='pending',attempts=attempts+1,
                    published_at=NULL,dispatch_started_at=NULL,processed_at=NULL,next_retry_at=NULL,next_check_at=NULL,post_return_retry=false
                    WHERE order_id=$1 AND kind='final' AND status='failed'
                    AND failure_category IN ('insufficient_funds','temporary')""",
                    order["id"],
                )
            rows = await c.fetch(
                """SELECT ch.* FROM charges ch JOIN orders o ON o.id=ch.order_id
                WHERE o.user_id=$1 AND ch.kind='final' AND ch.status IN ('pending','failed')
                ORDER BY ch.created_at,ch.id""",
                user,
            )
            operations = [
                {
                    "operation_id": f"{row['id']}:{row['attempts']}",
                    "order_id": str(row["order_id"]),
                    "amount": row["amount"],
                    "status": (
                        "requires_attention"
                        if row["status"] == "failed"
                        else "awaiting_result"
                        if row["published_at"]
                        else "scheduled"
                    ),
                    "reason": row["failure_reason"] if row["status"] == "failed" else None,
                }
                for row in rows
            ]
            result = {"status": "accepted", "operations": operations}
            await c.execute(
                """INSERT INTO idempotency_keys
                (user_id,endpoint,key,request_hash,response_code,response_body,expires_at)
                VALUES($1,'debt_payment',$2,$3,202,$4::jsonb,$5)
                ON CONFLICT(user_id,endpoint,key) DO UPDATE SET response_body=$4::jsonb,
                expires_at=$5""",
                user,
                key,
                hashlib.sha256(b"pay_all_debt").hexdigest(),
                json.dumps(result),
                utcnow() + timedelta(days=1),
            )
            return result

    async def returned(self, station_id, powerbank_id, returned_at, order_id):
        if returned_at > utcnow() + timedelta(seconds=5):
            raise Problem(400, "INVALID_RETURN_TIME")
        config = await self.sources.config()
        async with self.pool.acquire() as c, c.transaction():
            order = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
            if order and order["status"] == "starting":
                raise Problem(409, "ISSUANCE_NOT_CONFIRMED")
            if not order or order["powerbank_id"] != powerbank_id:
                raise Problem(404, "POWERBANK_NOT_FOUND")
            if returned_at < order["started_at"]:
                raise Problem(400, "INVALID_RETURN_TIME")
            if order["return_awaits_payment"]:
                returned_at = order["finished_at"]
                station_id = order["finish_station_id"]
            elif order["finish_station_id"] is not None or (
                order["finished_at"] and returned_at >= order["finished_at"]
            ):
                return {"order_id": order["id"], "status": order["status"]}
            order = await self.finish_return(c, order, station_id, returned_at, config)
            await self.reconcile_closed(c, order)
            await self.update_debt(c, order["user_id"])
        if order["return_awaits_payment"]:
            raise Problem(409, "RETURN_AWAITS_PAYMENT_RESULT")
        return {"order_id": order["id"], "status": order["status"]}

    async def finish_return(self, c, order, station_id, returned_at, config):
        # A return that physically preceded the decision wins even when its delivery was late.
        if order["status"] == "active" and order["buyout_at"] and order["buyout_at"] <= returned_at:
            order = await self.finish_buyout_check(
                c,
                order,
                await self.net_paid(c, order["id"]),
                order["buyout_at"],
                config,
            )
            if order["bought_out"]:
                return order
        if order["bought_out"]:
            await c.execute(
                """UPDATE charges SET status='pending',published_at=COALESCE(published_at,dispatch_started_at),
                   next_check_at=NULL WHERE order_id=$1 AND status='waived_pending'""",
                order["id"],
            )
        amount = accrued(dict(order, status="active", finished_at=None), returned_at)
        updated = await c.fetchrow(
            """UPDATE orders SET status='closed',finished_at=$2,finish_station_id=$3,
               accrued_amount=$4,total_amount=$4,next_charge_at=NULL,bought_out=false,buyout_at=NULL,
               waived_amount=0,return_awaits_payment=false,settled_at=NULL,
               next_debt_retry_at=COALESCE(next_debt_retry_at,$5),updated_at=now()
               WHERE id=$1 RETURNING *""",
            order["id"],
            returned_at,
            station_id,
            amount,
            utcnow() + timedelta(seconds=config["closed_debt_retry_interval"]),
        )
        await c.execute(
            "UPDATE powerbanks SET status='in_station',station_id=$2,updated_at=now() WHERE id=$1",
            order["powerbank_id"],
            station_id,
        )
        return dict(updated)

    async def payment_result(self, result, *, availability_recorded=False):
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
            if charge["attempts"] != attempt or charge["status"] not in (
                "pending",
                "waived_pending",
            ):
                return {"accepted": True}
            now = utcnow()
            if order["status"] == "active" and order["buyout_at"] and now >= order["buyout_at"]:
                # A late callback and the timeout job must produce the same decision.
                order = await self.finish_buyout_check(
                    c,
                    order,
                    await self.net_paid(c, order_id),
                    order["buyout_at"],
                    config,
                )
            processed_at = result.get("processed_at")
            if isinstance(processed_at, str):
                processed_at = datetime.fromisoformat(processed_at)
            # Pre-upgrade results have no provider timestamp. Use earliest possible send time.
            processed_at = (
                processed_at or charge["dispatch_started_at"] or charge["published_at"] or now
            )
            failed = result["status"] == "failed"
            reason = (result.get("reason") or "UNCLASSIFIED_FAILURE") if failed else None
            category = failure_category(reason) if failed else None
            retry = None
            if category in ("insufficient_funds", "temporary"):
                retry = utcnow() + timedelta(seconds=config["retry_interval"])
            if category == "insufficient_funds" and order["status"] == "active":
                # Funds refusals wait for the rental's next billing slot, not network recovery.
                retry = order["next_charge_at"]
            if charge["kind"] == "final" and order["status"] in ("closed", "bought_out"):
                used = order["debt_retry_count"]
                if charge["post_return_retry"] and category != "temporary":
                    used += 1
                next_debt_retry = (
                    None
                    if used >= config["closed_debt_retry_limit"]
                    else utcnow() + timedelta(seconds=config["closed_debt_retry_interval"])
                )
                await c.execute(
                    "UPDATE orders SET debt_retry_count=$2,next_debt_retry_at=$3 WHERE id=$1",
                    order_id,
                    used,
                    next_debt_retry,
                )
                if category in ("insufficient_funds", "temporary"):
                    retry = next_debt_retry
            waived_failure = failed and charge["status"] == "waived_pending"
            if category == "permanent":
                log.error(
                    "payment_requires_attention operation_id=%s reason=%s",
                    result["operation_id"],
                    reason,
                )
            await c.execute(
                """UPDATE charges SET status=$2,next_retry_at=$3,hold_id=COALESCE($4,hold_id),
                failure_reason=$5,failure_category=$6,processed_at=$7,post_return_retry=false WHERE id=$1""",
                charge_id,
                "cancelled" if waived_failure else result["status"],
                None if waived_failure else retry,
                result.get("hold_id"),
                reason,
                category,
                processed_at,
            )
            if (
                charge["kind"] == "hold"
                and result["status"] == "failed"
                and order["status"] == "starting"
                and order["issue_check_at"] is None
                and category != "temporary"
            ):
                await c.execute("UPDATE orders SET status='failed' WHERE id=$1", order_id)
            order = dict(await c.fetchrow("SELECT * FROM orders WHERE id=$1", order_id))
            if order["status"] == "active" and charge["kind"] == "final":
                paid = await self.net_paid(c, order_id)
                if order["buyout_at"] and (
                    failed or order["accrued_amount"] - paid < order["buyout_limit"]
                ):
                    order = await self.finish_buyout_check(c, order, paid, now, config)
                if order["status"] == "active" and not failed:
                    await self.charge_period_balance(c, order, paid)
            elif order["return_awaits_payment"]:
                order = await self.finish_return(
                    c, order, order["finish_station_id"], order["finished_at"], config
                )
            await self.reconcile_closed(c, order)
            await self.update_debt(c, order["user_id"])
        if not availability_recorded:
            await self.payment_control.record_result(config, failed=category == "temporary")
        log.info(
            "payment_result order_id=%s operation_id=%s kind=%s status=%s",
            order_id,
            result["operation_id"],
            charge["kind"],
            result["status"],
        )
        return {"accepted": True}
