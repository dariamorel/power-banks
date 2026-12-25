"""Durable payment dispatch, issuance recovery, billing and debt collection."""

import asyncio
import json
import logging
from datetime import datetime, timedelta
from time import monotonic

import aio_pika

from rental.domain import accrued, operation_id
from rental.payment_failures import failure_category
from rental.service import utcnow
from rental.sources import SourceUnavailable

log = logging.getLogger(__name__)
QUEUE = "payments.commands"


class Jobs:
    def __init__(self, service, rabbit_url):
        self.service = service
        self.rabbit_url = rabbit_url
        self.connection = self.channel = None
        self.closed = False
        self.reconnect_at = 0
        self._broker_connect_lock = asyncio.Lock()
        self.payment_control = service.payment_control
        self._recovery_lock = asyncio.Lock()

    async def prepare_publisher(self):
        async with self._broker_connect_lock:
            if monotonic() < self.reconnect_at:
                raise ConnectionError("broker backoff")
            if self.connection is None or self.connection.is_closed:
                # The durable dispatcher owns reconnects. A half-restored robust
                # channel must not keep every later publication on a stale exchange.
                self.connection = await aio_pika.connect(self.rabbit_url, timeout=2)
            if self.channel is None or self.channel.is_closed:
                self.channel = await self.connection.channel(publisher_confirms=True)
                await self.channel.declare_queue(QUEUE, durable=True)

    async def publish(self, payload):
        await self.channel.default_exchange.publish(
            aio_pika.Message(
                json.dumps(payload).encode(),
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                message_id=payload["operation_id"],
                content_type="application/json",
            ),
            routing_key=QUEUE,
            mandatory=True,
            timeout=2,
        )

    async def _batch(self, ids, cfg, method):
        semaphore = asyncio.Semaphore(4)

        async def handle(item):
            async with semaphore:
                try:
                    async with self.service.pool.acquire() as c, c.transaction():
                        order = await c.fetchrow(
                            "SELECT * FROM orders WHERE id=$1 FOR UPDATE SKIP LOCKED", item["id"]
                        )
                        if order:
                            await method(c, dict(order), cfg)
                            await c.execute(
                                "UPDATE orders SET updated_at=now() WHERE id=$1", order["id"]
                            )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("rental_job_failed", extra={"order_id": str(item["id"])})

        await asyncio.gather(*(handle(item) for item in ids))

    async def issue_tick(self):
        cfg = await self.service.sources.config()
        async with self.service.pool.acquire() as c:
            # Commit the claim before talking to the station. A restart recovers by order ID.
            rows = await c.fetch(
                """WITH ready AS (
                    SELECT o.id,o.issue_check_at IS NOT NULL AS recover FROM orders o
                    JOIN charges h ON h.order_id=o.id AND h.kind='hold'
                    WHERE o.status='starting' AND (o.issue_check_at<=now() OR
                        (o.issue_check_at IS NULL AND (h.status='succeeded' OR
                        ((h.status='pending' OR h.failure_category='temporary')
                        AND o.created_at+$1::interval<=now()))))
                    ORDER BY o.updated_at LIMIT 100 FOR UPDATE OF o SKIP LOCKED)
                UPDATE orders o SET issue_check_at=clock_timestamp()+$2::interval
                FROM ready WHERE o.id=ready.id RETURNING o.id,o.issue_check_at,ready.recover""",
                timedelta(seconds=cfg["reserve_wait"]),
                timedelta(seconds=self.service.sources.settings.timeout_seconds),
            )
        claims = {row["id"]: row for row in rows}

        async def issue_claimed(c, order, cfg):
            claim = claims[order["id"]]
            if order["status"] == "starting" and order["issue_check_at"] == claim["issue_check_at"]:
                await self.issue(c, order, cfg, recover=claim["recover"])

        await self._batch(rows, cfg, issue_claimed)

    async def billing_tick(self):
        cfg = await self.service.sources.config()
        async with self.service.pool.acquire() as c:
            ids = await c.fetch("""SELECT id FROM orders o WHERE settled_at IS NULL AND (
                (status='active' AND (buyout_at<=now() OR
                    (buyout_at IS NULL AND next_charge_at<=now()))) OR
                EXISTS (SELECT 1 FROM charges ch WHERE ch.order_id=o.id AND ch.status='failed'
                    AND ch.next_retry_at<=now() AND ch.failure_category='temporary'
                    AND (ch.kind!='final' OR o.status='active')) OR
                (status IN ('closed','bought_out') AND next_debt_retry_at<=now() AND
                    (SELECT ch.status='failed' AND ch.failure_category IN ('insufficient_funds','temporary')
                            AND (ch.next_retry_at IS NULL OR ch.next_retry_at<=now())
                     FROM charges ch WHERE ch.order_id=o.id AND ch.kind='final'
                     AND ch.status IN ('pending','failed') ORDER BY ch.created_at,ch.id LIMIT 1)) OR
                (status IN ('closed','bought_out','failed') AND NOT EXISTS (
                    SELECT 1 FROM charges ch WHERE ch.order_id=o.id AND
                    (ch.status IN ('pending','waived_pending') OR (ch.status='failed' AND ch.kind!='hold')))))
                ORDER BY updated_at LIMIT 500""")
        await self._batch(ids, cfg, self.process)

    async def dispatch_tick(self):
        cfg = await self.service.sources.config()
        async with self.service.pool.acquire() as c:
            ids = await c.fetch("""SELECT o.id FROM charges ch JOIN orders o ON o.id=ch.order_id
                WHERE ch.status='pending' AND ch.published_at IS NULL AND NOT EXISTS (
                    SELECT 1 FROM charges prev WHERE prev.order_id=ch.order_id
                    AND (prev.status='pending' OR (prev.status='failed' AND prev.kind='final'))
                    AND (prev.created_at,prev.id)<(ch.created_at,ch.id))
                ORDER BY o.updated_at LIMIT 100""")
        await self._batch(ids, cfg, self.dispatch)

    async def reconcile_tick(self):
        # One recovery path for unknown results. Never blindly republish a sent operation.
        async with self._recovery_lock:
            cfg = await self.service.sources.config()
            async with self.service.pool.acquire() as c:
                paused = await c.fetchval(
                    "SELECT paused_until IS NOT NULL FROM payment_delivery_control WHERE id"
                )
            if paused:
                permit = await self.payment_control.acquire(cfg, probe=True)
                if permit is not None and permit.probe:
                    try:
                        result = await self.service.sources.request("payments", "GET", "/health")
                        if result.get("status") != "ok":
                            raise SourceUnavailable("payments")
                    except SourceUnavailable:
                        await self.payment_control.failure(permit, cfg)
                    else:
                        await self.payment_control.success(permit, cfg)
                return
            async with self.service.pool.acquire() as c:
                unknown = await c.fetch(
                    """SELECT * FROM charges WHERE ((status='pending' AND published_at<$1) OR
                        (status='waived_pending' AND COALESCE(published_at,dispatch_started_at)<$1))
                    AND (next_check_at IS NULL OR next_check_at<=now())
                    ORDER BY published_at LIMIT 100""",
                    utcnow() - timedelta(seconds=cfg["retry_interval"]),
                )
            for charge in unknown:
                permit = await self.payment_control.acquire(cfg)
                if permit is None:
                    break
                async with self.service.pool.acquire() as c:
                    claimed = await c.fetchval(
                        """UPDATE charges SET next_check_at=$2 WHERE id=$1 AND status IN ('pending','waived_pending')
                        AND attempts=$3 AND (next_check_at IS NULL OR next_check_at<=now())
                        RETURNING id""",
                        charge["id"],
                        utcnow() + timedelta(seconds=cfg["retry_interval"]),
                        charge["attempts"],
                    )
                if not claimed:
                    if permit.probe:
                        await self.payment_control.failure(permit, cfg)
                    continue
                try:
                    result = await self.service.sources.request(
                        "payments", "GET", f"/payment-operations/{operation_id(charge)}"
                    )
                    if result.get("operation_id") != operation_id(charge) or result.get(
                        "status"
                    ) not in ("succeeded", "failed", "pending"):
                        raise SourceUnavailable("payments")
                except SourceUnavailable as exc:
                    if exc.status_code == 404:
                        await self.payment_control.success(permit, cfg)
                        async with self.service.pool.acquire() as c:
                            await c.execute(
                                """UPDATE charges SET published_at=NULL,next_check_at=NULL
                                WHERE id=$1 AND attempts=$2 AND status='pending'
                                AND published_at=$3""",
                                charge["id"],
                                charge["attempts"],
                                charge["published_at"],
                            )
                            # The broker may still deliver an old command. Accept its callback,
                            # but never re-publish a charge that was written off.
                            await c.execute(
                                """UPDATE charges SET next_check_at='infinity' WHERE id=$1
                                   AND attempts=$2 AND status='waived_pending'""",
                                charge["id"],
                                charge["attempts"],
                            )
                    else:
                        await self.payment_control.failure(permit, cfg)
                        log.warning(
                            "payment_status_unavailable operation_id=%s", operation_id(charge)
                        )
                else:
                    if (
                        result["status"] == "failed"
                        and failure_category(result.get("reason")) == "temporary"
                    ):
                        await self.payment_control.failure(permit, cfg)
                    else:
                        await self.payment_control.success(permit, cfg)
                    if result["status"] in ("succeeded", "failed"):
                        await self.service.payment_result(result, availability_recorded=True)
                if permit.probe:
                    break

    async def payments_tick(self):
        await self.reconcile_tick()
        await self.dispatch_tick()

    async def tick(self):
        # Deterministic helper for integration tests. Production loops are independent.
        await self.reconcile_tick()
        await self.issue_tick()
        await self.billing_tick()
        await self.dispatch_tick()

    async def issue(self, c, order, cfg, *, recover):
        result = None
        if recover:
            try:
                result = await self.service.sources.request(
                    "stations", "GET", f"/ejections/{order['id']}"
                )
            except SourceUnavailable as exc:
                if exc.status_code != 404:
                    raise
        if result is None:
            await self.service.lock_user(c, order["user_id"])
            hold = await c.fetchrow(
                "SELECT status,failure_category FROM charges WHERE order_id=$1 AND kind='hold'",
                order["id"],
            )
            refused = hold["status"] == "failed" and hold["failure_category"] != "temporary"
            if (
                not refused
                and hold["status"] != "succeeded"
                and (utcnow() - order["created_at"]).total_seconds() < cfg["reserve_wait"]
            ):
                # A pre-upgrade order may never have sent an issuance request.
                await c.execute("UPDATE orders SET issue_check_at=NULL WHERE id=$1", order["id"])
                return
            if (
                refused
                or await self.service._debt(c, order["user_id"]) >= cfg["max_debt_for_new_order"]
            ):
                result = {"status": "failed"}
            else:
                result = await self.service.sources.request(
                    "stations",
                    "POST",
                    "/eject-powerbank",
                    json={
                        "operation_id": str(order["id"]),
                        "station_id": order["start_station_id"],
                    },
                )
        if result["status"] == "succeeded":
            started = datetime.fromisoformat(result["issued_at"])
            order.update(started_at=started, status="active")
            await c.execute(
                """UPDATE orders SET status='active',powerbank_id=$2,started_at=$3,
                next_charge_at=$4,buyout_at=NULL,issue_check_at=NULL WHERE id=$1""",
                order["id"],
                result["powerbank_id"],
                started,
                started + timedelta(seconds=cfg["billing_period"]),
            )
            await c.execute(
                """INSERT INTO powerbanks(id,station_id,status) VALUES($1,$2,'rented')
                ON CONFLICT(id) DO UPDATE SET station_id=$2,status='rented',updated_at=now()""",
                result["powerbank_id"],
                order["start_station_id"],
            )
        elif result["status"] == "failed":
            await c.execute(
                "UPDATE orders SET status='failed',issue_check_at=NULL WHERE id=$1", order["id"]
            )
            await self.service.reconcile_closed(c, order | {"status": "failed"})

    async def process(self, c, order, cfg):
        now = utcnow()
        billing_due = False
        if order["status"] == "active":
            paid = await self.service.net_paid(c, order["id"])
            if order["buyout_at"] and order["buyout_at"] <= now:
                order = await self.service.finish_buyout_check(
                    c, order, paid, order["buyout_at"], cfg
                )
            billing_due = (
                order["status"] == "active"
                and order["buyout_at"] is None
                and order["next_charge_at"] <= now
            )
            if billing_due:
                period = timedelta(seconds=cfg["billing_period"])
                due = order["next_charge_at"]
                period_end = due + ((now - due) // period) * period
                amount = accrued(order, period_end)
                # Start waiting even if Payments or the broker is offline and nothing can be sent.
                deadline = (
                    now + timedelta(seconds=cfg["retry_interval"])
                    if amount - paid >= order["buyout_limit"]
                    else None
                )
                order = dict(
                    await c.fetchrow(
                        """UPDATE orders SET accrued_amount=$2,buyout_at=$3,next_charge_at=$4
                       WHERE id=$1 RETURNING *""",
                        order["id"],
                        amount,
                        deadline,
                        period_end + period,
                    )
                )
                await self.service.charge_period_balance(c, order, paid)
            await self.service.update_debt(c, order["user_id"])
        if order["status"] in ("closed", "bought_out", "failed"):
            await self.service.reconcile_closed(c, order)
            if order["status"] in ("closed", "bought_out"):
                await self.retry_closed_debt(c, order, cfg, now)
        # Retry only definitive failures. An unknown outcome reuses its existing attempt ID.
        await c.execute(
            """UPDATE charges SET status='pending',attempts=attempts+1,
            published_at=NULL,dispatch_started_at=NULL,processed_at=NULL,next_retry_at=NULL,next_check_at=NULL WHERE order_id=$1 AND status='failed'
            AND next_retry_at<=$2 AND failure_category IN ('insufficient_funds','temporary')
            AND (failure_category!='insufficient_funds' OR EXISTS(
                SELECT 1 FROM orders o WHERE o.id=charges.order_id
                AND (o.status!='active' OR $3)))
            AND (kind IN ('final','refund','compensation') OR
                 (kind='hold' AND failure_category='temporary'))
            AND NOT(kind='final' AND EXISTS(
                SELECT 1 FROM orders o WHERE o.id=charges.order_id
                AND o.status IN ('closed','bought_out')))""",
            order["id"],
            now,
            billing_due,
        )

    async def retry_closed_debt(self, c, order, cfg, now):
        if order["debt_retry_count"] >= cfg["closed_debt_retry_limit"]:
            await c.execute("UPDATE orders SET next_debt_retry_at=NULL WHERE id=$1", order["id"])
            return
        due = order["next_debt_retry_at"]
        if due is None:
            await c.execute(
                "UPDATE orders SET next_debt_retry_at=$2 WHERE id=$1",
                order["id"],
                now + timedelta(seconds=cfg["closed_debt_retry_interval"]),
            )
            return
        if due > now:
            return
        head = await c.fetchrow(
            """SELECT * FROM charges WHERE order_id=$1 AND kind='final'
            AND status IN ('pending','failed') ORDER BY created_at,id LIMIT 1""",
            order["id"],
        )
        if (
            head is None
            or head["status"] != "failed"
            or head["failure_category"] not in ("insufficient_funds", "temporary")
            or (head["next_retry_at"] and head["next_retry_at"] > now)
        ):
            return
        await c.execute(
            """UPDATE charges SET status='pending',attempts=attempts+1,post_return_retry=true,
            published_at=NULL,dispatch_started_at=NULL,processed_at=NULL,next_retry_at=NULL,next_check_at=NULL WHERE id=$1""",
            head["id"],
        )

    async def dispatch(self, c, order, cfg):
        # Charges were committed before publication. A lost confirm only causes redelivery.
        if monotonic() < self.reconnect_at:
            return  # Waiting must not move the retry deadline forward again.
        now = utcnow()
        hold = await c.fetchrow(
            "SELECT * FROM charges WHERE order_id=$1 AND kind='hold'", order["id"]
        )
        waiting = await c.fetch(
            "SELECT * FROM charges WHERE order_id=$1 AND (status='pending' OR (status='failed' AND kind='final')) ORDER BY created_at,id LIMIT 1",
            order["id"],
        )
        for charge in waiting:
            if charge["status"] != "pending" or charge["published_at"] is not None:
                continue
            permit = await self.payment_control.acquire(cfg)
            if permit is None:
                continue
            cmd = {
                "hold": "reserve_deposit",
                "final": "charge_payment",
                "refund": "release_deposit",
                "compensation": "refund_payment",
            }[charge["kind"]]
            payload = {
                "command": cmd,
                "operation_id": operation_id(charge),
                "order_id": str(order["id"]),
                "user_id": order["user_id"],
                "amount": charge["amount"],
                "hold_id": hold["hold_id"],
            }
            try:
                await self.prepare_publisher()
                if charge["kind"] in ("final", "hold") and charge["dispatch_started_at"] is None:
                    # Commit separately before AMQP: a crash after the send cannot hide an
                    # uncertain debit from the buyout decision. The order lock serializes callbacks.
                    await self.service.pool.execute(
                        "UPDATE charges SET dispatch_started_at=$2 WHERE id=$1", charge["id"], now
                    )
                await self.publish(payload)
            except Exception as exc:
                self.reconnect_at = monotonic() + 2
                async with self._broker_connect_lock:
                    connection, self.connection = self.connection, None
                    self.channel = None
                    if connection:
                        try:
                            await asyncio.wait_for(connection.close(), timeout=2)
                        except Exception:
                            log.warning("failed_broker_connection_close")
                log.warning("payment_publication_deferred: %s", exc)
                # This transaction must still commit issuance/accrual even if the broker is down.
                break
            await c.execute("UPDATE charges SET published_at=$2 WHERE id=$1", charge["id"], now)

    async def _loop(self, action, interval=0.25):
        while not self.closed:
            try:
                await action()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("scheduler_tick_failed")
            await asyncio.sleep(interval)

    async def expire_request_keys(self):
        await self.service.pool.execute(
            """WITH expired AS (SELECT user_id,endpoint,key FROM idempotency_keys
                WHERE expires_at<=now() ORDER BY expires_at LIMIT 2000 FOR UPDATE SKIP LOCKED)
               DELETE FROM idempotency_keys k USING expired e
               WHERE (k.user_id,k.endpoint,k.key)=(e.user_id,e.endpoint,e.key)"""
        )

    async def run(self):
        async with asyncio.TaskGroup() as group:
            group.create_task(self._loop(self.expire_request_keys, interval=60))
            group.create_task(self._loop(self.service.sources.refresh_tariffs, interval=600))
            for action in (
                self.issue_tick,
                self.billing_tick,
                self.payments_tick,
            ):
                group.create_task(self._loop(action))

    async def close(self):
        self.closed = True
        if self.connection:
            await self.connection.close()
