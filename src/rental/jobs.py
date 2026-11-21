"""Durable payment dispatch, issuance recovery, billing and debt collection."""

import asyncio
import json
import logging
from datetime import timedelta
from time import monotonic

import aio_pika

from rental.domain import accrued, operation_id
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

    async def publish(self, payload):
        if monotonic() < self.reconnect_at:
            raise ConnectionError("broker backoff")
        if self.connection is None or self.connection.is_closed:
            self.connection = await aio_pika.connect_robust(self.rabbit_url, timeout=2)
        if self.channel is None or self.channel.is_closed:
            self.channel = await self.connection.channel(publisher_confirms=True)
            await self.channel.declare_queue(QUEUE, durable=True)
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

    async def tick(self):
        cfg = await self.service.sources.config()
        async with self.service.pool.acquire() as c:
            ids = await c.fetch(
                """SELECT o.id FROM orders o WHERE o.settled_at IS NULL AND (o.status='starting'
                OR (o.status='active' AND (next_charge_at<=now() OR buyout_at<=now()))
                OR EXISTS(SELECT 1 FROM charges ch WHERE ch.order_id=o.id AND
                   (ch.status='pending' OR (ch.kind IN ('final','refund') AND ch.status='failed')))
                OR (o.status IN ('closed','bought_out','failed') AND (
                    (o.accrued_amount>COALESCE((SELECT sum(amount) FROM charges WHERE order_id=o.id AND kind='final' AND status='succeeded'),0)
                     AND NOT EXISTS(SELECT 1 FROM charges WHERE order_id=o.id AND kind='final' AND status!='succeeded'))
                    OR (EXISTS(SELECT 1 FROM charges WHERE order_id=o.id AND kind='hold' AND status='succeeded')
                       AND NOT EXISTS(SELECT 1 FROM charges WHERE order_id=o.id AND kind='refund'))))
                ) ORDER BY o.updated_at LIMIT 500"""
            )
        # Reconcile callbacks outside order locks (callback itself locks the order).
        async with self.service.pool.acquire() as c:
            unknown = await c.fetch(
                "SELECT * FROM charges WHERE status='pending' AND published_at < $1 ORDER BY published_at LIMIT 100",
                utcnow() - timedelta(seconds=cfg["callback_timeout"]),
            )
        for charge in unknown:
            try:
                result = await self.service.sources.request(
                    "payments", "GET", f"/operations/{operation_id(charge)}"
                )
                if result["status"] in ("succeeded", "failed"):
                    await self.service.payment_result(result)
            except SourceUnavailable:
                pass

        for item in ids:
            try:
                async with self.service.pool.acquire() as c, c.transaction():
                    order = await c.fetchrow(
                        "SELECT * FROM orders WHERE id=$1 FOR UPDATE SKIP LOCKED", item["id"]
                    )
                    if not order:
                        continue
                    await self.process(c, dict(order), cfg)
                    await c.execute("UPDATE orders SET updated_at=now() WHERE id=$1", order["id"])
                async with self.service.pool.acquire() as c, c.transaction():
                    order = await c.fetchrow(
                        "SELECT * FROM orders WHERE id=$1 FOR UPDATE SKIP LOCKED", item["id"]
                    )
                    if order:
                        await self.dispatch(c, dict(order), cfg)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("rental_job_failed", extra={"order_id": str(item["id"])})

    async def process(self, c, order, cfg):
        now = utcnow()
        hold = await c.fetchrow(
            "SELECT * FROM charges WHERE order_id=$1 AND kind='hold'", order["id"]
        )
        if order["status"] == "starting" and (
            hold["status"] == "succeeded"
            or (
                hold["status"] == "pending"
                and (now - order["created_at"]).total_seconds() >= cfg["reserve_wait"]
            )
        ):
            # Stable operation ID makes retrying an unknown HTTP outcome safe.
            try:
                result = await self.service.sources.request(
                    "stations", "GET", f"/operations/{order['id']}"
                )
            except SourceUnavailable:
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
                from datetime import datetime

                started = datetime.fromisoformat(result["issued_at"])
                await c.execute(
                    """UPDATE orders SET status='active',powerbank_id=$2,started_at=$3,
                    next_charge_at=$4,buyout_at=$5 WHERE id=$1""",
                    order["id"],
                    result["powerbank_id"],
                    started,
                    started + timedelta(seconds=cfg["billing_period"]),
                    started
                    + timedelta(
                        seconds=order["free_period_min"] * 60
                        + cfg["max_debt_R"] * 3600 / order["price_per_hour"]
                    )
                    if order["price_per_hour"]
                    else None,
                )
                order.update(
                    status="active",
                    powerbank_id=result["powerbank_id"],
                    started_at=started,
                    next_charge_at=started + timedelta(seconds=cfg["billing_period"]),
                    buyout_at=started
                    + timedelta(
                        seconds=order["free_period_min"] * 60
                        + cfg["max_debt_R"] * 3600 / order["price_per_hour"]
                    )
                    if order["price_per_hour"]
                    else None,
                )
                await c.execute(
                    """INSERT INTO powerbanks(id,station_id,status) VALUES($1,$2,'rented')
                    ON CONFLICT(id) DO UPDATE SET station_id=$2,status='rented',updated_at=now()""",
                    result["powerbank_id"],
                    order["start_station_id"],
                )
            elif result["status"] == "failed":
                await c.execute("UPDATE orders SET status='failed' WHERE id=$1", order["id"])
                order["status"] = "failed"
        if order["status"] == "active":
            amount = accrued(order, now, cfg["max_debt_R"])
            await c.execute("UPDATE orders SET accrued_amount=$2 WHERE id=$1", order["id"], amount)
            order["accrued_amount"] = amount
            if amount >= cfg["max_debt_R"]:
                await c.execute(
                    """UPDATE orders SET status='bought_out',bought_out=true,
                    finished_at=$2,total_amount=$3,next_charge_at=NULL WHERE id=$1""",
                    order["id"],
                    now,
                    amount,
                )
                await c.execute(
                    "UPDATE powerbanks SET status='sold' WHERE id=$1", order["powerbank_id"]
                )
                order.update(status="bought_out", finished_at=now)
            await self.service.update_debt(c, order["user_id"])
        charges = await c.fetch(
            "SELECT * FROM charges WHERE order_id=$1 ORDER BY created_at", order["id"]
        )
        finals = [ch for ch in charges if ch["kind"] == "final"]
        unpaid = [ch for ch in finals if ch["status"] != "succeeded"]
        due = order["status"] in ("closed", "bought_out") or (
            order["status"] == "active" and order["next_charge_at"] <= now
        )
        if due and not unpaid:
            paid = sum(ch["amount"] for ch in finals)
            amount = max(0, order["accrued_amount"] - paid)
            if amount:
                await self.service.charge(
                    c, order, "final", amount, f"accrued:{order['accrued_amount']}"
                )
            if order["status"] == "active":
                await c.execute(
                    "UPDATE orders SET next_charge_at=$2 WHERE id=$1",
                    order["id"],
                    now + timedelta(seconds=cfg["billing_period"]),
                )
        if order["status"] in ("closed", "bought_out", "failed") and hold["status"] == "succeeded":
            pending = await c.fetchval(
                "SELECT 1 FROM charges WHERE order_id=$1 AND kind='final' AND status='pending'",
                order["id"],
            )
            if not pending:
                await self.service.charge(c, order, "refund", 0, "deposit")
        # Retry only definitive failures. An unknown outcome reuses its existing attempt ID.
        await c.execute(
            """UPDATE charges SET status='pending',attempts=attempts+1,
            published_at=NULL,next_retry_at=NULL WHERE order_id=$1 AND status='failed'
            AND next_retry_at<=$2 AND kind IN ('final','refund')""",
            order["id"],
            now,
        )

    async def dispatch(self, c, order, cfg):
        # Charges were committed before publication. A lost confirm only causes redelivery.
        now = utcnow()
        hold = await c.fetchrow(
            "SELECT * FROM charges WHERE order_id=$1 AND kind='hold'", order["id"]
        )
        waiting = await c.fetch(
            "SELECT * FROM charges WHERE order_id=$1 AND status='pending' ORDER BY published_at NULLS LAST,created_at LIMIT 1",
            order["id"],
        )
        for charge in waiting:
            if (
                charge["published_at"]
                and (now - charge["published_at"]).total_seconds() < cfg["callback_timeout"]
            ):
                continue
            cmd = {
                "hold": "reserve_deposit",
                "final": "charge_payment",
                "refund": "release_deposit",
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
                await self.publish(payload)
            except Exception:
                self.reconnect_at = monotonic() + 2
                log.warning("payment_publication_deferred")
                # This transaction must still commit issuance/accrual even if the broker is down.
                break
            await c.execute("UPDATE charges SET published_at=$2 WHERE id=$1", charge["id"], now)

    async def run(self):
        while not self.closed:
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("scheduler_tick_failed")
            await asyncio.sleep(0.25)

    async def close(self):
        self.closed = True
        if self.connection:
            await self.connection.close()
