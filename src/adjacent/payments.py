"""Opaque payment mock: durable local ledger, no access to rental PostgreSQL.

Deduplication and balances are committed atomically before acknowledging RabbitMQ.
Only one process owns this mock ledger; HTTP uses the same file lock.
"""

import asyncio
import contextlib
import json
import logging
import os
from contextlib import asynccontextmanager
from copy import deepcopy
from uuid import uuid4

import aio_pika
import httpx
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from adjacent.app import TOKEN, authorize, state
from rental.jobs import QUEUE

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def execute(command):
    required = {"command", "operation_id", "order_id", "user_id", "amount"}
    if (
        not required <= command.keys()
        or not isinstance(command["amount"], int)
        or command["amount"] < 0
    ):
        raise ValueError("invalid payment command")
    if command["command"] not in (
        "reserve_deposit",
        "charge_payment",
        "release_deposit",
        "refund_payment",
    ):
        raise ValueError("unknown payment command")
    canonical = json.dumps(command, sort_keys=True)
    with state() as data:
        previous = data["operations"].get(command["operation_id"])
        if previous:
            if previous["request"] != canonical:
                raise ValueError("operation payload conflict")
            return deepcopy(previous["result"])
        if data["offline"]:
            raise ConnectionError("payments unavailable")
        balances = data.setdefault("balances", {})
        holds = data.setdefault("holds", {})
        user = command["user_id"]
        balances.setdefault(user, 1000000)
        amount = command["amount"]
        order = command["order_id"]
        hold = holds.get(order)
        result = {"operation_id": command["operation_id"], "status": "succeeded", "reason": None}
        if command["command"] == "reserve_deposit":
            if hold:
                raise ValueError("second reserve operation for the same order")
            if balances[user] < amount:
                result.update(status="failed", reason="INSUFFICIENT_FUNDS")
            else:
                balances[user] -= amount
                holds[order] = {"hold_id": str(uuid4()), "user_id": user, "amount": amount}
                result["hold_id"] = holds[order]["hold_id"]
        elif command["command"] == "charge_payment":
            held = hold["amount"] if hold else 0
            if hold and hold["user_id"] != user:
                raise ValueError("hold owner conflict")
            if held + balances[user] < amount:
                result.update(status="failed", reason="INSUFFICIENT_FUNDS")
            else:
                from_hold = min(held, amount)
                if hold:
                    hold["amount"] -= from_hold
                balances[user] -= amount - from_hold
        elif command["command"] == "refund_payment":
            net = 0
            for entry in data["operations"].values():
                original = json.loads(entry["request"])
                if original["order_id"] == order and entry["result"]["status"] == "succeeded":
                    if original["user_id"] != user:
                        raise ValueError("order owner conflict")
                    net += original["amount"] * (
                        1
                        if original["command"] == "charge_payment"
                        else -1
                        if original["command"] == "refund_payment"
                        else 0
                    )
            if amount > net:
                result.update(status="failed", reason="REFUND_EXCEEDS_PAYMENT")
            else:
                balances[user] += amount
        else:
            if hold and hold["user_id"] != user:
                raise ValueError("hold owner conflict")
            if hold:
                balances[user] += hold["amount"]
                hold["amount"] = 0
        data["operations"][command["operation_id"]] = {
            "request": canonical,
            "result": result,
            "delivered": False,
        }
        return deepcopy(result)


async def receive(message):
    try:
        command = json.loads(message.body)
        result = await asyncio.to_thread(execute, command)
    except (ValueError, TypeError, KeyError):
        log.exception("invalid_payment_command")
        await message.reject(requeue=False)
    except Exception:
        log.exception("payment_execution_deferred")
        await asyncio.sleep(1)
        await message.nack(requeue=True)
    else:
        log.info(
            "payment_executed operation_id=%s command=%s status=%s",
            command["operation_id"],
            command["command"],
            result["status"],
        )
        await message.ack()  # Result and money are already durable in the opaque provider.


async def callback_loop():
    async with httpx.AsyncClient(timeout=2) as client:
        while True:
            with state() as data:
                batch = [
                    (op, deepcopy(v["result"]))
                    for op, v in data["operations"].items()
                    if not v["delivered"]
                ][:100]
                delay = data["delay_ms"] / 1000
                offline = data["offline"]
            for op, result in batch:
                if offline:
                    break
                try:
                    await asyncio.sleep(delay)
                    response = await client.post(
                        os.getenv("BACKEND_URL", "http://localhost:8000")
                        + "/internal/payment-results",
                        json=result,
                        headers={"X-Service-Token": TOKEN},
                    )
                    response.raise_for_status()
                    with state() as data:
                        data["operations"][op]["delivered"] = True
                except httpx.HTTPError:
                    log.warning("callback_deferred operation_id=%s", op)
            await asyncio.sleep(0.25)


async def consume_loop():
    while True:
        try:
            connection = await aio_pika.connect_robust(
                os.getenv("RABBIT_URL", "amqp://rental:rental@localhost/"), timeout=2
            )
            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=16)
                queue = await channel.declare_queue(QUEUE, durable=True)
                await queue.consume(receive)
                await asyncio.Future()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("payment_consumer_reconnect")
            await asyncio.sleep(1)


@asynccontextmanager
async def lifespan(app):
    tasks = [asyncio.create_task(consume_loop()), asyncio.create_task(callback_loop())]
    yield
    for task in tasks:
        task.cancel()
    for task in tasks:
        with contextlib.suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="Payments mock", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/operations/{operation_id}")
def operation(operation_id: str, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    with state() as data:
        if data["offline"]:
            raise HTTPException(503, "SIMULATED_OUTAGE")
        value = data["operations"].get(operation_id)
        if not value:
            raise HTTPException(404, "OPERATION_NOT_FOUND")
        return deepcopy(value["result"])


class Balance(BaseModel):
    amount: int = Field(ge=0)


@app.put("/internal/balances/{user_id}")
def top_up(user_id: str, body: Balance, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    with state() as data:
        data.setdefault("balances", {})[user_id] = body.amount
    return {"balance": body.amount}


class Faults(BaseModel):
    offline: bool = False
    delay_ms: int = Field(default=0, ge=0, le=30000)


@app.put("/internal/faults")
def faults(body: Faults, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    with state() as data:
        data.update(body.model_dump())
    return body


@app.get("/internal/orders/{order_id}/operations")
def order_operations(order_id: str, x_service_token: str = Header(default="")):
    """Protected emulator inspection, not part of the public payment contract."""
    authorize(x_service_token)
    with state() as data:
        return [
            json.loads(entry["request"]) | entry["result"]
            for entry in data["operations"].values()
            if json.loads(entry["request"])["order_id"] == order_id
        ]
