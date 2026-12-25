"""User-triggered debt repayment: real PostgreSQL/payment ledger, Python-only transport."""

import asyncio
from datetime import timedelta
from uuid import UUID, uuid4

import httpx
from test_rental import deliver

from adjacent import app as provider
from adjacent.payments import execute
from rental.app import app
from rental.auth import issue
from rental.service import utcnow


async def closed_debt(system, user, amount, *, payment_result=True):
    service, jobs, _ = system
    with provider.state() as data:
        data.setdefault("balances", {})[user] = 0
    offer = await service.create_offer(user, "station", str(uuid4()))
    order = await service.start(user, UUID(offer["id"]))
    await jobs.tick()
    await deliver(service, jobs)
    await jobs.issue_tick()
    info = await service.info(user, order["id"])
    async with service.pool.acquire() as c:
        started = utcnow() - timedelta(seconds=amount)
        await c.execute("UPDATE orders SET started_at=$2 WHERE id=$1", order["id"], started)
    await service.returned(
        "return-station", info["powerbank_id"], started + timedelta(seconds=amount), info["id"]
    )
    await jobs.tick()
    if payment_result:
        await deliver(service, jobs)
    return order


def headers(user, key):
    return {
        "Authorization": "Bearer " + issue(user, "local-demo-auth-secret"),
        "Idempotency-Key": key,
    }


async def test_manual_pay_all_own_orders_is_idempotent_and_excludes_other_users(system):
    service, jobs, _ = system
    own = [await closed_debt(system, "alice", amount) for amount in (10, 20, 30)]
    await closed_debt(system, "bob", 40)
    with provider.state() as data:
        data["balances"]["alice"] = 1000
    app.state.service = service
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://backend"
    ) as client:
        responses = await asyncio.gather(
            *(
                client.post("/v1/me/debt/payments", headers=headers("alice", "button-click"))
                for _ in range(6)
            )
        )
        assert all(r.status_code == 202 for r in responses)
        result = responses[0].json()
        assert all(r.json() == result for r in responses)
        assert len(result["operations"]) == 3
        assert {op["order_id"] for op in result["operations"]} == {str(o["id"]) for o in own}
        assert all(
            op["status"] == "scheduled" and op["operation_id"].endswith(":2")
            for op in result["operations"]
        )
        # A second button click while payments are pending does not prepare another attempt.
        second = await client.post(
            "/v1/me/debt/payments", headers=headers("alice", "another-click")
        )
        assert second.json() == result
    await jobs.dispatch_tick()
    assert len(jobs.messages) == 3
    assert all(
        cmd["user_id"] == "alice" and cmd["command"] == "charge_payment" for cmd in jobs.messages
    )
    await deliver(service, jobs)
    await jobs.tick()
    await deliver(service, jobs)
    assert await service.debt("alice") == 0
    assert await service.debt("bob") == 40
    for order in own:
        assert (await service.info("alice", order["id"]))["payment_status"] == "settled"
    with provider.state() as data:
        assert data["balances"]["alice"] == 940
    async with service.pool.acquire() as c:
        assert (
            await c.fetchval("SELECT attempts FROM charges WHERE user_id='bob' AND kind='final'")
            == 1
        )


async def test_manual_pay_requires_auth_and_key_and_no_debt_creates_no_operations(system):
    service, jobs, _ = system
    app.state.service = service
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://backend"
    ) as client:
        assert (await client.post("/v1/me/debt/payments")).status_code == 401
        assert (
            await client.post("/v1/me/debt/payments", headers=headers("alice", ""))
        ).status_code == 400
        response = await client.post("/v1/me/debt/payments", headers=headers("alice", "empty"))
        assert response.status_code == 202 and response.json()["operations"] == []
    await jobs.dispatch_tick()
    assert jobs.messages == []


async def test_manual_pay_does_not_republish_unknown_outcome(system):
    service, jobs, world = system
    order = await closed_debt(system, "alice", 10, payment_result=False)
    command = jobs.messages.pop()
    with provider.state() as data:
        data["balances"]["alice"] = 100
    result = execute(command)  # Money moved, callback lost.
    world.operations[command["operation_id"]] = result
    reply = await service.pay_debt("alice", "manual")
    assert len(reply["operations"]) == 1
    assert reply["operations"][0]["status"] == "awaiting_result"
    assert reply["operations"][0]["operation_id"] == command["operation_id"]
    await jobs.dispatch_tick()
    assert jobs.messages == []
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE charges SET published_at=now()-interval '2 minutes' WHERE kind='final'"
        )
    await jobs.reconcile_tick()
    assert (await service.info("alice", order["id"]))["paid_amount"] == 10
    with provider.state() as data:
        assert data["balances"]["alice"] == 90


async def test_manual_pay_queues_during_global_pause_and_resumes_after_recovery(system):
    service, jobs, _ = system
    order = await closed_debt(system, "alice", 10)
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE payment_delivery_control SET paused_until=now()+interval '1 minute'"
        )
    reply = await service.pay_debt("alice", "manual")
    assert reply["operations"][0]["status"] == "scheduled"
    await jobs.payments_tick()
    assert jobs.messages == [] and await service.debt("alice") == 10
    with provider.state() as data:
        data["balances"]["alice"] = 100
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE payment_delivery_control SET paused_until=now()-interval '1 second'"
        )
    await jobs.payments_tick()
    await deliver(service, jobs)
    assert (await service.info("alice", order["id"]))["paid_amount"] == 10


async def test_manual_payment_leaves_unbilled_accrual_for_the_next_billing_period(system):
    service, jobs, _ = system
    from test_rental import active

    order = await active(service, jobs)
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE orders SET started_at=now()-interval '10 seconds' WHERE id=$1", order["id"]
        )
    reply = await service.pay_debt("alice", "manual")
    assert reply["operations"] == []
    await jobs.tick()
    assert not jobs.messages
    assert (await service.info("alice", order["id"]))["paid_amount"] == 0
    async with service.pool.acquire() as c:
        await c.execute("UPDATE orders SET next_charge_at=now() WHERE id=$1", order["id"])
    await jobs.tick()
    commands = await deliver(service, jobs)
    assert len(commands) == 1 and commands[0]["command"] == "charge_payment"
    assert (await service.info("alice", order["id"]))["paid_amount"] == 10


async def test_manual_payment_keeps_permanent_failure_for_attention(system):
    service, jobs, _ = system
    await closed_debt(system, "alice", 10, payment_result=False)
    command = jobs.messages.pop()
    await service.payment_result(
        {"operation_id": command["operation_id"], "status": "failed", "reason": "INVALID_REQUEST"}
    )
    reply = await service.pay_debt("alice", "manual")
    assert reply["operations"][0]["status"] == "requires_attention"
    assert reply["operations"][0]["operation_id"] == command["operation_id"]
    await jobs.dispatch_tick()
    assert jobs.messages == [] and await service.debt("alice") == 10
