"""Three hourly automatic retries per completed rental, followed by manual repayment."""

from datetime import timedelta

import pytest
from conftest import MemoryDeliveryJobs
from test_manual_debt_payment import closed_debt
from test_rental import active, age, deliver
from test_review_regressions import drain

from adjacent import app as provider
from adjacent.payments import execute
from rental.database import connect
from rental.service import Problem, RentalService, utcnow


async def due(service, order):
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE orders SET next_debt_retry_at=now()-interval '1 second' WHERE id=$1",
            order["id"],
        )
        await c.execute(
            "UPDATE charges SET next_retry_at=now()-interval '1 second' WHERE order_id=$1 AND status='failed'",
            order["id"],
        )


async def used(service, order):
    async with service.pool.acquire() as c:
        return await c.fetchval("SELECT debt_retry_count FROM orders WHERE id=$1", order["id"])


@pytest.mark.parametrize("period_result", ["refused", "callback_delayed", "unsent"])
async def test_top_up_before_return_charges_the_full_remaining_balance_once(system, period_result):
    service, jobs, _ = system
    order = await active(service, jobs)
    await age(service, order, 10)
    await jobs.tick()
    assert [cmd["amount"] for cmd in await deliver(service, jobs)] == [10]

    with provider.state() as data:
        data["balances"]["alice"] = 0
    await age(service, order, 20)
    await jobs.billing_tick()
    if period_result != "unsent":
        await jobs.dispatch_tick()
        refusal = execute(jobs.messages.pop())
        assert refusal["reason"] == "INSUFFICIENT_FUNDS"
        if period_result == "refused":
            await service.payment_result(refusal)

    with provider.state() as data:
        data["balances"]["alice"] = 20
    returned_at = utcnow()
    await service.pool.execute(
        "UPDATE orders SET started_at=$2 WHERE id=$1",
        order["id"],
        returned_at - timedelta(seconds=30),
    )
    await service.returned("station", order["powerbank_id"], returned_at, order["id"])
    await service.returned("station", order["powerbank_id"], returned_at, order["id"])
    if period_result == "callback_delayed":
        await jobs.dispatch_tick()
        assert jobs.messages == []
        await service.payment_result(refusal)

    await jobs.dispatch_tick()
    debits = await deliver(service, jobs)
    assert [(cmd["command"], cmd["amount"]) for cmd in debits] == [("charge_payment", 20)]
    await drain(service, jobs)
    info = await service.info("alice", order["id"])
    assert info["paid_amount"] == info["total_amount"] == 30
    assert info["debt"] == 0 and info["payment_status"] == "settled"
    assert await used(service, order) == 0


@pytest.mark.parametrize("bought_out", [False, True], ids=["returned", "bought_out"])
async def test_three_hourly_retries_then_manual_payment_and_new_offer(
    system, postgres_url, bought_out
):
    service, jobs, world = system
    if bought_out:
        world.config["max_debt_R"] = 10
        order = await active(service, jobs)
        with provider.state() as data:
            data["balances"]["alice"] = 0
        await age(service, order, 10)
        await drain(service, jobs)
        assert (await service.info("alice", order["id"]))["status"] == "bought_out"
    else:
        order = await closed_debt(system, "alice", 10)
    world.config["max_debt_for_new_order"] = 10
    service.sources._config_at = float("-inf")
    with pytest.raises(Problem) as error:
        await service.create_offer("alice", "station", "blocked")
    assert error.value.code == "DEBT_LIMIT_REACHED"
    async with service.pool.acquire() as c:
        first = await c.fetchrow("SELECT * FROM charges WHERE kind='final'")
        assert first["attempts"] == 1
        assert 3595 < (first["next_retry_at"] - utcnow()).total_seconds() <= 3600
    for _ in range(5):
        await jobs.tick()
    assert jobs.messages == [] and await used(service, order) == 0
    for retry in range(1, 4):
        await due(service, order)
        await jobs.tick()
        assert len(jobs.messages) == 1
        command = jobs.messages[0]
        assert command["operation_id"] == f"{first['id']}:{retry + 1}"
        await deliver(service, jobs)
        await service.payment_result(execute(command))  # A repeated result cannot spend a slot.
        assert await used(service, order) == retry
        async with service.pool.acquire() as c:
            row = await c.fetchrow("SELECT * FROM orders WHERE id=$1", order["id"])
            if retry < 3:
                assert 3595 < (row["next_debt_retry_at"] - utcnow()).total_seconds() <= 3600
            else:
                assert row["next_debt_retry_at"] is None
    assert (await service.info("alice", order["id"]))["payment_status"] == "awaiting_manual_payment"
    pool = await connect(postgres_url)
    try:
        restarted = RentalService(pool, service.sources)
        other_jobs = MemoryDeliveryJobs(restarted)
        last_update = await pool.fetchval("SELECT updated_at FROM orders WHERE id=$1", order["id"])
        for _ in range(8):
            await other_jobs.tick()
        assert (
            await pool.fetchval("SELECT updated_at FROM orders WHERE id=$1", order["id"])
            == last_update
        )
        assert other_jobs.messages == [] and await used(restarted, order) == 3
        with provider.state() as data:
            data["balances"]["alice"] = 100
        await restarted.pay_debt("alice", "pay-remaining-debt")
        assert (await restarted.info("alice", order["id"]))["payment_status"] == "pending"
        await drain(restarted, other_jobs)
        assert (await restarted.info("alice", order["id"]))["payment_status"] == "settled"
        assert await restarted.debt("alice") == 0 and await used(restarted, order) == 3
        await restarted.create_offer("alice", "station", "allowed-after-repayment")
    finally:
        await pool.close()


async def test_interval_and_limit_are_configurable(system):
    service, jobs, world = system
    world.config.update(closed_debt_retry_interval=7200, closed_debt_retry_limit=1)
    order = await closed_debt(system, "alice", 10)
    async with service.pool.acquire() as c:
        retry_at = await c.fetchval("SELECT next_retry_at FROM charges WHERE kind='final'")
        assert 7195 < (retry_at - utcnow()).total_seconds() <= 7200
    await due(service, order)
    await jobs.tick()
    await deliver(service, jobs)
    assert await used(service, order) == 1
    for _ in range(4):
        await jobs.tick()
    assert jobs.messages == []
    assert (await service.info("alice", order["id"]))["payment_status"] == "awaiting_manual_payment"


async def test_outage_and_unknown_result_do_not_spend_retry_budget(system):
    service, jobs, world = system
    order = await closed_debt(system, "alice", 10)
    await due(service, order)
    async with service.pool.acquire() as c:
        await c.execute("UPDATE payment_delivery_control SET paused_until=now()+interval '1 hour'")
    for _ in range(5):
        await jobs.tick()
    assert jobs.messages == [] and await used(service, order) == 0
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE payment_delivery_control SET paused_until=now()-interval '1 second'"
        )
    await jobs.payments_tick()
    command = jobs.messages.pop()
    for _ in range(5):
        await jobs.payments_tick()
    assert jobs.messages == [] and await used(service, order) == 0
    result = execute(command)
    world.operations[command["operation_id"]] = result
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE charges SET published_at=now()-interval '2 minutes',next_check_at=NULL WHERE kind='final'"
        )
        await c.execute("UPDATE payment_delivery_control SET recovering_until=NULL,requests=0")
    await jobs.reconcile_tick()
    assert await used(service, order) == 1
    await service.payment_result(result)
    assert await used(service, order) == 1


async def test_technical_refusal_does_not_consume_a_money_retry(system):
    service, jobs, _ = system
    order = await closed_debt(system, "alice", 10)
    await due(service, order)
    await jobs.tick()
    command = jobs.messages.pop()
    await service.payment_result(
        {
            "operation_id": command["operation_id"],
            "status": "failed",
            "reason": "PAYMENT_PROVIDER_UNAVAILABLE",
        }
    )
    assert await used(service, order) == 0
    await jobs.tick()
    assert jobs.messages == []
    await due(service, order)
    await jobs.tick()
    await deliver(service, jobs)
    assert await used(service, order) == 1


async def test_manual_refusal_does_not_reset_or_consume_automatic_budget(system):
    service, jobs, _ = system
    order = await closed_debt(system, "alice", 10)
    await service.pay_debt("alice", "manual-before-schedule")
    await jobs.tick()
    await deliver(service, jobs)
    assert await used(service, order) == 0
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE orders SET debt_retry_count=3,next_debt_retry_at=NULL WHERE id=$1", order["id"]
        )
    await service.pay_debt("alice", "manual-after-limit")
    await jobs.tick()
    await deliver(service, jobs)
    assert await used(service, order) == 3
    assert (await service.info("alice", order["id"]))["payment_status"] == "awaiting_manual_payment"


async def test_retries_are_separate_for_each_order_and_do_not_release_deposit_early(system):
    service, jobs, _ = system
    first = await closed_debt(system, "alice", 10)
    second = await closed_debt(system, "alice", 20)
    await due(service, first)
    await jobs.tick()
    await deliver(service, jobs)
    assert await used(service, first) == 1 and await used(service, second) == 0
    assert await service.debt("alice") == 30
    async with service.pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM charges WHERE kind='refund'") == 0


async def test_a_retry_of_an_active_rental_does_not_count_after_the_return(system):
    from test_billing_debt_order import make_billing_due, refused_payment

    service, jobs, order, _ = await refused_payment(system, 1800)
    await make_billing_due(service)
    await jobs.tick()
    command = jobs.messages.pop()
    await service.returned("return-station", order["powerbank_id"], utcnow(), order["id"])
    await service.payment_result(execute(command))
    assert await used(service, order) == 0
    assert (await service.info("alice", order["id"]))["status"] == "closed"
    await jobs.dispatch_tick()
    (final,) = await deliver(service, jobs)
    assert final["command"] == "charge_payment"
    assert await used(service, order) == 0
    for retry in range(1, 4):
        next_retry = await service.pool.fetchval(
            "SELECT next_debt_retry_at FROM orders WHERE id=$1", order["id"]
        )
        assert 3595 < (next_retry - utcnow()).total_seconds() <= 3600
        await jobs.tick()
        assert jobs.messages == []
        await due(service, order)
        await jobs.tick()
        (repeated,) = await deliver(service, jobs)
        assert repeated["amount"] == final["amount"]
        assert await used(service, order) == retry
    assert (await service.info("alice", order["id"]))["payment_status"] == "awaiting_manual_payment"
