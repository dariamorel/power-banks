"""Active-rental debt retries follow billing_period, independently of network recovery."""

from datetime import timedelta
from uuid import UUID

import pytest
from test_rental import active, age, deliver

from adjacent import app as provider
from rental.service import utcnow


async def refused_payment(system, billing_period):
    service, jobs, world = system
    world.config["billing_period"] = billing_period
    world.config["retry_interval"] = 1  # Must not be used for an active funds refusal.
    order = await active(service, jobs)
    with provider.state() as data:
        data["balances"]["alice"] = 0
    await age(service, order, 10)
    await jobs.tick()
    commands = await deliver(service, jobs)
    command = next(c for c in commands if c["command"] == "charge_payment")
    return service, jobs, order, command


async def make_billing_due(service):
    async with service.pool.acquire() as connection:
        await connection.execute("UPDATE orders SET next_charge_at=now()-interval '1 second'")
        await connection.execute("UPDATE charges SET next_retry_at=now()-interval '1 second'")


@pytest.mark.parametrize("billing_period", [1800, 90])
async def test_no_early_funds_retry_then_old_debt_before_new_accrual(system, billing_period):
    service, jobs, order, command = await refused_payment(system, billing_period)
    charge_id = UUID(command["operation_id"].split(":")[0])
    async with service.pool.acquire() as connection:
        charge = await connection.fetchrow("SELECT * FROM charges WHERE id=$1", charge_id)
        due = await connection.fetchval(
            "SELECT next_charge_at FROM orders WHERE id=$1", order["id"]
        )
        assert charge["next_retry_at"] == due
        assert billing_period - 2 < (due - utcnow()).total_seconds() <= billing_period
        # Even a legacy early retry timestamp cannot bypass the billing slot.
        await connection.execute(
            "UPDATE charges SET next_retry_at=now()-interval '1 second' WHERE id=$1", charge_id
        )
        await connection.execute(
            "UPDATE orders SET started_at=started_at-interval '10 seconds' WHERE id=$1", order["id"]
        )
    for _ in range(4):
        await jobs.tick()
    assert jobs.messages == []
    assert (await service.info("alice", order["id"]))["debt"] >= 20
    async with service.pool.acquire() as connection:
        assert await connection.fetchval("SELECT attempts FROM charges WHERE id=$1", charge_id) == 1

    # At the next billing slot, the only outgoing debit is the old operation.
    await make_billing_due(service)
    with provider.state() as data:
        data["balances"]["alice"] = 10000
    await jobs.tick()
    assert len(jobs.messages) == 1
    retry = jobs.messages[0]
    assert retry["operation_id"] == f"{charge_id}:2"
    assert retry["amount"] == command["amount"]
    await jobs.tick()  # No result yet: do not send the new period's debit.
    assert jobs.messages == [retry]
    async with service.pool.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM charges WHERE kind='final'") == 1
    await deliver(service, jobs)

    # Only after success does the scheduler bill the newly accumulated difference.
    await jobs.tick()
    assert len(jobs.messages) == 1
    new_debit = jobs.messages[0]
    assert new_debit["operation_id"].split(":")[0] != str(charge_id)
    assert new_debit["amount"] >= 10
    await deliver(service, jobs)
    info = await service.info("alice", order["id"])
    assert info["paid_amount"] == command["amount"] + new_debit["amount"]
    assert info["debt"] == 0


async def test_another_funds_refusal_waits_for_another_billing_slot(system):
    service, jobs, order, command = await refused_payment(system, 1800)
    charge_id = UUID(command["operation_id"].split(":")[0])
    await make_billing_due(service)
    await jobs.tick()
    assert jobs.messages[0]["operation_id"] == f"{charge_id}:2"
    await deliver(service, jobs)  # No funds again.
    async with service.pool.acquire() as connection:
        charge = await connection.fetchrow("SELECT * FROM charges WHERE id=$1", charge_id)
        due = await connection.fetchval(
            "SELECT next_charge_at FROM orders WHERE id=$1", order["id"]
        )
        assert charge["next_retry_at"] == due
        assert utcnow() + timedelta(seconds=1798) < due
    for _ in range(4):
        await jobs.tick()
    assert jobs.messages == []
    async with service.pool.acquire() as connection:
        assert await connection.fetchval("SELECT attempts FROM charges WHERE id=$1", charge_id) == 2
        assert await connection.fetchval("SELECT count(*) FROM charges WHERE kind='final'") == 1
    assert (await service.info("alice", order["id"]))["debt"] >= command["amount"]


async def test_failed_head_of_debt_queue_blocks_later_debits_until_next_slot(system):
    service, jobs, order, command = await refused_payment(system, 1800)
    await age(service, order, 20)
    async with service.pool.acquire() as connection, connection.transaction():
        old = await service.charge(connection, order, "final", 7, "previous-period")
        await connection.execute(
            """UPDATE charges SET status='failed',failure_category='insufficient_funds',
            failure_reason='INSUFFICIENT_FUNDS',next_retry_at=now()-interval '1 second'
            WHERE id=$1""",
            old["id"],
        )
    await make_billing_due(service)
    await jobs.tick()
    assert len(jobs.messages) == 1
    assert jobs.messages[0]["operation_id"].split(":")[0] == command["operation_id"].split(":")[0]
    await deliver(service, jobs)  # The first debt fails again.
    for _ in range(3):
        await jobs.tick()
    assert jobs.messages == []  # The second debt cannot bypass the failed head.
    with provider.state() as data:
        data["balances"]["alice"] = 10000
    await make_billing_due(service)
    await jobs.tick()
    await deliver(service, jobs)  # Oldest debt is paid.
    await jobs.tick()
    assert jobs.messages[0]["operation_id"] == f"{old['id']}:2"
    await deliver(service, jobs)  # Next old debt is paid.
    await jobs.tick()
    assert len(jobs.messages) == 1  # Only now the remaining new accrual is charged.
    assert jobs.messages[0]["amount"] == 3
    await deliver(service, jobs)
    assert (await service.info("alice", order["id"]))["paid_amount"] == 20
