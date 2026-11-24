"""A billing slot, then a payment outcome or its timeout, decide the buyout."""

from datetime import timedelta

import pytest
from test_manual_debt_payment import closed_debt
from test_rental import accepted, active, age, deliver
from test_review_regressions import drain

from adjacent import app as provider
from adjacent.payments import execute
from rental.service import utcnow


async def expire_wait(service, order):
    await service.pool.execute(
        "UPDATE orders SET buyout_at=clock_timestamp()-interval '1 second' WHERE id=$1",
        order["id"],
    )


async def test_no_buyout_before_first_billing_slot(system):
    service, jobs, world = system
    world.config.update(max_debt_R=100, billing_period=1800)
    order = await active(service, jobs)
    await service.pool.execute(
        """UPDATE orders SET started_at=now()-interval '29 minutes',
           next_charge_at=now()+interval '1 minute' WHERE id=$1""",
        order["id"],
    )
    await jobs.tick()
    info = await service.info("alice", order["id"])
    assert info["debt"] > 100
    assert info["status"] == "active" and info["buyout_at"] is None
    assert not jobs.messages
    returned = await service.returned("station", order["powerbank_id"], utcnow(), order["id"])
    assert returned["status"] == "closed"


async def test_debt_crossing_threshold_after_billing_slot_waits_for_next_slot(system):
    service, jobs, world = system
    world.config.update(max_debt_R=100, billing_period=1800)
    order = await active(service, jobs)
    with provider.state() as data:
        data["balances"]["alice"] = 0
    # Scheduler wakes up 10 s late: 95 kopecks at the slot, 105 now.
    await service.pool.execute(
        """UPDATE orders SET started_at=now()-interval '105 seconds',
           next_charge_at=now()-interval '10 seconds' WHERE id=$1""",
        order["id"],
    )
    await jobs.tick()
    commands = await deliver(service, jobs)
    assert commands[0]["amount"] == 95
    await jobs.tick()
    info = await service.info("alice", order["id"])
    assert info["debt"] >= 105 and info["status"] == "active" and info["buyout_at"] is None


async def test_success_at_threshold_keeps_rental_active(system):
    service, jobs, world = system
    world.config["max_debt_R"] = 100
    order = await active(service, jobs)
    for seconds in (100, 250):
        await age(service, order, seconds)
        await jobs.tick()
        waiting = await service.info("alice", order["id"])
        assert waiting["status"] == "active" and waiting["buyout_at"]
        await deliver(service, jobs)
        info = await service.info("alice", order["id"])
        assert info["status"] == "active" and info["buyout_at"] is None
        assert info["paid_amount"] == seconds and info["debt"] == 0


async def test_buyout_preserves_both_orders_balances_on_refusal(system):
    service, jobs, world = system
    world.config["max_debt_R"] = 100
    old = await closed_debt(system, "alice", 200)
    order = await active(service, jobs)
    await age(service, order, 20)
    await jobs.tick()
    await deliver(service, jobs)
    assert (await service.info("alice", order["id"]))["status"] == "active"
    assert await service.debt("alice") == 220
    # Retry the previous 20 first. Its refusal leaves the slot's 100 unpaid.
    await age(service, order, 100)
    await service.pool.execute(
        "UPDATE charges SET next_retry_at=now() WHERE order_id=$1", order["id"]
    )
    await jobs.tick()
    assert (await service.info("alice", order["id"]))["status"] == "active"
    commands = await deliver(service, jobs)
    assert commands[0]["amount"] == 20 and commands[0]["operation_id"].endswith(":2")
    sold = await service.info("alice", order["id"])
    assert sold["status"] == "bought_out"
    assert sold["paid_amount"] == 0
    assert sold["debt"] == sold["total_amount"] == 100
    assert (await service.info("alice", old["id"]))["debt"] == 200
    assert await service.debt("alice") == 300
    assert (
        await service.pool.fetchval("SELECT total_amount FROM debts WHERE user_id='alice'") == 300
    )
    with provider.state() as data:
        data["balances"]["alice"] = 300
    await service.pay_debt("alice", "pay-both")
    await drain(service, jobs)
    assert (await service.info("alice", order["id"]))["paid_amount"] == 100
    assert (await service.info("alice", old["id"]))["paid_amount"] == 200
    assert await service.debt("alice") == 0


async def test_payments_down_from_issuance_through_timeout(system):
    service, jobs, world = system
    world.config.update(max_debt_R=100, retry_interval=7, reserve_wait=1)
    world.offline.add("payments")
    order = await accepted(service)
    await jobs.dispatch_tick()  # Reserve sent, no consumer or callback.
    await service.pool.execute(
        "UPDATE orders SET created_at=now()-interval '2 seconds' WHERE id=$1", order["id"]
    )
    await jobs.issue_tick()
    order = await service.info("alice", order["id"])
    assert order["status"] == "active" and order["buyout_at"] is None
    await age(service, order, 120)
    before = utcnow()
    await jobs.tick()
    waiting = await service.info("alice", order["id"])
    assert waiting["status"] == "active" and waiting["debt"] == 120
    assert before + timedelta(seconds=7) <= waiting["buyout_at"] <= utcnow() + timedelta(seconds=7)
    await service.pool.execute(
        "UPDATE charges SET published_at=now()-interval '1 minute' WHERE kind='hold'"
    )
    await jobs.tick()  # Status query also fails. The timeout stays fixed.
    assert (await service.info("alice", order["id"]))["buyout_at"] == waiting["buyout_at"]
    await expire_wait(service, order)
    await jobs.tick()
    sold = await service.info("alice", order["id"])
    assert sold["status"] == "bought_out" and sold["next_charge_at"] is None
    assert sold["paid_amount"] == 0
    assert sold["debt"] == sold["total_amount"] == await service.debt("alice") == 120
    assert (
        await service.pool.fetchval(
            "SELECT status FROM powerbanks WHERE id=$1", order["powerbank_id"]
        )
        == "sold"
    )
    assert (
        await service.pool.fetchval(
            "SELECT status FROM charges WHERE order_id=$1 AND kind='final'", order["id"]
        )
        == "pending"
    )
    operations = (await service.pay_debt("alice", "manual"))["operations"]
    assert len(operations) == 1 and operations[0]["amount"] == 120
    await jobs.tick()
    assert [m["command"] for m in jobs.messages] == ["reserve_deposit"]
    world.offline.remove("payments")
    await drain(service, jobs)
    final = await service.info("alice", order["id"])
    assert final["status"] == "bought_out" and final["payment_status"] == "settled"
    assert final["paid_amount"] == final["total_amount"] == 120 and final["debt"] == 0


@pytest.mark.parametrize("scheduler_first", [True, False])
async def test_late_success_reduces_buyout_debt_once(system, scheduler_first):
    service, jobs, world = system
    world.config["max_debt_R"] = 100
    order = await active(service, jobs)
    with provider.state() as data:
        data["balances"]["alice"] = 1000
    await age(service, order, 50)
    await jobs.tick()
    await deliver(service, jobs)
    await age(service, order, 150)
    await jobs.tick()
    result = execute(jobs.messages.pop())
    await expire_wait(service, order)
    if scheduler_first:
        await jobs.billing_tick()
    await service.payment_result(result)
    await service.payment_result(result)
    await drain(service, jobs)
    info = await service.info("alice", order["id"])
    assert info["status"] == "bought_out" and info["debt"] == 0
    assert info["paid_amount"] == info["total_amount"] == 150
    assert info["payment_status"] == "settled"
    with provider.state() as data:
        assert data["balances"]["alice"] == 850
    assert (
        await service.pool.fetchval(
            "SELECT count(*) FROM charges WHERE order_id=$1 AND kind='compensation' AND status='succeeded'",
            order["id"],
        )
        == 0
    )


async def test_existing_writeoff_is_preserved_after_upgrade(system):
    service, jobs, world = system
    world.config["max_debt_R"] = 100
    order = await active(service, jobs)
    await age(service, order, 100)
    await jobs.tick()
    late_success = execute(jobs.messages.pop())
    await expire_wait(service, order)
    await jobs.billing_tick()
    # Previous releases stored the waiver and marked the dispatched debit for reconciliation.
    async with service.pool.acquire() as c, c.transaction():
        await c.execute(
            "UPDATE orders SET waived_amount=total_amount,next_debt_retry_at=NULL WHERE id=$1",
            order["id"],
        )
        await c.execute(
            "UPDATE charges SET status='waived_pending' WHERE order_id=$1 AND kind='final'",
            order["id"],
        )
        await service.update_debt(c, "alice")
    assert await service.debt("alice") == 0
    assert (await service.pay_debt("alice", "pay"))["operations"] == []
    await service.payment_result(late_success)
    await drain(service, jobs)
    info = await service.info("alice", order["id"])
    assert info["payment_status"] == "settled" and info["waived_amount"] == 100
    assert info["paid_amount"] == info["debt"] == 0


async def test_physical_return_while_waiting_for_payment(system):
    service, jobs, world = system
    world.config["max_debt_R"] = 100
    order = await active(service, jobs)
    await age(service, order, 100)
    await jobs.tick()
    info = await service.info("alice", order["id"])
    assert info["buyout_at"] > utcnow()
    returned = await service.returned("station", order["powerbank_id"], utcnow(), order["id"])
    assert returned["status"] == "closed"
    await deliver(service, jobs)
    await drain(service, jobs)
    final = await service.info("alice", order["id"])
    assert final["paid_amount"] == 100 and final["waived_amount"] == final["debt"] == 0
