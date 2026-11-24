"""R limits unpaid debt for one rental; successful payments postpone buyout."""

from datetime import datetime, timedelta, timezone
from uuid import UUID

import pytest
from test_manual_debt_payment import closed_debt
from test_rental import active, deliver
from test_review_regressions import drain

from adjacent import app as provider
from adjacent import payments
from adjacent.payments import execute
from rental import jobs as jobs_module
from rental import service as service_module
from rental.domain import accrued, debt_limit_at


def freeze(monkeypatch):
    now = service_module.utcnow()
    monkeypatch.setattr(service_module, "utcnow", lambda: now)
    monkeypatch.setattr(jobs_module, "utcnow", lambda: now)
    monkeypatch.setattr(payments, "payment_time", lambda: now)
    return now


async def elapsed(service, order, now, seconds):
    async with service.pool.acquire() as c, c.transaction():
        # Shift historical events with the start, preserving their original rental age.
        start = now - timedelta(seconds=seconds)
        old = await c.fetchval("SELECT started_at FROM orders WHERE id=$1", order["id"])
        await c.execute(
            """UPDATE charges SET processed_at=processed_at+$2::interval,
               dispatch_started_at=dispatch_started_at+$2::interval WHERE order_id=$1""",
            order["id"],
            start - old,
        )
        await c.execute(
            "UPDATE orders SET started_at=$2,next_charge_at=$3,buyout_at=buyout_at+$4::interval WHERE id=$1",
            order["id"],
            now - timedelta(seconds=seconds),
            now - timedelta(seconds=1),
            start - old,
        )


@pytest.mark.parametrize("hourly,paid,limit", [(3600, 0, 5), (1, 0, 5), (10000, 250000, 300000)])
def test_deadline_is_first_instant_rounded_debt_reaches_R(hourly, paid, limit):
    order = {
        "status": "active",
        "started_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "finished_at": None,
        "price_per_hour": hourly,
        "free_period_min": 5,
        "buyout_limit": limit,
    }
    deadline = debt_limit_at(order, paid)
    assert accrued(order, deadline - timedelta(microseconds=1), paid) - paid == limit - 1
    assert accrued(order, deadline, paid) - paid == limit


async def test_3000_accrued_2500_paid_500_debt_does_not_buy_out(system, monkeypatch):
    service, jobs, _ = system
    order = await active(service, jobs)
    now = freeze(monkeypatch)
    await elapsed(service, order, now, 250000)
    await jobs.tick()
    await deliver(service, jobs)
    await elapsed(service, order, now, 300000)
    await jobs.tick()
    info = await service.info("alice", order["id"])
    assert info["status"] == "active"
    assert info["accrued_amount"] == 300000
    assert info["paid_amount"] == 250000
    assert info["debt"] == 50000
    assert info["buyout_at"] > now
    await deliver(service, jobs)
    assert (await service.info("alice", order["id"]))["status"] == "active"


async def test_repeated_successful_payments_allow_total_cost_above_R(system, monkeypatch):
    service, jobs, world = system
    world.config["max_debt_R"] = 1000
    order = await active(service, jobs)
    now = freeze(monkeypatch)
    for seconds in (900, 1200, 1800, 2500):
        await elapsed(service, order, now, seconds)
        await jobs.tick()
        await deliver(service, jobs)
        info = await service.info("alice", order["id"])
        assert info["status"] == "active"
        assert info["paid_amount"] == info["accrued_amount"] == seconds
        assert info["debt"] == 0
        assert info["buyout_at"] > now


async def test_buyout_when_only_unpaid_debt_reaches_R_then_debt_can_be_paid(system, monkeypatch):
    service, jobs, world = system
    world.config["max_debt_R"] = 1000
    order = await active(service, jobs)
    now = freeze(monkeypatch)
    await elapsed(service, order, now, 800)
    await jobs.tick()
    await deliver(service, jobs)
    with provider.state() as data:
        data["balances"]["alice"] = 0
    await elapsed(service, order, now, 1200)
    await jobs.tick()
    await deliver(service, jobs)
    await elapsed(service, order, now, 1900)
    await jobs.tick()
    info = await service.info("alice", order["id"])
    assert info["status"] == "bought_out"
    assert info["paid_amount"] == 800
    assert info["total_amount"] == info["accrued_amount"] == 1800
    assert info["debt"] == 1000
    assert info["finished_at"] == info["buyout_at"] <= now
    with provider.state() as data:
        data["balances"]["alice"] = 2000
    await service.pay_debt("alice", "pay-after-buyout")
    await drain(service, jobs)
    final = await service.info("alice", order["id"])
    assert final["status"] == "bought_out"
    assert final["accrued_amount"] == final["paid_amount"] == 1800
    assert final["debt"] == 0


async def test_old_orders_debt_does_not_buy_out_current_powerbank(system, monkeypatch):
    service, jobs, world = system
    await closed_debt(system, "alice", 200)
    world.config["max_debt_R"] = 100
    service.sources._config_at = float("-inf")
    order = await active(service, jobs)
    now = freeze(monkeypatch)
    await elapsed(service, order, now, 20)
    await jobs.tick()
    await deliver(service, jobs)
    info = await service.info("alice", order["id"])
    assert info["status"] == "active" and info["debt"] == 20
    assert await service.debt("alice") == 220


async def test_return_after_total_cost_exceeds_R_still_closes_normally(system, monkeypatch):
    service, jobs, world = system
    world.config["max_debt_R"] = 1000
    order = await active(service, jobs)
    now = freeze(monkeypatch)
    await elapsed(service, order, now, 900)
    await jobs.tick()
    await deliver(service, jobs)
    await elapsed(service, order, now, 1500)
    returned = await service.returned("return-station", order["powerbank_id"], now, order["id"])
    assert returned["status"] == "closed"
    await drain(service, jobs)
    final = await service.info("alice", order["id"])
    assert final["status"] == "closed" and final["bought_out"] is False
    assert final["total_amount"] == final["paid_amount"] == 1500
    assert final["debt"] == 0


@pytest.mark.parametrize("scheduler_first", [False, True])
async def test_delayed_payment_result_reduces_debt_without_reopening_buyout(
    system, monkeypatch, scheduler_first
):
    service, jobs, world = system
    world.config["max_debt_R"] = 1000
    order = await active(service, jobs)
    now = freeze(monkeypatch)
    await elapsed(service, order, now, 900)
    await jobs.tick()
    command = jobs.messages.pop()
    await elapsed(service, order, now, 1200)
    if scheduler_first:
        await jobs.billing_tick()
    result = execute(command)
    await service.payment_result(result)
    await service.payment_result(result)
    await jobs.tick()
    info = await service.info("alice", order["id"])
    assert info["status"] == "bought_out" and info["paid_amount"] == 900
    assert info["accrued_amount"] == info["total_amount"] == 1000 and info["debt"] == 100
    async with service.pool.acquire() as c:
        assert (
            await c.fetchval(
                "SELECT attempts FROM charges WHERE id=$1",
                UUID(command["operation_id"].split(":")[0]),
            )
            == 1
        )


@pytest.mark.parametrize("early_payment", [True, False])
@pytest.mark.parametrize("physical_return", [True, False])
async def test_unknown_debit_resolved_by_execution_time(
    system, monkeypatch, early_payment, physical_return
):
    from rental.service import Problem

    service, jobs, world = system
    world.config["max_debt_R"] = 1000
    order = await active(service, jobs)
    now = service_module.utcnow()
    clock = [now]
    for module in (jobs_module, service_module):
        monkeypatch.setattr(module, "utcnow", lambda: clock[0])
    monkeypatch.setattr(payments, "payment_time", lambda: clock[0])
    await elapsed(service, order, now, 900)
    await jobs.tick()
    command = jobs.messages.pop()
    assert command["amount"] == 900
    if early_payment:
        execute(command)
    clock[0] += timedelta(seconds=300)
    # Receipt is missing. Scheduler must wait for the earlier attempted debit.
    await service.pool.execute(
        "UPDATE orders SET buyout_at=now(),next_charge_at=now() WHERE id=$1", order["id"]
    )
    await jobs.billing_tick()
    assert (await service.info("alice", order["id"]))["status"] == "active"
    if physical_return:
        with pytest.raises(Problem, match="RETURN_AWAITS_PAYMENT_RESULT"):
            await service.returned("station", order["powerbank_id"], clock[0], order["id"])
        assert (await service.info("alice", order["id"]))["status"] == "closed"
    result = execute(command)
    await service.payment_result(result)
    await service.payment_result(result)
    info = await service.info("alice", order["id"])
    assert info["paid_amount"] == 900
    if early_payment:
        assert info["status"] == ("closed" if physical_return else "active")
        assert info["debt"] == 300
    else:
        assert (
            info["status"] == "bought_out" and info["total_amount"] == 1000 and info["debt"] == 100
        )
    if physical_return:
        receipt = await service.returned("station", order["powerbank_id"], clock[0], order["id"])
        assert receipt["status"] == info["status"]
