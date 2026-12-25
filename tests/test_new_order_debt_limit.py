"""Admission debt limit is configurable and independent of the per-rental buyout R."""

from uuid import UUID

import pytest
from test_manual_debt_payment import closed_debt
from test_rental import deliver

from adjacent import app as provider
from rental.service import Problem
from rental.sources import SourceUnavailable


@pytest.mark.parametrize("amount,blocked", [(999, False), (1000, True), (1001, True)])
async def test_debt_boundary_uses_actual_user_debt_and_not_buyout_R(system, amount, blocked):
    service, jobs, world = system
    await closed_debt(system, "alice", amount)
    world.config["max_debt_for_new_order"] = 1000
    world.config["max_debt_R"] = 1  # A separate per-rental limit, must not block a new order.
    service.sources._config_at = float("-inf")
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE debts SET total_amount=0"
        )  # A stale summary must not bypass the limit.
    if blocked:
        with pytest.raises(Problem) as error:
            await service.create_offer("alice", "station", "new-offer")
        assert error.value.status == 402 and error.value.code == "DEBT_LIMIT_REACHED"
    else:
        offer = await service.create_offer("alice", "station", "new-offer")
        order = await service.start("alice", UUID(offer["id"]))
        assert order["status"] == "starting" and order["buyout_limit"] == 1


async def test_new_order_rechecks_changed_limit_for_an_existing_offer(system):
    service, _, world = system
    await closed_debt(system, "alice", 10)
    offer = await service.create_offer("alice", "station", "before-limit-change")
    world.config["max_debt_for_new_order"] = 10
    service.sources._config_at = float("-inf")
    with pytest.raises(Problem) as error:
        await service.start("alice", UUID(offer["id"]))
    assert error.value.code == "DEBT_LIMIT_REACHED"


async def test_limit_is_checked_again_before_physical_issuance(system):
    service, jobs, world = system
    await closed_debt(system, "alice", 10)
    offer = await service.create_offer("alice", "station", "second-order")
    order = await service.start("alice", UUID(offer["id"]))
    await jobs.dispatch_tick()
    await deliver(service, jobs)  # Deposit accepted, but PB has not been ejected yet.
    banks_before = len(world.banks)
    world.config["max_debt_for_new_order"] = 10
    service.sources._config_at = float("-inf")
    await jobs.issue_tick()
    assert len(world.banks) == banks_before
    assert (await service.info("alice", order["id"]))["status"] == "failed"


async def test_repaying_debt_allows_a_new_order_again(system):
    service, jobs, world = system
    await closed_debt(system, "alice", 10)
    world.config["max_debt_for_new_order"] = 10
    service.sources._config_at = float("-inf")
    with provider.state() as data:
        data["balances"]["alice"] = 100
    await service.pay_debt("alice", "repay")
    await jobs.dispatch_tick()
    await deliver(service, jobs)
    assert await service.debt("alice") == 0
    offer = await service.create_offer("alice", "station", "after-repayment")
    assert (await service.start("alice", UUID(offer["id"])))["status"] == "starting"


@pytest.mark.parametrize(
    ("late_decline", "station_received"), [(False, True), (True, True), (True, False)]
)
async def test_recover_real_station_issue_after_lost_response(
    system, monkeypatch, late_decline, station_received
):
    service, jobs, world = system
    await closed_debt(system, "alice", 10)
    offer = await service.create_offer("alice", "station", "lost-issuance-response")
    order = await service.start("alice", UUID(offer["id"]))
    await jobs.dispatch_tick()
    if late_decline:
        hold = jobs.messages.pop()
        await service.pool.execute(
            "UPDATE orders SET created_at=now()-interval '1 minute' WHERE id=$1", order["id"]
        )
    else:
        await deliver(service, jobs)

    original = service.sources.request
    calls = []

    async def lose_response(service_name, method, path, **kwargs):
        if service_name == "stations":
            calls.append((method, path))
            if method == "POST":
                if station_received:
                    await original(service_name, method, path, **kwargs)
                raise SourceUnavailable("stations")
        return await original(service_name, method, path, **kwargs)

    monkeypatch.setattr(service.sources, "request", lose_response)
    await jobs.issue_tick()
    assert calls == [("POST", "/eject-powerbank")]
    if late_decline:
        await service.payment_result(
            {
                "operation_id": hold["operation_id"],
                "status": "failed",
                "reason": "INSUFFICIENT_FUNDS",
            }
        )
    world.config["max_debt_for_new_order"] = 10
    service.sources._config_at = float("-inf")
    await service.pool.execute("UPDATE orders SET issue_check_at=now() WHERE id=$1", order["id"])
    await jobs.issue_tick()
    assert calls == [("POST", "/eject-powerbank"), ("GET", f"/ejections/{order['id']}")]
    info = await service.info("alice", order["id"])
    if station_received:
        assert info["status"] == "active"
        assert info["powerbank_id"] == world.operations[str(order["id"])]["powerbank_id"]
    else:
        assert str(order["id"]) not in world.operations
        assert info["status"] == "failed" and info["powerbank_id"] is None


async def test_legacy_starting_order_waits_for_deposit_after_station_reports_no_ejection(system):
    from test_rental import accepted

    service, jobs, world = system
    world.config["reserve_wait"] = 600
    order = await accepted(service)
    # Migration 007 marks old starting orders for a one-time station lookup.
    await service.pool.execute("UPDATE orders SET issue_check_at=now() WHERE id=$1", order["id"])
    await jobs.issue_tick()
    assert not world.operations
    assert (
        await service.pool.fetchval("SELECT status FROM orders WHERE id=$1", order["id"])
        == "starting"
    )
    await jobs.dispatch_tick()
    await deliver(service, jobs)
    await jobs.issue_tick()
    assert (await service.info("alice", order["id"]))["status"] == "active"
