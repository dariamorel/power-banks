"""Admission debt limit is configurable and independent of the per-rental buyout R."""

from uuid import UUID

import pytest
from test_manual_debt_payment import closed_debt
from test_rental import deliver

from adjacent import app as provider
from rental.service import Problem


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


async def test_changed_limit_does_not_cancel_already_issued_pb_after_lost_response(system):
    service, jobs, world = system
    await closed_debt(system, "alice", 10)
    offer = await service.create_offer("alice", "station", "lost-issuance-response")
    order = await service.start("alice", UUID(offer["id"]))
    await jobs.dispatch_tick()
    await deliver(service, jobs)
    # Station completed issuance, but its response was lost before backend saved it.
    issued = await service.sources.request(
        "stations",
        "POST",
        "/eject-powerbank",
        json={"operation_id": str(order["id"]), "station_id": "station"},
    )
    banks_after_issuance = len(world.banks)
    world.config["max_debt_for_new_order"] = 10
    service.sources._config_at = float("-inf")
    await jobs.issue_tick()
    info = await service.info("alice", order["id"])
    assert info["status"] == "active" and info["powerbank_id"] == issued["powerbank_id"]
    assert len(world.banks) == banks_after_issuance
