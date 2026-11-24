"""Shared rolling error ratio, minimum samples and recovery without duplicate accounting."""

import asyncio

from test_payment_recovery import due_checks
from test_rental import accepted, active, age, deliver

from adjacent import app as provider
from adjacent.payments import execute
from rental.payment_control import PaymentControl


async def paused(service):
    async with service.pool.acquire() as c:
        return await c.fetchval("SELECT paused_until IS NOT NULL FROM payment_delivery_control")


async def test_strictly_more_than_twenty_percent_after_minimum_ten_samples(system):
    service, _, world = system
    cfg = world.config
    assert cfg["payments_error_window"] == 1800 and cfg["payments_error_min_samples"] == 10
    for _ in range(8):
        await service.payment_control.record_result(cfg, failed=False)
    for _ in range(2):
        await service.payment_control.record_result(cfg, failed=True)
    assert not await paused(service)  # Exactly 20% is still allowed.
    other = PaymentControl(service.pool)
    await other.record_result(cfg, failed=True)
    assert await paused(service)  # 3 / 11 > 20%, shared between backend instances.
    assert await other.acquire(cfg) is None


async def test_ten_failures_are_needed_for_a_cold_window(system):
    service, _, world = system
    for _ in range(9):
        await service.payment_control.record_result(world.config, failed=True)
    assert not await paused(service)
    await service.payment_control.record_result(world.config, failed=True)
    assert await paused(service)


async def test_errors_older_than_thirty_minutes_do_not_affect_current_window(system):
    service, _, world = system
    async with service.pool.acquire() as c:
        await c.execute(
            "INSERT INTO payment_outcome_windows VALUES(now()-interval '1801 seconds',0,1000)"
        )
    await service.payment_control.record_result(world.config, failed=False)
    assert not await paused(service)
    async with service.pool.acquire() as c:
        assert await c.fetchval("SELECT sum(failures) FROM payment_outcome_windows") == 0
        assert await c.fetchval("SELECT sum(successes) FROM payment_outcome_windows") == 1


async def test_window_is_configurable_and_probe_clears_old_statistics(system):
    service, _, world = system
    cfg = world.config | {"payments_error_window": 60, "payments_error_min_samples": 2}
    async with service.pool.acquire() as c:
        await c.execute(
            "INSERT INTO payment_outcome_windows VALUES(now()-interval '61 seconds',1000,0)"
        )
    await service.payment_control.record_result(cfg, failed=True)
    assert not await paused(service)
    await service.payment_control.record_result(cfg, failed=True)
    assert await paused(service)
    async with service.pool.acquire() as c:
        await c.execute(
            "UPDATE payment_delivery_control SET paused_until=now()-interval '1 second'"
        )
    controls = [PaymentControl(service.pool), PaymentControl(service.pool)]
    permits = await asyncio.gather(*(x.acquire(cfg, probe=True) for x in controls))
    assert sum(p is not None for p in permits) == 1
    probe = next(p for p in permits if p)
    await controls[0].success(probe, cfg)
    assert not await paused(service)
    async with service.pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM payment_outcome_windows") == 0


async def test_insufficient_funds_does_not_count_as_a_payments_error(system):
    service, jobs, _ = system
    for i in range(6):
        order = await active(service, jobs, f"unfunded-{i}")
        with provider.state() as data:
            data["balances"][f"unfunded-{i}"] = 0
        await age(service, order, 10)
        await jobs.tick()
        await deliver(service, jobs)
    assert not await paused(service)
    async with service.pool.acquire() as c:
        assert await c.fetchval("SELECT sum(failures) FROM payment_outcome_windows") == 0
        assert await c.fetchval("SELECT sum(successes) FROM payment_outcome_windows") >= 12


async def test_get_and_late_callback_count_one_provider_outcome(system):
    service, jobs, world = system
    await accepted(service)
    await jobs.dispatch_tick()
    command = jobs.messages.pop()
    result = execute(command)
    world.operations[command["operation_id"]] = result
    await due_checks(service)
    await jobs.reconcile_tick()
    await service.payment_result(result)
    async with service.pool.acquire() as c:
        assert await c.fetchval("SELECT sum(successes+failures) FROM payment_outcome_windows") == 1
