"""Multi-order debt recovery in Python: real PostgreSQL and payment ledger.

Only HTTP/RabbitMQ delivery is replaced with an in-memory transport. During an
outage the common queue retains messages. Production Jobs.run drives recovery.
The recovery interval is shortened; financial amounts and idempotency are real.
"""

import asyncio
import json
from datetime import timedelta
from time import monotonic
from uuid import UUID

import pytest
from test_payment_recovery import due_checks
from test_rental import active, age, deliver

from adjacent import app as provider_state
from adjacent.payments import execute


@pytest.mark.parametrize("one_user_still_has_no_money", [False, True])
async def test_outage_then_recovery_pays_every_order_without_user_head_of_line_blocking(
    system, one_user_still_has_no_money
):
    service, jobs, world = system
    users = [f"debtor-{i}" for i in range(6)]
    orders = {user: [] for user in users}
    # Prevent old, explicitly failed operations from being retried during setup.
    world.config["retry_interval"] = 3600
    world.config["payments_requests_per_second"] = 1000
    with provider_state.state() as data:
        data["balances"] = {user: 0 for user in users}

    async def close_at(order, seconds):
        async with service.pool.acquire() as connection:
            started = await connection.fetchval(
                "SELECT started_at FROM orders WHERE id=$1", order["id"]
            )
        return await service.returned(
            "return-station",
            order["powerbank_id"],
            started + timedelta(seconds=seconds),
            order["id"],
        )

    # One closed order per user has a confirmed INSUFFICIENT_FUNDS refusal.
    # The fixture tariff is 1 kopeck/second: 1300 seconds means exactly 13 rubles.
    for user in users:
        order = await active(service, jobs, user)
        await age(service, order, 1300)
        await jobs.tick()
        commands = await deliver(service, jobs)
        assert any(command["command"] == "charge_payment" for command in commands)
        await close_at(order, 1300)
        await jobs.dispatch_tick()
        (final,) = await deliver(service, jobs)
        assert final["command"] == "charge_payment" and final["amount"] == 1300
        info = await service.info(user, order["id"])
        assert info["status"] == "closed" and info["debt"] == 1300
        orders[user].append(info)
    async with service.pool.acquire() as connection:
        refused = await connection.fetch(
            "SELECT * FROM charges WHERE kind='final' AND period_key LIKE 'settlement:%'"
        )
    assert len(refused) == 6
    assert all(row["status"] == "failed" for row in refused)
    assert all(row["failure_reason"] == "INSUFFICIENT_FUNDS" for row in refused)

    # Payments now goes down. Commands stay in the shared queue and are not executed.
    world.offline.add("payments")
    with provider_state.state() as data:
        data["offline"] = True
    world.config["retry_interval"] = 0.1  # Accelerate recovery only, no production-default change.
    world.config["closed_debt_retry_interval"] = 0.1
    service.sources._config_at = float("-inf")
    await service.sources.config()

    for final_seconds in (2600, 3900):
        for user in users:
            offer = await service.create_offer(user, "station", f"{user}:{final_seconds}")
            order = await service.start(user, UUID(offer["id"]))
            # Advance the limited reserve wait without sleeping per rental.
            async with service.pool.acquire() as connection:
                await connection.execute(
                    "UPDATE orders SET created_at=now()-interval '3 seconds' WHERE id=$1",
                    order["id"],
                )
            await jobs.issue_tick()
            info = await service.info(user, order["id"])
            assert info["status"] == "active"
            await age(service, order, final_seconds - 100)
            await jobs.billing_tick()
            await jobs.dispatch_tick()
            before = await service.info(user, order["id"])
            await age(service, order, final_seconds)
            await jobs.billing_tick()
            after = await service.info(user, order["id"])
            assert before["paid_amount"] == after["paid_amount"] == 0
            assert after["debt"] > before["debt"]  # Accrual continues while Payments is down.
            await close_at(info, final_seconds)
            orders[user].append(await service.info(user, order["id"]))

    for user in users:
        assert [order["debt"] for order in orders[user]] == [1300, 2600, 3900]
        assert await service.debt(user) == 7800
    async with service.pool.acquire() as connection:
        assert await connection.fetchval("SELECT count(*) FROM orders WHERE status='closed'") == 18
        assert (
            await connection.fetchval(
                "SELECT count(*) FROM charges WHERE kind='final' AND status='pending'"
            )
            == 12
        )
    assert jobs.messages  # Messages published before detection of the outage have not vanished.
    await due_checks(service)
    await jobs.reconcile_tick()  # Several unreachable operations open one shared outage pause.
    async with service.pool.acquire() as connection:
        assert await connection.fetchval(
            "SELECT paused_until IS NOT NULL FROM payment_delivery_control"
        )
        await connection.execute(
            "UPDATE charges SET next_retry_at=now()-interval '1 second' WHERE status='failed'"
        )
        await connection.execute("UPDATE orders SET next_debt_retry_at=now()-interval '1 second'")
        await connection.execute(
            "UPDATE payment_delivery_control SET paused_until=now()-interval '1 second'"
        )

    # Payments recovers. One variant keeps a single user unfunded to check isolation.
    world.offline.remove("payments")
    unfunded_user = users[0] if one_user_still_has_no_money else None
    initial_balance = 10000
    with provider_state.state() as data:
        data["offline"] = False
        data["balances"] = {user: 0 if user == unfunded_user else initial_balance for user in users}

    lost_callback = None
    deliveries = 0
    stop = False

    async def consume_common_queue():
        nonlocal lost_callback, deliveries
        while not stop:
            if jobs.messages:
                command = jobs.messages.pop(0)
                result = execute(command)
                assert execute(command) == result  # Broker duplicate must not debit twice.
                deliveries += 1
                world.operations[command["operation_id"]] = result
                if (
                    lost_callback is None
                    and command["command"] == "charge_payment"
                    and result["status"] == "succeeded"
                ):
                    lost_callback = command["operation_id"]
                    # Persisted provider result remains available through GET.
                else:
                    await service.payment_result(result)
                    await service.payment_result(result)  # Duplicate callbacks are harmless.
            else:
                await asyncio.sleep(0.005)

    async def wait_for_status(eligible_users, status):
        deadline = monotonic() + 20
        while monotonic() < deadline:
            infos = [
                await service.info(user, order["id"])
                for user in eligible_users
                for order in orders[user]
            ]
            if all(info["payment_status"] == status for info in infos):
                return infos
            await asyncio.sleep(0.025)
        raise AssertionError(f"Recovery stalled: {infos}")

    scheduler = asyncio.create_task(jobs.run())
    consumer = asyncio.create_task(consume_common_queue())
    try:
        funded_users = [user for user in users if user != unfunded_user]
        settled = await wait_for_status(funded_users, "settled")
        assert len(settled) == 3 * len(funded_users)
        assert lost_callback is not None  # At least one result was recovered through GET.
        if unfunded_user:
            # Top up after the last refusal is recorded, so the button starts a fresh attempt.
            await wait_for_status([unfunded_user], "awaiting_manual_payment")
            assert await service.debt(unfunded_user) == 7800
            async with service.pool.acquire() as connection:
                assert not await connection.fetchval(
                    "SELECT paused_until IS NOT NULL FROM payment_delivery_control"
                )  # Insufficient funds must not suspend all other users.
            with provider_state.state() as data:
                data["balances"][unfunded_user] = initial_balance
            await service.pay_debt(unfunded_user, "repay-after-top-up")
            settled += await wait_for_status([unfunded_user], "settled")
        assert len(settled) == 18
        assert all(info["status"] == "closed" and info["debt"] == 0 for info in settled)
        assert all(info["paid_amount"] == info["accrued_amount"] for info in settled)
        for user in users:
            assert await service.debt(user) == 0
        async with service.pool.acquire() as connection:
            assert (
                await connection.fetchval("SELECT count(*) FROM orders WHERE settled_at IS NULL")
                == 0
            )
            assert (
                await connection.fetchval(
                    "SELECT count(*) FROM charges WHERE status IN ('pending','failed')"
                )
                == 0
            )
            assert await connection.fetchval("SELECT sum(total_amount) FROM debts") == 0
            for row in refused:
                updated = await connection.fetchrow("SELECT * FROM charges WHERE id=$1", row["id"])
                assert updated["status"] == "succeeded" and updated["attempts"] >= 2
            lost_id = UUID(lost_callback.split(":")[0])
            assert await connection.fetchval(
                "SELECT status='succeeded' FROM charges WHERE id=$1", lost_id
            )
        with provider_state.state() as data:
            assert data["balances"] == {user: initial_balance - 7800 for user in users}
            paid = sum(
                json.loads(op["request"])["amount"]
                for op in data["operations"].values()
                if op["result"]["status"] == "succeeded"
                and json.loads(op["request"])["command"] == "charge_payment"
            )
            assert paid == len(users) * 7800  # Exact money invariant, despite duplicate delivery.
        assert deliveries >= 18
    finally:
        stop = True
        scheduler.cancel()
        consumer.cancel()
        await asyncio.gather(scheduler, consumer, return_exceptions=True)
