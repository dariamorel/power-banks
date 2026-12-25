"""Payment safety and outage traffic checks against a real PostgreSQL."""

import asyncio
from uuid import UUID

import httpx
import pytest
from conftest import MemoryDeliveryJobs
from test_rental import accepted, active, age, deliver

from adjacent import app as mock
from adjacent.payments import app as payments_api
from adjacent.payments import execute
from rental.payment_control import PaymentControl


async def due_checks(s):
    async with s.pool.acquire() as c:
        await c.execute("""UPDATE charges SET published_at=now()-interval '2 minutes',
            next_check_at=NULL WHERE status='pending' AND published_at IS NOT NULL""")


async def test_no_blind_republication_and_same_id_after_404(system, monkeypatch):
    s, j, _ = system
    await accepted(s)
    await j.dispatch_tick()
    original = j.messages[0]
    for _ in range(10):
        await j.payments_tick()
    assert j.messages == [original]
    await due_checks(s)
    await j.payments_tick()  # 404 means provider does not know this operation.
    assert j.messages == [original, original]
    assert execute(original) == execute(j.messages[1])
    await deliver(s, j)
    async with s.pool.acquire() as c:
        assert await c.fetchval("SELECT attempts FROM charges") == 1


async def test_outage_pauses_all_orders_and_only_one_probe_across_backends(system, monkeypatch):
    s, j, world = system
    for i in range(15):
        await accepted(s, f"user-{i}")
    await j.dispatch_tick()
    assert len(j.messages) == 15
    await due_checks(s)
    world.offline.add("payments")
    calls = []
    original = s.sources.request

    async def count(service, method, path, **kwargs):
        if service == "payments":
            calls.append(path)
        return await original(service, method, path, **kwargs)

    monkeypatch.setattr(s.sources, "request", count)
    await j.reconcile_tick()
    assert len(calls) == 10  # Minimum sample reached; all ten requests failed.
    second_backend = MemoryDeliveryJobs(s)
    await accepted(s, "during-outage")
    for _ in range(10):
        await asyncio.gather(j.payments_tick(), second_backend.payments_tick())
    assert len(calls) == 10
    assert len(j.messages) == 15 and second_backend.messages == []
    async with s.pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM charges WHERE status='pending'") == 16
        await c.execute(
            "UPDATE payment_delivery_control SET paused_until=now()-interval '1 second'"
        )
    await asyncio.gather(j.reconcile_tick(), second_backend.reconcile_tick())
    assert calls[10:] == ["/health"]  # Exactly one probe for the whole fleet.
    world.offline.clear()
    async with s.pool.acquire() as c:
        await c.execute(
            "UPDATE payment_delivery_control SET paused_until=now()-interval '1 second'"
        )
    await j.reconcile_tick()
    assert calls[-1] == "/health"
    await j.dispatch_tick()
    assert len(j.messages) == 16  # Previously unsent operation resumes.
    async with s.pool.acquire() as c:
        assert not await c.fetchval("SELECT paused_until IS NOT NULL FROM payment_delivery_control")
        assert await c.fetchval("SELECT recovering_until>now() FROM payment_delivery_control")


async def test_request_limit_and_half_open_probe_survive_control_restart(system):
    s, _, world = system
    cfg = world.config | {"payments_requests_per_second": 3}
    controllers = [PaymentControl(s.pool), PaymentControl(s.pool)]
    permits = await asyncio.gather(*(controllers[i % 2].acquire(cfg) for i in range(12)))
    assert sum(p is not None for p in permits) == 3
    for _ in range(7):
        await controllers[0].record_result(cfg, failed=False)
    for permit in [p for p in permits if p]:
        await controllers[0].failure(permit, cfg)
    fresh = PaymentControl(s.pool)
    assert await fresh.acquire(cfg) is None
    async with s.pool.acquire() as c:
        await c.execute(
            "UPDATE payment_delivery_control SET paused_until=now()-interval '1 second'"
        )
    probes = await asyncio.gather(*(fresh.acquire(cfg, probe=True) for _ in range(10)))
    assert sum(p is not None for p in probes) == 1
    probe = next(p for p in probes if p)
    await fresh.success(probe, cfg)
    assert await fresh.acquire(cfg) is not None
    assert await fresh.acquire(cfg) is None  # Recovery rate is one request/command per second.


@pytest.mark.parametrize(
    "reason,category,retry",
    [
        ("INSUFFICIENT_FUNDS", "insufficient_funds", True),
        ("TEMPORARY_ERROR", "temporary", True),
        ("PAYMENT_PROVIDER_UNAVAILABLE", "temporary", True),
        ("INVALID_REQUEST", "permanent", False),
        ("REFUND_EXCEEDS_PAYMENT", "permanent", False),
        ("FUTURE_UNKNOWN_REASON", "permanent", False),
        (None, "permanent", False),
    ],
)
async def test_failure_reason_controls_retry_without_losing_debt(system, reason, category, retry):
    s, j, _ = system
    order = await active(s, j)
    await age(s, order, 10)
    await j.tick()
    command = j.messages.pop()
    result = {"operation_id": command["operation_id"], "status": "failed", "reason": reason}
    await s.payment_result(result)
    async with s.pool.acquire() as c:
        charge = await c.fetchrow("SELECT * FROM charges WHERE kind='final'")
        assert charge["failure_category"] == category
        assert bool(charge["next_retry_at"]) == retry
        assert charge["failure_reason"] == (reason or "UNCLASSIFIED_FAILURE")
        if retry:
            await c.execute("UPDATE charges SET next_retry_at=now()-interval '1 second'")
            if category == "insufficient_funds":
                await c.execute("UPDATE orders SET next_charge_at=now()-interval '1 second'")
    assert (await s.info("alice", order["id"]))["debt"] >= command["amount"]
    for _ in range(3):
        await j.tick()
    if retry:
        assert len(j.messages) == 1
        assert j.messages[0]["operation_id"] == f"{charge['id']}:2"
    else:
        assert j.messages == []
        assert (await s.info("alice", order["id"]))["payment_status"] == "requires_attention"
    async with s.pool.acquire() as c:
        # Insufficient funds is a user-level refusal, not an outage.
        assert not await c.fetchval("SELECT paused_until IS NOT NULL FROM payment_delivery_control")


async def test_pending_debt_success_and_duplicate_callback_update_same_charge(system):
    s, j, _ = system
    order = await active(s, j)
    await age(s, order, 10)
    await j.tick()
    command = j.messages.pop()
    charge_id = UUID(command["operation_id"].split(":")[0])
    async with s.pool.acquire() as c:
        before = await c.fetchrow("SELECT * FROM charges WHERE id=$1", charge_id)
        debt = await c.fetchval("SELECT total_amount FROM debts WHERE user_id='alice'")
    assert before["status"] == "pending" and debt == before["amount"]
    assert (await s.info("alice", order["id"]))["paid_amount"] == 0
    result = execute(command)
    await s.payment_result(result)
    await s.payment_result(result)
    async with s.pool.acquire() as c:
        after = await c.fetchrow("SELECT * FROM charges WHERE id=$1", charge_id)
        assert await c.fetchval("SELECT count(*) FROM charges WHERE kind='final'") == 1
    assert after["status"] == "succeeded" and after["attempts"] == 1
    assert after["amount"] == before["amount"]
    assert (await s.info("alice", order["id"]))["paid_amount"] == before["amount"]


async def test_one_ambiguous_operation_does_not_get_retried_before_get(system):
    s, j, world = system
    await accepted(s)
    await j.dispatch_tick()
    command = j.messages.pop()
    result = execute(command)
    world.operations[command["operation_id"]] = result
    await due_checks(s)
    await j.payments_tick()
    assert j.messages == []
    async with s.pool.acquire() as c:
        row = await c.fetchrow("SELECT status,attempts FROM charges")
    assert row["status"] == "succeeded" and row["attempts"] == 1


async def test_temporary_provider_failures_pause_but_insufficient_funds_do_not(system):
    s, j, _ = system
    orders = [await active(s, j, user=f"user-{i}") for i in range(5)]
    for order in orders:
        await age(s, order, 10)
    await j.tick()
    for command in j.messages:
        await s.payment_result(
            {
                "operation_id": command["operation_id"],
                "status": "failed",
                "reason": "TEMPORARY_ERROR",
            }
        )
    async with s.pool.acquire() as c:
        assert await c.fetchval("SELECT paused_until>now() FROM payment_delivery_control")


async def test_provider_holds_command_during_outage_without_requeue(tmp_path, monkeypatch):
    import json

    from adjacent import payments

    monkeypatch.setattr(mock, "STATE", tmp_path / "provider.json")
    command = {
        "command": "charge_payment",
        "operation_id": "test:1",
        "order_id": "o",
        "user_id": "alice",
        "amount": 100,
    }
    original = payments.execute
    executions = 0
    waits = 0
    acknowledged = False

    def unavailable_then_success(payload):
        nonlocal executions
        executions += 1
        if executions <= 3:
            raise ConnectionError("offline")
        return original(payload)

    async def wait():
        nonlocal waits
        waits += 1
        assert not acknowledged

    class Message:
        body = json.dumps(command).encode()

        async def ack(self):
            nonlocal acknowledged
            with mock.state() as data:
                assert data["operations"]["test:1"]["result"]["status"] == "succeeded"
            acknowledged = True

        async def nack(self, **kwargs):
            raise AssertionError("Outage must not create a hot requeue loop")

    monkeypatch.setattr(payments, "execute", unavailable_then_success)
    monkeypatch.setattr(payments, "wait_recovery", wait)
    await payments.receive(Message())
    assert acknowledged and executions == 4 and waits == 3


async def test_callback_outage_pauses_whole_batch_instead_of_hammering_backend(
    tmp_path, monkeypatch
):
    import httpx

    from adjacent import payments

    monkeypatch.setattr(mock, "STATE", tmp_path / "provider.json")
    for i in range(2):
        execute(
            {
                "command": "charge_payment",
                "operation_id": f"test:{i}",
                "order_id": "o",
                "user_id": "alice",
                "amount": 100,
            }
        )
    calls = []

    class Client:
        def __init__(self, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def post(self, url, **kwargs):
            calls.append(kwargs["json"]["operation_id"])
            return httpx.Response(503, request=httpx.Request("POST", url))

    async def stop_when_paused():
        raise asyncio.CancelledError

    monkeypatch.setattr(payments.httpx, "AsyncClient", Client)
    monkeypatch.setattr(payments, "wait_recovery", stop_when_paused)
    with pytest.raises(asyncio.CancelledError):
        await payments.callback_loop()
    assert len(calls) == 1
    with mock.state() as data:
        assert data["callback_next_at"] > payments.time.time()
        assert all(not op["delivered"] for op in data["operations"].values())


async def test_missing_callback_reads_actual_payments_endpoint(system, monkeypatch):
    service, jobs, _ = system
    await accepted(service)
    await jobs.dispatch_tick()
    command = jobs.messages.pop()
    execute(command)
    await due_checks(service)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=payments_api)) as client:
        monkeypatch.setattr(service.sources, "client", client)
        await jobs.reconcile_tick()
    charge = await service.pool.fetchrow("SELECT status,attempts FROM charges WHERE kind='hold'")
    assert charge["status"] == "succeeded" and charge["attempts"] == 1
    assert not jobs.messages
