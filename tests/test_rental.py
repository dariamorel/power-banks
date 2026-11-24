import asyncio
from datetime import timedelta
from uuid import UUID

import pytest

from adjacent import app as mock
from adjacent.payments import execute
from rental.service import Problem, utcnow
from rental.sources import SourceUnavailable


async def accepted(s, user="alice"):
    offer = await s.create_offer(user, "station", user)
    return await s.start(user, UUID(offer["id"]))


async def deliver(s, j):
    messages, j.messages = j.messages, []
    for command in messages:
        result = execute(command)
        await s.payment_result(result)
    return messages


async def active(s, j, user="alice"):
    order = await accepted(s, user)
    await j.tick()
    await deliver(s, j)
    await j.tick()
    return await s.info(user, order["id"])


async def age(s, order, seconds=10):
    async with s.pool.acquire() as c:
        await c.execute(
            "UPDATE orders SET started_at=$2,next_charge_at=clock_timestamp() WHERE id=$1",
            order["id"],
            utcnow() - timedelta(seconds=seconds),
        )


async def test_offer_replay_and_conflict(system):
    s, j, w = system
    first = await s.create_offer("alice", "station", "key")
    w.offline.add("stations")
    assert await s.create_offer("alice", "station", "key") == first
    with pytest.raises(Problem) as error:
        await s.create_offer("alice", "other", "key")
    assert error.value.code == "IDEMPOTENCY_CONFLICT"


async def test_ten_concurrent_acceptances_create_one_order(system):
    s, j, w = system
    offer = await s.create_offer("alice", "station", "key")
    orders = await asyncio.gather(*(s.start("alice", UUID(offer["id"])) for _ in range(10)))
    assert len({o["id"] for o in orders}) == 1
    await j.tick()
    await deliver(s, j)
    await j.tick()
    assert len(w.operations) == 1
    async with s.pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM orders") == 1


async def test_expired_offer_rejected_atomically(system):
    s, j, w = system
    offer = await s.create_offer("alice", "station", "key")
    async with s.pool.acquire() as c:
        await c.execute(
            "UPDATE offers SET expires_at=now()-interval '1 second' WHERE id=$1", UUID(offer["id"])
        )
    w.offline.add("stations")
    with pytest.raises(Problem) as error:
        await s.start("alice", UUID(offer["id"]))
    assert error.value.status == 410 and error.value.code == "OFFER_EXPIRED"


async def test_return_final_settlement_and_duplicate_callbacks(system):
    s, j, w = system
    order = await active(s, j)
    await age(s, order)
    now = utcnow()
    await s.returned("return-station", order["powerbank_id"], now, order["id"])
    await s.returned("return-station", order["powerbank_id"], now, order["id"])
    await j.tick()
    messages = await deliver(s, j)
    for cmd in messages:
        await s.payment_result(execute(cmd))
    await j.tick()
    await deliver(s, j)
    info = await s.info("alice", order["id"])
    assert info["status"] == "closed"
    assert info["paid_amount"] == info["accrued_amount"]
    assert info["debt"] == 0
    assert await s.info("alice") is None


async def test_payments_offline_does_not_prevent_rental_and_is_not_deposit_debt(system):
    s, j, w = system
    w.config["reserve_wait"] = 0.001
    order = await accepted(s)
    j.offline = True
    await asyncio.sleep(0.01)
    await j.tick()
    info = await s.info("alice", order["id"])
    assert info["status"] == "active"
    assert await s.debt("alice") < 100  # Only actual elapsed rental cost, never the deposit.


async def test_failed_charge_debt_then_new_attempt_after_top_up(system):
    s, j, w = system
    order = await active(s, j)
    with mock.state() as data:
        data["balances"]["alice"] = 0
    await age(s, order)
    await j.tick()
    commands = await deliver(s, j)
    assert commands[0]["command"] == "charge_payment"
    assert await s.debt("alice") >= 10
    with mock.state() as data:
        data["balances"]["alice"] = 10000
    async with s.pool.acquire() as c:
        await c.execute(
            "UPDATE charges SET next_retry_at=now()-interval '1 second' WHERE status='failed'"
        )
        await c.execute("UPDATE orders SET next_charge_at=now()-interval '1 second'")
    await j.tick()
    retried = await deliver(s, j)
    assert retried[0]["operation_id"].endswith(":2")
    assert retried[0]["operation_id"].split(":")[0] == commands[0]["operation_id"].split(":")[0]
    info = await s.info("alice", order["id"])
    assert info["paid_amount"] >= 10


async def test_buyout_uses_unpaid_debt_and_stops_accrual(system):
    s, j, w = system
    w.config["max_debt_R"] = 5
    order = await active(s, j)
    with mock.state() as data:
        data["balances"]["alice"] = 0
    await age(s, order)
    await j.tick()
    assert (await s.info("alice", order["id"]))["status"] == "active"
    await deliver(s, j)
    await j.tick()
    info = await s.info("alice", order["id"])
    assert info["status"] == "bought_out"
    assert info["accrued_amount"] == info["debt"] == 10
    assert info["paid_amount"] == 0


async def test_stations_outage_prevents_new_offer(system):
    s, j, w = system
    w.offline.add("stations")
    with pytest.raises(SourceUnavailable):
        await s.create_offer("alice", "station", "key")


async def test_one_bank_cannot_be_issued_to_two_users(system):
    s, j, w = system
    w.banks = ["only-bank"]
    await asyncio.gather(accepted(s, "alice"), accepted(s, "bob"))
    await j.tick()
    await deliver(s, j)
    await j.tick()
    async with s.pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM orders WHERE status='active'") == 1
        assert await c.fetchval("SELECT count(*) FROM orders WHERE status='failed'") == 1


async def test_missing_callback_is_reconciled_via_get_with_same_attempt(system):
    s, j, w = system
    order = await accepted(s)
    await j.tick()
    command = j.messages.pop()
    result = execute(command)  # Provider executed money, callback was lost.
    w.operations[command["operation_id"]] = result
    async with s.pool.acquire() as c:
        await c.execute(
            "UPDATE charges SET published_at=now()-interval '1 minute' WHERE order_id=$1",
            order["id"],
        )
    await j.tick()
    async with s.pool.acquire() as c:
        charge = await c.fetchrow("SELECT * FROM charges WHERE order_id=$1", order["id"])
    assert charge["status"] == "succeeded"
    assert charge["attempts"] == 1


async def test_repeat_rental_after_return_is_allowed(system):
    s, j, w = system
    first = await active(s, j)
    await s.returned("station", first["powerbank_id"], utcnow(), first["id"])
    offer = await s.create_offer("alice", "station", "second-key")
    second = await s.start("alice", UUID(offer["id"]))
    assert second["id"] != first["id"]


async def test_http_ownership_and_service_auth(system):
    import httpx

    from rental.app import app
    from rental.auth import issue

    s, j, w = system
    app.state.service = s
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://backend"
    ) as client:
        assert (await client.get("/v1/me/debt")).status_code == 401
        alice = {
            "Authorization": "Bearer " + issue("alice", "local-demo-auth-secret"),
            "Idempotency-Key": "key",
        }
        response = await client.post("/v1/offers", headers=alice, json={"station_id": "station"})
        assert response.status_code == 201
        offer = response.json()
        bob = {"Authorization": "Bearer " + issue("bob", "local-demo-auth-secret")}
        assert (await client.get("/v1/offers/" + offer["id"], headers=bob)).status_code == 404
        assert (
            await client.post(
                "/internal/payment-results", json={"operation_id": "bad", "status": "succeeded"}
            )
        ).status_code == 401
        assert (await client.get("/v1/orders/current", headers=alice)).status_code == 204


async def test_broker_redelivery_after_lost_publication_ack_cannot_charge_twice(system):
    s, j, w = system
    order = await active(s, j)
    await age(s, order)
    await j.tick()
    command = j.messages[0]
    result = execute(command)
    assert execute(command) == result
    await s.payment_result(result)
    await s.payment_result(result)
    info = await s.info("alice", order["id"])
    assert info["paid_amount"] == command["amount"]


async def test_charge_is_committed_before_broker_publication(system):
    s, j, w = system
    order = await active(s, j)
    await age(s, order)
    original = j.publish

    async def publish(payload):
        charge_id = UUID(payload["operation_id"].split(":")[0])
        # Separate connection cannot see an uncommitted INSERT.
        async with s.pool.acquire() as c:
            assert await c.fetchval("SELECT 1 FROM charges WHERE id=$1", charge_id) == 1
        await original(payload)

    j.publish = publish
    await j.tick()
    assert any(m["command"] == "charge_payment" for m in j.messages)


async def test_failed_late_deposit_is_not_debt_and_does_not_block_settlement(system):
    s, j, w = system
    w.config["reserve_wait"] = 0.001
    order = await accepted(s)
    await asyncio.sleep(0.01)
    await j.tick()
    command = j.messages.pop()
    await s.payment_result({"operation_id": command["operation_id"], "status": "failed"})
    info = await s.info("alice", order["id"])
    assert info["status"] == "active"
    await s.returned("station", info["powerbank_id"], utcnow(), info["id"])
    await j.tick()
    await deliver(s, j)
    final = await s.info("alice", order["id"])
    assert final["debt"] == 0
    assert final["payment_status"] == "settled"


async def test_persisted_tariff_is_usable_only_until_original_expiry(system):
    from rental.settings import Settings
    from rental.sources import Sources

    s, j, w = system
    await s.create_offer("alice", "station", "key")
    recovered = Sources(Settings(), s.sources.client, s.pool)
    w.offline.add("tariffs")
    assert (await recovered.tariff("t", 600))["price_per_hour"] == 3600
    async with s.pool.acquire() as c:
        await c.execute("UPDATE tariffs SET fetched_at=now()-interval '1 hour'")
    restarted = Sources(Settings(), s.sources.client, s.pool)
    with pytest.raises(SourceUnavailable):
        await restarted.tariff("t", 600)


async def test_config_survives_backend_restart_during_source_outage(system):
    from rental.settings import Settings
    from rental.sources import Sources

    s, j, w = system
    w.config["offer_ttl"] = 41
    before = Sources(Settings(), s.sources.client, s.pool)
    assert (await before.config())["offer_ttl"] == 41
    w.offline.add("config")
    after = Sources(Settings(), s.sources.client, s.pool)
    await after.restore()
    assert (await after.config())["offer_ttl"] == 41


async def test_public_station_distinguishes_missing_from_unavailable(system, monkeypatch):
    import httpx

    from rental.app import app
    from rental.auth import issue
    from rental.sources import SourceUnavailable

    s, _, _ = system
    monkeypatch.setattr(app.state, "service", s, raising=False)

    async def station(name):
        raise SourceUnavailable("stations", 404 if name == "missing" else 503)

    monkeypatch.setattr(s.sources, "station", station)
    headers = {"Authorization": "Bearer " + issue("u", "local-demo-auth-secret")}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://backend"
    ) as client:
        missing = await client.get("/v1/stations/missing", headers=headers)
        offline = await client.get("/v1/stations/offline", headers=headers)
    assert (missing.status_code, missing.json()["error"]) == (404, "STATION_NOT_FOUND")
    assert (offline.status_code, offline.json()["error"]) == (503, "STATION_UNAVAILABLE")


@pytest.mark.parametrize(
    ("reason", "expected_status"),
    [("TEMPORARY_ERROR", "active"), ("INSUFFICIENT_FUNDS", "failed")],
)
async def test_deposit_refusal_before_issuance(system, reason, expected_status):
    service, jobs, world = system
    world.config["reserve_wait"] = 60
    order = await accepted(service)
    await jobs.dispatch_tick()
    command = jobs.messages.pop()
    await service.payment_result(
        {"operation_id": command["operation_id"], "status": "failed", "reason": reason}
    )
    await jobs.issue_tick()
    assert not world.operations
    await service.pool.execute(
        "UPDATE orders SET created_at=now()-interval '61 seconds' WHERE id=$1", order["id"]
    )
    await jobs.issue_tick()
    info = await service.info("alice", order["id"])
    assert info["status"] == expected_status
    assert bool(world.operations) == (expected_status == "active")
