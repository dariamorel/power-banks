import asyncio
from datetime import timedelta
from uuid import UUID

import httpx
import pytest
from fastapi import HTTPException
from test_rental import accepted, active, age, deliver

from adjacent import app as stations
from adjacent.payments import execute
from rental import jobs
from rental.service import Problem, utcnow
from rental.sources import SourceUnavailable


async def drain(s, j):
    for _ in range(6):
        await j.tick()
        await deliver(s, j)


def test_one_return_cannot_delete_another_undelivered_return(tmp_path, monkeypatch):
    monkeypatch.setattr(stations.app.state, "return_client", httpx, raising=False)
    monkeypatch.setattr(stations, "STATE", tmp_path / "stations.json")
    monkeypatch.setattr(stations, "ROLE", "stations")
    for i in range(20):
        stations.eject(
            stations.Eject(station_id="some-station-id", operation_id=f"o-{i}"), stations.TOKEN
        )
    monkeypatch.setattr(httpx, "post", lambda *a, **kw: httpx.Response(503))
    with pytest.raises(HTTPException):
        stations.return_bank(
            stations.ReturnBank(station_id="some-station-id", powerbank_id="some-station-id-pb-20"),
            stations.TOKEN,
        )
    monkeypatch.setattr(
        httpx,
        "post",
        lambda *a, **kw: httpx.Response(
            200, json={"status": "closed", "order_id": kw["json"]["order_id"]}
        ),
    )
    stations.return_bank(
        stations.ReturnBank(station_id="some-station-id", powerbank_id="some-station-id-pb-1"),
        stations.TOKEN,
    )
    with stations.state() as data:
        assert "o-19" in data["returns_by_order"]
        assert not data["returns_by_order"]["o-19"].get("delivered")


@pytest.mark.parametrize("callback_lost", [False, True])
async def test_late_return_refunds_actual_overpayment_idempotently(system, callback_lost):
    s, j, w = system
    order = await active(s, j)
    await age(s, order, 100)
    async with s.pool.acquire() as c:
        start = await c.fetchval("SELECT started_at FROM orders WHERE id=$1", order["id"])
    await j.tick()
    if callback_lost:
        command = j.messages.pop()
        result = execute(command)
    else:
        await deliver(s, j)
    physical = start + timedelta(seconds=10)
    await s.returned("station", order["powerbank_id"], physical, order["id"])
    if callback_lost:
        await s.payment_result(result)
    await drain(s, j)
    final = await s.info("alice", order["id"])
    assert final["accrued_amount"] == 10
    assert final["paid_amount"] == 10
    assert final["payment_status"] == "settled"
    await s.returned("station", order["powerbank_id"], physical, order["id"])
    await drain(s, j)
    with stations.state() as data:
        assert data["balances"]["alice"] == 1000000 - 10
        compensations = [
            entry for entry in data["operations"].values() if "refund_payment" in entry["request"]
        ]
        assert len(compensations) == 1


async def test_late_return_cancels_only_definitively_failed_excess(system):
    s, j, w = system
    order = await active(s, j)
    with stations.state() as data:
        data["balances"]["alice"] = 0
    await age(s, order, 100)
    async with s.pool.acquire() as c:
        start = await c.fetchval("SELECT started_at FROM orders WHERE id=$1", order["id"])
    await j.tick()
    await deliver(s, j)
    await s.returned("station", order["powerbank_id"], start + timedelta(seconds=10), order["id"])
    with stations.state() as data:
        data["balances"]["alice"] = 1000
    await drain(s, j)
    final = await s.info("alice", order["id"])
    assert final["paid_amount"] == 10
    assert final["payment_status"] == "settled"
    async with s.pool.acquire() as c:
        assert (
            await c.fetchval(
                "SELECT count(*) FROM charges WHERE order_id=$1 AND status='cancelled'", order["id"]
            )
            == 1
        )


async def test_return_before_buyout_reverses_late_buyout_and_refunds(system):
    s, j, w = system
    w.config["max_debt_R"] = 5
    order = await active(s, j)
    await age(s, order, 10)
    with stations.state() as data:
        data["balances"]["alice"] = 0
    start = await s.pool.fetchval("SELECT started_at FROM orders WHERE id=$1", order["id"])
    await drain(s, j)
    assert (await s.info("alice", order["id"]))["status"] == "bought_out"
    with stations.state() as data:
        data["balances"]["alice"] = 100
    await s.returned("station", order["powerbank_id"], start + timedelta(seconds=2), order["id"])
    await drain(s, j)
    final = await s.info("alice", order["id"])
    assert final["status"] == "closed"
    assert final["bought_out"] is False
    assert final["paid_amount"] == final["total_amount"] == 2
    assert final["payment_status"] == "settled"


async def test_R_changes_cannot_reprice_active_or_closed_rental(system):
    s, j, w = system
    w.config["max_debt_R"] = 5
    order = await active(s, j)
    with stations.state() as data:
        data["balances"]["alice"] = 0
    w.config["max_debt_R"] = 100
    s.sources._config_at = float("-inf")
    await age(s, order, 10)
    await drain(s, j)
    before = await s.info("alice", order["id"])
    w.config["max_debt_R"] = 1
    s.sources._config_at = float("-inf")
    after = await s.info("alice", order["id"])
    assert before["status"] == "bought_out"
    assert before["paid_amount"] == after["paid_amount"] == 0
    assert before["accrued_amount"] == after["debt"] == await s.debt("alice") == 10


async def test_start_rechecks_debt_even_for_precreated_offer(system):
    s, j, w = system
    w.config["max_debt_R"] = 100
    w.config["max_debt_for_new_order"] = 5
    first = await s.create_offer("alice", "station", "first")
    second = await s.create_offer("alice", "station", "second")
    order = await s.start("alice", UUID(first["id"]))
    await j.tick()
    await deliver(s, j)
    await j.tick()
    with stations.state() as data:
        data["balances"]["alice"] = 0
    await age(s, order, 10)
    await drain(s, j)
    info = await s.info("alice", order["id"])
    await s.returned("station", info["powerbank_id"], utcnow(), order["id"])
    with pytest.raises(Problem) as error:
        await s.start("alice", UUID(second["id"]))
    assert error.value.code == "DEBT_LIMIT_REACHED"


async def test_payment_timeouts_cannot_block_issuance_loop(system, monkeypatch):
    s, j, w = system
    w.config["reserve_wait"] = 0.001
    for user in ("alice", "bob", "carol", "dave"):
        await accepted(s, user)
    await j.dispatch_tick()
    async with s.pool.acquire() as c:
        await c.execute("UPDATE charges SET published_at=now()-interval '1 minute'")
    original = s.sources.request
    waiting = asyncio.Event()

    async def delayed(service, *args, **kwargs):
        if service == "payments":
            waiting.set()
            await asyncio.sleep(0.5)
            raise SourceUnavailable("payments")
        return await original(service, *args, **kwargs)

    monkeypatch.setattr(s.sources, "request", delayed)
    reconcile = asyncio.create_task(j.reconcile_tick())
    await waiting.wait()
    try:
        await asyncio.wait_for(j.issue_tick(), timeout=0.3)
        assert not reconcile.done()
        async with s.pool.acquire() as c:
            assert await c.fetchval("SELECT count(*) FROM orders WHERE status='active'") == 4
    finally:
        await reconcile


async def test_compensation_retry_after_provider_outage(system, monkeypatch):
    s, j, w = system
    order = await active(s, j)
    await age(s, order, 100)
    async with s.pool.acquire() as c:
        start = await c.fetchval("SELECT started_at FROM orders WHERE id=$1", order["id"])
    await j.tick()
    await deliver(s, j)
    await s.returned("station", order["powerbank_id"], start + timedelta(seconds=10), order["id"])
    j.offline = True
    await j.tick()
    assert (await s.info("alice", order["id"]))["payment_status"] == "pending"
    j.offline = False
    after_backoff = j.reconnect_at + 0.1
    monkeypatch.setattr(jobs, "monotonic", lambda: after_backoff)
    await drain(s, j)
    assert (await s.info("alice", order["id"]))["paid_amount"] == 10


async def test_broker_backoff_deadline_does_not_slide_on_every_tick(system, monkeypatch):
    s, j, _ = system
    now = [100.0]
    monkeypatch.setattr(jobs, "monotonic", lambda: now[0])
    offer = await s.create_offer("backoff-user", "station", "backoff-key")
    await s.start("backoff-user", UUID(offer["id"]))
    j.offline = True
    await j.dispatch_tick()
    assert j.reconnect_at == 102.0
    for now[0] in (100.25, 100.5, 101.0, 101.75):
        await j.dispatch_tick()
        assert j.reconnect_at == 102.0
    j.offline = False
    now[0] = 102.1
    await j.dispatch_tick()
    assert len(j.messages) == 1


async def test_early_return_retries_for_its_actual_order(system, monkeypatch):
    from rental.app import app

    svc, jobs, _ = system
    monkeypatch.setattr(app.state, "service", svc, raising=False)
    loop = asyncio.get_running_loop()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:

        class ReturnClient:
            def post(self, url, **kwargs):
                return asyncio.run_coroutine_threadsafe(client.post(url, **kwargs), loop).result(
                    timeout=3
                )

        monkeypatch.setattr(stations.app.state, "return_client", ReturnClient(), raising=False)
        stations.station_tariff("station", stations.StationTariff(tariff_id="t"), stations.TOKEN)
        source = svc.sources.request
        lose_response = False

        async def request(role, method, path, **kwargs):
            if role == "stations" and path == "/eject-powerbank":
                result = stations.eject(stations.Eject(**kwargs["json"]), stations.TOKEN)
                if lose_response:
                    raise SourceUnavailable("stations")
                return result
            if role == "stations" and path.startswith("/ejections/"):
                return stations.operation(path.split("/")[-1], stations.TOKEN)
            return await source(role, method, path, **kwargs)

        monkeypatch.setattr(svc.sources, "request", request)
        first = await active(svc, jobs)
        bank = first["powerbank_id"]
        physical = stations.ReturnBank(station_id="station", powerbank_id=bank)
        await asyncio.to_thread(stations.return_bank, physical, stations.TOKEN)
        second = await accepted(svc, "bob")
        await jobs.dispatch_tick()
        await deliver(svc, jobs)
        lose_response = True
        await jobs.issue_tick()
        assert stations.operation(str(second["id"]), stations.TOKEN)["powerbank_id"] == bank
        with pytest.raises(HTTPException):
            await asyncio.to_thread(stations.return_bank, physical, stations.TOKEN)
        with stations.state() as data:
            assert not data["returns_by_order"][str(second["id"])].get("delivered")
        await svc.pool.execute("UPDATE orders SET issue_check_at=now() WHERE id=$1", second["id"])
        await jobs.issue_tick()
        receipt = await asyncio.to_thread(stations.deliver_return, str(second["id"]))
        assert receipt == {"order_id": str(second["id"]), "status": "closed"}
        assert (await svc.info("bob", second["id"]))["status"] == "closed"


def test_old_ack_cannot_consume_the_next_return(tmp_path, monkeypatch):
    monkeypatch.setattr(stations, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(stations, "ROLE", "stations")

    def issue(order):
        return stations.eject(
            stations.Eject(station_id="some-station-id", operation_id=order), stations.TOKEN
        )

    bank = issue("first")["powerbank_id"]
    physical = stations.ReturnBank(station_id="some-station-id", powerbank_id=bank)
    first_delivery = True

    class Client:
        def post(self, url, json, **kwargs):
            nonlocal first_delivery
            order = json["order_id"]
            if order == "second":
                return httpx.Response(503)
            if first_delivery:
                first_delivery = False
                stations.deliver_return("first")
                assert issue("second")["powerbank_id"] == bank
                with pytest.raises(HTTPException):
                    stations.return_bank(physical, stations.TOKEN)
            return httpx.Response(200, json={"order_id": order, "status": "closed"})

    monkeypatch.setattr(stations.app.state, "return_client", Client(), raising=False)
    stations.return_bank(physical, stations.TOKEN)
    with stations.state() as data:
        assert data["returns_by_order"]["first"]["delivered"]
        assert not data["returns_by_order"]["second"].get("delivered")
