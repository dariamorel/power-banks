"""Direct checks for individual RFC and team 8 requirements."""

import logging
from uuid import UUID

import httpx
import pytest
from prometheus_client.parser import text_string_to_metric_families
from test_rental import active, age, deliver
from test_review_regressions import drain

from rental import sources as source_module
from rental.auth import issue
from rental.cache import FreshLRU
from rental.database import connect
from rental.service import utcnow
from rental.settings import Settings
from rental.sources import Sources, SourceUnavailable


async def test_offer_contains_station_tariff_user_and_frozen_price(system):
    s, _, world = system
    world.banks = ["first", "second"]
    offer = await s.create_offer("alice", "chosen-station", "snapshot")
    assert offer["user_id"] == "alice"
    assert offer["station_id"] == "chosen-station"
    assert offer["tariff_id"] == "t"
    assert (offer["price_per_hour"], offer["free_period_min"], offer["deposit"]) == (5400, 0, 0)
    world.config["price_coeff_settings"]["last_banks_increase"] = 3
    s.sources._config_at = float("-inf")
    await s.sources.config()
    saved = await s.offer("alice", UUID(offer["id"]))
    assert saved["price_per_hour"] == 5400


async def test_rental_info_http_contains_tariff_time_accrued_cost_and_debt(system):
    from rental.app import app

    s, jobs, _ = system
    order = await active(s, jobs)
    await age(s, order, 10)
    app.state.service = s
    headers = {"Authorization": "Bearer " + issue("alice", "local-demo-auth-secret")}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://backend"
    ) as client:
        for path in ("/v1/orders/current", f"/v1/orders/{order['id']}"):
            response = await client.get(path, headers=headers)
            assert response.status_code == 200
            info = response.json()
            assert info["id"] == str(order["id"])
            assert info["status"] == "active"
            assert info["started_at"] and info["powerbank_id"]
            assert info["duration_seconds"] >= 10
            assert info["accrued_amount"] >= 10
            assert info["debt"] == info["accrued_amount"] - info["paid_amount"]
            for field in ("price_per_hour", "free_period_min", "deposit"):
                assert info[field] == order[field]
            assert info["next_charge_at"]


async def test_two_periodic_payments_charge_only_new_accrual_before_return(system):
    s, jobs, _ = system
    order = await active(s, jobs)
    await age(s, order, 10)
    await jobs.tick()
    first = [cmd for cmd in await deliver(s, jobs) if cmd["command"] == "charge_payment"]
    assert len(first) == 1
    paid_before = (await s.info("alice", order["id"]))["paid_amount"]
    await age(s, order, 20)
    await jobs.tick()
    second = [cmd for cmd in await deliver(s, jobs) if cmd["command"] == "charge_payment"]
    assert len(second) == 1
    assert first[0]["operation_id"] != second[0]["operation_id"]
    info = await s.info("alice", order["id"])
    assert info["status"] == "active" and info["finished_at"] is None
    assert info["paid_amount"] == paid_before + second[0]["amount"]
    assert 0 < second[0]["amount"] < info["paid_amount"]
    assert info["debt"] == 0


async def test_stations_outage_blocks_start_of_existing_offer(system):
    s, _, world = system
    offer = await s.create_offer("alice", "station", "before-outage")
    world.offline.add("stations")
    with pytest.raises(SourceUnavailable) as error:
        await s.start("alice", UUID(offer["id"]))
    assert error.value.name == "stations"
    async with s.pool.acquire() as c:
        assert await c.fetchval("SELECT count(*) FROM orders") == 0
        assert (
            await c.fetchval("SELECT status FROM offers WHERE id=$1", UUID(offer["id"])) == "active"
        )


async def test_config_refreshes_at_60_seconds_and_not_earlier(monkeypatch):
    clock, calls = [0.0], []
    monkeypatch.setattr(source_module, "monotonic", lambda: clock[0])

    def respond(request):
        calls.append(clock[0])
        return httpx.Response(200, json={"offer_ttl": 45 if len(calls) == 1 else 90})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        sources = Sources(Settings(), client)
        assert (await sources.config())["offer_ttl"] == 45
        clock[0] = 59.999
        assert (await sources.config())["offer_ttl"] == 45
        assert calls == [0.0]
        clock[0] = 60.0
        assert (await sources.config())["offer_ttl"] == 90
        assert calls == [0.0, 60.0]
        clock[0] = 119.999
        await sources.config()
        assert len(calls) == 2
        clock[0] = 120.0
        await sources.config()
        assert calls == [0.0, 60.0, 120.0]


async def test_tariff_expires_at_600_seconds_and_ttl_changes_through_config(monkeypatch):
    clock, offline, config = [0.0], [False], [{}]
    monkeypatch.setattr(source_module, "monotonic", lambda: clock[0])

    def respond(request):
        if request.url.path == "/configs":
            return httpx.Response(200, json=config[0])
        if offline[0]:
            return httpx.Response(503)
        return httpx.Response(
            200,
            json={"id": "t", "price_per_hour": 100, "free_period_min": 5, "default_deposit": 300},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        sources = Sources(Settings(), client)
        sources.tariffs = FreshLRU(2, lambda: clock[0])
        cfg = await sources.config()
        assert cfg["tariff_ttl"] == 600
        await sources.tariff("t", cfg["tariff_ttl"])
        offline[0] = True
        clock[0] = 599.999
        assert (await sources.tariff("t", cfg["tariff_ttl"]))["id"] == "t"
        clock[0] = 600.0
        with pytest.raises(SourceUnavailable):
            await sources.tariff("t", cfg["tariff_ttl"])
        config[0] = {"tariff_ttl": 60}
        cfg = await sources.config()
        assert cfg["tariff_ttl"] == 60
        offline[0] = False
        await sources.tariff("t", cfg["tariff_ttl"])
        offline[0] = True
        clock[0] = 659.999
        await sources.tariff("t", cfg["tariff_ttl"])
        clock[0] = 660.0
        with pytest.raises(SourceUnavailable):
            await sources.tariff("t", cfg["tariff_ttl"])


async def test_order_over_1kb_is_retained_after_return_and_pool_reconnect(system, postgres_url):
    s, jobs, world = system
    bank = "powerbank-" + "x" * 1024
    world.banks = [bank]
    order = await active(s, jobs)
    await s.returned("station", bank, utcnow(), order["id"])
    await drain(s, jobs)
    expected = await s.info("alice", order["id"])
    recovered = await connect(postgres_url)
    try:
        async with recovered.acquire() as c:
            row = await c.fetchrow(
                "SELECT o.*,pg_column_size(o) AS stored_bytes FROM orders o WHERE id=$1",
                order["id"],
            )
        assert row["stored_bytes"] >= 1024
        assert row["powerbank_id"] == bank
        assert row["status"] == "closed" and row["settled_at"]
        assert row["total_amount"] == expected["total_amount"]
        assert row["started_at"] == expected["started_at"]
    finally:
        await recovered.close()


async def test_monitoring_counts_requests_errors_latency_and_logs_payment_results(system, caplog):
    from rental.app import app

    s, jobs, _ = system
    with caplog.at_level(logging.INFO, logger="rental.service"):
        await active(s, jobs)
    assert any(
        "payment_result" in r.message
        and "operation_id=" in r.message
        and "status=succeeded" in r.message
        for r in caplog.records
    )
    app.state.service = s

    def samples(body):
        return {
            (sample.name, tuple(sorted(sample.labels.items()))): sample.value
            for family in text_string_to_metric_families(body)
            for sample in family.samples
        }

    def value(body, name, route, **labels):
        return body.get(
            (name, tuple(sorted({"method": "GET", "route": route, **labels}.items()))), 0
        )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://backend"
    ) as client:
        before = samples((await client.get("/metrics")).text)
        assert (
            await client.get(
                "/v1/orders/current",
                headers={"Authorization": "Bearer " + issue("alice", "local-demo-auth-secret")},
            )
        ).status_code == 200
        assert (await client.get("/v1/me/debt")).status_code == 401
        after = samples((await client.get("/metrics")).text)
    assert (
        value(after, "rental_http_requests_total", "/v1/orders/current", status="200")
        == value(before, "rental_http_requests_total", "/v1/orders/current", status="200") + 1
    )
    assert (
        value(after, "rental_http_requests_total", "/v1/me/debt", status="401")
        == value(before, "rental_http_requests_total", "/v1/me/debt", status="401") + 1
    )
    assert (
        value(after, "rental_http_duration_seconds_count", "/v1/orders/current")
        == value(before, "rental_http_duration_seconds_count", "/v1/orders/current") + 1
    )
