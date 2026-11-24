import asyncio

import asyncpg
import httpx
import pytest

from rental.app import app
from rental.auth import issue
from rental.cache import FreshLRU
from rental.domain import price
from rental.settings import Settings
from rental.sources import Sources, SourceUnavailable


async def test_expired_tariff_is_not_served_when_refresh_fails():
    clock = [0]
    cache = FreshLRU(1, lambda: clock[0])

    async def fetch():
        return 100

    assert await cache.get("t", 10, fetch) == 100
    clock[0] = 10

    async def offline():
        raise SourceUnavailable("tariffs")

    with pytest.raises(SourceUnavailable):
        await cache.get("t", 10, offline)


async def test_concurrent_refresh_does_not_fan_out():
    calls = 0
    cache = FreshLRU(2)

    async def fetch():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0)
        return 100

    assert await asyncio.gather(*(cache.get("t", 10, fetch) for _ in range(20))) == [100] * 20
    assert calls == 1


async def test_100_offers_for_missing_tariff_share_one_db_lookup(system, postgres_url, monkeypatch):
    service, _, world = system
    world.offline.add("tariffs")
    now = 100.0
    monkeypatch.setattr("rental.sources.monotonic", lambda: now)
    monkeypatch.setattr(app.state, "service", service, raising=False)
    reads = 0

    def count_tariff_reads(record):
        nonlocal reads
        if "from tariffs " in record.query.lower():
            reads += 1

    async def observe(connection):
        connection.add_query_logger(count_tariff_reads)

    async with (
        asyncpg.create_pool(postgres_url, min_size=1, max_size=4, setup=observe) as pool,
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://backend",
            headers={"Authorization": "Bearer " + issue("alice", "local-demo-auth-secret")},
        ) as client,
    ):
        monkeypatch.setattr(service.sources, "pool", pool)

        async def offer(key):
            return await client.post(
                "/v1/offers", json={"station_id": "station"}, headers={"Idempotency-Key": str(key)}
            )

        responses = await asyncio.gather(*(offer(i) for i in range(100)))
        assert all(
            r.status_code == 503 and r.json()["error"] == "TARIFF_UNAVAILABLE" for r in responses
        )
        assert reads == 1

        # A fresh DB copy appears while Tariffs is still offline.
        await pool.execute(
            """INSERT INTO tariffs(id,price_per_hour,free_period_min,default_deposit,fetched_at)
               VALUES('t',100,0,0,now())"""
        )
        now += 1.999
        assert (await offer("before-expiry")).status_code == 503
        assert reads == 1
        now = 102.0
        assert (await offer("at-expiry")).status_code == 201
        assert reads == 2


async def test_users_failure_uses_regular_deposit_and_no_subscription():
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(503))) as c:
        result = await Sources(Settings(), c).user("alice")
    assert result["has_subscribtion"] is False
    assert result["trusted"] is False
    assert result["pricing_mode"] == "greedy"
    assert price(
        {"slots": [{"empty": False, "charge": 100}]},
        result,
        {"price_per_hour": 10000, "free_period_min": 5, "default_deposit": 30000},
        {"price_coeff_settings": {"last_banks_increase": 1.5}},
    ) == (15000, 5, 30000)


async def test_config_retains_last_valid_value_after_outage():
    offline = False

    def respond(request):
        return httpx.Response(503) if offline else httpx.Response(200, json={"offer_ttl": 45})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as c:
        sources = Sources(Settings(), c)
        assert (await sources.config())["offer_ttl"] == 45
        offline = True
        sources._config_at = float("-inf")
        assert (await sources.config())["offer_ttl"] == 45


async def test_lru_evicts_least_recent_key():
    cache = FreshLRU(2)

    async def fetch():
        return 1

    for key in ["a", "b", "a", "c"]:
        await cache.get(key, 10, fetch)
    assert list(cache.items) == ["a", "c"]


async def test_warm_offers_do_not_rewrite_source_snapshots(system):
    service, _, _ = system
    await service.create_offer("one", "station", "first")
    queries = [
        "SELECT key,xmin::text FROM configs ORDER BY key",
        "SELECT id,xmin::text FROM tariffs ORDER BY id",
    ]
    before = [await service.pool.fetch(q) for q in queries]
    assert all(before)
    await service.create_offer("two", "station", "second")
    assert before == [await service.pool.fetch(q) for q in queries]


async def test_background_refresh_updates_cached_tariff_without_an_offer(system, monkeypatch):
    service, _, world = system
    sources = service.sources
    original = sources.request
    await sources.tariff("t", 600)

    async def changed(*args, **kwargs):
        value = await original(*args, **kwargs)
        return value | {"price_per_hour": 5000}

    monkeypatch.setattr(sources, "request", changed)
    await sources.refresh_tariffs()
    world.offline.add("tariffs")
    assert (await sources.tariff("t", 600))["price_per_hour"] == 5000
    saved = await service.pool.fetchrow(
        "SELECT price_per_hour,fetched_at FROM tariffs WHERE id='t'"
    )
    await sources.refresh_tariffs()
    assert (
        await service.pool.fetchrow("SELECT price_per_hour,fetched_at FROM tariffs WHERE id='t'")
        == saved
    )
    assert saved["price_per_hour"] == 5000


async def test_slow_refresh_leaves_other_fresh_tariffs_available():
    cache = FreshLRU(2)
    started, release = asyncio.Event(), asyncio.Event()

    async def fast():
        return 100

    async def slow():
        started.set()
        await release.wait()
        return 200

    await cache.get("a", 60, fast)
    loading = asyncio.create_task(cache.get("b", 60, slow))
    await started.wait()
    try:
        assert await asyncio.wait_for(cache.get("a", 60, fast), timeout=0.2) == 100
    finally:
        release.set()
        assert await loading == 200


@pytest.mark.parametrize(
    "invalid", ["maintenance", {"low_stock_threshold": -1}, {"last_banks_increase": "oops"}]
)
async def test_bad_pricing_never_overwrites_saved_config(system, invalid):
    svc, _, world = system
    source = svc.sources
    world.config["price_coeff_settings"]["last_banks_increase"] = 3
    good = await source.config()
    world.config["price_coeff_settings"] = invalid
    source._config_at = float("-inf")
    assert await source.config() == good
    world.offline.add("config")
    restored = Sources(source.settings, source.client, source.pool)
    await restored.restore()
    assert await restored.config() == good


async def test_only_expired_request_keys_are_removed(system):
    svc, jobs, _ = system
    await svc.create_offer("user-a", "station", "old")
    good = await svc.create_offer("user-b", "station", "fresh")
    await svc.pool.execute("UPDATE idempotency_keys SET expires_at=now() WHERE key='old'")
    await jobs.expire_request_keys()
    assert await svc.pool.fetchval("SELECT count(*) FROM offers") == 2
    assert await svc.pool.fetchval("SELECT count(*) FROM idempotency_keys") == 1
    assert await svc.create_offer("user-b", "station", "fresh") == good


async def test_wrong_tariff_id_is_rejected_before_caching(system, monkeypatch):
    service, _, world = system
    respond = world.respond

    def wrong_id(request):
        if request.url.path == "/tariff":
            return httpx.Response(
                200,
                json={
                    "id": "other",
                    "price_per_hour": 100,
                    "free_period_min": 0,
                    "default_deposit": 0,
                },
            )
        return respond(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(wrong_id)) as client:
        monkeypatch.setattr(service.sources, "client", client)
        with pytest.raises(SourceUnavailable):
            await service.create_offer("alice", "station", "wrong-tariff")
    assert await service.pool.fetchval("SELECT count(*) FROM tariffs") == 0
