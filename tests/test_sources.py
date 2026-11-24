import asyncio

import httpx
import pytest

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
