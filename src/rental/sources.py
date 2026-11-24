"""HTTP contracts adapted from the original data_requests.py."""

import asyncio
import json
import math
from collections import OrderedDict
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from time import monotonic

import httpx

from rental.cache import FreshLRU
from rental.domain import available_count
from rental.settings import Settings

TARIFF_MISS_TTL = 2  # seconds

# No billing formula or buyout interpretation is assumed here.
DEFAULT_CONFIG = {
    "offer_ttl": 300,
    "tariff_ttl": 600,
    "billing_period": 1800,
    "retry_interval": 60,
    "closed_debt_retry_interval": 3600,
    "closed_debt_retry_limit": 3,
    "payments_error_window": 1800,
    "payments_error_min_samples": 10,
    "payments_error_threshold": 0.2,
    "payments_requests_per_second": 150,
    "reserve_wait": 2,
    "max_debt_R": 300000,
    "max_debt_for_new_order": 300000,
    "price_coeff_settings": {"last_banks_increase": 1.5, "low_stock_threshold": 2},
}


def validated_config(values):
    merged = deepcopy(DEFAULT_CONFIG)
    merged.update(values)
    for name in (
        "offer_ttl",
        "tariff_ttl",
        "billing_period",
        "retry_interval",
        "closed_debt_retry_interval",
        "closed_debt_retry_limit",
        "payments_error_window",
        "payments_error_min_samples",
        "payments_requests_per_second",
        "reserve_wait",
        "max_debt_R",
        "max_debt_for_new_order",
    ):
        if (
            type(merged[name]) not in (int, float)
            or not math.isfinite(merged[name])
            or merged[name] <= 0
        ):
            raise ValueError(f"invalid config {name}")
    if type(merged["payments_requests_per_second"]) is not int:
        raise ValueError("payments_requests_per_second must be integer")
    for name in ("closed_debt_retry_limit", "payments_error_min_samples"):
        if type(merged[name]) is not int:
            raise ValueError(f"{name} must be integer")
    if not 0 < merged["payments_error_threshold"] < 1:
        raise ValueError("payments_error_threshold must be between zero and one")
    if type(merged["max_debt_for_new_order"]) is not int:
        raise ValueError("max_debt_for_new_order must be integer kopecks")
    if type(merged["max_debt_R"]) is not int:
        raise ValueError("max_debt_R must be integer kopecks")
    coeff = merged["price_coeff_settings"]
    if coeff is not None:
        if not isinstance(coeff, dict):
            raise ValueError("price_coeff_settings must be an object")
        threshold = coeff.get("low_stock_threshold", 2)
        factor = coeff.get("last_banks_increase", 1)
        if type(threshold) is not int or threshold < 0:
            raise ValueError("invalid low_stock_threshold")
        if type(factor) not in (int, float) or not math.isfinite(factor) or factor < 1:
            raise ValueError("invalid last_banks_increase")
    return merged


class SourceUnavailable(Exception):
    def __init__(self, name: str, status_code=None):
        self.name = name
        self.status_code = status_code
        super().__init__(f"{name.upper()}_UNAVAILABLE")


class Sources:
    def __init__(self, settings: Settings, client: httpx.AsyncClient, pool=None):
        self.settings, self.client = settings, client
        self.pool = pool
        self.tariffs = FreshLRU[dict](settings.cache_capacity)
        self._tariff_retry_at: OrderedDict[str, float] = OrderedDict()
        self._config = deepcopy(DEFAULT_CONFIG)
        self._config_at = float("-inf")
        self._config_lock = asyncio.Lock()

    async def restore(self):
        if self.pool:
            async with self.pool.acquire() as c:
                saved = await c.fetch("SELECT key,value FROM configs")
                try:
                    self._config = validated_config(
                        {row["key"]: json.loads(row["value"]) for row in saved}
                    )
                except (TypeError, ValueError, OverflowError):
                    pass  # A snapshot written by an older release may already be invalid.

    async def request(self, service: str, method: str, path: str, **kwargs):
        try:
            response = await self.client.request(
                method,
                self.settings.source_url(service) + path,
                timeout=self.settings.timeout_seconds,
                headers={"X-Service-Token": self.settings.service_token},
                **kwargs,
            )
            response.raise_for_status()
            result = response.json()
            if not isinstance(result, dict):
                raise ValueError("expected JSON object")
            if path == "/user-profile" and any(
                type(result.get(k)) is not bool for k in ("trusted", "has_subscribtion")
            ):
                raise ValueError("invalid user profile")
            if path == "/tariff" and (
                result.get("id") != kwargs["params"]["id"]
                or any(
                    type(result.get(k)) is not int or result[k] < 0
                    for k in ("price_per_hour", "free_period_min", "default_deposit")
                )
            ):
                raise ValueError("invalid tariff")
            if path == "/station-data" and (
                not isinstance(result.get("slots"), list) or "tariff_id" not in result
            ):
                raise ValueError("invalid station")
            if path == "/tariff":
                result["fetched_at"] = datetime.now(timezone.utc)
            return result
        except httpx.HTTPStatusError as exc:
            raise SourceUnavailable(service, exc.response.status_code) from exc
        except (httpx.HTTPError, ValueError) as exc:
            raise SourceUnavailable(service) from exc

    async def config(self) -> dict:
        async with self._config_lock:
            if monotonic() - self._config_at >= 60:
                try:
                    fetched = await self.request("config", "GET", "/configs")
                    merged = validated_config(fetched)
                    if self.pool:
                        await self.pool.executemany(
                            """INSERT INTO configs VALUES($1,$2::jsonb,now())
                            ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=now()
                            WHERE configs.value IS DISTINCT FROM EXCLUDED.value""",
                            [(name, json.dumps(value)) for name, value in merged.items()],
                        )
                    self._config = merged
                except (SourceUnavailable, ValueError, TypeError, OverflowError):
                    pass  # Config alone may use the last valid value, even after one minute.
                self._config_at = monotonic()
            return deepcopy(self._config)

    async def station(self, station_id: str):
        station = await self.request("stations", "GET", "/station-data", params={"id": station_id})
        # The starter Stations API supplies only slots.
        if "available_count" not in station:
            station["available_count"] = available_count(station["slots"])
        return station

    async def user(self, user_id: str):
        try:
            result = await self.request("users", "GET", "/user-profile", params={"id": user_id})
            return result | {"pricing_mode": "normal"}
        except SourceUnavailable:
            return {
                "id": user_id,
                "has_subscribtion": False,
                "trusted": False,
                "pricing_mode": "greedy",
            }

    async def fetch_tariff(self, tariff_id):
        value = await self.request("tariffs", "GET", "/tariff", params={"id": tariff_id})
        if self.pool:
            await self.pool.execute(
                """INSERT INTO tariffs(id,price_per_hour,free_period_min,default_deposit,fetched_at)
                VALUES($1,$2,$3,$4,$5) ON CONFLICT(id) DO UPDATE SET
                price_per_hour=EXCLUDED.price_per_hour,free_period_min=EXCLUDED.free_period_min,
                default_deposit=EXCLUDED.default_deposit,fetched_at=EXCLUDED.fetched_at
                WHERE tariffs.fetched_at < EXCLUDED.fetched_at""",
                tariff_id,
                value["price_per_hour"],
                value["free_period_min"],
                value["default_deposit"],
                value["fetched_at"],
            )
        self._tariff_retry_at.pop(tariff_id, None)
        return value

    async def refresh_tariffs(self):
        for tariff_id in list(self.tariffs.items):
            try:
                await self.tariffs.refresh(tariff_id, self.fetch_tariff)
            except SourceUnavailable:
                continue  # Keep the original expiry for this tariff.

    async def tariff(self, tariff_id: str, ttl: float):
        async def fetch():
            # FreshLRU holds the lock for this tariff until fetch completes.
            if monotonic() < self._tariff_retry_at.get(tariff_id, -math.inf):
                raise SourceUnavailable("tariffs")
            try:
                return await self.fetch_tariff(tariff_id)
            except SourceUnavailable:
                if self.pool:
                    async with self.pool.acquire() as c:
                        row = await c.fetchrow(
                            "SELECT * FROM tariffs WHERE id=$1 AND fetched_at>$2",
                            tariff_id,
                            datetime.now(timezone.utc) - timedelta(seconds=ttl),
                        )
                        if row:
                            return dict(row)
                    self._tariff_retry_at[tariff_id] = monotonic() + TARIFF_MISS_TTL
                    self._tariff_retry_at.move_to_end(tariff_id)
                    if len(self._tariff_retry_at) > self.tariffs.capacity:
                        self._tariff_retry_at.popitem(last=False)
                raise

        value = await self.tariffs.get(tariff_id, ttl, fetch)
        if datetime.now(timezone.utc) - value["fetched_at"] >= timedelta(seconds=ttl):
            self.tariffs.items.pop(tariff_id, None)
            value = await self.tariffs.get(tariff_id, ttl, fetch)
        return value

    async def offer_inputs(self, station_id: str, user_id: str):
        station, user, config = await asyncio.gather(
            self.station(station_id), self.user(user_id), self.config()
        )
        tariff = await self.tariff(station["tariff_id"], config["tariff_ttl"])
        return station, user, tariff, config
