"""Money is integer kopecks. Policies are explicit and independent of transport."""

from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal


def accrued(order, now: datetime, limit: int) -> int:
    if order.get("status") in ("closed", "bought_out", "failed"):
        return order["total_amount"]
    limit = order.get("buyout_limit", limit)
    if not order["started_at"]:
        return 0
    end = order.get("finished_at") or now
    seconds = max(
        0,
        Decimal(str((end - order["started_at"]).total_seconds()))
        - Decimal(order["free_period_min"]) * 60,
    )
    amount = Decimal(order["price_per_hour"]) * seconds / 3600
    return min(limit, int(amount.quantize(Decimal("1"), rounding=ROUND_HALF_UP)))


def operation_id(charge) -> str:
    return f"{charge['id']}:{charge['attempts']}"


def price(station, user, tariff, config):
    from decimal import Decimal

    count = sum(not slot["empty"] and slot.get("charge", 0) > 0 for slot in station["slots"])
    coefficient = config.get("price_coeff_settings") or {}
    hourly = tariff["price_per_hour"]
    if count <= coefficient.get("low_stock_threshold", 2):
        hourly = int(
            (Decimal(hourly) * Decimal(str(coefficient.get("last_banks_increase", 1)))).quantize(
                Decimal("1"), rounding=ROUND_HALF_UP
            )
        )
    return (
        hourly,
        max(tariff["free_period_min"], 30 if user["has_subscribtion"] else 0),
        (0 if user["trusted"] else tariff["default_deposit"]),
    )
