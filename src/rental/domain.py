"""Money is integer kopecks. Policies are explicit and independent of transport."""

from datetime import datetime, timedelta
from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal


def accrued(order, now: datetime, paid: int = 0) -> int:
    if order.get("status") in ("closed", "bought_out", "failed"):
        return order["total_amount"]
    if not order["started_at"]:
        return 0
    end = order.get("finished_at") or now
    seconds = max(
        0,
        Decimal(str((end - order["started_at"]).total_seconds()))
        - Decimal(order["free_period_min"]) * 60,
    )
    amount = Decimal(order["price_per_hour"]) * seconds / 3600
    amount = int(amount.quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    # Accrual stops at buyout: R limits unpaid debt, not the rental's total cost.
    return min(paid + order["buyout_limit"], amount) if "buyout_limit" in order else amount


def debt_limit_at(order, paid: int = 0):
    if not order["started_at"] or not order["price_per_hour"]:
        return None
    # ROUND_HALF_UP reaches an integer amount at the preceding half-kopeck boundary.
    seconds = (Decimal(paid + order["buyout_limit"]) - Decimal("0.5")) * 3600
    micros = int((seconds * 1000000 / order["price_per_hour"]).to_integral_value(ROUND_CEILING))
    return order["started_at"] + timedelta(minutes=order["free_period_min"], microseconds=micros)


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
