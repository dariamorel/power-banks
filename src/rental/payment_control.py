"""Database-backed shared pause, recovery probe and request budget for Payments."""

from dataclasses import dataclass
from datetime import timedelta


@dataclass(frozen=True)
class Permit:
    generation: int
    probe: bool


class PaymentControl:
    def __init__(self, pool):
        self.pool = pool

    async def acquire(self, cfg, *, probe=False):
        # Commit before network I/O. No control-row lock is held during requests.
        async with self.pool.acquire() as c, c.transaction():
            row = await c.fetchrow(
                "SELECT *,clock_timestamp() AS current_time FROM payment_delivery_control "
                "WHERE id FOR UPDATE"
            )
            now = row["current_time"]
            if row["paused_until"] is not None:
                if (
                    not probe
                    or row["paused_until"] > now
                    or (row["probe_until"] and row["probe_until"] > now)
                ):
                    return None
                await c.execute(
                    "UPDATE payment_delivery_control SET probe_until=$1 WHERE id",
                    now + timedelta(seconds=cfg["retry_interval"]),
                )
                return Permit(row["generation"], True)
            limit = int(cfg["payments_requests_per_second"])
            if row["recovering_until"] and row["recovering_until"] > now:
                limit = min(limit, 1)
            count = row["requests"] if (now - row["window_started"]).total_seconds() < 1 else 0
            if count >= limit:
                return None
            await c.execute(
                "UPDATE payment_delivery_control SET requests=$1,window_started=$2 WHERE id",
                count + 1,
                row["window_started"] if count else now,
            )
            return Permit(row["generation"], False)

    async def success(self, permit, cfg):
        async with self.pool.acquire() as c:
            if permit.probe:
                await c.execute(
                    """UPDATE payment_delivery_control SET failures=0,paused_until=NULL,
                    probe_until=NULL,recovering_until=clock_timestamp()+$2::interval,
                    generation=generation+1,requests=0,window_started=clock_timestamp()
                    WHERE id AND generation=$1""",
                    permit.generation,
                    timedelta(seconds=cfg["retry_interval"]),
                )
            else:
                await c.execute(
                    "UPDATE payment_delivery_control SET failures=0 "
                    "WHERE id AND generation=$1 AND paused_until IS NULL",
                    permit.generation,
                )

    async def failure(self, permit, cfg):
        async with self.pool.acquire() as c, c.transaction():
            row = await c.fetchrow(
                "SELECT *,clock_timestamp() AS current_time FROM payment_delivery_control "
                "WHERE id FOR UPDATE"
            )
            if row["generation"] != permit.generation or (
                row["paused_until"] is not None and not permit.probe
            ):
                return
            failures = row["failures"] + 1
            recovering = (
                row["recovering_until"] is not None
                and row["recovering_until"] > row["current_time"]
            )
            if permit.probe or failures >= 3 or recovering:
                await c.execute(
                    """UPDATE payment_delivery_control SET failures=$1,
                    paused_until=clock_timestamp()+$2::interval,probe_until=NULL,
                    recovering_until=NULL,generation=generation+1 WHERE id""",
                    failures,
                    timedelta(seconds=cfg["retry_interval"]),
                )
            else:
                await c.execute(
                    "UPDATE payment_delivery_control SET failures=$1 WHERE id", failures
                )

    async def temporary_failure(self, cfg):
        async with self.pool.acquire() as c:
            generation = await c.fetchval(
                "SELECT generation FROM payment_delivery_control WHERE id AND paused_until IS NULL"
            )
        if generation is not None:
            await self.failure(Permit(generation, False), cfg)
