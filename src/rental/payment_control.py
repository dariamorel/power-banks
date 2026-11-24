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
        async with self.pool.acquire() as c, c.transaction():
            row = await c.fetchrow(
                "SELECT *,clock_timestamp() AS current_time FROM payment_delivery_control WHERE id FOR UPDATE"
            )
            if row["generation"] != permit.generation:
                return
            if permit.probe:
                await c.execute("DELETE FROM payment_outcome_windows")
                await c.execute(
                    """UPDATE payment_delivery_control SET failures=0,paused_until=NULL,
                    probe_until=NULL,recovering_until=clock_timestamp()+$2::interval,
                    generation=generation+1,requests=0,window_started=clock_timestamp()
                    WHERE id AND generation=$1""",
                    permit.generation,
                    timedelta(seconds=cfg["retry_interval"]),
                )
            elif row["paused_until"] is None:
                await self._record(c, row, cfg, False)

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
            if permit.probe:
                await c.execute(
                    """UPDATE payment_delivery_control SET failures=$1,
                    paused_until=clock_timestamp()+$2::interval,probe_until=NULL,
                    recovering_until=NULL,generation=generation+1 WHERE id""",
                    row["failures"] + 1,
                    timedelta(seconds=cfg["retry_interval"]),
                )
            else:
                await self._record(c, row, cfg, True)

    async def _record(self, c, row, cfg, failed):
        now = row["current_time"]
        cutoff = now - timedelta(seconds=cfg["payments_error_window"])
        await c.execute(
            "DELETE FROM payment_outcome_windows WHERE bucket_start<date_trunc('second',$1::timestamptz)",
            cutoff,
        )
        await c.execute(
            """INSERT INTO payment_outcome_windows VALUES(date_trunc('second',$1::timestamptz),$2,$3)
            ON CONFLICT(bucket_start) DO UPDATE SET successes=payment_outcome_windows.successes+$2,
            failures=payment_outcome_windows.failures+$3""",
            now,
            int(not failed),
            int(failed),
        )
        total, failures = await c.fetchrow(
            "SELECT sum(successes+failures)::bigint,sum(failures)::bigint FROM payment_outcome_windows"
        )
        if (
            total >= cfg["payments_error_min_samples"]
            and failures / total > cfg["payments_error_threshold"]
        ):
            await c.execute(
                """UPDATE payment_delivery_control SET failures=$1,
                paused_until=clock_timestamp()+$2::interval,probe_until=NULL,
                recovering_until=NULL,generation=generation+1 WHERE id""",
                failures,
                timedelta(seconds=cfg["retry_interval"]),
            )
        else:
            await c.execute("UPDATE payment_delivery_control SET failures=$1 WHERE id", failures)

    async def record_result(self, cfg, *, failed):
        async with self.pool.acquire() as c, c.transaction():
            row = await c.fetchrow(
                "SELECT *,clock_timestamp() AS current_time FROM payment_delivery_control WHERE id FOR UPDATE"
            )
            if row["paused_until"] is None:
                await self._record(c, row, cfg, failed)

    async def temporary_failure(self, cfg):
        await self.record_result(cfg, failed=True)
