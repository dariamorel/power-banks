from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

import asyncpg
import pytest

from rental.database import connect


async def test_upgrade_preserves_existing_buyout_threshold_and_closed_total(
    postgres_url, tmp_path, monkeypatch
):
    name = "upgrade_" + uuid4().hex
    parts = urlsplit(postgres_url)
    target = urlunsplit(parts._replace(path="/" + name))
    admin = await asyncpg.connect(postgres_url)
    await admin.execute(f"CREATE DATABASE {name}")
    pool = None
    try:
        legacy = tmp_path / "legacy"
        legacy.mkdir()
        for file in sorted(Path("migrations").glob("00[1-3]*.sql")):
            (legacy / file.name).write_text(file.read_text())
        monkeypatch.setenv("MIGRATIONS_DIR", str(legacy))
        pool = await connect(target)
        async with pool.acquire() as c:
            await c.execute("INSERT INTO configs(key,value) VALUES('max_debt_R','100'::jsonb)")
            for status, total, accrued in [("active", 0, 3), ("bought_out", 5, 10)]:
                offer, order = uuid4(), uuid4()
                await c.execute(
                    """INSERT INTO offers(id,user_id,station_id,tariff_id,price_per_hour,
                    free_period_min,deposit,status,expires_at)
                    VALUES($1,$2,'station','t',3600,0,0,'consumed',now()+interval '1 hour')""",
                    offer,
                    status,
                )
                await c.execute(
                    """INSERT INTO orders(id,offer_id,user_id,start_station_id,price_per_hour,
                    free_period_min,deposit,status,total_amount,accrued_amount,started_at,buyout_at,bought_out)
                    VALUES($1,$2,$3,'station',3600,0,0,$3,$4,$5,now()-interval '10 seconds',
                    now()-interval '5 seconds',$6)""",
                    order,
                    offer,
                    status,
                    total,
                    accrued,
                    status == "bought_out",
                )
        await pool.close()
        pool = None
        monkeypatch.setenv("MIGRATIONS_DIR", "migrations")
        pool = await connect(target)
        async with pool.acquire() as c:
            rows = await c.fetch("SELECT * FROM orders ORDER BY status")
            assert await c.fetchval("SELECT fetched_at='-infinity' FROM tariffs WHERE id='t'")
            with pytest.raises(asyncpg.ForeignKeyViolationError):
                await c.execute("UPDATE offers SET tariff_id='unknown'")
        assert all(row["buyout_limit"] == 5 for row in rows)
        assert rows[0]["buyout_at"] is None and rows[0]["next_charge_at"] > rows[0]["started_at"]
        assert rows[1]["waived_amount"] == 0
        assert rows[1]["accrued_amount"] == rows[1]["total_amount"] == 5
    finally:
        if pool:
            await pool.close()
        await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
        await admin.close()
