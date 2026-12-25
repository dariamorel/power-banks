"""Exercise the HTTP concurrency limit on one running backend replica."""

import asyncio
import json
import os
from uuid import uuid4

import asyncpg
import httpx
from prometheus_client.parser import text_string_to_metric_families

from rental.auth import issue


async def rejected_count(client):
    response = await client.get("/metrics")
    response.raise_for_status()
    return sum(
        sample.value
        for family in text_string_to_metric_families(response.text)
        for sample in family.samples
        if sample.name == "rental_http_requests_total"
        and sample.labels == {"method": "POST", "route": "overloaded", "status": "429"}
    )


async def run():
    limit = int(os.environ["MAX_CONCURRENT_REQUESTS"])
    user = f"overload-{uuid4()}"
    headers = {
        "Authorization": "Bearer " + issue(user, os.environ["AUTH_SECRET"]),
        "Idempotency-Key": user,
    }
    async with (
        httpx.AsyncClient(
            base_url="http://127.0.0.1:8000",
            timeout=15,
            limits=httpx.Limits(max_connections=limit + 1),
        ) as client,
        asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=1) as pool,
    ):
        before = await rejected_count(client)
        async with pool.acquire() as conn, conn.transaction():
            # Keep accepted requests in flight on this test user's lock until the extra
            # request gets a response. No station latency or gateway routing is involved.
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "debt-payment:" + user
            )
            tasks = [
                asyncio.create_task(client.post("/v1/me/debt/payments", headers=headers))
                for _ in range(limit + 1)
            ]
            done, _ = await asyncio.wait(tasks, timeout=8, return_when=asyncio.FIRST_COMPLETED)
        responses = await asyncio.gather(*tasks)
        rejected = [r for r in responses if r.status_code == 429]
        accepted = sum(r.status_code == 202 for r in responses)
        assert any(task.result().status_code == 429 for task in done), "limit was not reached"
        assert accepted and accepted + len(rejected) == limit + 1, [
            r.status_code for r in responses
        ]
        assert all(r.headers.get("Retry-After") == "1" for r in rejected)
        assert await rejected_count(client) - before == len(rejected)
        return {"limit": limit, "accepted": accepted, "rejected": len(rejected)}


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run())))
