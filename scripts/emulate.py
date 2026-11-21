"""Constant-arrival-rate rental emulator. Reports all HTTP latencies and errors.

Requires the complete compose stack, never replaces dependencies with mocks in-process.
"""

import argparse
import asyncio
import collections
import html
import json
import math
import os
import time
from pathlib import Path
from uuid import uuid4

import httpx

from rental.auth import issue


def percentile(values, p):
    values = sorted(values)
    return values[max(0, math.ceil(len(values) * p) - 1)] if values else None


async def run(args):
    samples = collections.defaultdict(list)
    errors = collections.Counter()
    totals = collections.Counter()
    secret = os.getenv("AUTH_SECRET", "local-demo-auth-secret")
    service_token = os.getenv("SERVICE_TOKEN", "local-development-only")
    async with httpx.AsyncClient(timeout=10, limits=httpx.Limits(max_connections=300)) as client:
        if args.accelerated:
            headers = {"X-Service-Token": service_token}
            for url, payload in [
                (args.config + "/internal/configs", {"billing_period": 0.5, "retry_interval": 1}),
                (
                    args.tariffs + "/internal/tariffs/tariff18",
                    {"price_per_hour": 360000, "free_period_min": 0, "default_deposit": 30000},
                ),
            ]:
                result = await client.put(url, json=payload, headers=headers)
                result.raise_for_status()
            # Config is cached for a minute. Enable this before starting backend for immediate effect.
            await asyncio.sleep(61)

        async def call(label, method, path, **kwargs):
            begin = time.monotonic()
            try:
                response = await client.request(method, path, **kwargs)
                totals[f"{label}:{response.status_code}"] += 1
                if response.status_code >= 400:
                    errors[f"{label}:{response.status_code}"] += 1
                response.raise_for_status()
                return response.json() if response.content else None
            except httpx.HTTPError:
                errors[f"{label}:failed"] += 1
                raise
            finally:
                samples[label].append((time.monotonic() - begin) * 1000)

        async def rental(i):
            user = f"load-{uuid4()}"
            headers = {
                "Authorization": "Bearer " + issue(user, secret),
                "Idempotency-Key": str(uuid4()),
            }
            # A station per concurrent rental prevents artificially running out of mock stock.
            station = f"load-{i}"
            offer = await call(
                "offer",
                "POST",
                args.backend + "/v1/offers",
                headers=headers,
                json={"station_id": station},
            )
            order = await call(
                "start", "POST", args.backend + f"/v1/offers/{offer['id']}/orders", headers=headers
            )
            deadline = time.monotonic() + args.settle_timeout
            issuance_begin = time.monotonic()
            while True:
                info = await call(
                    "status", "GET", args.backend + f"/v1/orders/{order['id']}", headers=headers
                )
                if info["status"] == "active":
                    break
                if info["status"] == "failed" or time.monotonic() > deadline:
                    raise RuntimeError("issuance failed or timed out")
                await asyncio.sleep(0.1)
            samples["issuance_total"].append((time.monotonic() - issuance_begin) * 1000)
            for _ in range(args.views):
                await call("view", "GET", args.backend + "/v1/orders/current", headers=headers)
                await asyncio.sleep(args.rental_seconds / max(1, args.views))
            await call(
                "return",
                "POST",
                args.stations + "/internal/return-powerbank",
                headers={"X-Service-Token": service_token},
                json={"station_id": station, "powerbank_id": info["powerbank_id"]},
            )
            # Wait for actual settlement, not just the return HTTP acknowledgement.
            while True:
                final = await call(
                    "final", "GET", args.backend + f"/v1/orders/{order['id']}", headers=headers
                )
                if final["payment_status"] == "settled":
                    break
                if time.monotonic() > deadline:
                    raise RuntimeError("settlement timed out")
                await asyncio.sleep(0.1)
            totals["completed_rentals"] += 1

        started = time.monotonic()
        tasks = []
        for i in range(math.ceil(args.rps * args.seconds)):
            await asyncio.sleep(max(0, started + i / args.rps - time.monotonic()))
            tasks.append(asyncio.create_task(rental(i)))
        results = await asyncio.gather(*tasks, return_exceptions=True)
        failures = [str(r) for r in results if isinstance(r, BaseException)]
        report = {
            "arrival_rps": args.rps,
            "arrival_seconds": args.seconds,
            "views_per_rental": args.views,
            "elapsed_seconds": time.monotonic() - started,
            "totals": dict(totals),
            "errors": dict(errors),
            "rental_failures": failures,
            "latency_ms": {
                k: {
                    "count": len(v),
                    "p50": percentile(v, 0.5),
                    "p95": percentile(v, 0.95),
                    "p99": percentile(v, 0.99),
                    "max": max(v),
                }
                for k, v in samples.items()
            },
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2))
        rows = "".join(
            "<tr><td>"
            + html.escape(k)
            + "</td><td>"
            + str(v["count"])
            + "</td><td>"
            + f"{v['p95']:.1f}"
            + '</td><td><div style="background:#508de2;height:15px;width:'
            + str(min(800, v["p95"]))
            + 'px"></div></td></tr>'
            for k, v in report["latency_ms"].items()
        )
        args.output.with_suffix(".html").write_text(
            '<meta charset="utf-8"><title>Rental load report</title>'
            "<h1>Нагрузочное тестирование</h1><p>p95, мс. Ошибок сценариев: "
            + str(len(failures))
            + "</p><table><tr><th>Операция</th><th>Запросы</th><th>p95</th><th>Задержка</th></tr>"
            + rows
            + "</table>"
        )
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return bool(failures or errors)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend", default="http://localhost:8000")
    parser.add_argument("--stations", default="http://localhost:8101")
    parser.add_argument("--config", default="http://localhost:8104")
    parser.add_argument("--tariffs", default="http://localhost:8102")
    parser.add_argument(
        "--accelerated",
        action="store_true",
        help="Configure mock billing every .5s and wait for config refresh",
    )
    parser.add_argument("--rps", type=float, default=10)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--views", type=int, default=10)
    parser.add_argument("--rental-seconds", type=float, default=1)
    parser.add_argument("--settle-timeout", type=float, default=120)
    parser.add_argument("--output", type=Path, default=Path("reports/load.json"))
    args = parser.parse_args()
    if args.rps <= 0 or args.seconds <= 0 or args.views < 0:
        parser.error("rps and seconds must be positive, views non-negative")
    raise SystemExit(asyncio.run(run(args)))
