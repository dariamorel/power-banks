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


def slo_violations(samples, limits):
    return {
        label: {"actual_p95_ms": percentile(values, 0.95), "limit_ms": limits[label]}
        for label, values in samples.items()
        if values and label in limits and percentile(values, 0.95) > limits[label]
    }


async def run(args):
    samples = collections.defaultdict(list)
    errors = collections.Counter()
    totals = collections.Counter()
    traffic = collections.defaultdict(collections.Counter)
    offer_arrivals = []
    load_started = None
    secret = os.getenv("AUTH_SECRET", "local-demo-auth-secret")
    tariff_id = "accelerated-" + str(uuid4())
    run_id = str(uuid4())
    limits = json.loads(args.slo.read_text())
    service_token = os.getenv("SERVICE_TOKEN", "local-development-only")
    async with httpx.AsyncClient(timeout=10, limits=httpx.Limits(max_connections=300)) as client:
        if args.accelerated:
            headers = {"X-Service-Token": service_token}
            for url, payload in [
                (args.config + "/internal/configs", {"billing_period": 0.5, "retry_interval": 1}),
                (
                    args.tariffs + "/internal/tariffs/" + tariff_id,
                    {"price_per_hour": 360000, "free_period_min": 0, "default_deposit": 0},
                ),
            ]:
                result = await client.put(url, json=payload, headers=headers)
                result.raise_for_status()
            # Config is cached for a minute. Enable this before starting backend for immediate effect.
            await asyncio.sleep(getattr(args, "config_wait_seconds", 61))

        async def call(label, method, path, **kwargs):
            begin = time.monotonic()
            if load_started is not None:
                offset = begin - load_started
                traffic[int(offset)][label] += 1
                if label == "offer":
                    offer_arrivals.append(offset)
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

        async def rental(i, debt_mode=False):
            user = f"load-{uuid4()}"
            headers = {
                "Authorization": "Bearer " + issue(user, secret),
                "Idempotency-Key": str(uuid4()),
            }
            # Reuse a pool of stations, rather than creating a new physical station per order.
            station_index = i % 20 if isinstance(i, int) else i
            station = f"load-{run_id}-{station_index}"
            admin = {"X-Service-Token": service_token}
            if debt_mode:
                response = await client.put(
                    args.payments + f"/internal/balances/{user}", headers=admin, json={"amount": 0}
                )
                response.raise_for_status()
            offer = await call(
                "offer",
                "POST",
                args.backend + "/v1/offers",
                headers=headers,
                json={"station_id": station},
            )
            if args.accelerated and (
                offer["price_per_hour"] != 360000
                or offer["free_period_min"] != 0
                or offer["deposit"] != 0
            ):
                raise RuntimeError("accelerated tariff was not applied")
            issuance_begin = time.monotonic()
            order = await call(
                "start", "POST", args.backend + f"/v1/offers/{offer['id']}/orders", headers=headers
            )
            deadline = time.monotonic() + args.settle_timeout
            poll_delay = 0.25
            while True:
                info = await call(
                    "status", "GET", args.backend + f"/v1/orders/{order['id']}", headers=headers
                )
                if info["status"] == "active":
                    break
                if info["status"] == "failed" or time.monotonic() > deadline:
                    raise RuntimeError("issuance failed or timed out")
                await asyncio.sleep(poll_delay)
                poll_delay = min(1.0, poll_delay * 2)
            samples["issuance_total"].append((time.monotonic() - issuance_begin) * 1000)
            if debt_mode:
                while True:
                    debt = await call(
                        "status", "GET", args.backend + f"/v1/orders/{order['id']}", headers=headers
                    )
                    response = await client.get(
                        args.payments + f"/internal/orders/{order['id']}/operations", headers=admin
                    )
                    response.raise_for_status()
                    if debt["debt"] > 0 and any(
                        op["command"] == "charge_payment" and op["status"] == "failed"
                        for op in response.json()
                    ):
                        break
                    if time.monotonic() > deadline:
                        raise RuntimeError("debt did not appear during rental")
                    await asyncio.sleep(0.1)
                response = await client.put(
                    args.payments + f"/internal/balances/{user}",
                    headers=admin,
                    json={"amount": 1000000},
                )
                response.raise_for_status()
            for _ in range(args.views):
                await call("view", "GET", args.backend + "/v1/orders/current", headers=headers)
                await asyncio.sleep(args.rental_seconds / max(1, args.views))
            if args.accelerated:
                while True:
                    periodic = await call(
                        "status", "GET", args.backend + f"/v1/orders/{order['id']}", headers=headers
                    )
                    if periodic["paid_amount"] > 0:
                        break
                    if time.monotonic() > deadline:
                        raise RuntimeError("no periodic payment before physical return")
                    await asyncio.sleep(0.1)
                totals["periodic_payment_verified"] += 1
            if debt_mode:
                while True:
                    response = await client.get(
                        args.payments + f"/internal/orders/{order['id']}/operations", headers=admin
                    )
                    response.raise_for_status()
                    operations = response.json()
                    failed = {
                        op["operation_id"].split(":")[0]
                        for op in operations
                        if op["command"] == "charge_payment" and op["status"] == "failed"
                    }
                    if any(
                        op["operation_id"].split(":")[0] in failed and op["status"] == "succeeded"
                        for op in operations
                    ):
                        break
                    if time.monotonic() > deadline:
                        raise RuntimeError("no successful new attempt after debt top-up")
                    await asyncio.sleep(0.1)
                totals["debt_retry_verified"] += 1
            await call(
                "return",
                "POST",
                args.stations + "/internal/return-powerbank",
                headers={"X-Service-Token": service_token},
                json={"station_id": station, "powerbank_id": info["powerbank_id"]},
            )
            # Wait for settlement without polling at the rate of the user-facing views.
            poll_delay = 0.25
            while True:
                final = await call(
                    "final", "GET", args.backend + f"/v1/orders/{order['id']}", headers=headers
                )
                if final["payment_status"] == "settled":
                    break
                if time.monotonic() > deadline:
                    raise RuntimeError("settlement timed out")
                await asyncio.sleep(poll_delay)
                poll_delay = min(1.0, poll_delay * 2)
            totals["completed_rentals"] += 1

        station_indices = list(range(min(20, math.ceil(args.rps * args.seconds))))
        if args.debt_scenario:
            station_indices.append("debt-probe")
        for index in station_indices:
            response = await client.put(
                args.stations + f"/internal/stations/load-{run_id}-{index}/tariff",
                headers={"X-Service-Token": service_token},
                json={"tariff_id": tariff_id if args.accelerated else "tariff18"},
            )
            response.raise_for_status()

        if args.debt_scenario:
            if not args.accelerated:
                raise ValueError("--debt-scenario requires --accelerated")
            await rental("debt-probe", debt_mode=True)
        started = time.monotonic()
        load_started = started
        tasks = []
        for i in range(math.ceil(args.rps * args.seconds)):
            await asyncio.sleep(max(0, started + i / args.rps - time.monotonic()))
            tasks.append(asyncio.create_task(rental(i)))
        results = await asyncio.gather(*tasks, return_exceptions=True)
        failures = [str(r) for r in results if isinstance(r, BaseException)]
        violations = slo_violations(samples, limits)
        report = {
            "run_id": run_id,
            "slo_violations": violations,
            "slo_limits_ms": limits,
            "arrival_rps": args.rps,
            "arrival_seconds": args.seconds,
            "views_per_rental": args.views,
            "elapsed_seconds": time.monotonic() - started,
            "observed_offer_arrival_rps": (
                len(offer_arrivals) / (max(offer_arrivals) + 1 / args.rps) if offer_arrivals else 0
            ),
            "requests_per_second": {
                str(second): dict(counts) for second, counts in sorted(traffic.items())
            },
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
            + ". Нарушений p95: "
            + str(len(violations))
            + f". Новых аренд/с: {report['observed_offer_arrival_rps']:.2f}"
            + "</p><table><tr><th>Операция</th><th>Запросы</th><th>p95</th><th>Задержка</th></tr>"
            + rows
            + "</table>"
        )
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return bool(failures or errors or violations)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--backend", default="http://localhost:8000")
    parser.add_argument("--stations", default="http://localhost:8101")
    parser.add_argument("--slo", type=Path, default=Path("config/latency_slo.json"))
    parser.add_argument("--payments", default="http://localhost:8105")
    parser.add_argument("--debt-scenario", action="store_true")
    parser.add_argument("--config", default="http://localhost:8104")
    parser.add_argument("--tariffs", default="http://localhost:8102")
    parser.add_argument(
        "--accelerated",
        action="store_true",
        help="Configure mock billing every .5s and wait for config refresh",
    )
    parser.add_argument("--rps", type=float, default=10)
    parser.add_argument(
        "--config-wait-seconds",
        type=float,
        default=61,
        help="Use 0 only after restarting backend with accelerated config already set",
    )
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--views", type=int, default=10)
    parser.add_argument("--rental-seconds", type=float, default=1)
    parser.add_argument("--settle-timeout", type=float, default=120)
    parser.add_argument("--output", type=Path, default=Path("reports/load.json"))
    args = parser.parse_args()
    if args.rps <= 0 or args.seconds <= 0 or args.views < 0 or args.config_wait_seconds < 0:
        parser.error("rps and seconds must be positive, views non-negative")
    raise SystemExit(asyncio.run(run(args)))
