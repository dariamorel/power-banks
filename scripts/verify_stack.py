"""Acceptance/fault checks against the real, isolated Compose stack.

Temporarily changes mock configuration and stops services. Run on disposable test data.
Always restores sources, configuration and stopped services, including on failure.
"""

import argparse
import asyncio
import json
import os
import time
from pathlib import Path
from uuid import uuid4

import httpx

from rental.auth import issue


async def run(args):
    root = args.base.rstrip("/")
    admin = {"X-Service-Token": os.getenv("SERVICE_TOKEN", "local-development-only")}
    secret = os.getenv("AUTH_SECRET", "local-demo-auth-secret")
    prefix = "accept-" + str(uuid4())
    checks = []
    stopped = set()
    initial_config = None

    def endpoint(port, path):
        return f"{root}:{port + args.port_offset}{path}"

    async with httpx.AsyncClient(timeout=15, limits=httpx.Limits(max_connections=450)) as client:

        async def request(port, method, path, expected=200, user=None, **kwargs):
            headers = dict(admin)
            if user:
                headers["Authorization"] = "Bearer " + issue(user, secret)
                headers["Idempotency-Key"] = kwargs.pop("key", str(uuid4()))
            response = await client.request(method, endpoint(port, path), headers=headers, **kwargs)
            assert response.status_code == expected, (path, response.status_code, response.text)
            return response.json() if response.content else None

        async def compose(*command):
            proc = await asyncio.create_subprocess_exec(
                args.docker,
                "compose",
                "-p",
                args.project,
                *command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            output, _ = await proc.communicate()
            assert proc.returncode == 0, output.decode()
            return output.decode().strip()

        async def stop(name):
            stopped.add(name)
            await compose("stop", name)

        async def start(name):
            await compose("start", name)
            stopped.discard(name)
            port = {"backend": 8000, "payments": 8105, "stations": 8101}.get(name)
            if port:
                for _ in range(100):
                    try:
                        await request(port, "GET", "/health")
                        break
                    except (httpx.HTTPError, AssertionError):
                        await asyncio.sleep(0.2)
                else:
                    raise AssertionError(f"{name} did not recover")

        async def fault(port, offline):
            await request(port, "PUT", "/internal/faults", json={"offline": offline})

        async def offer(user=None, station=None, **kwargs):
            user = user or prefix + "-" + str(uuid4())
            station = station or "some-station-id"
            value = await request(
                8000,
                "POST",
                "/v1/offers",
                expected=kwargs.pop("expected", 201),
                user=user,
                json={"station_id": station},
                **kwargs,
            )
            return user, station, value

        async def info(user, order):
            return await request(8000, "GET", f"/v1/orders/{order['id']}", user=user)

        async def until(user, order, predicate, timeout=35):
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                value = await info(user, order)
                if predicate(value):
                    return value
                await asyncio.sleep(0.15)
            raise AssertionError(f"condition not reached: {value}")

        async def activate(user, value):
            order = await request(
                8000, "POST", f"/v1/offers/{value['id']}/orders", user=user, expected=201
            )
            return await until(user, order, lambda o: o["status"] == "active")

        async def finish(user, station, order):
            await request(
                8101,
                "POST",
                "/internal/return-powerbank",
                json={"station_id": station, "powerbank_id": order["powerbank_id"]},
            )
            final = await until(user, order, lambda o: o["payment_status"] == "settled")
            assert final["paid_amount"] == final["accrued_amount"] and final["debt"] == 0, final
            return final

        async def check(name, action):
            if args.case and action.__name__ not in args.case:
                return
            begin = time.monotonic()
            try:
                details = await action()
                checks.append(
                    {
                        "check": name,
                        "passed": True,
                        "seconds": round(time.monotonic() - begin, 3),
                        "details": details,
                    }
                )
                print(f"PASS {name}", flush=True)
            except Exception as exc:
                checks.append({"check": name, "passed": False, "error": str(exc)})
                raise
            finally:
                args.output.parent.mkdir(parents=True, exist_ok=True)
                args.output.write_text(json.dumps({"checks": checks}, ensure_ascii=False, indent=2))

        try:
            initial_config = await request(8104, "GET", "/configs")
            # Short periods exercise team 8 without changing production defaults.
            await request(
                8104,
                "PUT",
                "/internal/configs",
                json={
                    "offer_ttl": 4,
                    "tariff_ttl": 5,
                    "billing_period": 1,
                    "retry_interval": 1,
                },
            )
            await compose("restart", "backend")
            await start("backend")

            async def auth():
                r = await client.get(endpoint(8000, "/v1/orders/current"))
                assert r.status_code == 401
                r = await client.post(
                    endpoint(8000, "/internal/payment-results"),
                    json={"operation_id": "x", "status": "succeeded"},
                )
                assert r.status_code == 401

            await check("authentication", auth)

            async def idempotency():
                user, station, value = await offer(key="same")
                replay = await request(
                    8000,
                    "POST",
                    "/v1/offers",
                    expected=201,
                    user=user,
                    key="same",
                    json={"station_id": station},
                )
                assert value == replay
                orders = await asyncio.gather(
                    *(
                        request(
                            8000,
                            "POST",
                            f"/v1/offers/{value['id']}/orders",
                            user=user,
                            expected=201,
                        )
                        for _ in range(10)
                    )
                )
                assert len({o["id"] for o in orders}) == 1
                active = await until(user, orders[0], lambda o: o["status"] == "active")
                first = await finish(user, station, active)
                second = await finish(user, station, active)
                assert first["finished_at"] == second["finished_at"]
                return {"concurrent_starts": 10, "orders": 1, "return_replayed": True}

            await check("idempotent start and physical return", idempotency)

            async def stock_race():
                station = prefix + "-race"
                await request(
                    8101,
                    "PUT",
                    f"/internal/stations/{station}/tariff",
                    json={"tariff_id": "tariff18"},
                )
                offers = await asyncio.gather(*(offer(station=station) for _ in range(21)))
                orders = await asyncio.gather(
                    *(
                        request(
                            8000,
                            "POST",
                            f"/v1/offers/{value['id']}/orders",
                            user=user,
                            expected=201,
                        )
                        for user, _, value in offers
                    )
                )
                finished = await asyncio.gather(
                    *(
                        until(user, order, lambda o: o["status"] in ("active", "failed"))
                        for (user, _, _), order in zip(offers, orders, strict=True)
                    )
                )
                active = [o for o in finished if o["status"] == "active"]
                assert len(active) == 20 and len({o["powerbank_id"] for o in active}) == 20
                for (user, _, _), order in zip(offers, finished, strict=True):
                    if order["status"] == "active":
                        await finish(user, station, order)
                    else:
                        await until(user, order, lambda o: o["payment_status"] == "settled")
                return {
                    "concurrent_users": 21,
                    "physical_stock": 20,
                    "unique_issued_powerbanks": 20,
                    "failed_without_issue": 1,
                }

            await check("concurrent stock cannot issue one powerbank twice", stock_race)

            async def expiry():
                user, _, value = await offer()
                await asyncio.sleep(4.2)
                await request(
                    8000, "POST", f"/v1/offers/{value['id']}/orders", user=user, expected=410
                )

            await check("expired offer rejected", expiry)

            async def stations_critical():
                user, station, value = await offer()
                missing = await request(
                    8000, "GET", f"/v1/stations/{prefix}-unknown", user=user, expected=404
                )
                assert missing["error"] == "STATION_NOT_FOUND"
                _, _, missing_offer = await offer(station=f"{prefix}-unknown", expected=404)
                assert missing_offer["error"] == "STATION_NOT_FOUND"
                snapshot = await request(8000, "GET", f"/v1/stations/{station}", user=user)
                assert snapshot["available_count"] == sum(
                    not s["empty"] and s["charge"] > 0 for s in snapshot["slots"]
                )
                await fault(8101, True)
                await offer(expected=503)
                await request(
                    8000, "POST", f"/v1/offers/{value['id']}/orders", user=user, expected=503
                )
                await fault(8101, False)

            await check("stations outage blocks offer and start", stations_critical)

            async def fallback():
                subscriber = "subscriber-" + prefix
                _, _, normal = await offer(subscriber)
                assert normal["free_period_min"] == 30
                await fault(8103, True)
                _, _, greedy = await offer(subscriber)
                assert greedy["free_period_min"] == 5 and greedy["pricing_mode"] == "greedy"
                await fault(8103, False)
                return {"normal_free_minutes": 30, "fallback_free_minutes": 5}

            await check("users greedy fallback", fallback)

            async def overload():
                await request(8101, "PUT", "/internal/faults", json={"delay_ms": 500})
                headers = {"Authorization": "Bearer " + issue(prefix, secret)}
                responses = await asyncio.gather(
                    *(
                        client.get(endpoint(8000, "/v1/stations/some-station-id"), headers=headers)
                        for _ in range(390)
                    )
                )
                statuses = {
                    code: sum(r.status_code == code for r in responses) for code in (200, 429, 503)
                }
                assert statuses[429] > 0 and sum(statuses.values()) == 390, statuses
                assert all(
                    r.headers.get("retry-after") == "1" for r in responses if r.status_code == 429
                )
                await fault(8101, False)
                metrics = await client.get(endpoint(8000, "/metrics"))
                assert 'route="overloaded",status="429"' in metrics.text
                return statuses

            await check("bounded HTTP concurrency returns observable 429", overload)

            async def tariffs_cache():
                # Ensure the cache is fresh immediately before disabling the source.
                tariff = prefix + "-cache"
                station = prefix + "-cache-station"
                await request(
                    8102,
                    "PUT",
                    f"/internal/tariffs/{tariff}",
                    json={"price_per_hour": 12300, "free_period_min": 0, "default_deposit": 0},
                )
                await request(
                    8101, "PUT", f"/internal/stations/{station}/tariff", json={"tariff_id": tariff}
                )
                await offer(station=station)
                await fault(8102, True)
                await offer(station=station)
                await asyncio.sleep(5.2)
                await offer(station=station, expected=503)
                await fault(8102, False)

            await check("tariffs fresh cache accepted and expired cache rejected", tariffs_cache)

            async def config_cache():
                await fault(8104, True)
                await compose("restart", "backend")
                await start("backend")
                _, _, value = await offer()
                from datetime import datetime

                ttl = (
                    datetime.fromisoformat(value["expires_at"])
                    - datetime.fromisoformat(value["created_at"])
                ).total_seconds()
                assert ttl == 4, value
                await fault(8104, False)
                return {"restored_offer_ttl_seconds": ttl}

            await check("config persists across source outage and backend restart", config_cache)

            # Dedicated tariff: no free period and one kopeck per 0.01 second.
            tariff, station = prefix + "-paid", prefix + "-paid-station"
            await request(
                8102,
                "PUT",
                f"/internal/tariffs/{tariff}",
                json={"price_per_hour": 360000, "free_period_min": 0, "default_deposit": 0},
            )
            await request(
                8101, "PUT", f"/internal/stations/{station}/tariff", json={"tariff_id": tariff}
            )

            async def payments_outage():
                await fault(8105, True)
                user, _, value = await offer(station=station)
                order = await activate(user, value)
                debt = await until(user, order, lambda o: o["debt"] > 0)
                assert debt["status"] == "active"
                await fault(8105, False)
                await until(user, order, lambda o: o["paid_amount"] > 0)
                await finish(user, station, order)
                return {"issued_during_outage": True, "debt_kopecks": debt["debt"]}

            await check("payments outage allows rental and recovers debt", payments_outage)

            async def delayed_callback():
                await request(8105, "PUT", "/internal/faults", json={"delay_ms": 10000})
                user, _, value = await offer(station=station)
                began = time.monotonic()
                order = await activate(user, value)
                paid = await until(user, order, lambda o: o["paid_amount"] > 0)
                elapsed = time.monotonic() - began
                # The provider cannot callback before 10 seconds; GET must recover the result.
                assert elapsed < 8, elapsed
                await fault(8105, False)
                await finish(user, station, order)
                return {
                    "result_recovered_seconds": round(elapsed, 2),
                    "paid_kopecks": paid["paid_amount"],
                }

            await check("delayed payment callback recovered through GET", delayed_callback)

            async def broker_outage():
                brokers = ("rabbitmq", "rabbitmq-2", "rabbitmq-3")
                stopped.update(brokers)
                await compose("stop", *brokers)
                user, _, value = await offer(station=station)
                order = await activate(user, value)
                await until(user, order, lambda o: o["debt"] > 0)
                await compose("start", *brokers)
                stopped.difference_update(brokers)
                await finish(user, station, order)

            await check("RabbitMQ restart preserves commands and rental continues", broker_outage)

            async def return_replay():
                user, _, value = await offer(station=station)
                order = await activate(user, value)
                await stop("backend")
                response = await client.post(
                    endpoint(8101, "/internal/return-powerbank"),
                    headers=admin,
                    json={"station_id": station, "powerbank_id": order["powerbank_id"]},
                )
                assert response.status_code >= 500
                await start("backend")
                final = await until(user, order, lambda o: o["payment_status"] == "settled")
                assert final["status"] == "closed" and final["debt"] == 0
                return {"physical_return_replayed": True, "final_cost": final["accrued_amount"]}

            await check("return survives backend outage", return_replay)

            async def pg_value(node, sql):
                return await compose(
                    "exec", "-T", node, "psql", "-U", "rental", "-d", "rental", "-Atqc", sql
                )

            async def wait_pg(node, sql, expected):
                deadline = time.monotonic() + 60
                while time.monotonic() < deadline:
                    try:
                        if await pg_value(node, sql) == expected:
                            return
                    except AssertionError:
                        pass  # PostgreSQL can briefly reject connections during recovery.
                    await asyncio.sleep(0.5)
                raise AssertionError(f"{node} did not reach {expected!r} for {sql}")

            async def archive_segment(primary):
                segment = await pg_value(
                    primary, "SELECT pg_walfile_name(pg_create_restore_point('acceptance-wal'))"
                )
                await pg_value(primary, "SELECT pg_switch_wal()")
                await wait_pg(
                    primary,
                    f"SELECT (pg_stat_file('/var/lib/postgresql/wal-archive/{segment}',true)).size = pg_size_bytes(current_setting('wal_segment_size'))",
                    "t",
                )
                return segment

            async def wal_archive():
                primary = (
                    "postgres"
                    if await pg_value("postgres", "SELECT pg_is_in_recovery()") == "f"
                    else "postgres-replica"
                )
                return {"archived_segment": await archive_segment(primary)}

            await check("PostgreSQL archives a complete WAL segment", wal_archive)

            async def api_broker_failover():
                brokers = {"rabbitmq", "rabbitmq-2", "rabbitmq-3"}
                queue_rows = await compose(
                    "exec",
                    "-T",
                    "rabbitmq",
                    "rabbitmqctl",
                    "-q",
                    "list_queues",
                    "name",
                    "type",
                    "leader",
                    "online",
                    "--formatter=json",
                )
                queue = next(q for q in json.loads(queue_rows) if q["name"] == "payments.commands")
                assert queue["type"] == "quorum" and len(queue["online"]) == 3, queue
                leader = queue["leader"].split("@", 1)[1]
                assert leader in brokers
                running = (await compose("ps", "-q", "backend")).splitlines()
                assert len(running) == 3
                user, _, value = await offer(station=station)
                order = await activate(user, value)
                before = await until(user, order, lambda o: o["paid_amount"] > 0)
                stopped.update(("backend", leader))
                await compose("exec", "-T", "--index", "1", "backend", "sh", "-c", "kill -TERM 1")
                await compose("kill", "-s", "SIGKILL", leader)
                await until(user, order, lambda o: o["paid_amount"] > before["paid_amount"])
                final = await finish(user, station, order)
                assert final["paid_amount"] > 0
                assert len((await compose("ps", "-q", "backend")).splitlines()) == 2
                await start(leader)
                await start("backend")
                return {"stopped_queue_leader": leader, "available_api_replicas": 2}

            await check(
                "rental settles with one backend and the queue leader offline", api_broker_failover
            )

            async def db_failover():
                primary, replica = "postgres", "postgres-replica"
                recovery = "SELECT pg_is_in_recovery()"
                if await pg_value(primary, recovery) == "t":
                    primary, replica = replica, primary
                sync_peer = """SELECT application_name FROM pg_stat_replication
                               WHERE state='streaming' AND sync_state='sync'
                                 AND current_setting('synchronous_commit') = 'on'"""
                await wait_pg(primary, sync_peer, replica)
                user, _, value = await offer(station=station)
                order = await activate(user, value)
                before = await until(user, order, lambda o: o["paid_amount"] > 0)

                stopped.add(primary)
                await compose("kill", "-s", "SIGKILL", primary)
                await wait_pg(replica, recovery, "f")
                # Keep the old primary down through both the API read and the final write.
                deadline = time.monotonic() + 30
                while (await client.get(endpoint(8000, "/health"))).status_code != 200:
                    assert time.monotonic() < deadline, "backend did not reconnect"
                    await asyncio.sleep(0.25)
                after = await info(user, order)
                assert (
                    after["status"] == "active" and after["powerbank_id"] == before["powerbank_id"]
                )
                assert after["paid_amount"] >= before["paid_amount"]
                await until(user, order, lambda o: o["paid_amount"] > before["paid_amount"])
                final = await finish(user, station, order)
                assert final["status"] == "closed" and final["paid_amount"] > before["paid_amount"]

                archived = await archive_segment(replica)
                await start(primary)
                await wait_pg(replica, sync_peer, primary)
                return {
                    "new_primary": replica,
                    "archived_after_promotion": archived,
                    "rejoined_as_sync_replica": primary,
                    "order_id": order["id"],
                    "final_paid_kopecks": final["paid_amount"],
                }

            await check("active rental settles on the promoted synchronous replica", db_failover)

            async def db_outage():
                nodes = ("postgres", "postgres-replica")
                stopped.update(nodes)
                await compose("stop", *nodes)
                response = await client.get(endpoint(8000, "/health"))
                assert response.status_code == 503, response.text
                await compose("start", *nodes)
                stopped.difference_update(nodes)
                for _ in range(200):
                    response = await client.get(endpoint(8000, "/health"))
                    if response.status_code == 200:
                        return {"outage_status": 503, "recovery_status": 200}
                    await asyncio.sleep(0.2)
                raise AssertionError("database did not recover")

            await check("PostgreSQL outage is explicit and recovers", db_outage)

            async def buyout():
                await request(8104, "PUT", "/internal/configs", json={"max_debt_R": 200})
                await compose("restart", "backend")
                await start("backend")
                user, _, value = await offer(station=station)
                await request(8105, "PUT", f"/internal/balances/{user}", json={"amount": 0})
                order = await activate(user, value)
                sold = await until(user, order, lambda o: o["status"] == "bought_out")
                assert sold["paid_amount"] == 0
                assert sold["debt"] == sold["accrued_amount"] >= 200
                await request(
                    8105, "PUT", f"/internal/balances/{user}", json={"amount": sold["debt"]}
                )
                manual = await request(
                    8000, "POST", "/v1/me/debt/payments", user=user, expected=202
                )
                assert any(op["order_id"] == str(order["id"]) for op in manual["operations"])
                final = await until(user, order, lambda o: o["payment_status"] == "settled")
                assert final["status"] == "bought_out" and final["debt"] == 0
                assert final["paid_amount"] == final["accrued_amount"] == sold["debt"]
                return {"R_kopecks": 200, "definition": "unpaid debt of this rental"}

            await check("buyout at R stops accrual", buyout)
        finally:
            for name in list(stopped):
                await start(name)
            for port in range(8101, 8106):
                await fault(port, False)
            if initial_config is not None:
                await request(8104, "PUT", "/internal/configs", json=initial_config)
                await compose("restart", "backend")
                await start("backend")
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(
                json.dumps(
                    {
                        "checks": checks,
                        "all_passed": bool(checks) and all(c["passed"] for c in checks),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
    return not all(c["passed"] for c in checks)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="http://localhost")
    parser.add_argument("--port-offset", type=int, default=0)
    parser.add_argument("--docker", default="docker")
    parser.add_argument("--project", default=os.getenv("COMPOSE_PROJECT_NAME", "powerbank-hw"))
    parser.add_argument(
        "--case",
        action="append",
        choices=[
            "auth",
            "idempotency",
            "stock_race",
            "expiry",
            "stations_critical",
            "fallback",
            "overload",
            "tariffs_cache",
            "config_cache",
            "payments_outage",
            "delayed_callback",
            "broker_outage",
            "return_replay",
            "api_broker_failover",
            "wal_archive",
            "db_failover",
            "db_outage",
            "buyout",
        ],
        help="Run one named check, repeat --case to select several; by default run all checks",
    )
    parser.add_argument("--output", type=Path, default=Path("reports/acceptance.json"))
    raise SystemExit(asyncio.run(run(parser.parse_args())))
