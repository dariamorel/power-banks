import argparse
import importlib.util
import json
from pathlib import Path

import httpx
import pytest

spec = importlib.util.spec_from_file_location("emulator", Path("scripts/emulate.py"))
emulator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(emulator)


@pytest.mark.parametrize("limit,expected", [(100000, False), (0.000000001, True)])
async def test_emulator_exit_code_enforces_latency_targets(tmp_path, monkeypatch, limit, expected):
    returned = False

    def respond(request):
        nonlocal returned
        if request.url.path == "/v1/offers":
            result = {"id": "offer"}
        elif request.url.path.endswith("/orders"):
            result = {"id": "order"}
        elif request.url.path == "/internal/return-powerbank":
            returned = True
            result = {"status": "closed"}
        else:
            result = {
                "status": "closed" if returned else "active",
                "powerbank_id": "pb",
                "payment_status": "settled",
            }
        return httpx.Response(200, json=result)

    original = httpx.AsyncClient
    monkeypatch.setattr(
        emulator.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(respond), **kw),
    )
    slo = tmp_path / "slo.json"
    slo.write_text(json.dumps({"offer": limit, "start": limit, "view": limit}))
    args = argparse.Namespace(
        slo=slo,
        backend="http://backend",
        stations="http://stations",
        accelerated=False,
        debt_scenario=False,
        rps=1,
        seconds=1,
        views=1,
        rental_seconds=0,
        settle_timeout=5,
        output=tmp_path / "report.json",
    )
    assert await emulator.run(args) == expected
    report = json.loads(args.output.read_text())
    assert bool(report["slo_violations"]) == expected


async def test_accelerated_run_requires_fresh_tariff_and_real_periodic_charge(
    tmp_path, monkeypatch
):
    tariff_ids = []
    linked = []

    def respond(request):
        if request.url.path.startswith("/internal/tariffs/"):
            tariff_ids.append(request.url.path.split("/")[-1])
        if request.url.path.endswith("/tariff"):
            linked.append(json.loads(request.content)["tariff_id"])
        if request.url.path == "/v1/offers":
            # Simulate the stale cached/free tariff; the run must refuse it before acceptance.
            return httpx.Response(
                201,
                json={
                    "id": "offer",
                    "price_per_hour": 10000,
                    "free_period_min": 5,
                    "deposit": 30000,
                },
            )
        return httpx.Response(200, json={})

    original = httpx.AsyncClient
    monkeypatch.setattr(
        emulator.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(respond), **kw),
    )

    async def immediate(_):
        pass

    monkeypatch.setattr(emulator.asyncio, "sleep", immediate)
    args = argparse.Namespace(
        slo=Path("config/latency_slo.json"),
        backend="http://backend",
        stations="http://stations",
        config="http://config",
        tariffs="http://tariffs",
        accelerated=True,
        debt_scenario=False,
        rps=1,
        seconds=1,
        views=1,
        rental_seconds=0,
        settle_timeout=5,
        output=tmp_path / "report.json",
    )
    assert await emulator.run(args) is True
    report = json.loads(args.output.read_text())
    assert report["rental_failures"] == ["accelerated tariff was not applied"]
    assert tariff_ids == linked
    assert tariff_ids[0].startswith("accelerated-")
    assert tariff_ids[0] != "tariff18"


async def test_debt_probe_waits_for_failed_payment_before_top_up(tmp_path, monkeypatch):
    returned = False
    topped_up = False
    failed_seen = False
    inspections = 0

    async def immediate(_):
        pass

    monkeypatch.setattr(emulator.asyncio, "sleep", immediate)

    def respond(request):
        nonlocal returned, topped_up, failed_seen, inspections
        path = request.url.path
        if path.endswith("/operations"):
            inspections += 1
            if inspections < 3:
                result = []
            else:
                failed_seen = True
                result = [{"command": "charge_payment", "operation_id": "ch:1", "status": "failed"}]
                if topped_up:
                    result.append(
                        {"command": "charge_payment", "operation_id": "ch:2", "status": "succeeded"}
                    )
        elif "/internal/balances/" in path:
            amount = json.loads(request.content)["amount"]
            if amount > 0:
                assert failed_seen
                topped_up = True
            result = {}
        elif path == "/v1/offers":
            result = {"id": "offer", "price_per_hour": 360000, "free_period_min": 0, "deposit": 0}
        elif path.endswith("/orders"):
            returned = False
            result = {"id": "order"}
        elif path == "/internal/return-powerbank":
            returned = True
            result = {"status": "closed"}
        else:
            result = {
                "status": "closed" if returned else "active",
                "powerbank_id": "pb",
                "payment_status": "settled",
                "debt": 1,
                "paid_amount": 1 if topped_up else 0,
            }
        return httpx.Response(200, json=result)

    original = httpx.AsyncClient
    monkeypatch.setattr(
        emulator.httpx,
        "AsyncClient",
        lambda **kw: original(transport=httpx.MockTransport(respond), **kw),
    )
    slo = tmp_path / "slo.json"
    slo.write_text("{}")
    args = argparse.Namespace(
        slo=slo,
        backend="http://backend",
        stations="http://stations",
        config="http://config",
        tariffs="http://tariffs",
        payments="http://payments",
        accelerated=True,
        debt_scenario=True,
        rps=1,
        seconds=0.01,
        views=1,
        rental_seconds=0,
        settle_timeout=5,
        output=tmp_path / "report.json",
    )
    assert await emulator.run(args) is False
    report = json.loads(args.output.read_text())
    assert report["totals"]["debt_retry_verified"] == 1
    assert report["totals"]["periodic_payment_verified"] == 2
