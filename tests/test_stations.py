import httpx
import pytest
from fastapi.testclient import TestClient

from adjacent import app as module


def test_cached_state_rolls_back_and_detects_other_writer(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "state.json")
    with module.state() as data:
        data["offline"] = False
    with pytest.raises(ValueError), module.state() as data:
        data["offline"] = True
        raise ValueError("rollback")
    with module.state() as data:
        assert data["offline"] is False
    replacement = module.STATE.with_suffix(".replacement")
    replacement.write_text(module.STATE.read_text().replace('"offline":false', '"offline":true'))
    replacement.replace(module.STATE)
    with module.state() as data:
        assert data["offline"] is True


def test_returns_in_reverse_order_preserve_other_rented_powerbanks(tmp_path, monkeypatch):
    monkeypatch.setattr(module.app.state, "return_client", httpx, raising=False)
    monkeypatch.setattr(module, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(module, "ROLE", "stations")
    monkeypatch.setattr(
        httpx,
        "post",
        lambda *a, **kw: httpx.Response(
            200, json={"status": "closed", "order_id": kw["json"]["order_id"]}
        ),
    )
    issued = [
        module.eject(
            module.Eject(station_id="some-station-id", operation_id=f"order-{i}"), module.TOKEN
        )
        for i in range(20)
    ]
    for result in reversed(issued):
        returned = module.return_bank(
            module.ReturnBank(station_id="some-station-id", powerbank_id=result["powerbank_id"]),
            module.TOKEN,
        )
        assert returned["status"] == "closed"
    slots = module.station("some-station-id")["slots"]
    assert len({slot["powerbank_id"] for slot in slots if not slot["empty"]}) == 20


def test_repeated_ejection_survives_application_restart(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(module, "ROLE", "stations")
    headers = {"X-Service-Token": module.TOKEN}
    body = {"station_id": "some-station-id", "operation_id": "order-one"}
    with TestClient(module.app) as client:
        first = client.post("/eject-powerbank", json=body, headers=headers).json()
    with TestClient(module.app) as restarted:
        second = restarted.post("/eject-powerbank", json=body, headers=headers).json()
        assert first == second
        assert restarted.get("/ejections/order-one", headers=headers).json() == first
        slots = restarted.get("/station-data", params={"id": "some-station-id"}).json()["slots"]
        assert sum(s["empty"] for s in slots) == 1


def test_same_operation_cannot_issue_at_another_station(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(module, "ROLE", "stations")
    with TestClient(module.app) as client:
        headers = {"X-Service-Token": module.TOKEN}
        assert (
            client.post(
                "/eject-powerbank",
                json={"station_id": "some-station-id", "operation_id": "order-one"},
                headers=headers,
            ).status_code
            == 200
        )
        assert (
            client.post(
                "/eject-powerbank",
                json={"station_id": "two", "operation_id": "order-one"},
                headers=headers,
            ).status_code
            == 409
        )


def test_ejection_requires_service_token(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "state.json")
    with TestClient(module.app) as client:
        assert (
            client.post(
                "/eject-powerbank",
                json={"station_id": "some-station-id", "operation_id": "order-one"},
            ).status_code
            == 401
        )


def test_upgrade_preserves_original_order_and_timestamp(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "legacy.json")
    ts = "2026-01-01T12:00:00+00:00"
    with module.state() as data:
        data["operations"] = {"old": {"operation_id": "old", "powerbank_id": "pb", "issued_at": ts}}
        data["returns"] = {"pb": {"returned_at": ts, "station_id": "s"}}
    with module.state() as data:
        assert module.station_returns(data)["old"] == {
            "returned_at": ts,
            "station_id": "s",
            "powerbank_id": "pb",
        }
        assert data["bank_orders"] == {"pb": "old"}


def test_station_catalog_counts_only_available_powerbanks(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "stations.json")
    monkeypatch.setattr(module, "ROLE", "stations")
    headers = {"X-Service-Token": module.TOKEN}
    with TestClient(module.app) as client:
        assert client.get("/station-data?id=new").status_code == 404
        assert (
            client.post(
                "/eject-powerbank",
                json={"station_id": "new", "operation_id": "first"},
                headers=headers,
            ).status_code
            == 404
        )
        client.put(
            "/internal/stations/new/tariff", json={"tariff_id": "t"}, headers=headers
        ).raise_for_status()
        assert client.get("/station-data?id=new").json()["available_count"] == 20
        client.post(
            "/eject-powerbank", json={"station_id": "new", "operation_id": "first"}, headers=headers
        ).raise_for_status()
        with module.state() as data:
            data["stations"]["new"][1]["charge"] = 0
        assert client.get("/station-data?id=new").json()["available_count"] == 18
        assert client.get("/station-data?id=empty-station-id").json()["available_count"] == 0
