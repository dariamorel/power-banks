from fastapi.testclient import TestClient

from adjacent import app as module


def test_repeated_ejection_survives_application_restart(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(module, "ROLE", "stations")
    headers = {"X-Service-Token": module.TOKEN}
    body = {"station_id": "one", "operation_id": "order-one"}
    with TestClient(module.app) as client:
        first = client.post("/eject-powerbank", json=body, headers=headers).json()
    with TestClient(module.app) as restarted:
        second = restarted.post("/eject-powerbank", json=body, headers=headers).json()
        assert first == second
        assert restarted.get("/operations/order-one", headers=headers).json() == first
        slots = restarted.get("/station-data", params={"id": "one"}).json()["slots"]
        assert sum(s["empty"] for s in slots) == 1


def test_same_operation_cannot_issue_at_another_station(tmp_path, monkeypatch):
    monkeypatch.setattr(module, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(module, "ROLE", "stations")
    with TestClient(module.app) as client:
        headers = {"X-Service-Token": module.TOKEN}
        assert (
            client.post(
                "/eject-powerbank",
                json={"station_id": "one", "operation_id": "order-one"},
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
                "/eject-powerbank", json={"station_id": "one", "operation_id": "order-one"}
            ).status_code
            == 401
        )
