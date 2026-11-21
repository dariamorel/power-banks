from datetime import datetime, timedelta, timezone

import pytest

from adjacent import app as mock
from adjacent.payments import execute
from rental import auth
from rental.domain import accrued, price


def test_free_period_and_fractional_kopecks():
    start = datetime.now(timezone.utc)
    order = {
        "started_at": start,
        "finished_at": None,
        "price_per_hour": 10000,
        "free_period_min": 5,
    }
    assert accrued(order, start + timedelta(minutes=5), 300000) == 0
    assert accrued(order, start + timedelta(minutes=6), 300000) == 167
    assert accrued(order, start + timedelta(hours=100), 300000) == 300000


def test_subscription_bug_in_starter_is_fixed():
    args = (
        {"slots": [{"empty": False, "charge": 100}]},
        {"has_subscribtion": True, "trusted": True},
        {"price_per_hour": 10000, "free_period_min": 5, "default_deposit": 30000},
        {"price_coeff_settings": {"last_banks_increase": 1.5}},
    )
    assert price(*args) == (15000, 30, 0)


def test_payment_redelivery_and_new_attempt(tmp_path, monkeypatch):
    monkeypatch.setattr(mock, "STATE", tmp_path / "ledger.json")
    with mock.state() as data:
        data["balances"] = {"alice": 0}
    command = {
        "command": "charge_payment",
        "operation_id": "ch:1",
        "order_id": "o",
        "user_id": "alice",
        "amount": 100,
    }
    assert execute(command)["status"] == "failed"
    with mock.state() as data:
        data["balances"]["alice"] = 100
    assert execute(command)["status"] == "failed"
    success = command | {"operation_id": "ch:2"}
    assert execute(success)["status"] == "succeeded"
    assert execute(success)["status"] == "succeeded"
    with mock.state() as data:
        assert data["balances"]["alice"] == 0


def test_deposit_is_not_double_charged(tmp_path, monkeypatch):
    monkeypatch.setattr(mock, "STATE", tmp_path / "ledger.json")
    with mock.state() as data:
        data["balances"] = {"alice": 500}
    base = {"order_id": "o", "user_id": "alice"}
    execute(base | {"command": "reserve_deposit", "operation_id": "hold:1", "amount": 300})
    execute(base | {"command": "charge_payment", "operation_id": "charge:1", "amount": 50})
    execute(base | {"command": "release_deposit", "operation_id": "release:1", "amount": 0})
    with mock.state() as data:
        assert data["balances"]["alice"] == 450


def test_auth_rejects_tampered_and_expired_tokens():
    token = auth.issue("alice", "secret")
    assert auth.verify(token, "secret") == "alice"
    with pytest.raises(ValueError):
        auth.verify(token + "a", "secret")
    with pytest.raises(ValueError):
        auth.verify(auth.issue("alice", "secret", ttl=-1), "secret")
