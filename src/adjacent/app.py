"""Separate starter-compatible sources with durable station operation IDs.

Run one process per ROLE. No access to the rental PostgreSQL database.
"""

import asyncio
import contextlib
import fcntl
import os
import secrets
import time
from contextlib import asynccontextmanager, contextmanager
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path

import httpx
import orjson
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from rental.domain import available_count
from rental.sources import DEFAULT_CONFIG, validated_config


@asynccontextmanager
async def lifespan(app):
    async def replay_returns():
        while True:
            try:
                with state() as data:
                    events = [
                        order
                        for order, event in station_returns(data).items()
                        if not event.get("delivered")
                    ]
                for order in events:
                    try:
                        await asyncio.to_thread(deliver_return, order)
                    except Exception:
                        pass  # The physical event remains durable for the next retry.
            except asyncio.CancelledError:
                raise
            await asyncio.sleep(1)

    if ROLE != "stations":
        yield
        return
    with httpx.Client(timeout=3) as client:
        app.state.return_client = client
        task = asyncio.create_task(replay_returns())
        try:
            yield
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


app = FastAPI(title=f"Powerbank {os.getenv('ROLE', 'stations')} mock", lifespan=lifespan)
ROLE = os.getenv("ROLE", "stations")
STATE = Path(os.getenv("STATE_FILE", f"/tmp/powerbank-{ROLE}.json"))
TOKEN = os.getenv("SERVICE_TOKEN", "local-development-only")
_STATE_CACHE = {}


def state_version():
    try:
        info = STATE.stat()
        return info.st_ino, info.st_mtime_ns, info.st_size
    except FileNotFoundError:
        return None


@contextmanager
def state():
    STATE.parent.mkdir(parents=True, exist_ok=True)
    with STATE.with_suffix(".lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        key = str(STATE.resolve())
        version = state_version()
        cached = _STATE_CACHE.get(key)
        previous = (
            cached[1]
            if cached and cached[0] == version
            else (STATE.read_bytes() if version else None)
        )
        data = (
            cached[2]
            if cached and cached[0] == version
            else (
                orjson.loads(previous)
                if previous is not None
                else {
                    "operations": {},
                    "stations": {},
                    "settings": deepcopy(DEFAULT_CONFIG),
                    "offline": False,
                    "delay_ms": 0,
                }
            )
        )
        saved = False
        try:
            yield data
        except BaseException:
            _STATE_CACHE.pop(
                key, None
            )  # Discard any in-memory mutations of a rolled-back operation.
            raise
        else:
            serialized = orjson.dumps(data)
            if serialized == previous:
                _STATE_CACHE[key] = (version, serialized, data)
                saved = True
                return  # Reads do not rewrite/fsync the complete mock journal.
            temp = STATE.with_suffix(".tmp")
            with temp.open("wb") as f:
                f.write(serialized)
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp, STATE)
            _STATE_CACHE[key] = (state_version(), serialized, data)
            if len(_STATE_CACHE) > 32:
                _STATE_CACHE.pop(next(iter(_STATE_CACHE)))
            saved = True
        finally:
            if not saved:
                _STATE_CACHE.pop(key, None)
            fcntl.flock(lock, fcntl.LOCK_UN)


def authorize(token):
    if not secrets.compare_digest(token or "", TOKEN):
        raise HTTPException(401, "INVALID_SERVICE_TOKEN")


def require(role):
    if ROLE != role:
        raise HTTPException(404)
    with state() as data:
        offline, delay = data["offline"], data["delay_ms"]
    if offline:
        raise HTTPException(503, "SIMULATED_OUTAGE")
    time.sleep(delay / 1000)


@app.get("/health")
def health():
    return {"role": ROLE, "status": "ok"}


class Faults(BaseModel):
    offline: bool = False
    delay_ms: int = Field(default=0, ge=0, le=30000)


@app.put("/internal/faults")
def faults(body: Faults, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    with state() as data:
        data.update(body.model_dump())
    return body


@app.get("/configs")
def configs():
    require("config")
    with state() as data:
        return deepcopy(data["settings"])


@app.put("/internal/configs")
def update_configs(body: dict, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    require("config")
    with state() as data:
        try:
            data["settings"] = validated_config(data["settings"] | body)
        except (TypeError, ValueError, OverflowError) as exc:
            raise HTTPException(422, str(exc)) from exc
        return deepcopy(data["settings"])


@app.get("/tariff")
def tariff(id: str):
    require("tariffs")
    with state() as data:
        return data.get("tariffs", {}).get(
            id, {"id": id, "price_per_hour": 10000, "free_period_min": 5, "default_deposit": 30000}
        )


class TariffInput(BaseModel):
    price_per_hour: int = Field(ge=0)
    free_period_min: int = Field(ge=0)
    default_deposit: int = Field(ge=0)


@app.put("/internal/tariffs/{tariff_id}")
def update_tariff(tariff_id: str, body: TariffInput, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    require("tariffs")
    with state() as data:
        data.setdefault("tariffs", {})[tariff_id] = body.model_dump() | {"id": tariff_id}
    return {"updated": True}


@app.get("/user-profile")
def user(id: str):
    require("users")
    return {
        "id": id,
        "has_subscribtion": id.startswith("subscriber-"),
        "trusted": id.startswith("trusted-"),
    }


def get_station(data, station_id):
    if station_id not in data["stations"]:
        if station_id not in ("some-station-id", "another-station-id", "empty-station-id") and (
            station_id not in data.get("station_tariffs", {})
        ):
            raise HTTPException(404, "STATION_NOT_FOUND")
        data["stations"][station_id] = (
            []
            if station_id == "empty-station-id"
            else [
                {"index": i, "empty": False, "charge": 100, "powerbank_id": f"{station_id}-pb-{i}"}
                for i in range(1, 21)
            ]
        )
    return data["stations"][station_id]


@app.get("/station-data")
def station(id: str):
    require("stations")
    with state() as data:
        slots = deepcopy(get_station(data, id))
    return {
        "id": id,
        "tariff_id": data.get("station_tariffs", {}).get(id, "tariff18"),
        "location": "Test station",
        "slots": slots,
        "available_count": available_count(slots),
    }


class Eject(BaseModel):
    station_id: str
    operation_id: str


@app.post("/eject-powerbank")
def eject(body: Eject, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    require("stations")
    with state() as data:
        previous = data["operations"].get(body.operation_id)
        if previous:
            if previous["station_id"] != body.station_id:
                raise HTTPException(409, "OPERATION_CONFLICT")
            return deepcopy(previous)
        slot = next(
            (s for s in get_station(data, body.station_id) if not s["empty"] and s["charge"] > 0),
            None,
        )
        result = {
            "operation_id": body.operation_id,
            "station_id": body.station_id,
            "status": "succeeded" if slot else "failed",
            "success": bool(slot),
            "powerbank_id": slot["powerbank_id"] if slot else None,
            "issued_at": datetime.now(timezone.utc).isoformat() if slot else None,
        }
        if slot:
            station_returns(data)
            slot["empty"] = True
            data["bank_orders"][slot["powerbank_id"]] = body.operation_id
        data["operations"][body.operation_id] = result
        return deepcopy(result)


@app.get("/ejections/{order_id}")
def operation(order_id: str, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    require("stations")
    with state() as data:
        if order_id not in data["operations"]:
            raise HTTPException(404, "OPERATION_NOT_FOUND")
        return deepcopy(data["operations"][order_id])


class ReturnBank(BaseModel):
    station_id: str
    powerbank_id: str


@app.post("/internal/return-powerbank")
def return_bank(body: ReturnBank, x_service_token: str = Header(default="")):
    """Emulator's physical return event. Retry sends the same physical timestamp."""
    authorize(x_service_token)
    require("stations")
    with state() as data:
        events = station_returns(data)
        order_id = data["bank_orders"].get(body.powerbank_id)
        if not order_id:
            raise HTTPException(404, "POWERBANK_NOT_ISSUED")
        if order_id not in events:
            get_station(data, body.station_id)
        events.setdefault(
            order_id,
            {
                "returned_at": datetime.now(timezone.utc).isoformat(),
                "station_id": body.station_id,
                "powerbank_id": body.powerbank_id,
            },
        )
    return deliver_return(order_id)


def station_returns(data):
    """Upgrade the station journal using its durable ejection records."""
    if "returns_by_order" not in data:
        events = {}
        bank_orders = {}
        issued = sorted(
            (op for op in data["operations"].values() if op.get("issued_at")),
            key=lambda op: op["issued_at"],
        )
        for op in issued:
            bank = op["powerbank_id"]
            order = op["operation_id"]
            bank_orders[bank] = order
            event = data.get("returns", {}).get(bank)
            if event and op["issued_at"] <= event["returned_at"]:
                events[bank] = (order, dict(event, powerbank_id=bank))
        data["bank_orders"] = bank_orders
        data["returns_by_order"] = dict(events.values())
        data.pop("returns", None)
    return data["returns_by_order"]


def deliver_return(order_id):
    with state() as data:
        event = deepcopy(station_returns(data)[order_id])
    if event.get("delivered"):
        return event["result"]
    bank = event["powerbank_id"]
    response = app.state.return_client.post(
        os.getenv("BACKEND_URL", "http://localhost:8000")
        + f"/v1/stations/{event['station_id']}/returns",
        json={"order_id": order_id, "powerbank_id": bank, "returned_at": event["returned_at"]},
        headers={"X-Service-Token": TOKEN},
        timeout=3,
    )
    if response.status_code != 200:
        raise HTTPException(503, "RETURN_CALLBACK_DEFERRED")
    result = response.json()
    if result.get("order_id") != order_id or result.get("status") not in ("closed", "bought_out"):
        raise HTTPException(503, "RETURN_CALLBACK_DEFERRED")
    with state() as data:
        saved = station_returns(data)[order_id]
        if saved.get("delivered"):
            return saved["result"]
        saved.update(delivered=True, result=result)
        if data["bank_orders"].get(bank) != order_id:
            return result
        for slots in data["stations"].values():
            for slot in slots:
                if slot.get("powerbank_id") == bank:
                    slot["powerbank_id"] = None
                    slot["empty"] = True
        # A durable return from older versions may predate explicit station registration.
        data.setdefault("station_tariffs", {}).setdefault(event["station_id"], "tariff18")
        target = get_station(data, event["station_id"])
        # An empty physical slot may still identify an outstanding rental.
        # Preserve that identity until its own return has been delivered.
        slot = next(
            (slot for slot in target if slot["empty"] and not slot.get("powerbank_id")), None
        )
        if slot is None:
            slot = {"index": len(target) + 1}
            target.append(slot)
        slot.update(
            empty=False,
            charge=0 if result["status"] == "bought_out" else 100,
            powerbank_id=bank,
        )
    return result


class StationTariff(BaseModel):
    tariff_id: str


@app.put("/internal/stations/{station_id}/tariff")
def station_tariff(station_id: str, body: StationTariff, x_service_token: str = Header(default="")):
    authorize(x_service_token)
    require("stations")
    with state() as data:
        data.setdefault("station_tariffs", {})[station_id] = body.tariff_id
    return {"updated": True}
