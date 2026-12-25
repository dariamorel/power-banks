import json
from copy import deepcopy

import httpx
import pgserver
import pytest
import pytest_asyncio

from rental.database import connect
from rental.jobs import Jobs
from rental.service import RentalService, utcnow
from rental.settings import Settings
from rental.sources import DEFAULT_CONFIG, Sources


@pytest.fixture(scope="session")
def postgres_url(tmp_path_factory):
    server = pgserver.get_server(tmp_path_factory.mktemp("postgres"), cleanup_mode="delete")
    yield server.get_uri()
    server.cleanup()


class World:
    def __init__(self):
        self.config = deepcopy(DEFAULT_CONFIG)
        self.offline = set()
        self.operations = {}
        self.banks = [f"pb-{i}" for i in range(100)]

    def respond(self, r):
        service = {
            8101: "stations",
            8102: "tariffs",
            8103: "users",
            8104: "config",
            8105: "payments",
        }[r.url.port]
        if service in self.offline:
            return httpx.Response(503)
        if r.url.path == "/health":
            result = {"status": "ok"}
        elif r.url.path == "/configs":
            result = self.config
        elif r.url.path == "/user-profile":
            result = {"id": r.url.params["id"], "has_subscribtion": False, "trusted": False}
        elif r.url.path == "/tariff":
            result = {"id": "t", "price_per_hour": 3600, "free_period_min": 0, "default_deposit": 0}
        elif r.url.path == "/station-data":
            result = {
                "id": r.url.params["id"],
                "tariff_id": "t",
                "location": "test",
                "slots": [{"empty": False, "charge": 100} for _ in self.banks],
            }
        elif r.url.path == "/eject-powerbank":
            body = json.loads(r.content)
            op = body["operation_id"]
            if op not in self.operations:
                bank = self.banks.pop() if self.banks else None
                self.operations[op] = {
                    "status": "succeeded" if bank else "failed",
                    "success": bool(bank),
                    "powerbank_id": bank,
                    "issued_at": utcnow().isoformat(),
                }
            result = self.operations[op]
        elif (service == "stations" and r.url.path.startswith("/ejections/")) or (
            service == "payments" and r.url.path.startswith("/payment-operations/")
        ):
            op = r.url.path.split("/")[-1]
            if op not in self.operations:
                return httpx.Response(404)
            result = self.operations[op]
        else:
            return httpx.Response(404)
        return httpx.Response(200, json=result)


class MemoryDeliveryJobs(Jobs):
    """Replace only RabbitMQ transport; transactions and payment executor remain real."""

    def __init__(self, service):
        super().__init__(service, "unused")
        self.messages = []
        self.offline = False

    async def prepare_publisher(self):
        if self.offline:
            raise ConnectionError("broker down")

    async def publish(self, payload):
        self.messages.append(payload)


@pytest_asyncio.fixture
async def system(postgres_url, tmp_path, monkeypatch):
    from adjacent import app as mock

    monkeypatch.setattr(mock, "STATE", tmp_path / "payments.json")
    pool = await connect(postgres_url)
    async with pool.acquire() as c:
        await c.execute(
            "TRUNCATE offers,orders,charges,debts,idempotency_keys,stations,powerbanks,tariffs,configs,payment_outcome_windows CASCADE"
        )
        await c.execute("""UPDATE payment_delivery_control SET failures=0,generation=0,
            paused_until=NULL,probe_until=NULL,recovering_until=NULL,requests=0,
            window_started=now()""")
    world = World()
    async with httpx.AsyncClient(transport=httpx.MockTransport(world.respond)) as client:
        service = RentalService(pool, Sources(Settings(), client, pool))
        jobs = MemoryDeliveryJobs(service)
        yield service, jobs, world
    await pool.close()
