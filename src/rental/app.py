"""HTTP adapter for the rental use cases. Public identity is a signed demo token."""

import asyncio
import contextlib
import hmac
import logging
import os
import time
from contextlib import asynccontextmanager
from uuid import UUID

import asyncpg
import httpx
import orjson
from fastapi import Depends, FastAPI, Header, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import AwareDatetime, BaseModel, Field

from rental import auth, database
from rental.jobs import Jobs
from rental.service import Problem, RentalService
from rental.settings import Settings
from rental.sources import Sources, SourceUnavailable

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
settings = Settings()
LATENCY = Histogram("rental_http_duration_seconds", "Request duration", ["method", "route"])
REQUESTS = Counter("rental_http_requests_total", "Responses", ["method", "route", "status"])
LIMIT = int(os.getenv("MAX_CONCURRENT_REQUESTS", "100"))
active = 0


@asynccontextmanager
async def lifespan(app):
    app.state.pool = await database.connect(settings.database_url)
    async with httpx.AsyncClient() as client:
        sources = Sources(settings, client, app.state.pool)
        await sources.restore()
        service = RentalService(app.state.pool, sources)
        app.state.service = service
        jobs = Jobs(service, settings.rabbit_url)
        task = asyncio.create_task(jobs.run())
        try:
            yield
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            await jobs.close()
            await app.state.pool.close()


app = FastAPI(title="Powerbank Rental", lifespan=lifespan)


class RequestMetrics:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        global active
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        method = scope["method"]
        if active >= LIMIT:
            REQUESTS.labels(method, "overloaded", "429").inc()
            response = JSONResponse(
                {"error": "OVERLOADED"}, status_code=429, headers={"Retry-After": "1"}
            )
            return await response(scope, receive, send)
        active += 1
        started = time.monotonic()
        status = 500

        async def send_response(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_response)
        finally:
            active -= 1
            route = getattr(scope.get("route"), "path", "unmatched")
            LATENCY.labels(method, route).observe(time.monotonic() - started)
            REQUESTS.labels(method, route, str(status)).inc()


app.add_middleware(RequestMetrics)


async def service(request: Request):
    return request.app.state.service


async def identity(authorization: str = Header(default="")):
    try:
        scheme, token = authorization.split(" ", 1)
        if scheme != "Bearer":
            raise ValueError()
        return auth.verify(token, os.getenv("AUTH_SECRET", "local-demo-auth-secret"))
    except (ValueError, KeyError, TypeError):
        raise Problem(401, "INVALID_TOKEN") from None


async def internal(x_service_token: str = Header(default="")):
    if not hmac.compare_digest(x_service_token, settings.service_token):
        raise Problem(401, "INVALID_SERVICE_TOKEN")


@app.exception_handler(Problem)
async def problem(request, exc):
    return JSONResponse({"error": exc.code}, status_code=exc.status)


@app.exception_handler(SourceUnavailable)
async def unavailable(request, exc):
    code = {"stations": "STATION_UNAVAILABLE", "tariffs": "TARIFF_UNAVAILABLE"}.get(
        exc.name, str(exc)
    )
    return JSONResponse({"error": code}, status_code=503)


@app.exception_handler(asyncpg.PostgresError)
async def postgres_error(request, exc):
    logging.exception("database_error")
    return JSONResponse({"error": "DATABASE_UNAVAILABLE"}, status_code=503)


@app.exception_handler(OSError)
async def network_error(request, exc):
    return JSONResponse({"error": "DATABASE_UNAVAILABLE"}, status_code=503)


@app.get("/health")
async def health(s=Depends(service)):
    async with s.pool.acquire() as c:
        await c.fetchval("SELECT 1")
    return {"status": "ok"}


@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


class OfferRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=200)


@app.get("/v1/stations/{station_id}")
async def station(station_id: str, user=Depends(identity), s=Depends(service)):
    try:
        return await s.sources.station(station_id)
    except SourceUnavailable as exc:
        if exc.status_code == 404:
            raise Problem(404, "STATION_NOT_FOUND") from exc
        raise


@app.post("/v1/offers", status_code=201)
async def offer(
    body: OfferRequest,
    idempotency_key: str = Header(default=""),
    user=Depends(identity),
    s=Depends(service),
):
    return await s.create_offer(user, body.station_id, idempotency_key)


@app.get("/v1/offers/{offer_id}")
async def get_offer(offer_id: UUID, user=Depends(identity), s=Depends(service)):
    return await s.offer(user, offer_id)


@app.delete("/v1/offers/{offer_id}", status_code=204)
async def delete_offer(offer_id: UUID, user=Depends(identity), s=Depends(service)):
    await s.offer(user, offer_id, cancel=True)
    return Response(status_code=204)


@app.post("/v1/offers/{offer_id}/orders", status_code=201)
async def start(offer_id: UUID, user=Depends(identity), s=Depends(service)):
    return await s.start(user, offer_id)


def order_response(info):
    # asyncpg returns its own UUID type. All other fields are native JSON or datetimes.
    body = dict(info, id=str(info["id"]), offer_id=str(info["offer_id"]))
    return Response(orjson.dumps(body), media_type="application/json")


@app.get("/v1/orders/current")
async def current(user=Depends(identity), s=Depends(service)):
    info = await s.info(user)
    return order_response(info) if info else Response(status_code=204)


@app.get("/v1/orders/{order_id}")
async def order(order_id: UUID, user=Depends(identity), s=Depends(service)):
    return order_response(await s.info(user, order_id))


@app.get("/v1/me/debt")
async def debt(user=Depends(identity), s=Depends(service)):
    return {"total_amount": await s.debt(user)}


@app.post("/v1/me/debt/payments", status_code=202)
async def pay_debt(
    idempotency_key: str = Header(default=""),
    user=Depends(identity),
    s=Depends(service),
):
    return await s.pay_debt(user, idempotency_key)


class ReturnRequest(BaseModel):
    order_id: UUID
    powerbank_id: str
    returned_at: AwareDatetime


@app.post("/v1/stations/{station_id}/returns", dependencies=[Depends(internal)])
async def returned(station_id: str, body: ReturnRequest, s=Depends(service)):
    return await s.returned(station_id, body.powerbank_id, body.returned_at, body.order_id)


class PaymentResult(BaseModel):
    processed_at: AwareDatetime | None = None
    operation_id: str
    status: str = Field(pattern="^(succeeded|failed)$")
    hold_id: str | None = None
    reason: str | None = None


@app.post("/internal/payment-results", dependencies=[Depends(internal)])
async def payment_result(body: PaymentResult, s=Depends(service)):
    return await s.payment_result(body.model_dump())
