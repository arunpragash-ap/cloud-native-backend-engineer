import asyncio
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from psycopg_pool import PoolTimeout
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.asyncio import Redis

from anyio import CapacityLimiter

from app.signing import KeyRing
from app import compensation, failed_jobs, telemetry, webhooks
from app.http_security import HttpSecurity
from app.orders import router as order_router
from app.inventory import router as inventory_router
from app.auth import LOGIN_LIMIT, router
from app.common import database_check, pool


@asynccontextmanager
async def lifespan(app):
    telemetry.configure_tracing("api")
    app.state.keyring = KeyRing.load()
    app.state.webhook_secret = webhooks.load_secret()
    app.state.login_slots = CapacityLimiter(2)
    app.state.db = pool()
    await app.state.db.open()
    credentials = {"password": os.environ["REDIS_PASSWORD"]} if "REDIS_PASSWORD" in os.environ else {}
    app.state.redis = Redis.from_url(os.environ["REDIS_URL"], socket_timeout=2, **credentials)
    app.state.login_limit = app.state.redis.register_script(LOGIN_LIMIT)
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await app.state.db.close()


app = FastAPI(title="Fulfillment API", lifespan=lifespan)
app.include_router(router)
app.include_router(inventory_router)
app.include_router(order_router)
app.include_router(webhooks.router)
app.include_router(compensation.router)
app.include_router(failed_jobs.router)


app.add_middleware(CORSMiddleware, allow_origins=[
    origin.strip() for origin in os.getenv("CORS_ALLOWED_ORIGINS", "").split(",")
    if origin.strip() and origin.strip() != "*"
], allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-API-Key", "Idempotency-Key", "X-Correlation-ID", "traceparent"],
    expose_headers=["X-Correlation-ID", "Idempotent-Replayed"])
app.add_middleware(HttpSecurity)


@app.exception_handler(PoolTimeout)
async def database_busy(request: Request, exc: PoolTimeout):
    return JSONResponse({"detail": "Database temporarily busy"}, status_code=503, headers={"Retry-After": "1"})


@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/healthz")
async def health():
    return {"status": "ok"}


@app.get("/readyz")
async def readiness():
    try:
        async with asyncio.timeout(3):
            await database_check(app.state.db)
            await app.state.redis.ping()
    except Exception:
        return JSONResponse({"status": "unavailable"}, status_code=503)
    return {"status": "ready"}
