import asyncio
import os
import re
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from redis.asyncio import Redis

from anyio import CapacityLimiter

from app.signing import KeyRing
from app import compensation, failed_jobs, webhooks
from app.orders import router as order_router
from app.inventory import router as inventory_router
from app.auth import LOGIN_LIMIT, router
from app.common import correlation_id, database_check, log, pool


@asynccontextmanager
async def lifespan(app):
    app.state.keyring = KeyRing.load()
    app.state.webhook_secret = webhooks.load_secret()
    app.state.login_slots = CapacityLimiter(2)
    app.state.db = pool()
    await app.state.db.open()
    app.state.redis = Redis.from_url(os.environ["REDIS_URL"], socket_timeout=2)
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


@app.middleware("http")
async def correlate(request, call_next):
    supplied = request.headers.get("x-correlation-id", "")
    value = supplied if re.fullmatch(r"[A-Za-z0-9._-]{1,128}", supplied) else str(uuid4())
    token = correlation_id.set(value)
    try:
        response = await call_next(request)
        response.headers["X-Correlation-ID"] = value
        log("http_request", path=request.url.path, status=response.status_code)
        return response
    finally:
        correlation_id.reset(token)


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
