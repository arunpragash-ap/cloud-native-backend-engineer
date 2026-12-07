"""Check per-replica telemetry, trace propagation and HTTP/Redis controls in Compose."""
import asyncio
import os
import socket
import sys
from uuid import uuid4

import httpx
import psycopg
from redis.asyncio import Redis
from redis.exceptions import AuthenticationError

from app.seed import fixture
from tests.retry_replay import poll

ORG = fixture("north")
BACKLOG = "ci-telemetry-trace"
TRACE_ID = "aabbccddeeff00112233445566778899"


async def security_and_targets():
    apis = {row[4][0] for row in socket.getaddrinfo("api", 8000, type=socket.SOCK_STREAM, family=socket.AF_INET)}
    assert len(apis) >= 2, apis
    async with httpx.AsyncClient(base_url="http://api:8000") as api:
        rejected_credentials = await api.get("/auth/me", params={"token": "ci-secret-never-log"})
        assert rejected_credentials.status_code == 401
        unknown = await api.post("/auth/login", json={"username": "test", "password": "test", "unknown": True})
        assert unknown.status_code == 422, unknown.text
        for header in ("x-content-type-options", "x-frame-options", "permissions-policy", "referrer-policy"):
            assert header in unknown.headers, header
        for provider in ("payment", "shipping"):
            url = f"/webhooks/{provider}"
            with_length = await api.post(url, content=b"x"*70000)
            assert with_length.status_code == 413, with_length.text

            async def chunks():
                for _ in range(4):
                    yield b"x"*20000

            chunked = await api.post(url, content=chunks(), headers={"Content-Type": "application/json"})
            assert chunked.status_code == 413, chunked.text

        for origin, status in (("https://console.example.test", 200), ("https://blocked.example.test", 400)):
            r = await api.options("/auth/login", headers={"Origin": origin, "Access-Control-Request-Method": "POST"})
            assert r.status_code == status, r.text
            assert r.headers.get("access-control-allow-origin") == (origin if status == 200 else None)
        user = f"telemetry-{uuid4()}"
        first, second = sorted(apis)[:2]
        for i in range(16):
            host = first if i % 2 == 0 else second
            r = await api.post(f"http://{host}:8000/auth/login",
                               json={"username": user, "password": "ci-secret-never-log"})
            assert r.status_code == (401 if i < 15 else 429), (i, r.text)

    redis = Redis(host="redis")
    try:
        await redis.ping()
    except AuthenticationError:
        pass
    else:
        raise AssertionError("Unauthenticated Redis PING was accepted")
    finally:
        await redis.aclose()
    async with Redis(host="redis", password=os.environ["REDIS_PASSWORD"]) as redis:
        assert await redis.ping()

    async with httpx.AsyncClient(base_url="http://prometheus:9090") as prometheus:
        targets = {}
        async with asyncio.timeout(30):
            while True:
                result = (await prometheus.get("/api/v1/targets")).json()["data"]["activeTargets"]
                targets = {job: {r["scrapeUrl"] for r in result if r["labels"]["job"] == job and r["health"] == "up"}
                           for job in ("api", "worker", "publisher", "scheduler", "rabbitmq")}
                if all(len(targets[job]) >= 2 for job in ("api", "publisher", "scheduler")) and all(targets.values()):
                    break
                await asyncio.sleep(1)
    print("Verified request limits, CORS, security headers, Redis auth, shared login limits and per-replica scraping.")


async def query(prometheus, expression):
    response = await prometheus.get("/api/v1/query", params={"query": expression})
    response.raise_for_status()
    return [float(point["value"][1]) for point in response.json()["data"]["result"]]


async def until_metric(prometheus, expression, matches, timeout=30):
    async with asyncio.timeout(timeout):
        while True:
            values = await query(prometheus, expression)
            if values and matches(values[0]):
                return values[0]
            await asyncio.sleep(1)


async def submit(api, name, *, traced=False):
    headers = {"X-API-Key": "local-demo-north-key", "X-Correlation-ID": name}
    if traced:
        headers["traceparent"] = f"00-{TRACE_ID}-1234567890123456-01"
    response = await api.post(f"/organizations/{ORG}/orders?channel=storefront", headers=headers,
        json={"external_order_id": name, "delivery_region": "central", "currency": "USD",
              "lines": [{"sku_id": str(fixture("north-sku-31")), "quantity": 1, "unit_price_minor": 100}]})
    response.raise_for_status()
    return response.json()["order_id"]


async def backlog(phase):
    async with (await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db,
                httpx.AsyncClient(base_url="http://api:8000") as api,
                httpx.AsyncClient(base_url="http://prometheus:9090") as prometheus):
        queue_depth = 'sum(rabbitmq_queue_messages{job="rabbitmq",queue="reservation"})'
        if phase == "stage":
            await until_metric(prometheus, queue_depth, lambda n: n == 0)
            order = await submit(api, BACKLOG, traced=True)
            [(traceparent, published)] = await (await db.execute("""UPDATE fulfillment.outbox
                SET lease_until=now()+interval '2 minutes',lease_token=gen_random_uuid() WHERE order_id=%s
                    AND event_type='OrderCreated' RETURNING traceparent,published_at""", (order,))).fetchall()
            assert traceparent and TRACE_ID in traceparent and published is None, (traceparent, published)
            return

        await until_metric(prometheus, 'max(fulfillment_outbox_pending{job="publisher"})', lambda n: n >= 1)
        await until_metric(prometheus, 'max(fulfillment_outbox_oldest_pending_seconds{job="publisher"})', lambda n: n >= 2)
        assert await query(prometheus, queue_depth) == [0]
        await db.execute("""UPDATE fulfillment.outbox b SET lease_until=NULL,lease_token=NULL FROM fulfillment.orders o
            WHERE b.order_id=o.id AND o.external_order_id=%s AND b.event_type='OrderCreated'""", (BACKLOG,))
        await poll(db, "SELECT 1 FROM fulfillment.orders WHERE external_order_id=%s AND status='delivered'", (BACKLOG,))
        await until_metric(prometheus, 'max(fulfillment_outbox_pending{job="publisher"})', lambda n: n == 0)

        parked, = await (await db.execute("""INSERT INTO fulfillment.outbox (kind,exchange_name,routing_key,
            organization_id,event_type,business_key,schema_version,correlation_id,payload)
            VALUES ('command','','ci.nonexistent.telemetry',%s,'TelemetryProbe',%s,1,'telemetry-park','{}')
            RETURNING event_id""", (ORG, str(uuid4())))).fetchone()
        for attempt in range(1, 5):
            await poll(db, "SELECT 1 FROM fulfillment.outbox WHERE event_id=%s AND publish_attempts=%s", (parked, attempt))
            if attempt < 4:
                await db.execute("UPDATE fulfillment.outbox SET lease_until=now() WHERE event_id=%s", (parked,))
        await until_metric(prometheus, 'max(fulfillment_outbox_parked{job="publisher"})', lambda n: n >= 1)
        await until_metric(prometheus, 'max(fulfillment_outbox_oldest_parked_seconds{job="publisher"})', lambda n: n > 0)
        await until_metric(prometheus, 'sum(fulfillment_outbox_publish_failures_total{category="message"})',
                           lambda n: n >= 4)
        await until_metric(prometheus, 'count(ALERTS{alertname="FulfillmentOutboxParked",alertstate="firing"})',
                           lambda n: n > 0)
        order = await submit(api, "ci-telemetry-parked-continues")
        await poll(db, "SELECT 1 FROM fulfillment.orders WHERE id=%s AND status='delivered'", (order,))
        attempts = await (await db.execute("""SELECT publish_attempts,publish_failed_at IS NOT NULL
            FROM fulfillment.outbox WHERE event_id=%s""", (parked,))).fetchone()
        assert attempts == (4, True), attempts
        await until_metric(prometheus, 'sum(fulfillment_http_duration_seconds_count{status="201"})', lambda n: n > 0)
        await until_metric(prometheus, 'sum(fulfillment_worker_job_duration_seconds_count{outcome="processed"})',
                           lambda n: n > 0)
        await until_metric(prometheus, 'sum(max_over_time(fulfillment_scheduler_claim_lag_seconds_sum{job="scheduler",exported_job="expiry"}[10m]))',
                           lambda n: n > 1)
        print("Verified leased backlog metrics, queue depth, claim lag, HTTP/worker metrics and parked-row alert.")


if __name__ == "__main__":
    phase = sys.argv[1]
    asyncio.run(security_and_targets() if phase == "security" else backlog(phase))
