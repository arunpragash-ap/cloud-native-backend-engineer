"""Run inside the API container against Compose dependencies and the live worker."""
import asyncio
import os
from uuid import uuid4

import aio_pika
import psycopg
from fastapi.testclient import TestClient

from app.api import app
from app.common import QUEUE, correlation_id, publish_check


# Mounted only in this test process.
@app.post("/check")
async def check():
    async with await aio_pika.connect(os.environ["BROKER_URL"], timeout=3) as broker:
        channel = await broker.channel(on_return_raises=True)
        await channel.declare_queue(QUEUE, durable=True)
        for invalid_id in (None, "invalid-uuid"):
            await channel.default_exchange.publish(
                aio_pika.Message(b"{}", message_id=invalid_id,
                                 headers={"x-correlation-id": correlation_id.get()}),
                routing_key=QUEUE, mandatory=True, timeout=3)
        return {"id": await publish_check(channel)}


async def verify(message_id, correlation):
    async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"]) as db:
        async with asyncio.timeout(20):
            while True:
                result = await db.execute(
                    "SELECT correlation_id FROM fulfillment.worker_receipts WHERE message_id=%s",
                    (message_id,))
                row = await result.fetchone()
                if row:
                    assert row == (correlation,)
                    break
                await asyncio.sleep(0.2)
        try:
            await db.execute("ALTER TABLE fulfillment.worker_receipts ADD COLUMN forbidden int")
        except psycopg.errors.InsufficientPrivilege:
            await db.rollback()
        else:
            raise AssertionError("runtime role could alter schema")


if __name__ == "__main__":
    correlation = "foundation-" + str(uuid4())
    with TestClient(app) as client:
        response = client.post("/check", headers={"X-Correlation-ID": correlation})
        response.raise_for_status()
        assert response.headers["X-Correlation-ID"] == correlation
        asyncio.run(verify(response.json()["id"], correlation))
    print(correlation)
