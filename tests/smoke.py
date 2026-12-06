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
        missing_header_id = str(uuid4())
        for message_id, headers in (
            ("invalid-uuid", {"x-correlation-id": correlation_id.get()}),
            (missing_header_id, {}),
        ):
            await channel.default_exchange.publish(
                aio_pika.Message(b"{}", message_id=message_id, headers=headers),
                routing_key=QUEUE, mandatory=True, timeout=3)
        return {"id": await publish_check(channel), "rejected_id": missing_header_id}


async def verify(message_id, rejected_id, correlation):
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
        receipts = await db.execute(
            "SELECT message_id FROM fulfillment.worker_receipts "
            "WHERE correlation_id=%s OR message_id=%s", (correlation, rejected_id))
        assert [str(row[0]) for row in await receipts.fetchall()] == [message_id]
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
        result = response.json()
        asyncio.run(verify(result["id"], result["rejected_id"], correlation))
    print(correlation)
