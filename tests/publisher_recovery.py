"""Run in isolated Compose CI with the normal publisher temporarily stopped."""
import asyncio
import json
import os
import signal
import sys
from uuid import uuid4

import aio_pika
import httpx

from app import events
from app.common import pool
from app.seed import fixture


async def crash(event_id):
    if str(event_id) == sys.argv[2]:
        os.kill(os.getpid(), signal.SIGKILL)


async def verify():
    db = pool()
    await db.open()
    broker = await aio_pika.connect(os.environ["BROKER_URL"])
    channel = await broker.channel(on_return_raises=True)
    try:
        if sys.argv[1:2] == ["child"]:
            while True:
                await events.publish_one(db, channel, after_confirm=crash)
                await asyncio.sleep(.05)
        while await events.publish_one(db, channel):
            pass
        exchange = await channel.get_exchange(events.EXCHANGE)
        observer = await channel.declare_queue(exclusive=True)
        await observer.bind(exchange, "order.created")
        await observer.bind(exchange, "shipment.created")
        async with httpx.AsyncClient(base_url="http://api:8000") as api:
            r = await api.post(f"/organizations/{fixture('north')}/orders?channel=storefront",
                headers={"X-API-Key":"local-demo-north-key"}, json={"external_order_id":str(uuid4()),
                "currency":"USD","payment_scenario":"timeout","delivery_region":"central","lines":[{"sku_id":str(fixture("north-sku-0")),
                "quantity":1,"unit_price_minor":100}]})
            r.raise_for_status()
            order = r.json()["order_id"]
        async with db.connection() as conn:
            target_id, = await (await conn.execute("""SELECT event_id FROM fulfillment.outbox
                WHERE order_id=%s AND event_type='OrderCreated'""", (order,))).fetchone()
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "tests.publisher_recovery", "child", str(target_id))
        assert await asyncio.wait_for(child.wait(), 10) == -signal.SIGKILL
        first = await observer.get(timeout=3)
        await first.ack()
        async with db.connection() as conn:
            row = await (await conn.execute("SELECT published_at,lease_token FROM fulfillment.outbox WHERE event_id=%s",
                                            (first.message_id,))).fetchone()
            assert row[0] is None and row[1] is not None
        async with asyncio.timeout(20):
            while True:
                await events.publish_one(db, channel)
                async with db.connection() as conn:
                    published_at, = await (await conn.execute("""SELECT published_at
                        FROM fulfillment.outbox WHERE event_id=%s""", (target_id,))).fetchone()
                if published_at:
                    break
                await asyncio.sleep(.2)
        duplicate = await observer.get(timeout=3)
        assert duplicate.message_id == first.message_id
        await duplicate.ack()
        async with asyncio.timeout(5):
            while True:
                async with db.connection() as conn:
                    n, = await (await conn.execute("SELECT count(*) FROM fulfillment.event_receipts WHERE event_id=%s AND consumer=%s",
                                                   (first.message_id, events.AUDIT))).fetchone()
                if n == 1:
                    break
                await asyncio.sleep(.1)

        # Publish the reservation result before injecting the audit-only sequence.
        async with asyncio.timeout(8):
            while True:
                await events.publish_one(db, channel)
                async with db.connection() as conn:
                    result = await (await conn.execute("""SELECT 1 FROM fulfillment.event_receipts
                        WHERE order_id=%s AND consumer=%s AND order_version=2""",
                                                       (order, events.AUDIT))).fetchone()
                if result:
                    break
                await asyncio.sleep(.1)

        # Deliver v4 before v3 to audit alone. A valid v3 unblocks v4.
        async with db.connection() as conn:
            await conn.execute("UPDATE fulfillment.orders SET version=4 WHERE id=%s",(order,))
        envelope = json.loads(first.body)
        envelope.update(event_type="ShipmentCreated",schema_version=1,payload={"leg":"test"})
        ids = {}
        for version in (4,3):
            ids[version] = str(uuid4())
            await channel.default_exchange.publish(aio_pika.Message(
                json.dumps({**envelope,"order_version":version}).encode(), message_id=ids[version]),
                routing_key=events.AUDIT)
        async with asyncio.timeout(8):
            while True:
                async with db.connection() as conn:
                    versions = await (await conn.execute("""SELECT order_version FROM fulfillment.event_receipts
                        WHERE order_id=%s AND consumer=%s ORDER BY order_version""",(order,events.AUDIT))).fetchall()
                if versions == [(1,), (2,), (3,), (4,)]:
                    break
                await asyncio.sleep(.1)
        # Other paid orders can produce genuine shipment events while this test runs.
        while observed := await observer.get(fail=False):
            assert observed.message_id not in ids.values(), "Deferral was broadcast to another subscriber"
            await observed.ack()
        # Fixed TTLs isolate a short retry from a longer retry inserted first.
        # The actual application consumes its work queues while this test runs.
        sink = await channel.declare_queue(f"delay-ci-{uuid4()}", durable=True)
        await events.declare_delay_lanes(channel, sink.name)
        for lane in ("retry", "defer"):
            ids = [str(uuid4()), str(uuid4())]
            for message_id, delay in zip(ids, (4000, 1000)):
                await channel.default_exchange.publish(
                    aio_pika.Message(b"{}", message_id=message_id),
                    routing_key=f"{sink.name}.{lane}.{delay}")
            for expected in reversed(ids):
                async with asyncio.timeout(8):
                    while not (arrival := await sink.get(fail=False)):
                        await asyncio.sleep(.1)
                assert arrival.message_id == expected
                await arrival.ack()
        for lane in ("retry", "defer"):
            for delay in events.STEPS:
                queue = await channel.get_queue(f"{sink.name}.{lane}.{delay}")
                await queue.delete(if_unused=False, if_empty=False)
        await sink.delete()
        bad_id = str(uuid4())
        await channel.default_exchange.publish(aio_pika.Message(
            json.dumps({**envelope,"order_version":6}).encode(), message_id=bad_id,
            headers={"x-deferrals":len(events.STEPS),"x-retries":0}), routing_key=events.AUDIT)
        dead = await channel.get_queue(events.DLQ)
        async with asyncio.timeout(5):
            while not (msg := await dead.get(fail=False)):
                await asyncio.sleep(.1)
        assert msg.message_id == bad_id and msg.headers["reason"] == "prerequisite_missing", (
            msg.message_id, msg.headers, msg.body)
        assert msg.headers["x-retries"] == 0
        await msg.ack()

        # An unroutable publish must stay pending. Recover once its target exists.
        missing = "ci." + str(uuid4())
        async with db.connection() as conn:
            row = await (await conn.execute("""INSERT INTO fulfillment.outbox
                (kind,exchange_name,routing_key,organization_id,event_type,business_key,schema_version,correlation_id,payload)
                VALUES ('command','',%s,%s,'Replay',%s,1,'ci','{}') RETURNING event_id""",
                (missing,fixture("north"),str(uuid4())))).fetchone()
        async with asyncio.timeout(8):
            while True:
                try:
                    if not await events.publish_one(db, channel):
                        await asyncio.sleep(.1)
                except aio_pika.exceptions.DeliveryError:
                    break
        async with db.connection() as conn:
            stamp, = await (await conn.execute("SELECT published_at FROM fulfillment.outbox WHERE event_id=%s", row)).fetchone()
            assert stamp is None
            await conn.execute("UPDATE fulfillment.outbox SET lease_until=now() WHERE event_id=%s", row)
        target = await channel.declare_queue(missing, exclusive=True)
        async with asyncio.timeout(8):
            while not (routed := await target.get(fail=False)):
                if not await events.publish_one(db, channel):
                    await asyncio.sleep(.1)
        assert routed.message_id == str(row[0])
        await routed.ack()
    finally:
        await broker.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(verify())
