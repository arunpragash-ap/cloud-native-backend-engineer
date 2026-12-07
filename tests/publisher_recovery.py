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
                json.dumps({**envelope,"order_version":version}).encode(), message_id=ids[version],
                headers={"x-correlation-id":"deferral-test"}),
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
            headers={"x-deferrals":len(events.STEPS),"x-retries":0,"x-correlation-id":"deferral-test"}), routing_key=events.AUDIT)
        async with asyncio.timeout(5):
            while True:
                async with db.connection() as conn:
                    failure = await (await conn.execute("""SELECT reason,retries FROM fulfillment.failed_jobs
                        WHERE message_id=%s AND consumer=%s""", (bad_id, events.AUDIT))).fetchone()
                if failure:
                    break
                await asyncio.sleep(.1)
        assert failure == ("prerequisite_missing", 0), failure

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
        # A poisoned order event parks and keeps its later versions gated.
        async with db.connection() as conn:
            await events.append_event(conn, fixture("north"), order, "ShipmentDispatched", {}, "park-test")
            await events.append_event(conn, fixture("north"), order, "ShipmentDispatched", {}, "park-test")
            first_id, second_id = [r[0] for r in await (await conn.execute("""SELECT event_id FROM fulfillment.outbox
                WHERE order_id=%s AND order_version IN (5,6) ORDER BY order_version""", (order,))).fetchall()]
            # Use an unbound topic key. An exchange with its normal audit wildcard would accept it.
        # Only intercept the targeted event; keep real database leasing and broker confirms.
        empty_topic = await channel.declare_exchange(events.EXCHANGE + ".park", aio_pika.ExchangeType.TOPIC)

        transport_down = True

        class ParkExchange:
            async def publish(self, message, **kwargs):
                if message.message_id == str(first_id):
                    if transport_down:
                        raise TimeoutError("simulated connection timeout")
                    await empty_topic.publish(message, **kwargs)
                else:
                    await exchange.publish(message, **kwargs)

        class ParkChannel:
            default_exchange = channel.default_exchange

            async def get_exchange(self, *args, **kwargs):
                return ParkExchange()

        async with asyncio.timeout(8):
            while True:
                try:
                    if not await events.publish_one(db, ParkChannel()):
                        await asyncio.sleep(.1)
                except events.BrokerPublishUnavailable:
                    break
        async with db.connection() as conn:
            state = await (await conn.execute("""SELECT publish_attempts,publish_failed_at,lease_token
                FROM fulfillment.outbox WHERE event_id=%s""", (first_id,))).fetchone()
            assert state == (0, None, None), state
        transport_down = False

        for attempt in range(1, events.MAX_PUBLISH_FAILURES + 1):
            async with asyncio.timeout(8):
                while True:
                    try:
                        if not await events.publish_one(db, ParkChannel()):
                            await asyncio.sleep(.1)
                    except aio_pika.exceptions.DeliveryError:
                        break
            async with db.connection() as conn:
                attempts, parked = await (await conn.execute("""SELECT publish_attempts,publish_failed_at FROM fulfillment.outbox
                    WHERE event_id=%s""", (first_id,))).fetchone()
                assert attempts == attempt and bool(parked) == (attempt == events.MAX_PUBLISH_FAILURES)
                if not parked:
                    await conn.execute("UPDATE fulfillment.outbox SET lease_until=now() WHERE event_id=%s", (first_id,))
        while await events.publish_one(db, ParkChannel()):
            pass
        async with db.connection() as conn:
            rows = await (await conn.execute("""SELECT published_at,publish_attempts,lease_token FROM fulfillment.outbox
                WHERE event_id IN (%s,%s) ORDER BY order_version""", (first_id, second_id))).fetchall()
        assert rows == [(None, events.MAX_PUBLISH_FAILURES, None), (None, 0, None)], rows
        async with httpx.AsyncClient(base_url="http://api:8000") as api:
            path = f"/outbox/{first_id}/republish"
            async def authorize(username):
                response = await api.post("/auth/login", json={
                    "username": username, "password": "local-interview-only"})
                response.raise_for_status()
                return {"Authorization": "Bearer " + response.json()["access_token"]}

            admin = await authorize("admin")
            assert (await api.post(path, headers=admin)).status_code == 403
            super_admin = await authorize("super")
            assert (await api.post(path, headers=super_admin)).status_code == 202
            assert (await api.post(path, headers=super_admin)).status_code == 409
        while await events.publish_one(db, channel):
            pass
        async with db.connection() as conn:
            rows = await (await conn.execute("""SELECT published_at,publish_attempts FROM fulfillment.outbox
                WHERE event_id IN (%s,%s) ORDER BY order_version""", (first_id, second_id))).fetchall()
            audit = await (await conn.execute("""SELECT actor_id,previous_attempts,previous_failure
                FROM fulfillment.outbox_republishes WHERE event_id=%s""", (first_id,))).fetchall()
        assert len(rows) == 2 and all(stamp and attempts == 0 for stamp, attempts in rows), rows
        assert audit == [(fixture("super"), events.MAX_PUBLISH_FAILURES, "PublishError")], audit
        await empty_topic.delete()
    finally:
        await broker.close()
        await db.close()


if __name__ == "__main__":
    asyncio.run(verify())
