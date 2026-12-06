"""Crash the production reservation handler in two separate RabbitMQ deliveries."""
import asyncio
import os
import signal
import sys
from uuid import uuid4

import aio_pika
import httpx

from app import events, reservation
from app.common import pool
from app.seed import fixture


async def crash():
    os.kill(os.getpid(), signal.SIGKILL)


async def run():
    db = pool()
    await db.open()
    async with await aio_pika.connect(os.environ["BROKER_URL"]) as broker:
        channel = await broker.channel(on_return_raises=True)
        if len(sys.argv) > 1:
            phase, queue_name = sys.argv[1:]
            queue = await channel.get_queue(queue_name)
            async with asyncio.timeout(8):
                while not (message := await queue.get(fail=False)):
                    await asyncio.sleep(.1)
            hook = {phase: crash} if phase != "recover" else {}
            assert message.redelivered == (phase == "recover")
            await reservation.delivery(db, channel, message, **hook)
        else:
            exchange = await channel.get_exchange(events.EXCHANGE)
            for phase in ("before_transition", "after_commit", "after_leg"):
                await scenario(db, channel, exchange, phase)
    await db.close()


async def worker(phase, queue):
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "tests.reservation_recovery", phase, queue.name)
    try:
        return await asyncio.wait_for(process.wait(), 10)
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def snapshot(pool, order, sku):
    async with pool.connection() as conn:
        row = await (await conn.execute("""SELECT o.status, o.version, sum(i.available), sum(i.reserved),
            (SELECT count(*) FROM fulfillment.reservations r WHERE r.order_id=o.id),
            (SELECT count(*) FROM fulfillment.stock_movements m JOIN fulfillment.reservations r
             ON m.reservation_id=r.id WHERE r.order_id=o.id AND m.reserved_delta>0),
            (SELECT count(*) FROM fulfillment.event_receipts e
             WHERE e.order_id=o.id AND e.consumer='reservation'),
            (SELECT count(*) FROM fulfillment.outbox e
             WHERE e.order_id=o.id AND e.event_type='InventoryReserved')
            FROM fulfillment.orders o JOIN fulfillment.inventory i ON i.organization_id=o.organization_id
            WHERE o.id=%s AND i.sku_id=%s GROUP BY o.id""", (order, sku))).fetchone()
        return row


async def scenario(db, channel, exchange, phase):
    queue = await channel.declare_queue(f"reservation-ci-{uuid4()}", durable=True)
    # The normal worker is stopped. A separate queue isolates this order from historical deliveries.
    await queue.bind(exchange, "order.created")
    try:
        sku, product = uuid4(), uuid4()
        org, warehouse = fixture("north"), fixture("north-a")
        async with db.connection() as conn:
            await conn.execute("INSERT INTO fulfillment.products VALUES (%s,%s,'Crash test product')",
                               (org, product))
            await conn.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
                VALUES (%s,%s,%s,%s)""", (org, sku, product, str(sku)))
            stock = [(warehouse, 2), (fixture("north-b"), 3)] if phase == "after_leg" else [(warehouse, 5)]
            for site, units in stock:
                await conn.execute("""INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                    VALUES (%s,%s,%s,%s)""", (org, site, sku, units))
                await conn.execute("""INSERT INTO fulfillment.stock_movements
                    (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                    VALUES (%s,%s,%s,%s,'Opening stock',%s,0)""", (org, site, sku, units, units))
        quantity = 4 if phase == "after_leg" else 2
        async with httpx.AsyncClient(base_url="http://api:8000") as api:
            response = await api.post(f"/organizations/{org}/orders?channel=storefront",
                headers={"X-API-Key": "local-demo-north-key"},
                json={"external_order_id": str(sku), "delivery_region": "central", "currency": "USD",
                      "lines": [{"sku_id": str(sku), "quantity": quantity, "unit_price_minor": 100}]})
            response.raise_for_status()
        order = response.json()["order_id"]
        assert await worker(phase, queue) == -signal.SIGKILL
        pending = ("pending", 1, 5, 0, 0, 0, 0, 0)
        reserved = ("inventory_reserved", 2, 5-quantity, quantity, len(stock), len(stock), 1, 1)
        assert await snapshot(db, order, sku) == (reserved if phase == "after_commit" else pending)
        assert await worker("recover", queue) == 0
        assert await snapshot(db, order, sku) == reserved
        print(f"{phase}: verified broker redelivery and exactly one allocation")
    finally:
        await queue.delete()


if __name__ == "__main__":
    asyncio.run(run())
