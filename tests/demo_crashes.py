"""Prepare and inspect orders for the deployed-container crash demonstration."""
import asyncio
import json
import os
import sys

import httpx
import psycopg

from app.seed import fixture
from tests.retry_replay import poll

ORG, SITE = fixture("north"), fixture("north-a")


async def check(action, phase):
    correlation = f"demo-crash-{phase}"
    sku = fixture(correlation)
    async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        if action == "prepare":
            async with db.transaction():
                await db.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
                    VALUES (%s,%s,%s,%s)""", (ORG, sku, fixture("north-product-0"), correlation))
                await db.execute("""INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                    VALUES (%s,%s,%s,5)""", (ORG, SITE, sku))
                await db.execute("""INSERT INTO fulfillment.stock_movements
                    (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                    VALUES (%s,%s,%s,5,'Crash demo opening stock',5,0)""", (ORG, SITE, sku))
            async with httpx.AsyncClient(base_url="http://api:8000") as client:
                response = await client.post(f"/organizations/{ORG}/orders?channel=storefront", headers={
                    "X-API-Key": "local-demo-north-key", "X-Correlation-ID": correlation, "Idempotency-Key": correlation,
                }, json={"external_order_id": correlation, "delivery_region": "central", "currency": "USD",
                         "payment_scenario": "timeout", "lines": [
                             {"sku_id": str(sku), "quantity": 2, "unit_price_minor": 100}]})
                response.raise_for_status()
                print(f"POST order -> {response.status_code}: {response.json()['order_id']}")
            return

        sql = """SELECT o.status,i.available,i.reserved,
            (SELECT count(*) FROM fulfillment.reservations WHERE order_id=o.id),
            (SELECT count(*) FROM fulfillment.stock_movements WHERE sku_id=i.sku_id AND reserved_delta=2),
            (SELECT count(*) FROM fulfillment.event_receipts WHERE order_id=o.id AND consumer='reservation'),
            (SELECT count(*) FROM fulfillment.outbox WHERE order_id=o.id AND event_type='InventoryReserved')
            FROM fulfillment.orders o JOIN fulfillment.inventory i ON i.organization_id=o.organization_id
            WHERE o.external_order_id=%s AND i.sku_id=%s"""
        expected = (("pending", 5, 0, 0, 0, 0, 0) if action == "paused" and phase == "before_transition"
                    else ("inventory_reserved", 3, 2, 1, 1, 1, 1))
        [row] = await poll(db, sql, (correlation, sku), lambda rows: rows == [expected])
        print(json.dumps(dict(zip(("status", "available", "reserved", "holds", "reservation_movements",
                                   "reservation_receipts", "InventoryReserved_events"), row, strict=True))))


if __name__ == "__main__":
    asyncio.run(check(sys.argv[1], sys.argv[2]))
