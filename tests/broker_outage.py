"""Submit orders with RabbitMQ stopped and check they recover after restart."""
import asyncio
import os
import sys

import httpx
import psycopg

from app.seed import fixture

PREFIX = "ci-broker-outage-"


async def verify(phase):
    org = fixture("north")
    if phase == "submit":
        async with httpx.AsyncClient(base_url="http://api:8000") as api:
            results = await asyncio.gather(*(api.post(f"/organizations/{org}/orders?channel=storefront",
                headers={"X-API-Key": "local-demo-north-key"},
                json={"external_order_id": PREFIX + str(i), "delivery_region": "central", "currency": "USD",
                      "lines": [{"sku_id": str(fixture("north-sku-32")), "quantity": 1, "unit_price_minor": 100}]})
                for i in range(10)))
        assert all(r.status_code == 201 for r in results), [r.status_code for r in results]
        print("Accepted ten orders while RabbitMQ was stopped.")

    async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        async with asyncio.timeout(60):
            while True:
                rows = await (await db.execute("""SELECT o.status, b.published_at IS NOT NULL,
                    b.publish_attempts,b.publish_failed_at FROM fulfillment.orders o JOIN fulfillment.outbox b
                    ON b.order_id=o.id AND b.event_type='OrderCreated'
                    WHERE o.organization_id=%s AND o.external_order_id LIKE %s""", (org, PREFIX + "%"))).fetchall()
                assert len(rows) == 10, rows
                assert all(row[2:] == (0, None) for row in rows), rows
                if phase != "recover":
                    assert all(row[:2] == ("pending", False) for row in rows), rows
                    return
                if all(row[:2] == ("delivered", True) for row in rows):
                    print("All ten orders reached delivered with zero publish failures counted.")
                    return
                await asyncio.sleep(.25)


if __name__ == "__main__":
    asyncio.run(verify(sys.argv[1]))
