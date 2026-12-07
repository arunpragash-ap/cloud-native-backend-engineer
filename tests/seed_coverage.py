"""Wait for the large seed to drain and verify all review scenarios."""
import asyncio
import os
from collections import Counter

import psycopg

from tests.retry_replay import poll

STATES = {
    "demo-pending-review": "pending", "demo-reserved-review": "inventory_reserved",
    "demo-confirmed-review": "payment_confirmed", "demo-shipment-timeout": "processing",
    "demo-shipped-review": "shipped", "demo-shipment-success": "delivered",
    "demo-expiry-001": "cancelled", "demo-failed-review": "failed",
    "demo-partial-001": "partially_fulfilled",
}


async def verify():
    async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db:
        await poll(db, """SELECT count(*) FROM fulfillment.orders WHERE starts_with(external_order_id,'demo-bulk-')
            AND status='delivered'""", (), lambda rows: rows == [(1000,)], timeout=420)
        scenarios = await poll(db, """SELECT external_order_id,status FROM fulfillment.orders
            WHERE external_order_id=ANY(%s)""", (list(STATES),), lambda rows: dict(rows) == STATES)
        summary = await (await db.execute("""SELECT (SELECT count(*) FROM fulfillment.organizations),
            (SELECT count(*) FROM fulfillment.warehouses),(SELECT count(*) FROM fulfillment.products),
            (SELECT count(*) FROM fulfillment.orders),
            (SELECT count(*) FROM fulfillment.failed_jobs WHERE is_demo_fixture),
            (SELECT count(*) FROM fulfillment.refund_operations r JOIN fulfillment.orders o ON o.id=r.order_id
                WHERE o.external_order_id='demo-refund-pending-review' AND r.status='pending'),
            (SELECT failure_reason FROM fulfillment.orders WHERE external_order_id='demo-expiry-001')""")).fetchone()
        orgs, warehouses, products, orders, failed_jobs, pending_refund, expiry = summary
        assert orgs >= 3 and warehouses >= 10 and products >= 100 and orders >= 1000, summary
        assert failed_jobs >= 4 and pending_refund == 1 and expiry == "reservation_expired", summary
        print(f"Seed coverage: {orgs} organizations, {warehouses} warehouses, {products} products, {orders} orders.")
        print(f"Review states: {dict(Counter(state for _, state in scenarios))}.")
        print(f"{failed_jobs} replayable demo failures, one pending refund, and a reservation-expired cancellation.")


if __name__ == "__main__":
    asyncio.run(verify())
