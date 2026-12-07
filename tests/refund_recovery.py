"""Crash between the provider write and the durable order-side refund outcome."""
import asyncio
import os
import signal
import sys
from uuid import UUID, uuid4

import httpx

from app import refunds
from app.common import pool
from app.seed import fixture


async def crash():
    os.kill(os.getpid(), signal.SIGKILL)


async def run():
    db = pool()
    await db.open()
    try:
        org = fixture("north")
        if len(sys.argv) == 4:
            phase, order, reference = sys.argv[1:]
            await refunds.execute(db, org, UUID(order), UUID(reference), "refund-ci",
                                  after_provider=crash if phase == "crash" else None)
            return
        async with httpx.AsyncClient(base_url="http://api:8000") as api:
            resp = await api.post(f"/organizations/{org}/orders?channel=storefront", headers={"X-API-Key": "local-demo-north-key"},
                                  json={"external_order_id": str(uuid4()), "delivery_region": "central",
                                        "currency": "USD", "shipping_scenario": "timeout",
                                        "lines": [{"sku_id": str(fixture("north-sku-25")), "quantity": 1,
                                                   "unit_price_minor": 125}]})
            resp.raise_for_status()
        order = resp.json()["order_id"]
        async with asyncio.timeout(8):
            while True:
                async with db.connection() as conn:
                    row = await (await conn.execute("""SELECT confirmed_payment_ref FROM fulfillment.orders
                        WHERE id=%s AND status='processing'""", (order,))).fetchone()
                if row:
                    reference, = row
                    break
                await asyncio.sleep(.1)
        # Stage an intent without publishing while two separate processes exercise its recovery windows.
        async with db.connection() as conn:
            await conn.execute("""INSERT INTO fulfillment.refund_operations
                (provider_ref,organization_id,order_id,amount_minor,reason,status)
                VALUES (%s,%s,%s,125,'test recovery','pending')""", (reference, org, order))
        for stage, expected_exit, expected_state, expected_events in (
            ("crash", -signal.SIGKILL, "pending", 0), ("recover", 0, "refunded", 1), ("duplicate", 0, "refunded", 1)
        ):
            child = await asyncio.create_subprocess_exec(sys.executable, "-m", "tests.refund_recovery",
                                                        stage, order, str(reference))
            assert await asyncio.wait_for(child.wait(), 10) == expected_exit
            async with db.connection() as conn:
                row = await (await conn.execute("""SELECT op.status,f.amount_minor,
                    (SELECT count(*) FROM fulfillment.outbox WHERE order_id=op.order_id AND event_type='PaymentRefunded')
                    FROM fulfillment.refund_operations op JOIN fulfillment.payment_refunds f USING (provider_ref)
                    WHERE op.provider_ref=%s""", (reference,))).fetchone()
                assert row == (expected_state, 125, expected_events), row
        print("Verified one provider refund and one PaymentRefunded after process death")
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(run())
