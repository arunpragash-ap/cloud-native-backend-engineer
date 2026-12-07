import asyncio
import os
import unittest
from uuid import uuid4

import httpx
import psycopg

from app import events, payment
from app.seed import fixture


class PaymentTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True)
        self.addAsyncCleanup(self.db.close)
        self.api = httpx.AsyncClient(base_url="http://api:8000", timeout=10,
                                     headers={"X-API-Key": "local-demo-north-key"})
        self.addAsyncCleanup(self.api.aclose)
        self.org = fixture("north")

    async def submit(self, scenario):
        response = await self.api.post(f"/organizations/{self.org}/orders?channel=storefront", json={
            "external_order_id": str(uuid4()), "delivery_region": "central", "currency": "USD",
            "payment_scenario": scenario, "shipping_scenario": "timeout",
            "lines": [{"sku_id": str(fixture("north-sku-20")), "quantity": 1, "unit_price_minor": 432}],
        })
        response.raise_for_status()
        return response.json()["order_id"]

    async def payment_row(self, order, expected):
        async with asyncio.timeout(25):
            while True:
                row = await (await self.db.execute("""SELECT provider_ref,status,attempt_version
                    FROM fulfillment.payments WHERE order_id=%s""", (order,))).fetchone()
                if row and row[1] == expected:
                    return row
                await asyncio.sleep(.1)

    async def assert_state(self, order, status, hold, releases, confirmed, refunds):
        row = await (await self.db.execute("""SELECT o.status,r.status,
            (SELECT count(*) FROM fulfillment.stock_movements WHERE reservation_id=r.id AND reserved_delta<0),
            (SELECT count(*) FROM fulfillment.outbox WHERE order_id=o.id AND event_type='PaymentConfirmed'),
            (SELECT count(*) FROM fulfillment.payment_refunds f JOIN fulfillment.payments p USING (provider_ref)
             WHERE p.order_id=o.id AND f.amount_minor=432)
            FROM fulfillment.orders o JOIN fulfillment.reservations r ON r.order_id=o.id WHERE o.id=%s""",
                                            (order,))).fetchone()
        allowed = (status, "processing") if status == "payment_confirmed" else (status,)
        self.assertIn(row[0], allowed)
        self.assertEqual(row[1:], (hold, releases, confirmed, refunds))

    async def test_success_and_decline(self):
        for scenario, outcome in (("success", "captured"), ("fail", "declined")):
            with self.subTest(scenario=scenario):
                order = await self.submit(scenario)
                ref, _, _ = await self.payment_row(order, outcome)
                async with self.db.transaction():
                    await payment.apply_result(self.db, self.org, order, ref, scenario == "success", "duplicate")
                if scenario == "success":
                    await self.assert_state(order, "payment_confirmed", "committed", 0, 1, 0)
                else:
                    await self.assert_state(order, "failed", "released", 1, 0, 0)

    async def test_expiry_and_callback_lock_races(self):
        rival = await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True)
        self.addAsyncCleanup(rival.close)
        for expiry_first in (True, False):
            with self.subTest(expiry_first=expiry_first):
                order = await self.submit("timeout")
                ref, _, attempt = await self.payment_row(order, "pending")
                async with self.db.transaction():
                    if expiry_first:
                        await self.db.execute("""UPDATE fulfillment.reservations SET expires_at=now()-interval '1s'
                            WHERE order_id=%s""", (order,))
                        self.assertTrue(await payment.expire(self.db, self.org, order, attempt, "expiry"))
                        competing = payment.apply_result
                        args = (ref, True, "late")
                    else:
                        await payment.apply_result(self.db, self.org, order, ref, True, "on-time")
                        competing = payment.expire
                        args = (attempt, "expiry")

                    async def race():
                        async with rival.transaction():
                            await competing(rival, self.org, order, *args)

                    second = asyncio.create_task(race())
                    await asyncio.sleep(.1)
                    self.assertFalse(second.done(), "Both operations must lock the order")
                await asyncio.wait_for(second, 5)
                async with self.db.transaction():
                    await payment.apply_result(self.db, self.org, order, ref, True, "replayed-capture")
                if expiry_first:
                    async with asyncio.timeout(8):
                        while not await (await self.db.execute("""SELECT 1 FROM fulfillment.refund_operations
                            WHERE order_id=%s AND status='refunded'""", (order,))).fetchone():
                            await asyncio.sleep(.1)
                    await self.assert_state(order, "cancelled", "released", 1, 0, 1)
                else:
                    await self.assert_state(order, "payment_confirmed", "committed", 0, 1, 0)

    async def test_scheduler_completes_delay_and_expires_timeout(self):
        delayed = await self.submit("delay")
        outage = await self.submit("outage")
        await self.payment_row(outage, "unavailable")
        await self.payment_row(delayed, "pending")
        await self.payment_row(delayed, "captured")
        await self.assert_state(delayed, "payment_confirmed", "committed", 0, 1, 0)

        timeout = await self.submit("timeout")
        await self.payment_row(timeout, "pending")
        async with self.db.transaction():
            await payment.lock_order(self.db, self.org, timeout)
            await events.append_event(self.db, self.org, timeout, "ShipmentDispatched", {"fixture": True}, "intervening")
            await self.db.execute("UPDATE fulfillment.reservations SET expires_at=now() WHERE order_id=%s", (timeout,))
        async with asyncio.timeout(8):
            while not await (await self.db.execute("""SELECT 1 FROM fulfillment.orders
                WHERE id=%s AND status='cancelled' AND failure_reason='reservation_expired'""",
                                                   (timeout,))).fetchone():
                await asyncio.sleep(.1)
        await self.assert_state(timeout, "cancelled", "released", 1, 0, 0)
        await self.payment_row(outage, "captured")
        await self.assert_state(outage, "payment_confirmed", "committed", 0, 1, 0)

    async def test_capture_can_follow_an_intervening_order_event(self):
        order = await self.submit("timeout")
        reference, _, attempt = await self.payment_row(order, "pending")
        async with self.db.transaction():
            await payment.lock_order(self.db, self.org, order)
            await events.append_event(self.db, self.org, order, "ShipmentDispatched", {"fixture": True}, "intervening")
            await payment.apply_result(self.db, self.org, order, reference, True, "capture")
        self.assertEqual(attempt, 1)
        await self.assert_state(order, "payment_confirmed", "committed", 0, 1, 0)
