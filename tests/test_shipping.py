import asyncio
import json
import os
import time
import unittest
from uuid import uuid4

import httpx
import psycopg

from app.seed import fixture
from app.webhooks import load_secret, signature


class ShippingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True)
        self.addAsyncCleanup(self.db.close)
        self.api = httpx.AsyncClient(base_url="http://api:8000", timeout=10)
        self.addAsyncCleanup(self.api.aclose)
        self.org = fixture("north")
        self.secret = load_secret()
        self.headers = {"X-API-Key": "local-demo-north-key"}

    async def order(self, sku, qty, *, payment="success", shipping="timeout"):
        response = await self.api.post(f"/organizations/{self.org}/orders?channel=storefront", headers=self.headers,
                                       json={"external_order_id": str(uuid4()), "delivery_region": "central",
                                             "currency": "USD", "payment_scenario": payment,
                                             "shipping_scenario": shipping,
                                             "lines": [{"sku_id": str(sku), "quantity": qty, "unit_price_minor": 125}]})
        response.raise_for_status()
        return response.json()["order_id"]

    async def detail(self, order):
        result = await self.api.get(f"/organizations/{self.org}/orders/{order}", headers=self.headers)
        result.raise_for_status()
        return result.json()

    async def webhook(self, provider, reference, status, *, event_id=None, org=None, age=0, signed_provider=None):
        payload = {"event_id": str(event_id or uuid4()), "provider_ref": str(reference), "status": status}
        if org:
            payload["org_id"] = str(org)
        body = json.dumps(payload, separators=(",", ":")).encode()
        timestamp = str(int(time.time()) - age)
        return await self.api.post(f"/webhooks/{provider}", content=body,
                                   headers={"X-Webhook-Timestamp": timestamp,
                                            "X-Webhook-Signature": signature(self.secret, signed_provider or provider,
                                                                             timestamp, body)})

    async def shipments(self, order, count):
        async with asyncio.timeout(10):
            while True:
                row = await self.detail(order)
                if len(row["shipments"]) == count:
                    return row["shipments"]
                await asyncio.sleep(.1)

    async def test_split_delivery_replays_and_tenant_boundary(self):
        sku = uuid4()
        async with self.db.transaction():
            await self.db.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
                VALUES (%s,%s,%s,%s)""", (self.org, sku, fixture("north-product-0"), str(sku)))
            for site in ("north-a", "north-b"):
                await self.db.execute("""WITH opened AS (
                    INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                    VALUES (%s,%s,%s,2) RETURNING *) INSERT INTO fulfillment.stock_movements
                    (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                    SELECT organization_id,warehouse_id,sku_id,2,'Test opening',2,0 FROM opened""",
                    (self.org, fixture(site), sku))
        order = await self.order(sku, 4)
        legs = await self.shipments(order, 2)
        self.assertEqual((await self.detail(order))["status"], "processing")
        refs = [leg["provider_ref"] for leg in legs]
        dispatch = f"/organizations/{self.org}/orders/{order}/shipments/{refs[0]}/dispatch"
        self.assertEqual((await self.api.post(dispatch, headers=self.headers)).status_code, 403)
        self.assertEqual((await self.webhook("shipping", refs[0], "delivered", org=fixture("south"))).status_code, 404)
        self.assertEqual((await self.webhook("shipping", refs[0], "delivered", age=301)).status_code, 401)
        self.assertEqual((await self.webhook("shipping", refs[0], "delivered", signed_provider="payment")).status_code, 401)
        self.assertEqual([leg["status"] for leg in (await self.detail(order))["shipments"]], ["created", "created"])

        updates = await asyncio.gather(*(self.webhook("shipping", ref, "dispatched") for ref in refs))
        self.assertTrue(all(r.status_code == 200 for r in updates))
        dispatched = await (await self.db.execute("""SELECT order_version FROM fulfillment.outbox
            WHERE order_id=%s AND event_type='ShipmentDispatched' ORDER BY order_version""", (order,))).fetchall()
        self.assertEqual(len(dispatched), 2)
        self.assertEqual(dispatched[1][0], dispatched[0][0] + 1)

        event_id = uuid4()
        first = await self.webhook("shipping", refs[0], "delivered", event_id=event_id)
        first.raise_for_status()
        self.assertEqual((await self.detail(order))["status"], "shipped")
        replay = await self.webhook("shipping", refs[0], "delivered", event_id=event_id)
        self.assertEqual(replay.json(), {"duplicate": True})
        self.assertEqual((await self.webhook("shipping", refs[0], "failed", event_id=event_id)).status_code, 409)
        (await self.webhook("shipping", refs[1], "delivered")).raise_for_status()
        done = await self.detail(order)
        self.assertEqual(done["status"], "delivered")
        (await self.webhook("shipping", refs[0], "dispatched")).raise_for_status()
        self.assertEqual(await self.detail(order), done)
        inventory = await (await self.db.execute("""SELECT on_hand,reserved FROM fulfillment.inventory
            WHERE sku_id=%s ORDER BY warehouse_id""", (sku,))).fetchall()
        self.assertEqual(inventory, [(0, 0), (0, 0)])
        async with asyncio.timeout(8):
            while (await (await self.db.execute("SELECT count(*) FROM fulfillment.notifications WHERE order_id=%s",
                                                (order,))).fetchone())[0] != 2:
                await asyncio.sleep(.1)

    async def test_payment_callback_and_delivery_before_dispatch(self):
        order = await self.order(fixture("north-sku-21"), 1, payment="timeout")
        async with asyncio.timeout(8):
            while not (payment := await (await self.db.execute("""SELECT provider_ref FROM fulfillment.payments
                WHERE order_id=%s""", (order,))).fetchone()):
                await asyncio.sleep(.1)
        self.assertEqual((await self.webhook("payment", payment[0], "captured", org=fixture("south"))).status_code, 404)
        self.assertEqual((await self.detail(order))["status"], "inventory_reserved")
        event = uuid4()
        (await self.webhook("payment", payment[0], "captured", event_id=event)).raise_for_status()
        self.assertEqual((await self.webhook("payment", payment[0], "captured", event_id=event)).json(),
                         {"duplicate": True})
        shipment, = await self.shipments(order, 1)
        (await self.webhook("shipping", shipment["provider_ref"], "delivered")).raise_for_status()
        self.assertEqual((await self.detail(order))["status"], "delivered")
        (count,) = await (await self.db.execute("""SELECT count(*) FROM fulfillment.outbox
            WHERE order_id=%s AND event_type='PaymentConfirmed'""", (order,))).fetchone()
        self.assertEqual(count, 1)

    async def test_fake_provider_delivers_automatically(self):
        order = await self.order(fixture("north-sku-22"), 1, shipping="success")
        async with asyncio.timeout(12):
            while (await self.detail(order))["status"] != "delivered":
                await asyncio.sleep(.1)

    async def test_failed_leg_waits_for_compensation(self):
        sku = fixture("north-sku-23")
        order = await self.order(sku, 1, shipping="fail")
        async with asyncio.timeout(12):
            while True:
                detail = await self.detail(order)
                if detail["shipments"] and detail["shipments"][0]["status"] == "failed":
                    break
                await asyncio.sleep(.1)
        self.assertEqual(detail["status"], "processing")
        hold, = await (await self.db.execute("SELECT status FROM fulfillment.reservations WHERE order_id=%s",
                                             (order,))).fetchone()
        self.assertEqual(hold, "committed")
