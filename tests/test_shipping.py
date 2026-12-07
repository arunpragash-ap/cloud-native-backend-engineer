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

    async def stocked_sku(self, sites=("north-a", "north-b")):
        sku = uuid4()
        async with self.db.transaction():
            await self.db.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
                VALUES (%s,%s,%s,%s)""", (self.org, sku, fixture("north-product-0"), str(sku)))
            for site in sites:
                await self.db.execute("""WITH opened AS (
                    INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                    VALUES (%s,%s,%s,2) RETURNING *) INSERT INTO fulfillment.stock_movements
                    (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                    SELECT organization_id,warehouse_id,sku_id,2,'Test opening',2,0 FROM opened""",
                    (self.org, fixture(site), sku))
        return sku

    async def test_split_delivery_replays_and_tenant_boundary(self):
        sku = await self.stocked_sku()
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

        login = await self.api.post("/auth/login", json={"username": "manager", "password": "local-interview-only"})
        login.raise_for_status()
        manager = {"Authorization": "Bearer " + login.json()["access_token"]}
        own = next(leg["provider_ref"] for leg in legs if leg["warehouse_id"] == str(fixture("north-a")))
        other = next(ref for ref in refs if ref != own)
        base = f"/organizations/{self.org}/orders/{order}/shipments"
        self.assertEqual((await self.api.post(f"{base}/{other}/dispatch", headers=manager)).status_code, 404)

        updates = await asyncio.gather(self.api.post(f"{base}/{own}/dispatch", headers=manager),
                                       self.webhook("shipping", other, "dispatched"))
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

    async def test_failed_leg_is_compensated(self):
        sku = fixture("north-sku-23")
        order = await self.order(sku, 1, shipping="fail")
        async with asyncio.timeout(12):
            while True:
                detail = await self.detail(order)
                if detail["status"] == "failed":
                    break
                await asyncio.sleep(.1)
        self.assertEqual(detail["shipments"][0]["status"], "failed")
        hold, = await (await self.db.execute("SELECT status FROM fulfillment.reservations WHERE order_id=%s",
                                             (order,))).fetchone()
        self.assertEqual(hold, "released")

    async def admin(self):
        login = await self.api.post("/auth/login", json={"username": "admin", "password": "local-interview-only"})
        login.raise_for_status()
        return {"Authorization": "Bearer " + login.json()["access_token"]}

    async def wait_refund(self, order, expected):
        async with asyncio.timeout(10):
            while True:
                detail = await self.detail(order)
                if detail["refunds"] and detail["refunds"][0]["status"] == "refunded":
                    break
                await asyncio.sleep(.1)
        self.assertEqual([r["amount_minor"] for r in detail["refunds"]], [expected])
        (count,) = await (await self.db.execute("""SELECT count(*) FROM fulfillment.outbox
            WHERE order_id=%s AND event_type='PaymentRefunded'""", (order,))).fetchone()
        self.assertEqual(count, 1)
        return detail

    async def test_cancel_replays_and_dispatch_race(self):
        admin = await self.admin()
        sku = await self.stocked_sku(("north-a",))
        order = await self.order(sku, 1)
        shipment, = await self.shipments(order, 1)
        url = f"/organizations/{self.org}/orders/{order}/cancel"
        self.assertEqual((await self.api.post(url, headers=self.headers)).status_code, 403)
        results = await asyncio.gather(*(self.api.post(url, headers=admin) for _ in range(5)))
        self.assertTrue(all(reply.json() == {"status": "cancelled"} for reply in results))
        await self.wait_refund(order, 125)
        (released, voids) = await (await self.db.execute("""SELECT
            (SELECT count(*) FROM fulfillment.stock_movements m JOIN fulfillment.reservations r
             ON r.id=m.reservation_id WHERE r.order_id=%s AND m.reserved_delta<0),
            (SELECT count(*) FROM fulfillment.label_voids WHERE provider_ref=%s)""",
            (order, shipment["provider_ref"]))).fetchone()
        self.assertEqual((released, voids), (1, 1))

        second = await self.order(sku, 1)
        shipment, = await self.shipments(second, 1)
        base = f"/organizations/{self.org}/orders/{second}"
        results = await asyncio.gather(
            self.api.post(base + "/cancel", headers=admin),
            self.api.post(base + f"/shipments/{shipment['provider_ref']}/dispatch", headers=admin))
        self.assertEqual(sorted(r.status_code for r in results), [200, 409])
        self.assertIn((await self.detail(second))["status"], ("cancelled", "shipped"))

    async def test_partial_delivery_refunds_only_undelivered_leg(self):
        order = await self.order(await self.stocked_sku(), 4)
        first, second = await self.shipments(order, 2)
        (await self.webhook("shipping", first["provider_ref"], "dispatched")).raise_for_status()
        (await self.webhook("shipping", second["provider_ref"], "failed")).raise_for_status()
        self.assertEqual((await self.detail(order))["status"], "shipped")
        (await self.webhook("shipping", first["provider_ref"], "delivered")).raise_for_status()
        settled = await self.wait_refund(order, 250)
        self.assertEqual(settled["status"], "partially_fulfilled")
        self.assertEqual([leg["status"] for leg in settled["shipments"]], ["delivered", "failed"])

    async def test_all_dispatched_legs_failed_close_order(self):
        order = await self.order(await self.stocked_sku(), 4)
        legs = await self.shipments(order, 2)
        for leg in legs:
            (await self.webhook("shipping", leg["provider_ref"], "dispatched")).raise_for_status()
        for leg in legs:
            (await self.webhook("shipping", leg["provider_ref"], "failed")).raise_for_status()
        self.assertEqual((await self.wait_refund(order, 500))["status"], "failed")

    async def test_offline_reallocation_keeps_paid_holds_and_rejects_stale_expiry(self):
        from app import payment

        admin = await self.admin()
        warehouse = fixture("north-a")
        replaceable = await self.stocked_sku()
        stranded = await self.stocked_sku(("north-a",))
        replaces = await self.order(replaceable, 1)
        fails = await self.order(stranded, 1)
        original, = await self.shipments(replaces, 1)
        stranded_leg, = await self.shipments(fails, 1)
        self.assertEqual(original["warehouse_id"], str(warehouse))
        self.addAsyncCleanup(self.db.execute, "UPDATE fulfillment.warehouses SET status='active' WHERE id=%s", (warehouse,))
        await self.db.execute("UPDATE fulfillment.warehouses SET status='offline' WHERE id=%s", (warehouse,))

        base = f"/organizations/{self.org}/orders"
        replacement = await self.api.post(f"{base}/{replaces}/shipments/{original['provider_ref']}/dispatch", headers=admin)
        self.assertEqual(replacement.json(), {"status": "reallocated"})
        settled = await self.detail(replaces)
        self.assertEqual([leg["status"] for leg in settled["shipments"]], ["cancelled", "created"])
        self.assertEqual(settled["shipments"][1]["warehouse_id"], str(fixture("north-b")))
        async with self.db.transaction():
            await self.db.execute("UPDATE fulfillment.reservations SET created_at=now()-interval '1 hour' WHERE order_id=%s",
                                  (replaces,))
            self.assertFalse(await payment.expire(self.db, self.org, replaces, 1, "stale-expiry"))
            self.assertFalse(await payment.expire(self.db, self.org, replaces, 2, "new-attempt"))
        holds = await (await self.db.execute("""SELECT attempt_version,status,expires_at FROM fulfillment.reservations
            WHERE order_id=%s ORDER BY attempt_version""", (replaces,))).fetchall()
        self.assertEqual(holds, [(1, "released", None), (2, "committed", None)])
        self.assertEqual((await self.detail(replaces))["refunds"], [])

        response = await self.api.post(f"{base}/{fails}/shipments/{stranded_leg['provider_ref']}/dispatch", headers=admin)
        self.assertEqual(response.json(), {"status": "failed"})
        self.assertEqual((await self.wait_refund(fails, 125))["status"], "failed")
