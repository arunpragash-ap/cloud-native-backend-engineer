import asyncio
import os
import time
import unittest
from uuid import uuid4

import httpx
import psycopg

from app import events
from app.seed import fixture


class AllocationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True)
        self.api = httpx.AsyncClient(base_url="http://api:8000", timeout=10)
        self.addAsyncCleanup(self.db.close)
        self.addAsyncCleanup(self.api.aclose)
        self.org = fixture("north")
        self.path = f"/organizations/{self.org}"
        self.api.headers["X-API-Key"] = "local-demo-north-key"

    async def order(self, sku, quantity, region="central"):
        response = await self.api.post(self.path + "/orders", params={"channel": "storefront"}, json={
            "external_order_id": str(uuid4()), "delivery_region": region, "currency": "USD", "payment_scenario": "timeout",
            "lines": [{"sku_id": str(sku), "quantity": quantity, "unit_price_minor": 123}],
        })
        response.raise_for_status()
        return response.json()["order_id"]

    async def state(self, order, minimum_version=2):
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            response = await self.api.get(self.path + "/orders/" + order)
            response.raise_for_status()
            if response.json()["version"] >= minimum_version:
                return response.json()
            await asyncio.sleep(.1)
        self.fail(f"Order {order} did not reach version {minimum_version}")

    async def test_split_fixture_amounts(self):
        row = await (await self.db.execute("""SELECT id FROM fulfillment.orders
            WHERE organization_id=%s AND external_order_id='demo-split-001'""", (self.org,))).fetchone()
        order = await self.state(str(row[0]))
        self.assertIn(order["status"], ("inventory_reserved", "payment_confirmed", "processing", "shipped", "delivered"))
        self.assertEqual({(leg["warehouse_id"], leg["amount_minor"]) for leg in order["allocation_legs"]},
                         {(str(fixture(site)), 2500) for site in ("north-a", "north-b")})

    async def test_inactive_region_and_opt_in_fallback(self):
        response = await self.api.post("/auth/login", json={"username": "admin", "password": "local-interview-only"},
                                       headers={"X-API-Key": ""})
        response.raise_for_status()
        headers = {"Authorization": "Bearer " + response.json()["access_token"], "X-API-Key": ""}
        region = str(uuid4())
        site = fixture("north-c")
        current, = await (await self.db.execute("SELECT regions FROM fulfillment.warehouses WHERE id=%s",
                                                (site,))).fetchone()
        self.addAsyncCleanup(self.db.execute, """UPDATE fulfillment.warehouses
            SET status='active',regions=%s WHERE id=%s""", (current, site))
        await self.db.execute("UPDATE fulfillment.warehouses SET status='offline',regions=%s WHERE id=%s",
                              ([region], site))
        failed = await self.state(await self.order(fixture("north-sku-5"), 1, region))
        self.assertEqual(failed["failure_reason"], "no_active_warehouse")
        self.assertEqual(failed["allocation_legs"], [])
        self.addAsyncCleanup(self.db.execute, "UPDATE fulfillment.organizations SET region_fallback=false WHERE id=%s",
                             (self.org,))
        updated = await self.api.put(self.path + "/allocation-rules", headers=headers,
                                     json={"allow_split": False, "max_legs": 1, "region_fallback": True})
        updated.raise_for_status()
        policy = await self.api.get(self.path + "/allocation-rules", headers=headers)
        self.assertEqual(policy.json(), updated.json())
        self.assertEqual((await self.api.get(self.path + "/allocation-rules")).status_code, 403)
        self.addAsyncCleanup(self.db.execute, """UPDATE fulfillment.organizations
            SET allow_split=true,max_legs=3 WHERE id=%s""", (self.org,))
        accepted = await self.state(await self.order(fixture("north-sku-5"), 1, region))
        self.assertEqual(accepted["status"], "inventory_reserved")
        self.assertEqual(accepted["allocation_legs"][0]["warehouse_id"], str(fixture("north-a")))

    async def test_reallocation_ignores_stale_messages(self):
        sku = fixture("north-sku-6")
        order_id = await self.order(sku, 1)
        original = await self.state(order_id)
        self.assertEqual(original["status"], "inventory_reserved")
        # Model the future release transaction while keeping the first attempt as history.
        async with self.db.transaction():
            await self.db.execute("""WITH released AS (
                UPDATE fulfillment.reservations SET status='released' WHERE order_id=%s RETURNING *
            ), changed AS (
                UPDATE fulfillment.inventory i SET reserved=i.reserved-r.quantity FROM released r
                WHERE (i.organization_id,i.warehouse_id,i.sku_id)=(r.organization_id,r.warehouse_id,r.sku_id)
                RETURNING i.on_hand,i.reserved,r.*
            ) INSERT INTO fulfillment.stock_movements
              (organization_id,warehouse_id,sku_id,on_hand_delta,reserved_delta,reason,
               on_hand_after,reserved_after,reservation_id)
              SELECT organization_id,warehouse_id,sku_id,0,-quantity,'Release fixture',on_hand,reserved,id
              FROM changed""", (order_id,))
            await self.db.execute("UPDATE fulfillment.orders SET status='pending' WHERE id=%s", (order_id,))
            for version in (1,2,2):
                await events.command(self.db, self.org, order_id, "AllocateOrder", str(uuid4()),
                                     "reservation", {"expected_order_version": version}, "allocation-test")
        new = await self.state(order_id, minimum_version=3)
        self.assertEqual(new["status"], "inventory_reserved")
        self.assertEqual([leg["attempt_version"] for leg in new["allocation_legs"]], [1,2])
        holds = await (await self.db.execute("""SELECT attempt_version,status FROM fulfillment.reservations
            WHERE order_id=%s ORDER BY attempt_version""", (order_id,))).fetchall()
        self.assertEqual(holds, [(1,"released"),(2,"active")])

    async def test_last_unit_races_two_orders_and_manual_adjustment(self):
        response = await self.api.post("/auth/login", json={"username": "admin", "password": "local-interview-only"},
                                       headers={"X-API-Key": ""})
        response.raise_for_status()
        headers = {"Authorization": "Bearer " + response.json()["access_token"], "X-API-Key": ""}
        sku = uuid4()
        warehouse = fixture("north-a")
        await self.db.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
            VALUES (%s,%s,%s,%s)""", (self.org, sku, fixture("north-product-0"), str(sku)))
        url = self.path + f"/warehouses/{warehouse}/inventory/{sku}/adjustments"
        opening = await self.api.post(url, json={"delta": 1, "reason": "Race opening"}, headers=headers)
        opening.raise_for_status()

        async with self.db.transaction():
            await self.db.execute("""SELECT 1 FROM fulfillment.inventory
                WHERE organization_id=%s AND warehouse_id=%s AND sku_id=%s FOR UPDATE""",
                                  (self.org, warehouse, sku))
            orders = await asyncio.gather(self.order(sku, 1), self.order(sku, 1))
            adjustment = asyncio.create_task(self.api.post(url, json={"delta": -1, "reason": "Race"},
                                                           headers=headers))
            # Hold the row past one worker lock timeout. Recovery must re-read all stock.
            await asyncio.sleep(2.5)
        results = await asyncio.gather(*(self.state(order) for order in orders))
        manual = await adjustment
        self.assertIn(manual.status_code, (201, 409))
        self.assertEqual(sum(order["status"] == "inventory_reserved" for order in results)
                         + (manual.status_code == 201), 1)
        balances = await (await self.db.execute("""SELECT on_hand,reserved,available
            FROM fulfillment.inventory WHERE sku_id=%s""", (sku,))).fetchone()
        self.assertIn(balances, ((0, 0, 0), (1, 1, 0)))


    def test_planner_finds_later_combination_within_leg_limit(self):
        from app.allocation import plan

        stock = {("first", "a"): 1, ("second", "a"): 2, ("third", "b"): 2}
        self.assertEqual(plan(["first", "second", "third"], {"a": 2, "b": 2}, stock, True, 2),
                         [("second", {"a": 2}), ("third", {"b": 2})])
