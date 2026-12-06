import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import httpx
import psycopg

from app.seed import fixture


class InventoryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.http = httpx.Client(base_url="http://api:8000", timeout=10)
        cls.addClassCleanup(cls.http.close)
        cls.headers = {}
        for user in ("manager", "admin"):
            response = cls.http.post("/auth/login", json={"username": user, "password": "local-interview-only"})
            response.raise_for_status()
            cls.headers[user] = {"Authorization": "Bearer " + response.json()["access_token"]}
        cls.org = f"/organizations/{fixture('north')}"

    def test_adjustment_transaction(self):
        catalog = self.http.post(self.org + "/products", headers=self.headers["admin"],
                                 json={"name": "Counted item", "sku_codes": [str(uuid4())]})
        catalog.raise_for_status()
        sku = catalog.json()["skus"][0]["id"]
        path = self.org + f"/warehouses/{fixture('north-a')}/inventory/{sku}"
        manager = self.headers["manager"]

        def adjust(delta):
            return self.http.post(path + "/adjustments", headers=manager, json={"delta": delta, "reason": "physical count"})

        self.assertEqual(adjust(-1).status_code, 409)
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM fulfillment.inventory WHERE sku_id=%s", (sku,)).fetchone()[0], 0)
        self.assertEqual(adjust(1).status_code, 201)
        with ThreadPoolExecutor(max_workers=2) as clients:
            self.assertEqual(sorted(r.status_code for r in clients.map(adjust, [-1, -1])), [201, 409])
        self.assertEqual(self.http.get(path, headers=manager).json(), {"available": 0, "reserved": 0, "on_hand": 0})
        history = self.http.get(path + "/movements", headers=manager).json()
        self.assertEqual([m["on_hand_delta"] for m in history], [-1, 1])
        self.assertTrue(all(m["actor_id"] == str(fixture("manager")) for m in history))
        self.assertEqual(self.http.get(path.replace(str(fixture("north-a")), str(fixture("north-b"))),
                                       headers=manager).status_code, 404)
        self.assertEqual(self.http.post(path + "/adjustments", headers={"X-API-Key": "local-demo-north-key"},
                                        json={"delta": 1, "reason": "count"}).status_code, 403)

    def test_constraints_and_ledger_permissions(self):
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            for query, error in (
                ("UPDATE fulfillment.stock_movements SET reason='changed' WHERE false", psycopg.errors.InsufficientPrivilege),
                ("DELETE FROM fulfillment.stock_movements WHERE false", psycopg.errors.InsufficientPrivilege),
                ("UPDATE fulfillment.inventory SET reserved=on_hand+1 WHERE sku_id=%s", psycopg.errors.CheckViolation),
            ):
                with self.assertRaises(error), db.transaction():
                    db.execute(query, (fixture("north-sku-0"),) if "%s" in query else None)

    def test_warehouse_metadata_and_tenant_sku(self):
        response = self.http.post(self.org + "/warehouses", headers=self.headers["admin"],
                                  json={"name": "Review warehouse", "address": "7 Demo Lane",
                                        "regions": ["central"], "priority": 3})
        response.raise_for_status()
        path = self.org + "/warehouses/" + response.json()["id"]
        self.assertEqual(self.http.get(path, headers=self.headers["admin"]).json(), response.json())
        path += f"/inventory/{fixture('south-sku-0')}"
        self.assertEqual(self.http.post(path + "/adjustments", headers=self.headers["admin"],
                                        json={"reason": "count", "delta": 1}).status_code, 404)
