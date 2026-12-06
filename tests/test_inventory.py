import os
import unittest
from threading import Barrier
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
                                        "regions": ["Central", " central "], "priority": 3})
        response.raise_for_status()
        self.assertEqual(response.json()["regions"], ["central"])
        path = self.org + "/warehouses/" + response.json()["id"]
        self.assertEqual(self.http.get(path, headers=self.headers["admin"]).json(), response.json())
        path += f"/inventory/{fixture('south-sku-0')}"
        self.assertEqual(self.http.post(path + "/adjustments", headers=self.headers["admin"],
                                        json={"reason": "count", "delta": 1}).status_code, 404)

    def test_retry_after_commit_and_concurrent_duplicates(self):
        product = self.http.post(self.org + "/products", headers=self.headers["admin"],
                                 json={"name": "Replay fixture", "sku_codes": [str(uuid4())]})
        product.raise_for_status()
        sku = product.json()["skus"][0]["id"]
        path = self.org + f"/warehouses/{fixture('north-a')}/inventory/{sku}"
        key = str(uuid4())
        headers = {**self.headers["admin"], "Idempotency-Key": key, "X-Correlation-ID": "first-count"}
        body = {"delta": 2, "reason": "count"}
        gate = Barrier(10)

        def send(_):
            gate.wait(timeout=10)
            response = self.http.post(path + "/adjustments", headers=headers, json=body)
            response.raise_for_status()
            return response.json()

        # A rejected initial attempt must roll back both the stock row and key.
        self.assertEqual(self.http.post(path + "/adjustments", headers=headers,
                                        json={**body, "delta": -1}).status_code, 409)
        with ThreadPoolExecutor(max_workers=10) as pool:
            receipts = list(pool.map(send, range(40)))
        original = receipts[0]
        self.assertEqual(receipts, [original] * 40)
        self.assertEqual(original["available"], 2)
        self.http.post(path + "/adjustments", headers=self.headers["admin"], json=body).raise_for_status()
        retry = self.http.post(path + "/adjustments", headers={**headers, "X-Correlation-ID": "later"}, json=body)
        self.assertEqual(retry.json(), original)
        self.assertEqual(retry.headers["Idempotent-Replayed"], "true")
        for change in ({"delta": 3}, {"reason": "different"}):
            self.assertEqual(self.http.post(path + "/adjustments", headers=headers,
                                            json={**body, **change}).status_code, 409)
        other = path.replace(str(fixture("north-a")), str(fixture("north-b")))
        self.assertEqual(self.http.post(other + "/adjustments", headers=headers, json=body).status_code, 409)
        self.assertEqual(self.http.get(path, headers=headers).json()["available"], 4)
        history = self.http.get(path + "/movements", headers=headers).json()
        self.assertEqual(len(history), 2)
        self.assertEqual((history[-1]["on_hand_after"], history[-1]["correlation_id"]), (2, "first-count"))

        # South can use the very same key independently.
        south = f"/organizations/{fixture('south')}/warehouses/{fixture('south-a')}/inventory"
        login = self.http.post("/auth/login", json={"username": "south-admin", "password": "local-interview-only"})
        login.raise_for_status()
        south_headers = {"Authorization": "Bearer " + login.json()["access_token"]}
        south_path = south + f"/{fixture('south-sku-0')}/adjustments"
        response = self.http.post(south_path, headers={**south_headers, "Idempotency-Key": key}, json=body)
        response.raise_for_status()
        self.assertNotEqual(response.json()["movement_id"], original["movement_id"])
        self.http.post(south_path, headers=south_headers, json={"delta": -2, "reason": "restore"}).raise_for_status()

    def test_inventory_pages_and_south_isolation(self):
        south = f"/organizations/{fixture('south')}/warehouses/{fixture('south-a')}/inventory"
        headers = {"X-API-Key": "local-demo-south-key"}
        page = self.http.get(south, headers=headers, params={"limit": 2}).json()
        self.assertEqual(len(page), 2)
        following = self.http.get(south, headers=headers, params={"after": page[-1]["sku_id"], "limit": 2}).json()
        self.assertEqual(len(following), 2)
        self.assertLess(page[-1]["sku_id"], following[0]["sku_id"])
        self.assertEqual(self.http.get(self.org, headers=headers).status_code, 404)
        self.assertEqual(self.http.get(south, headers=self.headers["manager"]).status_code, 404)
