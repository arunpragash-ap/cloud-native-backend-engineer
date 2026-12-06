import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import httpx
import psycopg

from app.seed import fixture


class OrderIngestionTest(unittest.TestCase):
    def setUp(self):
        self.client = httpx.Client(base_url="http://api:8000", timeout=15)
        self.addCleanup(self.client.close)
        self.key = str(uuid4())
        self.body = {
            "external_order_id": str(uuid4()), "delivery_region": " Central ", "currency": "USD",
            "lines": [{"sku_id": str(fixture("north-sku-0")), "quantity": 2, "unit_price_minor": 1250},
                      {"sku_id": str(fixture("north-sku-1")), "quantity": 1, "unit_price_minor": 99}],
        }

    def submit(self, key=None, body=None, channel="storefront", org="north"):
        headers = {"X-API-Key": f"local-demo-{org}-key", "X-Correlation-ID": self.key}
        if key is not None:
            headers["Idempotency-Key"] = key
        return self.client.post(f"/organizations/{fixture(org)}/orders", params={"channel": channel},
                                headers=headers, json=body if body is not None else self.body)

    def test_concurrent_retries_and_payload_binding(self):
        gate = Barrier(8)

        def send(_):
            gate.wait(timeout=10)
            return self.submit(self.key)

        with ThreadPoolExecutor(max_workers=8) as executor:
            replies = list(executor.map(send, range(16)))
        self.assertEqual({r.status_code for r in replies}, {201})
        self.assertEqual(sum("Idempotent-Replayed" not in r.headers for r in replies), 1)
        self.assertTrue(all(r.json() == replies[0].json() for r in replies))
        order_id = replies[0].json()["order_id"]
        changed = [{**self.body["lines"][0], "unit_price_minor": 1000}, self.body["lines"][1]]
        self.assertEqual(self.submit(self.key, {**self.body, "lines": changed}).status_code, 409)
        replay = self.submit(self.key, {**self.body, "delivery_region": "central", "lines": self.body["lines"][::-1]})
        self.assertEqual(replay.headers["Idempotent-Replayed"], "true")
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            self.assertEqual(db.execute("""SELECT event_type,schema_version,order_version,correlation_id
                FROM fulfillment.outbox WHERE order_id=%s AND event_type='OrderCreated'""", (order_id,)).fetchall(),
                             [("OrderCreated", 2, 1, self.key)])
        url = f"/organizations/{fixture('north')}/orders/{order_id}"
        detail = self.client.get(url, headers={"X-API-Key": "local-demo-north-key"}).json()
        self.assertEqual(detail["total_minor"], 2599)
        self.assertEqual(len(detail["lines"]), 2)
        self.assertEqual(self.client.get(url, headers={"X-API-Key": "local-demo-south-key"}).status_code, 404)

    def test_external_id_scope(self):
        with ThreadPoolExecutor(max_workers=6) as executor:
            replies = list(executor.map(self.submit, [None, self.key, None, str(uuid4()), None, str(uuid4())]))
        self.assertEqual(sorted(r.status_code for r in replies), [201] + [409] * 5)
        self.assertEqual(self.submit(None).status_code, 409)
        self.assertEqual(self.submit(str(uuid4())).status_code, 409)
        self.assertEqual(self.submit(self.key, channel="marketplace").status_code, 201)
        south = {**self.body, "lines": [{**self.body["lines"][0], "sku_id": str(fixture("south-sku-0"))}]}
        self.assertEqual(self.submit(self.key, south, org="south").status_code, 201)

    def test_rejected_order_leaves_key_available(self):
        lines = [self.body["lines"][0], {**self.body["lines"][1], "sku_id": str(fixture("south-sku-1"))}]
        self.assertEqual(self.submit(self.key, {**self.body, "lines": lines}).status_code, 422)
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM fulfillment.orders WHERE external_order_id=%s",
                                        (self.body["external_order_id"],)).fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM fulfillment.outbox WHERE correlation_id=%s",
                                        (self.key,)).fetchone()[0], 0)
        for updates in ({"quantity": 0}, {"quantity": True}, {"unit_price_minor": 1.5}, {"unit_price_minor": -1}):
            bad = {**self.body, "lines": [{**self.body["lines"][0], **updates}]}
            self.assertEqual(self.submit(self.key, bad).status_code, 422)
        self.assertEqual(self.submit(self.key, channel="unknown").status_code, 422)
        self.assertEqual(self.submit(self.key).status_code, 201)

    def test_database_rejects_unknown_status(self):
        created = self.submit(self.key)
        created.raise_for_status()
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            with self.assertRaises(psycopg.errors.CheckViolation) as rejected, db.transaction():
                db.execute("UPDATE fulfillment.orders SET status='teleported' WHERE id=%s",
                           (created.json()["order_id"],))
            self.assertEqual(rejected.exception.diag.constraint_name, "orders_status_lifecycle")
            updated, = db.execute("SELECT status FROM fulfillment.orders WHERE id=%s",
                                 (created.json()["order_id"],)).fetchone()
            self.assertIn(updated, ("pending", "inventory_reserved", "payment_confirmed", "processing", "shipped", "delivered", "failed"))

    def test_reservation_failure_leaves_no_holds(self):
        from time import monotonic, sleep

        for region, qty, reason in (("unserved", 1, "unsupported_region"),
                                    ("central", 1_000_000, "insufficient_stock")):
            with self.subTest(region=region):
                body = {**self.body, "external_order_id": str(uuid4()), "delivery_region": region,
                        "lines": [{**self.body["lines"][0], "quantity": qty}]}
                created = self.submit(body=body)
                created.raise_for_status()
                order_id = created.json()["order_id"]
                url = f"/organizations/{fixture('north')}/orders/{order_id}"
                deadline = monotonic() + 10
                while monotonic() < deadline:
                    order = self.client.get(url, headers={"X-API-Key": "local-demo-north-key"}).json()
                    if order["status"] != "pending":
                        break
                    sleep(.1)
                self.assertEqual((order["status"], order["failure_reason"]), ("failed", reason))
                with psycopg.connect(os.environ["DATABASE_URL"]) as db:
                    (holds,) = db.execute("SELECT count(*) FROM fulfillment.reservations WHERE order_id=%s",
                                          (order_id,)).fetchone()
                    self.assertEqual(holds, 0)

    def test_scenario_override_rejected_outside_demo(self):
        from unittest.mock import patch

        from fastapi.testclient import TestClient

        from app.api import app

        with patch.dict(os.environ, {"DEMO_PAYMENT_SCENARIOS": "false"}), TestClient(app) as client:
            response = client.post(f"/organizations/{fixture('north')}/orders?channel=storefront",
                                   headers={"X-API-Key": "local-demo-north-key"},
                                   json={**self.body, "payment_scenario": "fail"})
        self.assertEqual(response.status_code, 422)
        self.assertIn("disabled", response.json()["detail"])
