"""Exercise selected reviewer requests against a seeded, running stack."""
import asyncio
import json
import os
import shlex
import subprocess
import sys
from uuid import uuid4

import httpx
import psycopg

from app.seed import fixture
from tests.retry_replay import poll

ORG = fixture("north")


async def verify():
    base = "http://api:8000"
    async with (httpx.AsyncClient(base_url=base) as api,
                await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db):
        auth = {"X-API-Key": "local-demo-north-key"}
        spec = await api.get("/openapi.json")
        spec.raise_for_status()
        print("GET /openapi.json ->", spec.status_code, "|", spec.json()["info"]["title"])
        cross = await api.get(f"/organizations/{fixture('south')}", headers=auth)
        assert cross.status_code == 404
        print("North API key requesting South ->", cross.status_code)

        key = "review-" + str(uuid4())
        orders = f"/organizations/{ORG}/orders"
        body = {"external_order_id": key, "delivery_region": "central", "currency": "USD",
                "shipping_scenario": "timeout",
                "lines": [{"sku_id": str(fixture("north-sku-5")), "quantity": 1, "unit_price_minor": 100}]}
        headers = {**auth, "Idempotency-Key": key, "X-Correlation-ID": key}
        responses = [await api.post(orders + "?channel=storefront", headers=headers, json=body) for _ in range(2)]
        assert [r.status_code for r in responses] == [201, 201]
        assert responses[1].headers["Idempotent-Replayed"] == "true"
        assert responses[0].json() == responses[1].json()
        order = responses[0].json()["order_id"]
        print("POST storefront order -> 201 pending |", order)
        print("Repeat same key -> 201, Idempotent-Replayed:", responses[1].headers["Idempotent-Replayed"])
        [(ref,)] = await poll(db, "SELECT provider_ref FROM fulfillment.shipments WHERE order_id=%s", (order,))
        callback = json.dumps({"event_id": str(uuid4()), "provider_ref": str(ref), "status": "delivered"})
        command = subprocess.check_output([sys.executable, "-m", "app.webhooks", "sign", "shipping",
                                           callback, "--base-url", base], text=True)
        args = shlex.split(command)
        signing_headers = dict(arg.split(": ", 1) for index, arg in enumerate(args) if args[index-1] == "-H")
        print("Unsigned shipping webhook ->", (await api.post("/webhooks/shipping", content=callback)).status_code)
        signed = [await api.post("/webhooks/shipping", content=callback, headers=signing_headers) for _ in range(2)]
        assert [r.json() for r in signed] == [{"duplicate": False}, {"duplicate": True}]
        print("Signed shipping callback ->", signed[0].json())
        print("Repeat signed callback ->", signed[1].json())
        detail = await api.get(orders + "/" + order, headers=auth)
        assert detail.json()["status"] == "delivered"
        print("GET order ->", detail.json()["status"])

        [(partial,)] = await poll(db, """SELECT o.id FROM fulfillment.orders o JOIN fulfillment.refund_operations r
            ON r.order_id=o.id WHERE o.external_order_id='demo-partial-001' AND r.status='refunded'""", ())
        detail = (await api.get(f"{orders}/{partial}", headers=auth)).json()
        assert detail["status"] == "partially_fulfilled" and detail["refunds"][0]["amount_minor"] == 2500
        print("Split shipment ->", detail["status"], "(order total", detail["total_minor"], "minor units)")
        print("Legs:", ", ".join(sorted(leg["status"] for leg in detail["shipments"])))
        print("Compensation:", detail["refunds"][0]["status"], detail["refunds"][0]["amount_minor"], "minor units")


if __name__ == "__main__":
    asyncio.run(verify())
