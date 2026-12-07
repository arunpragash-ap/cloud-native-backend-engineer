"""Install the local interview fixtures explicitly, using the migration role."""
import argparse
import asyncio
import hashlib
import json
import os
from uuid import NAMESPACE_DNS, uuid5

import psycopg
from argon2 import PasswordHasher
from psycopg.types.json import Jsonb

from app import events, payment, reservation, shipping
from app.orders import Submission, ingest


def fixture(name):
    return uuid5(NAMESPACE_DNS, f"{name}.fulfillment.example")


async def seed_channel_orders():
    async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"]) as db:
        for channel in ("storefront", "marketplace"):
            body = Submission(external_order_id="demo-channel-001", delivery_region="central", currency="USD",
                              lines=[{"sku_id": fixture("north-sku-0"), "quantity": 2, "unit_price_minor": 1250}])
            for _ in range(2):
                await ingest(db, fixture("north"), channel, body, "demo-retry-001", f"seed-{channel}-001",
                             schema=1 if channel == "storefront" else 2)
        body = Submission(external_order_id="demo-reservation-001", delivery_region="central", currency="USD",
                          lines=[{"sku_id": fixture("north-sku-3"), "quantity": 2, "unit_price_minor": 1250}])
        await ingest(db, fixture("north"), "storefront", body, "demo-reservation-001", "seed-reservation-001")

        split = Submission(external_order_id="demo-split-001", delivery_region="central", currency="USD",
                           lines=[{"sku_id": fixture("north-split-sku"), "quantity": 4, "unit_price_minor": 1250}])
        await ingest(db, fixture("north"), "storefront", split, "demo-split-001", "seed-split-001")
        for name, scenario, ttl in (("demo-expiry-001", "timeout", 2), ("demo-delay-001", "delay", 900)):
            payment_order = Submission(external_order_id=name, delivery_region="central", currency="USD",
                                       payment_scenario=scenario,
                                       lines=[{"sku_id": fixture("north-sku-4"), "quantity": 1,
                                               "unit_price_minor": 1250}])
            await ingest(db, fixture("north"), "storefront", payment_order, name, name, hold_ttl_seconds=ttl)
        for scenario in ("timeout", "delay", "success"):
            name = f"demo-shipment-{scenario}"
            shipment = Submission(external_order_id=name, delivery_region="central", currency="USD",
                                  shipping_scenario=scenario, lines=[{"sku_id": fixture("north-sku-7"),
                                                                     "quantity": 1, "unit_price_minor": 1250}])
            await ingest(db, fixture("north"), "storefront", shipment, name, name)
        # Use the real handlers to create deterministic split-failure history, even before workers run.
        org = fixture("north")
        name = "demo-partial-001"
        order_body = Submission(external_order_id=name, delivery_region="central", currency="USD",
                                shipping_scenario="timeout", lines=[{"sku_id": fixture("north-partial-sku"),
                                                                    "quantity": 4, "unit_price_minor": 1250}])
        order, replay = await ingest(db, org, "storefront", order_body, name, name)
        if not replay:
            event_id, = await (await db.execute("""SELECT event_id FROM fulfillment.outbox
                WHERE order_id=%s AND event_type='OrderCreated'""", (order,))).fetchone()
            await reservation.reserve(db, org, order, event_id, 1, {"channel": "storefront"}, name)
            await payment.verify_payment(db, org, order, 1, name)
            await shipping.create_shipments(db, org, order, 1, name)
            delivered, failed = await (await db.execute("""SELECT provider_ref FROM fulfillment.shipments
                WHERE order_id=%s ORDER BY warehouse_id""", (order,))).fetchall()
            await shipping.apply_update(db, org, order, delivered[0], "delivered", name)
            await shipping.apply_update(db, org, order, failed[0], "failed", name)

        # A deterministic operator-replay sample referencing a real order event.
        source = await (await db.execute("""SELECT event_id,schema_version,payload FROM fulfillment.outbox
            WHERE order_id=%s AND event_type='OrderCreated'""", (order,))).fetchone()
        if source:
            event_id, schema_version, payload = source
            body = json.dumps(dict(kind="event", event_type="OrderCreated", schema_version=schema_version,
                                   organization_id=str(org), order_id=str(order), order_version=1,
                                   business_key=None, payload=payload)).encode()
            await db.execute("""INSERT INTO fulfillment.failed_jobs
                (id,organization_id,consumer,message_id,body,headers,reason,retries,is_demo_fixture)
                VALUES (%s,%s,%s,%s,%s,%s,'retry_exhausted',3,true) ON CONFLICT (id) DO NOTHING""",
                (fixture("demo-failed-audit"), org, events.AUDIT, event_id, body,
                 Jsonb({"x-correlation-id": "demo-failed-audit"})))

        await seed_refund(db, org, "demo-reconciliation-refund", wake_sweep=True)

        for tenant in ("south", "west"):
            name = f"demo-correlated-{tenant}"
            correlated = Submission(external_order_id=name, delivery_region="central", currency="USD",
                                    lines=[{"sku_id": fixture(f"{tenant}-sku-29"), "quantity": 1,
                                            "unit_price_minor": 1250}])
            await ingest(db, fixture(tenant), "storefront", correlated, name, name)


async def order_event(db, order, event_type):
    return await (await db.execute("""SELECT event_id,kind,event_type,schema_version,organization_id,order_id,
        order_version,business_key,payload FROM fulfillment.outbox WHERE order_id=%s AND event_type=%s""",
        (order, event_type))).fetchone()


async def hold_demo_delivery(db, org, order, event_type, consumer, name):
    row = await order_event(db, order, event_type)
    if not row:
        return
    event_id, *values = row
    fields = ("kind", "event_type", "schema_version", "organization_id", "order_id", "order_version",
              "business_key", "payload")
    event = dict(zip(fields, values, strict=True))
    # Pause one demo delivery while preserving the real envelope for operator replay.
    await db.execute("UPDATE fulfillment.outbox SET published_at=now() WHERE event_id=%s", (event_id,))
    if event["kind"] == "event":
        await db.execute("""INSERT INTO fulfillment.event_receipts
            (consumer,event_id,order_id,order_version,event_type,canonical_payload)
            VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (events.AUDIT, event_id, order, event["order_version"], event_type, Jsonb(events.canonical(event))))
    await db.execute("""INSERT INTO fulfillment.failed_jobs
        (id,organization_id,consumer,message_id,body,headers,reason,retries,is_demo_fixture)
        VALUES (%s,%s,%s,%s,%s,%s,'retry_exhausted',3,true) ON CONFLICT (id) DO NOTHING""",
        (fixture(name), org, consumer, event_id, json.dumps(event, default=str).encode(),
         Jsonb({"x-correlation-id": name})))


async def seed_refund(db, org, name, *, wake_sweep):
    order_body = Submission(external_order_id=name, delivery_region="central", currency="USD",
                            payment_scenario="timeout", shipping_scenario="timeout",
                            lines=[{"sku_id": fixture("north-sku-16"), "quantity": 1, "unit_price_minor": 1250}])
    order, replay = await ingest(db, org, "storefront", order_body, name, name)
    if replay:
        return
    created = await order_event(db, order, "OrderCreated")
    await reservation.reserve(db, org, order, created[0], 1, {"channel": "storefront"}, name)
    await payment.verify_payment(db, org, order, 1, name)
    reference, = await (await db.execute("SELECT provider_ref FROM fulfillment.payments WHERE order_id=%s",
                                         (order,))).fetchone()
    await db.execute("UPDATE fulfillment.reservations SET expires_at=now() WHERE order_id=%s", (order,))
    await payment.expire(db, org, order, 1, name)
    await payment.apply_result(db, org, order, reference, True, name)
    if wake_sweep:
        await db.execute("""DELETE FROM fulfillment.outbox WHERE organization_id=%s
            AND event_type='RefundPayment' AND business_key=%s""", (org, str(reference)))
        await db.execute("UPDATE fulfillment.refund_operations SET reconcile_after=now() WHERE provider_ref=%s",
                         (reference,))
        await db.execute("UPDATE fulfillment.scheduled_jobs SET next_run_at=now() WHERE job_type='ReconciliationSweep'")
    else:
        await hold_demo_delivery(db, org, order, "RefundPayment", "compensation", name)
        await db.execute("""UPDATE fulfillment.refund_operations SET reconcile_after=now()+interval '1 day'
            WHERE provider_ref=%s""", (reference,))


async def seed_review_orders():
    async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"]) as db:
        org = fixture("north")
        async with db.transaction():
            for state in ("pending", "reserved", "confirmed", "shipped", "failed"):
                name = f"demo-{state}-review"
                body = Submission(external_order_id=name, delivery_region="central", currency="USD",
                                  payment_scenario={"reserved": "timeout", "failed": "fail"}.get(state, "success"),
                                  shipping_scenario="timeout", lines=[{"sku_id": fixture("north-sku-19"),
                                                                      "quantity": 1, "unit_price_minor": 1250}])
                order, replay = await ingest(db, org, "storefront", body, name, name, hold_ttl_seconds=86400)
                if replay:
                    continue
                if state == "pending":
                    await hold_demo_delivery(db, org, order, "OrderCreated", "reservation", name)
                if state in ("confirmed", "shipped"):
                    created = await order_event(db, order, "OrderCreated")
                    await reservation.reserve(db, org, order, created[0], 1, {"channel": "storefront"}, name)
                    await payment.verify_payment(db, org, order, 1, name)
                if state == "confirmed":
                    await hold_demo_delivery(db, org, order, "PaymentConfirmed", "fulfillment", name)
                if state == "shipped":
                    await shipping.create_shipments(db, org, order, 1, name)
                    reference, = await (await db.execute("SELECT provider_ref FROM fulfillment.shipments WHERE order_id=%s",
                                                         (order,))).fetchone()
                    await shipping.apply_update(db, org, order, reference, "dispatched", name)
            await seed_refund(db, org, "demo-refund-pending-review", wake_sweep=False)

        for tenant, count in (("north", 334), ("south", 333), ("west", 333)):
            org, sku, site = fixture(tenant), fixture(f"{tenant}-review-sku"), fixture(f"{tenant}-a")
            async with db.transaction():
                await db.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
                    VALUES (%s,%s,%s,'DEMO-BULK') ON CONFLICT DO NOTHING""",
                    (org, sku, fixture(f"{tenant}-product-0")))
                await db.execute("""WITH opened AS (
                    INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                    VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING *
                ) INSERT INTO fulfillment.stock_movements
                    (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                    SELECT organization_id,warehouse_id,sku_id,on_hand,'Review cohort opening stock',on_hand,reserved
                    FROM opened""", (org, site, sku, count))
                for index in range(count):
                    name = f"demo-bulk-{tenant}-{index+1:03d}"
                    body = Submission(external_order_id=name, delivery_region="central", currency="USD",
                                      lines=[{"sku_id": sku, "quantity": 1, "unit_price_minor": 100}])
                    await ingest(db, org, "storefront" if index % 2 == 0 else "marketplace", body, name, name)



def main(*, small=False):
    hasher = PasswordHasher()
    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        db.execute("SELECT pg_advisory_xact_lock(805002)")
        for org, warehouse_count, product_count in (("north", 4, 34), ("south", 3, 33), ("west", 3, 33)):
            org_id = fixture(org)
            db.execute("INSERT INTO fulfillment.organizations VALUES (%s,%s) ON CONFLICT DO NOTHING",
                       (org_id, org.title()))
            for index in range(warehouse_count):
                name = f"{org}-{chr(ord('a') + index)}"
                db.execute("""INSERT INTO fulfillment.warehouses AS w
                    (id,organization_id,name,address,regions,priority) VALUES (%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (id) DO UPDATE SET address=excluded.address, regions=excluded.regions,
                    priority=excluded.priority WHERE w.address IS NULL""",
                    (fixture(name), org_id, name, f"{index + 1} Demo Way", [org, "central"] if index < 2 else [org, "outer"], index + 1))
            for index in range(product_count):
                code = f"DEMO-{index + 1:03d}"
                product_id = fixture(f"{org}-product-{index}")
                sku_id = fixture(f"{org}-sku-{index}")
                db.execute("""INSERT INTO fulfillment.products VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
                           (org_id, product_id, f"Sample item {index + 1}"))
                db.execute("""INSERT INTO fulfillment.skus VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                           (org_id, sku_id, product_id, code))
                for slot in range(warehouse_count):
                    warehouse_id = fixture(f"{org}-{chr(ord('a') + slot)}")
                    # The opening movement exists only when this run creates the balance.
                    db.execute("""WITH opened AS (
                        INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                        VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING *
                    ) INSERT INTO fulfillment.stock_movements
                        (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                        SELECT organization_id,warehouse_id,sku_id,on_hand,'Opening stock',on_hand,reserved FROM opened""",
                               (org_id, warehouse_id, sku_id, 10 + slot + index))
        for case in ("split", "partial"):
            north, split_sku = fixture("north"), fixture(f"north-{case}-sku")
            db.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
                VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                       (north, split_sku, fixture("north-product-0"), "DEMO-" + case.upper()))
            for warehouse in ("north-a", "north-b"):
                db.execute("""WITH opened AS (
                    INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                    VALUES (%s,%s,%s,2) ON CONFLICT DO NOTHING RETURNING *
                ) INSERT INTO fulfillment.stock_movements
                    (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                    SELECT organization_id,warehouse_id,sku_id,on_hand,'Opening stock',on_hand,reserved FROM opened""",
                           (north, fixture(warehouse), split_sku))
        for user, role, org in (("super", "super_admin", None), ("admin", "organization_admin", "north"),
                                ("manager", "warehouse_manager", "north"),
                                ("south-admin", "organization_admin", "south"),
                                ("retired", "warehouse_manager", "north")):
            if db.execute("SELECT 1 FROM fulfillment.principals WHERE id=%s", (fixture(user),)).fetchone():
                continue
            db.execute("""INSERT INTO fulfillment.principals (id,organization_id,role,username,password_hash,active)
                          VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                       (fixture(user), fixture(org) if org else None, role, user,
                        hasher.hash("local-interview-only"), user != "retired"))
        for org, name in (("north", "client"), ("south", "south-client")):
            digest = hashlib.sha256(f"local-demo-{org}-key".encode()).digest()
            db.execute("""INSERT INTO fulfillment.principals (id,organization_id,role,key_hash)
                          VALUES (%s,%s,'api_client',%s) ON CONFLICT DO NOTHING""",
                       (fixture(name), fixture(org), digest))
        db.execute("INSERT INTO fulfillment.warehouse_assignments VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                   (fixture("north"), fixture("manager"), fixture("north-a")))
    asyncio.run(seed_channel_orders())
    if not small:
        asyncio.run(seed_review_orders())
    for name in ("north", "south", "north-a", "north-b", "south-a"):
        print(name, fixture(name))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--small", action="store_true", help="Seed the small development and CI fixtures only")
    main(small=parser.parse_args().small)
