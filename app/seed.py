"""Install the local interview fixtures explicitly, using the migration role."""
import asyncio
import hashlib
import os
from uuid import NAMESPACE_DNS, uuid5

import psycopg
from argon2 import PasswordHasher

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

def main():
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
        north, split_sku = fixture("north"), fixture("north-split-sku")
        db.execute("""INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
            VALUES (%s,%s,%s,'DEMO-SPLIT') ON CONFLICT DO NOTHING""",
                   (north, split_sku, fixture("north-product-0")))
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
    for name in ("north", "south", "north-a", "north-b", "south-a"):
        print(name, fixture(name))


if __name__ == "__main__":
    main()
