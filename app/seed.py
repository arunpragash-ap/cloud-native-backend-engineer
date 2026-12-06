"""Install the local interview fixtures explicitly, using the migration role."""
import hashlib
import os
from uuid import NAMESPACE_DNS, uuid5

import psycopg
from argon2 import PasswordHasher


def fixture(name):
    return uuid5(NAMESPACE_DNS, f"{name}.fulfillment.example")


def main():
    hasher = PasswordHasher()
    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        db.execute("SELECT pg_advisory_xact_lock(805002)")
        for name in ("north", "south"):
            db.execute("INSERT INTO fulfillment.organizations VALUES (%s,%s) ON CONFLICT DO NOTHING",
                       (fixture(name), name.title()))
        for name, org in (("north-a", "north"), ("north-b", "north"), ("south-a", "south")):
            db.execute("""INSERT INTO fulfillment.warehouses (id,organization_id,name)
                          VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
                       (fixture(name), fixture(org), name))
        for user, role, org in (("super", "super_admin", None), ("admin", "organization_admin", "north"),
                                ("manager", "warehouse_manager", "north"),
                                ("retired", "warehouse_manager", "north")):
            if db.execute("SELECT 1 FROM fulfillment.principals WHERE id=%s", (fixture(user),)).fetchone():
                continue
            db.execute("""INSERT INTO fulfillment.principals (id,organization_id,role,username,password_hash,active)
                          VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                       (fixture(user), fixture(org) if org else None, role, user,
                        hasher.hash("local-interview-only"), user != "retired"))
        db.execute("""INSERT INTO fulfillment.principals (id,organization_id,role,key_hash)
                      VALUES (%s,%s,'api_client',%s) ON CONFLICT DO NOTHING""",
                   (fixture("client"), fixture("north"), hashlib.sha256(b"local-demo-north-key").digest()))
        db.execute("INSERT INTO fulfillment.warehouse_assignments VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                   (fixture("north"), fixture("manager"), fixture("north-a")))
    for name in ("north", "south", "north-a", "north-b", "south-a"):
        print(name, fixture(name))


if __name__ == "__main__":
    main()
