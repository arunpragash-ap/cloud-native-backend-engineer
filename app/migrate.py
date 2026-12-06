import os
from pathlib import Path

import psycopg


def main():
    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        db.execute("SELECT pg_advisory_xact_lock(805001)")
        db.execute("""CREATE TABLE IF NOT EXISTS fulfillment.schema_migrations
                      (version text PRIMARY KEY)""")
        db.execute("REVOKE ALL ON fulfillment.schema_migrations FROM fulfillment_app")
        for migration in sorted(Path("db").glob("*.sql")):
            if db.execute("SELECT 1 FROM fulfillment.schema_migrations WHERE version=%s",
                          (migration.name,)).fetchone():
                continue
            db.execute(migration.read_text())
            db.execute("INSERT INTO fulfillment.schema_migrations VALUES (%s)", (migration.name,))


if __name__ == "__main__":
    main()
