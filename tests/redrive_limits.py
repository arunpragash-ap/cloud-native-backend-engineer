"""Prove redrive cooldown, a durable cap, and operator recovery of an old scheduled failure."""
import asyncio
import os

import httpx
import psycopg

from app.scheduling import redrive_scheduled
from app.seed import fixture
from tests.retry_replay import poll
from tests.telemetry_live import until_metric

ORG = fixture("north")


async def sweep(db):
    [(count,)] = await (await db.execute("""SELECT count(*) FROM fulfillment.maintenance_receipts
        WHERE job_type='ReconciliationSweep'""")).fetchall()
    await db.execute("""UPDATE fulfillment.scheduled_jobs SET next_run_at=now()
        WHERE job_type='ReconciliationSweep'""")
    await poll(db, """SELECT count(*) FROM fulfillment.maintenance_receipts
        WHERE job_type='ReconciliationSweep'""", (), lambda rows: rows[0][0] > count)


async def verify():
    async with (await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db,
                httpx.AsyncClient(base_url="http://api:8000") as api):
        r = await api.post(f"/organizations/{ORG}/orders?channel=storefront",
            headers={"X-API-Key": "local-demo-north-key"},
            json={"external_order_id": "ci-permanent-expiry", "delivery_region": "central", "currency": "USD",
                  "payment_scenario": "timeout", "lines": [{"sku_id": str(fixture("north-sku-22")),
                   "quantity": 1, "unit_price_minor": 100}]})
        r.raise_for_status()
        order = r.json()["order_id"]
        await poll(db, "SELECT 1 FROM fulfillment.payments WHERE order_id=%s AND status='pending'", (order,))
        await db.execute("""CREATE FUNCTION fulfillment.ci_expiry_failure() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.external_order_id='ci-permanent-expiry' AND NEW.status='cancelled'
                    AND NEW.failure_reason='reservation_expired' THEN
                    RAISE EXCEPTION 'simulated expiry handler failure' USING ERRCODE='40001';
                END IF;
                RETURN NEW;
            END $$""")
        try:
            await db.execute("""CREATE TRIGGER ci_expiry_failure BEFORE UPDATE ON fulfillment.orders
                FOR EACH ROW EXECUTE FUNCTION fulfillment.ci_expiry_failure()""")
            async with db.transaction():
                await db.execute("UPDATE fulfillment.reservations SET expires_at=now()-interval '10 minutes' WHERE order_id=%s", (order,))
                await db.execute("""UPDATE fulfillment.orders SET expiry_queued_attempt=allocation_attempt,
                    expiry_redrives=5,expiry_retry_after=now()-interval '1 minute' WHERE id=%s""", (order,))
                async with db.transaction(force_rollback=True):
                    await db.execute("UPDATE fulfillment.orders SET expiry_redrives=0 WHERE id=%s", (order,))
                    for i, delay in enumerate((10, 20, 40, 60, 60, 60), 1):
                        await db.execute("""UPDATE fulfillment.orders SET expiry_retry_after=now()-make_interval(secs => %s)
                            WHERE id=%s""", (i, order))
                        await redrive_scheduled(db)
                        record = await (await db.execute("""SELECT expiry_redrives,
                            extract(epoch FROM expiry_retry_after-now())/60 FROM fulfillment.orders WHERE id=%s""",
                            (order,))).fetchone()
                        assert record == (i, delay), record
                        await db.execute("""UPDATE fulfillment.outbox SET published_at=now()
                            WHERE order_id=%s AND event_type='ExpireReservation' AND published_at IS NULL""", (order,))
            await sweep(db)
            [(failed_job,)] = await poll(db, """SELECT f.id FROM fulfillment.failed_jobs f
                JOIN fulfillment.outbox e ON e.event_id=f.message_id WHERE e.order_id=%s
                AND e.event_type='ExpireReservation' AND f.reason='retry_exhausted'""", (order,), timeout=40)
            await db.execute("UPDATE fulfillment.orders SET expiry_retry_after=now()-interval '1 day' WHERE id=%s", (order,))
            await sweep(db)
            result = await (await db.execute("""SELECT status,expiry_redrives,(SELECT count(*) FROM fulfillment.outbox
                WHERE order_id=o.id AND event_type='ExpireReservation') FROM fulfillment.orders o WHERE id=%s""",
                (order,))).fetchone()
            assert result == ("inventory_reserved", 6, 1), result
            async with httpx.AsyncClient(base_url="http://prometheus:9090") as prometheus:
                await until_metric(prometheus, 'max(fulfillment_scheduled_redrives_exhausted)', lambda n: n >= 1)
        finally:
            await db.execute("DROP TRIGGER IF EXISTS ci_expiry_failure ON fulfillment.orders")
            await db.execute("DROP FUNCTION fulfillment.ci_expiry_failure()")

        await db.execute("UPDATE fulfillment.failed_jobs SET failed_at=now()-interval '8 days' WHERE id=%s", (failed_job,))
        login = await api.post("/auth/login", json={"username": "admin", "password": "local-interview-only"})
        login.raise_for_status()
        response = await api.post(f"/organizations/{ORG}/failed-jobs/{failed_job}/replay",
                                  headers={"Authorization": "Bearer " + login.json()["access_token"]})
        assert response.status_code == 202, response.text
        await poll(db, """SELECT 1 FROM fulfillment.orders WHERE id=%s AND status='cancelled'
            AND failure_reason='reservation_expired'""", (order,))
        print("Verified six scheduled redrives, capped backoff, operator metric and replay after eight days.")


if __name__ == "__main__":
    asyncio.run(verify())
