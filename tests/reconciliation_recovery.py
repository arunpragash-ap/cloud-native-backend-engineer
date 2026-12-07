"""Verify terminal refunds and recovery of overdue scheduled jobs."""
import asyncio
import os
import sys

import httpx
import psycopg

from app.scheduling import reconcile_refunds
from app.seed import fixture
from tests.retry_replay import poll

ORG = fixture("north")


async def verify(phase):
    async with (await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db,
                httpx.AsyncClient(base_url="http://api:8000") as api):
        async def submit(name, payment="success", shipping="timeout"):
            response = await api.post(f"/organizations/{ORG}/orders?channel=storefront",
                headers={"X-API-Key": "local-demo-north-key"},
                json={"external_order_id": name, "delivery_region": "central", "currency": "USD",
                      "payment_scenario": payment, "shipping_scenario": shipping,
                      "lines": [{"sku_id": str(fixture("north-sku-21")), "quantity": 1, "unit_price_minor": 100}]})
            response.raise_for_status()
            return response.json()["order_id"]

        async def sweep():
            [(count,)] = await (await db.execute("""SELECT count(*) FROM fulfillment.maintenance_receipts
                WHERE job_type='ReconciliationSweep'""")).fetchall()
            await db.execute("""UPDATE fulfillment.scheduled_jobs SET next_run_at=now()
                WHERE job_type='ReconciliationSweep'""")
            await poll(db, """SELECT count(*) FROM fulfillment.maintenance_receipts
                WHERE job_type='ReconciliationSweep'""", (), lambda rows: rows[0][0] > count)

        login = await api.post("/auth/login", json={"username": "admin", "password": "local-interview-only"})
        login.raise_for_status()
        auth = {"Authorization": "Bearer " + login.json()["access_token"]}
        if phase == "setup":
            broken = await submit("ci-refund-needs-attention")
            [(capture,)] = await poll(db, """SELECT confirmed_payment_ref FROM fulfillment.orders
                WHERE id=%s AND status='processing'""", (broken,))
            await db.execute("INSERT INTO fulfillment.payment_refunds(provider_ref,amount_minor) VALUES (%s,1)", (capture,))
            path = f"/organizations/{ORG}/orders/{broken}"
            (await api.post(path + "/cancel", headers=auth)).raise_for_status()
            [(failed_job,)] = await poll(db, """SELECT f.id FROM fulfillment.failed_jobs f JOIN fulfillment.outbox e
                ON e.event_id=f.message_id WHERE e.order_id=%s AND f.reason='refund_amount_mismatch'""", (broken,))

            # Leave markers from a lost or dead-lettered occurrence, and age them without wall-clock delays.
            expiring = await submit("ci-redrive-expiry", payment="timeout")
            delayed = await submit("ci-redrive-payment", payment="delay")
            created = await submit("ci-redrive-created", shipping="delay")
            dispatched = await submit("ci-redrive-dispatched", shipping="delay")
            await poll(db, "SELECT 1 FROM fulfillment.payments WHERE order_id=%s AND status='pending'", (expiring,))
            [(pay_ref,)] = await poll(db, "SELECT provider_ref FROM fulfillment.payments WHERE order_id=%s AND status='pending'",
                                     (delayed,))
            await poll(db, "SELECT 1 FROM fulfillment.shipments WHERE order_id=%s AND status='created'", (created,))
            [(ship_ref,)] = await poll(db, """SELECT provider_ref FROM fulfillment.shipments
                WHERE order_id=%s AND status='created'""", (dispatched,))
            response = await api.post(f"/organizations/{ORG}/orders/{dispatched}/shipments/{ship_ref}/dispatch", headers=auth)
            response.raise_for_status()
            async with db.transaction():
                await db.execute("""UPDATE fulfillment.refund_operations SET reconcile_after=now()-interval '2 hours'
                    WHERE provider_ref=%s""", (capture,))
                await db.execute("UPDATE fulfillment.reservations SET expires_at=now()-interval '7 minutes' WHERE order_id=%s",
                                 (expiring,))
                await db.execute("""UPDATE fulfillment.orders SET expiry_queued_attempt=allocation_attempt,
                    expiry_retry_after=now()-interval '1 minute' WHERE id=%s""", (expiring,))
                await db.execute("""UPDATE fulfillment.payments SET completion_enqueued=true,
                    ready_at=now()-interval '7 minutes',completion_retry_after=now()-interval '1 minute'
                    WHERE provider_ref=%s""", (pay_ref,))
                await db.execute("""UPDATE fulfillment.shipments SET next_update_at=NULL,
                    created_at=now()-interval '7 minutes',poll_retry_after=now()-interval '1 minute'
                    WHERE order_id=%s OR provider_ref=%s""", (created, ship_ref))

            return

        orders = dict(await (await db.execute("""SELECT external_order_id,id FROM fulfillment.orders
            WHERE organization_id=%s AND external_order_id=ANY(%s)""", (ORG, [
                "ci-redrive-expiry", "ci-redrive-payment", "ci-redrive-created", "ci-redrive-dispatched",
                "ci-refund-needs-attention",
            ]))).fetchall())
        expiring, delayed, created, dispatched, broken = (orders[name] for name in (
            "ci-redrive-expiry", "ci-redrive-payment", "ci-redrive-created", "ci-redrive-dispatched",
            "ci-refund-needs-attention",
        ))
        path = f"/organizations/{ORG}/orders/{broken}"
        [(capture, failed_job)] = await poll(db, """SELECT o.confirmed_payment_ref,f.id FROM fulfillment.orders o
            JOIN fulfillment.outbox e ON e.order_id=o.id JOIN fulfillment.failed_jobs f ON f.message_id=e.event_id
            WHERE o.id=%s AND f.reason='refund_amount_mismatch'""", (broken,))
        await sweep()
        for order, outcome in ((expiring, "cancelled"), (delayed, "processing"),
                               (created, "delivered"), (dispatched, "delivered")):
            await poll(db, "SELECT 1 FROM fulfillment.orders WHERE id=%s AND status=%s", (order, outcome), timeout=40)
        await sweep()
        counts = await (await db.execute("""SELECT event_type,count(*) FROM fulfillment.outbox
            WHERE kind='command' AND order_id=ANY(%s::uuid[]) AND starts_with(correlation_id,'scheduled-redrive:')
            GROUP BY event_type""", ([expiring, delayed, created, dispatched],))).fetchall()
        assert dict(counts) == {"ExpireReservation": 1, "CompletePayment": 1, "UpdateShipment": 2}, counts
        detail = await api.get(path, headers=auth)
        detail.raise_for_status()
        assert detail.json()["refunds"][0]["status"] == "needs_attention"
        [(commands, failures)] = await (await db.execute("""SELECT count(*),count(f.id)
            FROM fulfillment.outbox e LEFT JOIN fulfillment.failed_jobs f ON f.message_id=e.event_id
            WHERE e.order_id=%s AND e.event_type='RefundPayment'""", (broken,))).fetchall()
        assert (commands, failures) == (1, 1), (commands, failures)

        # Exercise the real sweep using a rolled-back fixture and PostgreSQL's fixed transaction clock.
        async with db.transaction(force_rollback=True):
            for attempt, expected in enumerate((4, 8, 16, 32, 60, 60)):
                await db.execute("""UPDATE fulfillment.refund_operations
                    SET status='pending',reconcile_after=now()-make_interval(secs => %s) WHERE provider_ref=%s""",
                    (attempt + 1, capture))
                await reconcile_refunds(db)
                [(minutes,)] = await (await db.execute("""SELECT extract(epoch FROM reconcile_after-now())/60
                    FROM fulfillment.refund_operations WHERE provider_ref=%s""", (capture,))).fetchall()
                assert minutes == expected, (attempt, minutes)
                await db.execute("""UPDATE fulfillment.outbox SET published_at=now()
                    WHERE order_id=%s AND event_type='RefundPayment' AND published_at IS NULL""", (broken,))

        await db.execute("UPDATE fulfillment.failed_jobs SET failed_at=now()-interval '8 days' WHERE id=%s", (failed_job,))
        async with httpx.AsyncClient(base_url="http://prometheus:9090") as prometheus:
            from tests.telemetry_live import until_metric
            await until_metric(prometheus, 'max(fulfillment_refunds_needing_attention)', lambda n: n >= 1)
            await until_metric(prometheus, 'max(fulfillment_failed_jobs_stored)', lambda n: n >= 1)
            await until_metric(prometheus, 'max(fulfillment_failed_jobs_oldest_seconds)', lambda n: n >= 691200)
        await db.execute("UPDATE fulfillment.payment_refunds SET amount_minor=100 WHERE provider_ref=%s", (capture,))
        response = await api.post(f"/organizations/{ORG}/failed-jobs/{failed_job}/replay", headers=auth)
        assert response.status_code == 202, response.text
        await poll(db, """SELECT 1 FROM fulfillment.refund_operations WHERE provider_ref=%s AND status='refunded'""",
                   (capture,))
        print("One permanent refund failure stayed visible and did not resend. Repair and replay succeeded after eight days.")
        print("Recovered overdue expiry, delayed payment, and both shipment polling states once.")


if __name__ == "__main__":
    asyncio.run(verify(sys.argv[1]))
