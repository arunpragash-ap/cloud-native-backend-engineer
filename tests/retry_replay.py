"""Exercise real worker failures, targeted replay, and exactly-once effects in Compose."""
import asyncio
import os
from uuid import uuid4

import aio_pika
import httpx
import psycopg

from app import events
from app.seed import fixture

OUTAGE = "ci-payment-outage"
REPAIR = "ci-replay-after-repair"
NORTH = fixture("north")


async def poll(db, query, args, ready=bool, timeout=12):
    async with asyncio.timeout(timeout):
        while True:
            rows = await (await db.execute(query, args)).fetchall()
            if ready(rows):
                return rows
            await asyncio.sleep(.15)


async def verify():
    async with (
        await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db,
        await aio_pika.connect(os.environ["BROKER_URL"]) as broker,
        httpx.AsyncClient(base_url="http://api:8000") as api,
    ):
        channel = await broker.channel(on_return_raises=True)
        exchange = await channel.get_exchange(events.EXCHANGE)
        observer = await channel.declare_queue(exclusive=True)
        await observer.bind(exchange, "order.created")
        orders = f"/organizations/{NORTH}/orders?channel=storefront"
        key = {"X-API-Key": "local-demo-north-key"}

        async def submit(name, scenario="timeout"):
            response = await api.post(orders, headers={**key, "X-Correlation-ID": name}, json={
                "external_order_id": name, "delivery_region": "central", "currency": "USD",
                "payment_scenario": scenario, "lines": [{"sku_id": str(fixture("north-sku-20")),
                                                        "quantity": 1, "unit_price_minor": 100}],
            })
            response.raise_for_status()
            return response.json()["order_id"]

        outage = await submit(OUTAGE, "outage")
        await poll(db, """SELECT 1 FROM fulfillment.payments
            WHERE order_id=%s AND status='captured'""", (outage,))

        async def auth(username):
            response = await api.post("/auth/login", json={"username": username, "password": "local-interview-only"})
            response.raise_for_status()
            return {"Authorization": "Bearer " + response.json()["access_token"]}

        # Inject a scoped database fault into both subscribers until an operator repairs it.
        await db.execute("""CREATE FUNCTION fulfillment.ci_replay_failure() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.order_version=1 AND EXISTS (
                    SELECT 1 FROM fulfillment.orders WHERE id=NEW.order_id AND external_order_id='ci-replay-after-repair'
                ) THEN
                    RAISE EXCEPTION 'simulated subscriber failure' USING ERRCODE='40001';
                END IF;
                RETURN NEW;
            END $$""")
        try:
            await db.execute("""CREATE TRIGGER ci_replay_failure BEFORE INSERT ON fulfillment.event_receipts
                FOR EACH ROW EXECUTE FUNCTION fulfillment.ci_replay_failure()""")
            order = await submit(REPAIR)
            [(event_id,)] = await poll(db, """SELECT event_id FROM fulfillment.outbox
                WHERE order_id=%s AND event_type='OrderCreated'""", (order,))
            failures = await poll(db, """SELECT consumer,id,body,reason,retries FROM fulfillment.failed_jobs
                WHERE message_id=%s ORDER BY consumer""", (event_id,), lambda rows: len(rows) == 2, timeout=40)
            assert [row[0] for row in failures] == ["order.audit", "reservation"], failures
            assert all(row[3:] == ("retry_exhausted", 3) for row in failures), failures
        finally:
            await db.execute("DROP TRIGGER IF EXISTS ci_replay_failure ON fulfillment.event_receipts")
            await db.execute("DROP FUNCTION fulfillment.ci_replay_failure()")

        # A second copy of the same DLQ envelope must leave one stored failure.
        audit = failures[0]
        async def dead_letter(message_id, body):
            await channel.default_exchange.publish(aio_pika.Message(body, message_id=str(message_id), headers={
                "x-correlation-id": REPAIR, "original_queue": audit[0], "reason": audit[3], "x-retries": audit[4],
            }), routing_key=events.DLQ)
        await dead_letter(event_id, audit[2])
        marker = uuid4()
        await dead_letter(marker, b"{}")
        [(unscoped_id,)] = await poll(db, "SELECT id FROM fulfillment.failed_jobs WHERE message_id=%s", (marker,))
        audit_rows = await (await db.execute("""SELECT id FROM fulfillment.failed_jobs
            WHERE consumer=%s AND message_id=%s""", (audit[0], event_id))).fetchall()
        assert audit_rows == [(audit[1],)], audit_rows

        path = f"/organizations/{NORTH}/failed-jobs"
        admin = await auth("admin")
        south = await auth("south-admin")
        super_admin = await auth("super")
        assert (await api.get("/failed-jobs", headers=admin)).status_code == 403
        all_jobs = await api.get("/failed-jobs", headers=super_admin)
        all_jobs.raise_for_status()
        assert any(row["id"] == str(unscoped_id) and row["organization_id"] is None for row in all_jobs.json())
        assert (await api.post(f"{path}/{unscoped_id}/replay", headers=super_admin)).status_code == 404
        for headers, expected in ((key, 403), (south, 404)):
            response = await api.post(f"{path}/{audit[1]}/replay", headers=headers)
            assert response.status_code == expected, response.text
        listed = await api.get(path, headers=admin)
        listed.raise_for_status()
        assert {str(row[1]) for row in failures} <= {item["id"] for item in listed.json()}

        # Duplicate operator requests enqueue just one command per consumer.
        responses = await asyncio.gather(*(api.post(f"{path}/{row[1]}/replay", headers=admin)
                                           for row in failures for _ in range(2)))
        assert all(r.status_code == 202 for r in responses), [r.text for r in responses]
        await poll(db, """SELECT 1 FROM fulfillment.outbox
            WHERE event_type='ReplayFailedJob' AND business_key=ANY(%s) AND published_at IS NOT NULL""",
            ([str(row[1]) for row in failures],), lambda rows: len(rows) == 2)
        await poll(db, """SELECT consumer FROM fulfillment.event_receipts WHERE event_id=%s""",
                   (event_id,), lambda rows: len(rows) == 2)
        [(holds, movements, emitted, replays)] = await (await db.execute("""SELECT
            (SELECT count(*) FROM fulfillment.reservations WHERE order_id=%s),
            (SELECT count(*) FROM fulfillment.stock_movements m JOIN fulfillment.reservations r ON r.id=m.reservation_id
                WHERE r.order_id=%s AND m.reason='Order reservation'),
            (SELECT count(*) FROM fulfillment.outbox WHERE order_id=%s AND event_type='InventoryReserved'),
            (SELECT count(*) FROM fulfillment.job_replays WHERE failed_job_id=ANY(%s))
            """, (order, order, order, [row[1] for row in failures]))).fetchall()
        assert (holds, movements, emitted, replays) == (1, 1, 1, 2)
        deliveries = []
        while observed := await observer.get(fail=False):
            deliveries.append(observed.message_id)
            await observed.ack()
        assert deliveries.count(str(event_id)) == 1, deliveries
        print("Verified payment recovery, two durable dead letters, targeted replay and one reservation.")


if __name__ == "__main__":
    asyncio.run(verify())
