"""Run on a disposable stack. Stop schedulers for setup, then start two before verify."""
import asyncio
import os
import signal
import sys

import httpx
import psycopg

from app import scheduling
from app.process import run
from app.seed import fixture
from tests.retry_replay import poll

NORTH = fixture("north")
EXPIRY, PAYMENT, SHIPMENT, OFFLINE = (
    "ci-scheduler-expiry", "ci-scheduler-payment", "ci-scheduler-shipment", "ci-scheduler-offline",
)
DRIFT = (fixture("west"), fixture("west-a"), fixture("west-sku-26"))
LEGACY = (fixture("west"), fixture("west-a"), fixture("west-sku-27"))
OLD_JOB = fixture("ci-old-failed-job")
ELIGIBLE_JOB = fixture("demo-failed-audit")


async def paused_scheduler():
    claim = scheduling.claim_expiry

    async def pause():
        print("expiry rows locked", flush=True)
        await asyncio.Future()

    async def paused(db):
        await claim(db, after_claim=pause)

    scheduling.claim_expiry = paused
    await run("scheduler")


async def setup(db, api):
    async def submit(name, *, payment="success", shipping="timeout", tenant="north"):
        response = await api.post(f"/organizations/{fixture(tenant)}/orders?channel=storefront", headers={
            "X-API-Key": f"local-demo-{tenant}-key",
        }, json={"external_order_id": name, "delivery_region": "central", "currency": "USD",
                 "payment_scenario": payment, "shipping_scenario": shipping,
                 "lines": [{"sku_id": str(fixture(f"{tenant}-sku-24")), "quantity": 1, "unit_price_minor": 100}]})
        response.raise_for_status()
        return response.json()["order_id"]

    expiry = await submit(EXPIRY, payment="timeout")
    delayed = await submit(PAYMENT, payment="delay")
    shipment = await submit(SHIPMENT, shipping="delay")
    offline = await submit(OFFLINE, tenant="south")

    await poll(db, "SELECT 1 FROM fulfillment.payments WHERE order_id=%s AND status='pending'", (expiry,))
    await poll(db, "SELECT 1 FROM fulfillment.payments WHERE order_id=%s AND status='pending'", (delayed,))
    [(offline_site,)] = await poll(db, "SELECT warehouse_id FROM fulfillment.shipments WHERE order_id=%s", (offline,))
    await poll(db, "SELECT 1 FROM fulfillment.shipments WHERE order_id=%s AND status='created'", (shipment,))

    await poll(db, """SELECT 1 FROM fulfillment.failed_jobs f JOIN fulfillment.event_receipts r
        ON f.message_id=r.event_id AND f.consumer=r.consumer WHERE f.id=%s""", (ELIGIBLE_JOB,))
    async with db.transaction():
        await db.execute("UPDATE fulfillment.reservations SET expires_at=now() WHERE order_id=%s", (expiry,))
        await db.execute("UPDATE fulfillment.payments SET ready_at=now() WHERE order_id=%s", (delayed,))
        await db.execute("UPDATE fulfillment.shipments SET next_update_at=now() WHERE order_id=%s", (shipment,))
        await db.execute("UPDATE fulfillment.shipments SET created_at=now()-interval '2 minutes' WHERE order_id=%s",
                         (offline,))
        await db.execute("UPDATE fulfillment.warehouses SET status='offline' WHERE id=%s", (offline_site,))
        await db.execute("UPDATE fulfillment.scheduled_jobs SET next_run_at=now()")
        await db.execute("""UPDATE fulfillment.inventory SET on_hand=on_hand+1
            WHERE (organization_id,warehouse_id,sku_id)=(%s,%s,%s)""", DRIFT)
        await db.execute("""WITH changed AS (
            UPDATE fulfillment.inventory SET on_hand=on_hand+1
            WHERE (organization_id,warehouse_id,sku_id)=(%s,%s,%s) RETURNING *
        ) INSERT INTO fulfillment.stock_movements (organization_id,warehouse_id,sku_id,on_hand_delta,reason)
        SELECT organization_id,warehouse_id,sku_id,1,'CI legacy movement' FROM changed""", LEGACY)
        await db.execute("""INSERT INTO fulfillment.outbox
            (kind,exchange_name,routing_key,event_type,business_key,schema_version,correlation_id,payload,published_at)
            VALUES ('command','','maintenance','OutboxRetention','ci-retention-old',1,'ci','{}',now()-interval '8 days'),
                   ('command','','maintenance','OutboxRetention','ci-retention-new',1,'ci','{}',now()-interval '6 days')""")
        await db.execute("""UPDATE fulfillment.outbox o SET published_at=now()-interval '8 days'
            FROM fulfillment.failed_jobs f WHERE f.id=%s AND o.event_id=f.message_id
                AND o.published_at IS NOT NULL""", (ELIGIBLE_JOB,))
        await db.execute("""INSERT INTO fulfillment.failed_jobs
            (id,organization_id,consumer,message_id,body,headers,reason,retries,failed_at)
            SELECT %s,organization_id,consumer,message_id,body,headers,reason,retries,now()-interval '8 days'
            FROM fulfillment.failed_jobs WHERE id=%s""", (OLD_JOB, ELIGIBLE_JOB))

    child = await asyncio.create_subprocess_exec(sys.executable, "-m", "tests.scheduler_recovery", "child",
                                                 stdout=asyncio.subprocess.PIPE)
    try:
        async with asyncio.timeout(10):
            while True:
                line = await child.stdout.readline()
                assert line, "Scheduler child exited before claiming rows"
                if b"expiry rows locked" in line:
                    break
        async with db.transaction(), asyncio.timeout(3):
            await scheduling.claim_expiry(db)
        [(queued,)] = await (await db.execute("""SELECT expiry_queued_attempt FROM fulfillment.orders
            WHERE id=%s""", (expiry,))).fetchall()
        assert queued is None, "Another claimant did not skip the locked order"
    finally:
        if child.returncode is None:
            child.kill()
            assert await child.wait() == -signal.SIGKILL

    [(queued, commands)] = await (await db.execute("""SELECT expiry_queued_attempt,
        (SELECT count(*) FROM fulfillment.outbox WHERE order_id=o.id AND event_type='ExpireReservation')
        FROM fulfillment.orders o WHERE id=%s""", (expiry,))).fetchall()
    assert (queued, commands) == (None, 0), (queued, commands)
    print("Killed the scheduler mid-claim. Its competing claimant skipped the lock and no partial claim committed.")


async def verify(db, api):
    async def order(name, status, attempt):
        [(order_id,)] = await poll(db, """SELECT id FROM fulfillment.orders
            WHERE external_order_id=%s AND status=%s AND allocation_attempt=%s""", (name, status, attempt), timeout=40)
        return order_id

    try:
        expiry = await order(EXPIRY, "cancelled", 1)
        delayed = await order(PAYMENT, "processing", 1)
        shipment = await order(SHIPMENT, "delivered", 1)
        offline = await order(OFFLINE, "processing", 2)
        for order_id, names in ((expiry, {"ExpireReservation": 1, "ReservationExpired": 1}),
                                (delayed, {"CompletePayment": 1, "PaymentConfirmed": 1}),
                                (shipment, {"UpdateShipment": 2, "ShipmentDelivered": 1}),
                                (offline, {"ReconcileOrder": 1, "OrderReallocated": 1})):
            counts = dict(await (await db.execute("""SELECT event_type,count(*) FROM fulfillment.outbox
                WHERE order_id=%s AND event_type=ANY(%s) GROUP BY event_type""",
                (order_id, list(names)))).fetchall())
            assert counts == names, counts
        holds = await (await db.execute("""SELECT status,expires_at FROM fulfillment.reservations
            WHERE order_id=%s ORDER BY attempt_version""", (offline,))).fetchall()
        assert holds == [("released", None), ("committed", None)], holds

        refunds = await poll(db, """SELECT r.status,(SELECT count(*) FROM fulfillment.payment_refunds p
            WHERE p.provider_ref=r.provider_ref), (SELECT count(*) FROM fulfillment.outbox e
            WHERE e.order_id=r.order_id AND e.event_type='RefundPayment'
                AND starts_with(e.business_key,r.provider_ref::text || ':'))
            FROM fulfillment.refund_operations r JOIN fulfillment.orders o ON o.id=r.order_id
            WHERE o.external_order_id='demo-reconciliation-refund' AND r.status='refunded'""", (), timeout=30)
        assert refunds == [("refunded", 1, 1)], refunds

        findings = await poll(db, """SELECT actual_on_hand-expected_on_hand,actual_reserved-expected_reserved
            FROM fulfillment.inventory_reconciliation_findings WHERE (organization_id,warehouse_id,sku_id)=(%s,%s,%s)""",
            DRIFT)
        assert findings and set(findings) == {(1, 0)}, findings
        [(legacy, phantom)] = await (await db.execute("""SELECT
            (SELECT count(*) FROM fulfillment.stock_movements WHERE (organization_id,warehouse_id,sku_id)=(%s,%s,%s)
                AND reason='CI legacy movement' AND on_hand_after IS NULL),
            (SELECT count(*) FROM fulfillment.inventory_reconciliation_findings WHERE
                (organization_id,warehouse_id,sku_id)=(%s,%s,%s))""", (*LEGACY, *LEGACY))).fetchall()
        assert (legacy, phantom) == (1, 0)
        await poll(db, """SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM fulfillment.outbox WHERE business_key='ci-retention-old')
            AND EXISTS (SELECT 1 FROM fulfillment.outbox WHERE business_key='ci-retention-new')""", ())

        login = await api.post("/auth/login", json={"username": "admin", "password": "local-interview-only"})
        login.raise_for_status()
        auth = {"Authorization": "Bearer " + login.json()["access_token"]}
        path = f"/organizations/{NORTH}/failed-jobs"
        assert (await api.post(f"{path}/{OLD_JOB}/replay", headers=auth)).status_code == 409
        await poll(db, """SELECT 1 FROM fulfillment.failed_jobs f WHERE f.id=%s AND NOT EXISTS (
            SELECT 1 FROM fulfillment.outbox o WHERE o.event_id=f.message_id)""", (ELIGIBLE_JOB,))
        eligible = await api.post(f"{path}/{ELIGIBLE_JOB}/replay", headers=auth)
        assert eligible.status_code == 202, eligible.text
        await poll(db, """SELECT 1 FROM fulfillment.outbox WHERE event_type='ReplayFailedJob'
            AND business_key=%s AND published_at IS NOT NULL""", (str(ELIGIBLE_JOB),))
        receipts = await poll(db, """SELECT count(*) FROM fulfillment.event_receipts e
            JOIN fulfillment.failed_jobs f ON f.message_id=e.event_id AND f.consumer=e.consumer
            WHERE f.id=%s""", (ELIGIBLE_JOB,), lambda rows: rows == [(1,)])
        assert receipts == [(1,)]
        print("Two schedulers recovered expiry, payment, shipment and reconciliation with one effect per occurrence.")
        print("Verified stale refund recovery, offline reallocation, ledger drift and the seven-day replay boundary.")
    finally:
        await db.execute("""UPDATE fulfillment.warehouses w SET status='active' FROM fulfillment.shipments s
            JOIN fulfillment.orders o ON o.id=s.order_id
            WHERE o.external_order_id=%s AND s.attempt_version=1 AND w.id=s.warehouse_id""", (OFFLINE,))
        await db.execute("""UPDATE fulfillment.inventory SET on_hand=on_hand-1
            WHERE (organization_id,warehouse_id,sku_id)=(%s,%s,%s)""", DRIFT)


async def main(phase):
    if phase == "child":
        await paused_scheduler()
        return
    async with (await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db,
                httpx.AsyncClient(base_url="http://api:8000") as api):
        await (setup if phase == "setup" else verify)(db, api)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
