"""Claim due work in PostgreSQL and commit its targeted commands with each claim."""
import json
from uuid import UUID

from app import events, payment, refunds, shipping, telemetry
from app.common import log

BATCH = 100
MAX_REDRIVES = 6
PERIODS = {"OutboxRetention": 86400, "ReconciliationSweep": 60}


async def claim_expiry(db, after_claim=None):
    rows = await (await db.execute("""SELECT o.organization_id,o.id,o.allocation_attempt,due.due_at
        FROM fulfillment.orders o CROSS JOIN LATERAL (
            SELECT min(r.expires_at) AS due_at FROM fulfillment.reservations r
            WHERE r.order_id=o.id AND r.attempt_version=o.allocation_attempt AND r.status='active'
        ) due
        WHERE o.status='inventory_reserved' AND o.confirmed_payment_ref IS NULL
            AND o.expiry_queued_attempt IS DISTINCT FROM o.allocation_attempt
            AND due.due_at<=now()
        ORDER BY due.due_at,o.id LIMIT %s FOR UPDATE OF o SKIP LOCKED""", (BATCH,))).fetchall()
    if rows and after_claim:
        await after_claim()
    for org, order, attempt, due_at in rows:
        claim = await db.execute("""UPDATE fulfillment.orders o SET expiry_queued_attempt=%s,expiry_redrives=0,expiry_retry_after=now()+interval '5 minutes'
            WHERE o.id=%s AND o.status='inventory_reserved' AND o.allocation_attempt=%s
                AND o.confirmed_payment_ref IS NULL AND o.expiry_queued_attempt IS DISTINCT FROM %s
                AND EXISTS (SELECT 1 FROM fulfillment.reservations r
                    WHERE r.order_id=o.id AND r.attempt_version=%s AND r.status='active' AND r.expires_at<=now())""",
            (attempt, order, attempt, attempt, attempt))
        if not claim.rowcount:
            continue
        telemetry.claim_lag("expiry", due_at)
        key = f"{order}:{attempt}"
        await events.command(db, org, order, "ExpireReservation", key, payment.QUEUE,
                             {"attempt_version": attempt}, f"expiry:{key}")


async def claim_payments(db):
    rows = await (await db.execute("""SELECT p.organization_id,p.order_id,p.provider_ref,p.ready_at
        FROM fulfillment.payments p JOIN fulfillment.orders o ON o.id=p.order_id
        WHERE p.ready_at<=now() AND p.status IN ('pending','unavailable') AND NOT p.completion_enqueued
        ORDER BY p.ready_at,p.provider_ref LIMIT %s FOR UPDATE OF o SKIP LOCKED""", (BATCH,))).fetchall()
    for org, order, ref, due_at in rows:
        claim = await db.execute("""UPDATE fulfillment.payments SET completion_enqueued=true,completion_redrives=0,completion_retry_after=now()+interval '5 minutes'
            WHERE provider_ref=%s AND ready_at<=now() AND status IN ('pending','unavailable') AND NOT completion_enqueued""",
            (ref,))
        if not claim.rowcount:
            continue
        telemetry.claim_lag("payment", due_at)
        reference = str(ref)
        await events.command(db, org, order, "CompletePayment", reference, payment.QUEUE,
                             {"provider_ref": reference}, f"payment:{reference}")


async def claim_shipments(db):
    rows = await (await db.execute("""SELECT s.organization_id,s.order_id,s.provider_ref,s.status,o.shipping_scenario,s.next_update_at
        FROM fulfillment.shipments s JOIN fulfillment.orders o ON o.id=s.order_id
        WHERE s.next_update_at<=now() AND o.allocation_attempt=s.attempt_version
            AND o.status IN ('processing','shipped') AND s.status IN ('created','dispatched')
        ORDER BY s.next_update_at,s.provider_ref LIMIT %s FOR UPDATE OF o SKIP LOCKED""", (BATCH,))).fetchall()
    for org, order, ref, status, scenario, due_at in rows:
        claim = await db.execute("""UPDATE fulfillment.shipments SET next_update_at=NULL,poll_redrives=0,poll_retry_after=now()+interval '5 minutes'
            WHERE provider_ref=%s AND next_update_at<=now() AND status=%s""", (ref, status))
        if not claim.rowcount:
            continue
        telemetry.claim_lag("shipment", due_at)
        target = "failed" if scenario == "fail" else ("dispatched" if status == "created" else "delivered")
        await events.command(db, org, order, "UpdateShipment", f"{ref}:{status}", shipping.FULFILLMENT,
                             {"provider_ref": str(ref), "expected": status, "target": target}, f"shipment:{ref}")


async def claim_periodic(db):
    rows = await (await db.execute("""SELECT j.job_type,j.next_run_at FROM fulfillment.scheduled_jobs j
        WHERE j.next_run_at<=now() AND NOT EXISTS (
            SELECT 1 FROM fulfillment.outbox e WHERE e.event_type=j.job_type AND e.organization_id IS NULL
                AND e.kind='command' AND e.published_at IS NULL AND e.publish_failed_at IS NULL
        ) ORDER BY j.next_run_at,j.job_type FOR UPDATE OF j SKIP LOCKED""")).fetchall()
    for name, scheduled_at in rows:
        telemetry.claim_lag(name, scheduled_at)
        key = scheduled_at.isoformat()
        await events.command(db, None, None, name, key, events.MAINTENANCE, {}, f"{name}:{key}")
        await db.execute("""UPDATE fulfillment.scheduled_jobs SET next_run_at=now()+make_interval(secs => %s)
            WHERE job_type=%s""", (PERIODS[name], name))


async def tick(pool):
    for claim in (claim_expiry, claim_payments, claim_shipments, claim_periodic):
        try:
            async with pool.connection() as db:
                await db.execute("SET LOCAL statement_timeout='4s'")
                await claim(db)
        except Exception as exc:
            log("scheduled_claim_failed", level="warning", job=claim.__name__, error=type(exc).__name__)


async def reconcile_refunds(db):
    rows = await (await db.execute("""SELECT r.organization_id,r.order_id,r.provider_ref,r.reconcile_after
        FROM fulfillment.refund_operations r JOIN fulfillment.orders o ON o.id=r.order_id
        WHERE r.status='pending' AND r.reconcile_after<=now() AND NOT EXISTS (
            SELECT 1 FROM fulfillment.outbox e WHERE e.event_type='RefundPayment'
                AND e.organization_id=r.organization_id AND e.order_id=r.order_id AND e.payload->>'provider_ref'=r.provider_ref::text
                AND e.kind='command' AND e.published_at IS NULL AND e.publish_failed_at IS NULL
        ) ORDER BY r.reconcile_after,r.provider_ref LIMIT %s FOR UPDATE OF o SKIP LOCKED""", (BATCH,))).fetchall()
    for org, order, ref, due in rows:
        claim = await db.execute("""UPDATE fulfillment.refund_operations
            SET reconcile_attempts=reconcile_attempts+1,
                reconcile_after=now()+make_interval(mins => least(60, 4 * (1 << least(reconcile_attempts,4))))
            WHERE provider_ref=%s AND status='pending' AND reconcile_after=%s""", (ref, due))
        if not claim.rowcount:
            continue
        key = f"{ref}:{due.isoformat()}"
        await events.command(db, org, order, "RefundPayment", key, refunds.QUEUE,
                             {"provider_ref": str(ref)}, f"refund-reconcile:{ref}")


async def reconcile_orders(db):
    rows = await (await db.execute("""SELECT o.organization_id,o.id,o.allocation_attempt,o.reconcile_after
        FROM fulfillment.orders o WHERE o.status IN ('processing','shipped') AND o.reconcile_after<=now()
            AND EXISTS (
                SELECT 1 FROM fulfillment.shipments s JOIN fulfillment.warehouses w
                    ON (s.organization_id,s.warehouse_id)=(w.organization_id,w.id)
                WHERE s.order_id=o.id AND s.attempt_version=o.allocation_attempt AND
                    ((s.status='failed' AND NOT s.failure_settled) OR (o.status='processing' AND s.status='created' AND w.status='offline'
                        AND s.created_at<=now()-interval '1 minute'))
            )
        ORDER BY o.reconcile_after,o.id LIMIT %s FOR UPDATE OF o SKIP LOCKED""", (BATCH,))).fetchall()
    for org, order, attempt, due in rows:
        claim = await db.execute("""UPDATE fulfillment.orders SET reconcile_after=now()+interval '2 minutes'
            WHERE id=%s AND allocation_attempt=%s AND status IN ('processing','shipped') AND reconcile_after=%s""",
            (order, attempt, due))
        if not claim.rowcount:
            continue
        await events.command(db, org, order, "ReconcileOrder", f"{order}:{attempt}:{due.isoformat()}",
                             shipping.FULFILLMENT, {"attempt_version": attempt}, f"order-reconcile:{order}")


async def redrive_scheduled(db):
    rows = await (await db.execute("""WITH overdue AS (
        SELECT 'ExpireReservation' AS job,o.id AS order_id,o.id AS subject,
            o.allocation_attempt AS attempt,'' AS state,
            coalesce(o.expiry_retry_after,min(r.expires_at)+interval '5 minutes') AS due_at
        FROM fulfillment.orders o JOIN fulfillment.reservations r
            ON r.order_id=o.id AND r.attempt_version=o.allocation_attempt AND r.status='active'
        WHERE o.status='inventory_reserved' AND o.confirmed_payment_ref IS NULL
            AND o.expiry_queued_attempt=o.allocation_attempt AND o.expiry_redrives<%s
            AND r.expires_at<=now()-interval '5 minutes'
        GROUP BY o.id
        UNION ALL
        SELECT 'CompletePayment',p.order_id,p.provider_ref,p.attempt_version,'',
            coalesce(p.completion_retry_after,p.ready_at+interval '5 minutes')
        FROM fulfillment.payments p WHERE p.completion_enqueued AND p.completion_redrives<%s AND p.status IN ('pending','unavailable')
            AND p.ready_at<=now()-interval '5 minutes'
        UNION ALL
        SELECT 'UpdateShipment',s.order_id,s.provider_ref,s.attempt_version,s.status,
            coalesce(s.poll_retry_after,coalesce(s.dispatched_at,s.created_at)+interval '5 minutes')
        FROM fulfillment.shipments s JOIN fulfillment.orders o ON o.id=s.order_id
        WHERE o.status IN ('processing','shipped') AND o.allocation_attempt=s.attempt_version
            AND o.shipping_scenario<>'timeout' AND s.poll_redrives<%s AND s.status IN ('created','dispatched') AND s.next_update_at IS NULL
    ) SELECT o.organization_id,o.id,j.subject,j.job,j.attempt,j.state,j.due_at,o.shipping_scenario
        FROM overdue j JOIN fulfillment.orders o ON o.id=j.order_id
        WHERE j.due_at<=now() AND NOT EXISTS (
            SELECT 1 FROM fulfillment.outbox e WHERE e.order_id=j.order_id AND e.event_type=j.job
                AND e.kind='command' AND e.published_at IS NULL AND e.publish_failed_at IS NULL AND (
                    (j.job='ExpireReservation' AND e.payload->>'attempt_version'=j.attempt::text) OR
                    (j.job='CompletePayment' AND e.payload->>'provider_ref'=j.subject::text) OR
                    (j.job='UpdateShipment' AND e.payload->>'provider_ref'=j.subject::text
                        AND e.payload->>'expected'=j.state)
                )
        ) ORDER BY j.due_at,j.order_id,j.subject LIMIT %s FOR UPDATE OF o SKIP LOCKED""",
        (MAX_REDRIVES, MAX_REDRIVES, MAX_REDRIVES, BATCH))).fetchall()
    for org, order, subject, job, attempt, state, due, scenario in rows:
        if job == "ExpireReservation":
            claim = await db.execute("""UPDATE fulfillment.orders SET expiry_retry_after=now()+make_interval(mins => least(60, 10 * (1 << least(expiry_redrives,3)))),
                    expiry_redrives=expiry_redrives+1
                WHERE id=%s AND status='inventory_reserved' AND allocation_attempt=%s
                    AND (expiry_retry_after IS NULL OR expiry_retry_after<=now()) AND expiry_redrives<%s""", (order, attempt, MAX_REDRIVES))
            queue, payload = payment.QUEUE, {"attempt_version": attempt}
        elif job == "CompletePayment":
            claim = await db.execute("""UPDATE fulfillment.payments
                SET completion_retry_after=now()+make_interval(mins => least(60, 10 * (1 << least(completion_redrives,3)))),
                    completion_redrives=completion_redrives+1
                WHERE provider_ref=%s AND status IN ('pending','unavailable')
                    AND (completion_retry_after IS NULL OR completion_retry_after<=now()) AND completion_redrives<%s""", (subject, MAX_REDRIVES))
            queue, payload = payment.QUEUE, {"provider_ref": str(subject)}
        else:
            claim = await db.execute("""UPDATE fulfillment.shipments SET poll_retry_after=now()+make_interval(mins => least(60, 10 * (1 << least(poll_redrives,3)))),
                    poll_redrives=poll_redrives+1
                WHERE provider_ref=%s AND status=%s AND next_update_at IS NULL
                    AND (poll_retry_after IS NULL OR poll_retry_after<=now()) AND poll_redrives<%s""", (subject, state, MAX_REDRIVES))
            target = "failed" if scenario == "fail" else ("dispatched" if state == "created" else "delivered")
            queue = shipping.FULFILLMENT
            payload = {"provider_ref": str(subject), "expected": state, "target": target}
        if claim.rowcount:
            telemetry.claim_lag({"ExpireReservation": "expiry", "CompletePayment": "payment",
                                 "UpdateShipment": "shipment"}[job], due)
            key = f"{subject}:{attempt}:{state}:{due.isoformat()}"
            await events.command(db, org, order, job, key, queue, payload, f"scheduled-redrive:{subject}")


async def reconcile_inventory(db, sweep_id):
    # Deltas and balances are compared in one statement snapshot.
    return await (await db.execute("""WITH totals AS (
        SELECT organization_id,warehouse_id,sku_id,sum(on_hand_delta) AS on_hand,sum(reserved_delta) AS reserved
        FROM fulfillment.stock_movements GROUP BY organization_id,warehouse_id,sku_id
    ) INSERT INTO fulfillment.inventory_reconciliation_findings (
        sweep_id,organization_id,warehouse_id,sku_id,expected_on_hand,actual_on_hand,expected_reserved,actual_reserved
    ) SELECT %s,i.organization_id,i.warehouse_id,i.sku_id,coalesce(t.on_hand,0),i.on_hand,
        coalesce(t.reserved,0),i.reserved
    FROM fulfillment.inventory i LEFT JOIN totals t USING (organization_id,warehouse_id,sku_id)
    WHERE (i.on_hand,i.reserved) IS DISTINCT FROM (coalesce(t.on_hand,0),coalesce(t.reserved,0))
    RETURNING organization_id,warehouse_id,sku_id,expected_on_hand,actual_on_hand,expected_reserved,actual_reserved""",
        (sweep_id,))).fetchall()


async def maintain(pool, channel, message):
    async def handle():
        with events.message_input():
            envelope = json.loads(message.body)
            job_type = envelope["event_type"]
            if (job_type not in PERIODS or envelope["kind"] != "command"
                    or envelope["organization_id"] is not None):
                raise ValueError("Unsupported maintenance command")
        findings = []
        async with pool.connection() as db:
            message_id = UUID(message.message_id)
            receipt = await db.execute("""INSERT INTO fulfillment.maintenance_receipts (message_id,job_type)
                VALUES (%s,%s) ON CONFLICT DO NOTHING""", (message_id, job_type))
            if not receipt.rowcount:
                return
            if job_type == "OutboxRetention":
                await db.execute("""DELETE FROM fulfillment.outbox
                    WHERE published_at < now()-interval '7 days' AND lease_token IS NULL""")
            else:
                findings = await reconcile_inventory(db, message_id)
                await reconcile_refunds(db)
                await reconcile_orders(db)
                await redrive_scheduled(db)
        for org, warehouse, sku, expected_stock, actual_stock, expected_held, actual_held in findings:
            log("inventory_reconciliation_drift", level="warning", organization_id=str(org),
                warehouse_id=str(warehouse), sku_id=str(sku), sweep_id=str(message_id),
                ledger_on_hand=expected_stock, on_hand=actual_stock,
                ledger_reserved=expected_held, reserved=actual_held)

    return await events.delivery_attempt(channel, message, events.MAINTENANCE, "unsupported_command", handle)
