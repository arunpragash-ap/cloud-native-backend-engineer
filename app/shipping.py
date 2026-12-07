"""Fulfillment handoff, simulated shipment updates, and notification delivery."""
import json
from uuid import UUID

from app import compensation, events

FULFILLMENT = "fulfillment"
NOTIFICATION = "notification"


async def lock_order(db, org, order):
    return await (await db.execute("""SELECT status,allocation_attempt,shipping_scenario
        FROM fulfillment.orders WHERE organization_id=%s AND id=%s FOR UPDATE""", (org, order))).fetchone()


async def create_shipments(db, org, order, attempt, correlation):
    state = await lock_order(db, org, order)
    if not state or state[:2] != ("payment_confirmed", attempt):
        return
    delay = {"success": 0, "delay": 5, "fail": 0, "outage": 15}.get(state[2])
    await db.execute("UPDATE fulfillment.orders SET status='processing' WHERE id=%s", (order,))
    sites = await (await db.execute("""SELECT warehouse_id FROM fulfillment.allocation_legs
        WHERE organization_id=%s AND order_id=%s AND attempt_version=%s ORDER BY warehouse_id""",
                                    (org, order, attempt))).fetchall()
    for (warehouse,) in sites:
        ref, = await (await db.execute("""INSERT INTO fulfillment.shipments
            (organization_id,order_id,attempt_version,warehouse_id,status,next_update_at)
            VALUES (%s,%s,%s,%s,'created',clock_timestamp()+make_interval(secs => %s))
            RETURNING provider_ref""", (org, order, attempt, warehouse, delay))).fetchone()
        await events.append_event(db, org, order, "ShipmentCreated",
                                  {"provider_ref": str(ref), "warehouse_id": str(warehouse),
                                   "attempt_version": attempt}, correlation)


async def consume_stock(db, org, order, attempt, warehouse, correlation):
    await db.execute("""SELECT i.sku_id FROM fulfillment.inventory i JOIN fulfillment.reservations r
        USING (organization_id,warehouse_id,sku_id)
        WHERE r.organization_id=%s AND r.order_id=%s AND r.attempt_version=%s
          AND r.warehouse_id=%s AND r.status='committed'
        ORDER BY i.sku_id FOR UPDATE OF i""", (org, order, attempt, warehouse))
    await db.execute("""WITH consumed AS (
        UPDATE fulfillment.reservations SET status='consumed'
        WHERE organization_id=%s AND order_id=%s AND attempt_version=%s
          AND warehouse_id=%s AND status='committed' RETURNING *
    ), changed AS (
        UPDATE fulfillment.inventory i SET on_hand=i.on_hand-r.quantity,reserved=i.reserved-r.quantity
        FROM consumed r WHERE (i.organization_id,i.warehouse_id,i.sku_id)=(r.organization_id,r.warehouse_id,r.sku_id)
        RETURNING i.on_hand,i.reserved,r.*
    ) INSERT INTO fulfillment.stock_movements
        (organization_id,warehouse_id,sku_id,on_hand_delta,reserved_delta,reason,
         on_hand_after,reserved_after,correlation_id,reservation_id)
    SELECT organization_id,warehouse_id,sku_id,-quantity,-quantity,'Shipment dispatched',on_hand,reserved,%s,id
    FROM changed""", (org, order, attempt, warehouse, correlation))


async def apply_update(db, org, order, reference, target, correlation, *, expected=None):
    state = await lock_order(db, org, order)
    if not state or state[0] not in ("processing", "shipped"):
        return False
    leg = await (await db.execute("""SELECT status,warehouse_id,attempt_version FROM fulfillment.shipments
        WHERE organization_id=%s AND order_id=%s AND provider_ref=%s""", (org, order, reference))).fetchone()
    if not leg or leg[2] != state[1] or (expected is not None and leg[0] != expected):
        return False
    status, warehouse, attempt = leg
    if status in ("delivered", "failed", "cancelled") or status == target:
        return False
    payload = {"provider_ref": str(reference), "warehouse_id": str(warehouse), "attempt_version": attempt}
    if status == "created" and target in ("dispatched", "delivered"):
        # Lock warehouse state before inventory so dispatch and status changes are serialized.
        sites = await (await db.execute("""SELECT w.id,w.status FROM fulfillment.warehouses w
            JOIN fulfillment.shipments s ON (s.organization_id,s.warehouse_id)=(w.organization_id,w.id)
            WHERE s.organization_id=%s AND s.order_id=%s AND s.attempt_version=%s
              AND s.status='created' ORDER BY w.id FOR SHARE OF w""", (org, order, attempt))).fetchall()
        offline = [site for site, availability in sites if availability != "active"]
        if state[0] == "processing" and offline:
            details = await compensation.lock_order(db, org, order)
            if await compensation.replace_offline_allocation(db, org, order, details, correlation):
                await create_shipments(db, org, order, attempt + 1, correlation)
                return "reallocated"
            target = "failed"
        elif warehouse in offline:
            target = "failed"
    if status == "created" and target in ("dispatched", "delivered"):
        await consume_stock(db, org, order, attempt, warehouse, correlation)
        delay = {"success": 2, "delay": 5, "outage": 5}.get(state[2])
        await db.execute("""UPDATE fulfillment.shipments SET status='dispatched',dispatched_at=clock_timestamp(),
            next_update_at=clock_timestamp()+make_interval(secs => %s) WHERE provider_ref=%s""", (delay, reference))
        await db.execute("UPDATE fulfillment.orders SET status='shipped' WHERE id=%s", (order,))
        await events.append_event(db, org, order, "ShipmentDispatched", payload, correlation)
    if target in ("delivered", "failed"):
        await db.execute("""UPDATE fulfillment.shipments SET status=%s,next_update_at=NULL
            WHERE provider_ref=%s""", (target, reference))
        if target == "delivered":
            incomplete = await (await db.execute("""SELECT 1 FROM fulfillment.shipments
                WHERE organization_id=%s AND order_id=%s AND attempt_version=%s AND status<>'delivered' LIMIT 1""",
                                                (org, order, attempt))).fetchone()
            if not incomplete:
                await db.execute("UPDATE fulfillment.orders SET status='delivered' WHERE id=%s", (order,))
        await events.append_event(db, org, order, "ShipmentDelivered" if target == "delivered" else "ShipmentFailed",
                                  payload, correlation)
        if target == "failed":
            await compensation.on_shipment_failure(db, org, order, attempt, correlation)
        else:
            await compensation.settle_failed_shipments(db, org, order, correlation)
    return target


async def schedule_due(pool):
    async with pool.connection() as db:
        rows = await (await db.execute("""SELECT s.organization_id,s.order_id,s.provider_ref,s.status,o.shipping_scenario
            FROM fulfillment.shipments s JOIN fulfillment.orders o ON o.id=s.order_id
            WHERE s.next_update_at<=clock_timestamp() AND o.allocation_attempt=s.attempt_version
               AND o.status IN ('processing','shipped')
               AND NOT EXISTS (SELECT 1 FROM fulfillment.outbox e WHERE e.kind='command'
                   AND e.organization_id=s.organization_id AND e.event_type='UpdateShipment'
                   AND e.business_key=s.provider_ref::text || ':' || s.status)
            ORDER BY s.next_update_at,s.provider_ref LIMIT 100""")).fetchall()
        for org, order, ref, status, scenario in rows:
            target = "failed" if scenario == "fail" else ("dispatched" if status == "created" else "delivered")
            await events.command(db, org, order, "UpdateShipment", f"{ref}:{status}", FULFILLMENT,
                                 {"provider_ref": str(ref), "expected": status, "target": target}, f"shipment:{ref}")


async def delivery(pool, channel, message, queue):
    async with message.process(requeue=True):
        correlation = message.headers.get("x-correlation-id")
        try:
            envelope = json.loads(message.body)
            org, order = UUID(envelope["organization_id"]), UUID(envelope["order_id"])
            kind, name, payload = envelope["kind"], envelope["event_type"], envelope["payload"]
            if not isinstance(correlation, str) or not correlation:
                raise ValueError("Missing fulfillment correlation ID")
            async with pool.connection() as db:
                if queue == FULFILLMENT and (kind, name) == ("event", "PaymentConfirmed"):
                    await create_shipments(db, org, order, int(payload["attempt_version"]), correlation)
                elif queue == FULFILLMENT and (kind, name) == ("command", "SettleLegacyShipmentFailure"):
                    state = await lock_order(db, org, order)
                    attempt = int(payload["attempt_version"])
                    if state and state[0] in ("processing", "shipped") and state[1] == attempt:
                        await compensation.on_shipment_failure(db, org, order, attempt, correlation)
                elif queue == FULFILLMENT and (kind, name) == ("command", "UpdateShipment"):
                    if payload["target"] not in ("dispatched", "delivered", "failed"):
                        raise ValueError("Invalid shipment status")
                    await apply_update(db, org, order, UUID(payload["provider_ref"]), payload["target"],
                                       correlation, expected=payload["expected"])
                elif queue == NOTIFICATION and (kind, name) == ("event", "ShipmentCreated"):
                    await db.execute("""INSERT INTO fulfillment.notifications
                        (event_id,organization_id,order_id,provider_ref) VALUES (%s,%s,%s,%s)
                        ON CONFLICT DO NOTHING""", (UUID(message.message_id),org,order,UUID(payload["provider_ref"])))
                else:
                    raise ValueError("Unexpected fulfillment message")
        except (ValueError, KeyError, TypeError):
            await events.redirect(channel, message, events.DLQ,
                                  {**message.headers, "reason": "invalid_shipment_message", "original_queue": queue})
