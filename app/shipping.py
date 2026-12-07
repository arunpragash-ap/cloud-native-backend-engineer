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


async def created_sites(db, org, order, attempt):
    # Serialize eligibility with warehouse status changes before touching inventory.
    return await (await db.execute("""SELECT s.provider_ref,w.id,w.status FROM fulfillment.warehouses w
        JOIN fulfillment.shipments s ON (s.organization_id,s.warehouse_id)=(w.organization_id,w.id)
        WHERE s.organization_id=%s AND s.order_id=%s AND s.attempt_version=%s
            AND s.status='created' ORDER BY w.id FOR SHARE OF w""", (org, order, attempt))).fetchall()


async def replace_allocation(db, org, order, attempt, correlation):
    state = await compensation.lock_order(db, org, order)
    if await compensation.replace_offline_allocation(db, org, order, state, correlation):
        await create_shipments(db, org, order, attempt + 1, correlation)
        return True
    return False


async def reconcile_order(db, org, order, attempt, correlation):
    state = await lock_order(db, org, order)
    if not state or state[0] not in ("processing", "shipped") or state[1] != attempt:
        return
    failed = await (await db.execute("""SELECT 1 FROM fulfillment.shipments
        WHERE organization_id=%s AND order_id=%s AND attempt_version=%s AND status='failed' AND NOT failure_settled LIMIT 1""",
        (org, order, attempt))).fetchone()
    if failed:
        await compensation.on_shipment_failure(db, org, order, attempt, correlation)
    elif state[0] == "processing":
        sites = await created_sites(db, org, order, attempt)
        offline = [ref for ref, _, status in sites if status == "offline"]
        if offline and not await replace_allocation(db, org, order, attempt, correlation):
            await apply_update(db, org, order, offline[0], "failed", correlation, expected="created")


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
        sites = await created_sites(db, org, order, attempt)
        offline = [site for _, site, availability in sites if availability != "active"]
        if state[0] == "processing" and offline:
            if await replace_allocation(db, org, order, attempt, correlation):
                return "reallocated"
            target = "failed"
        elif warehouse in offline:
            target = "failed"
    if status == "created" and target in ("dispatched", "delivered"):
        await consume_stock(db, org, order, attempt, warehouse, correlation)
        delay = {"success": 2, "delay": 5, "outage": 5}.get(state[2])
        await db.execute("""UPDATE fulfillment.shipments SET status='dispatched',dispatched_at=clock_timestamp(),
            next_update_at=clock_timestamp()+make_interval(secs => %s),poll_retry_after=NULL,poll_redrives=0 WHERE provider_ref=%s""", (delay, reference))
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


async def delivery(pool, channel, message, queue):
    async def handle():
        correlation = message.headers["x-correlation-id"]
        with events.message_input():
            envelope = json.loads(message.body)
            org, order = UUID(envelope["organization_id"]), UUID(envelope["order_id"])
            routing = queue, envelope["kind"], envelope["event_type"]
            payload = envelope["payload"]
            if routing in ((FULFILLMENT, "event", "PaymentConfirmed"),
                           (FULFILLMENT, "command", "SettleLegacyShipmentFailure"),
                           (FULFILLMENT, "command", "ReconcileOrder")):
                attempt = int(payload["attempt_version"])
            elif routing == (FULFILLMENT, "command", "UpdateShipment"):
                reference, target, expected = UUID(payload["provider_ref"]), payload["target"], payload["expected"]
                if target not in ("dispatched", "delivered", "failed"):
                    raise ValueError("Invalid shipment status")
            elif routing == (NOTIFICATION, "event", "ShipmentCreated"):
                reference = UUID(payload["provider_ref"])
            else:
                raise ValueError("Unexpected fulfillment message")
        async with pool.connection() as db:
            if routing == (FULFILLMENT, "event", "PaymentConfirmed"):
                await create_shipments(db, org, order, attempt, correlation)
            elif routing[2] in ("SettleLegacyShipmentFailure", "ReconcileOrder"):
                await reconcile_order(db, org, order, attempt, correlation)
            elif routing == (FULFILLMENT, "command", "UpdateShipment"):
                await apply_update(db, org, order, reference, target, correlation, expected=expected)
            else:
                await db.execute("""INSERT INTO fulfillment.notifications
                    (event_id,organization_id,order_id,provider_ref) VALUES (%s,%s,%s,%s)
                    ON CONFLICT DO NOTHING""", (UUID(message.message_id), org, order, reference))

    return await events.delivery_attempt(channel, message, queue, "invalid_shipment_message", handle)
