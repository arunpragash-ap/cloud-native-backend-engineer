"""Reserve all lines at one warehouse in the same transaction as the inbox and outbox."""
import json
from uuid import UUID

from psycopg.types.json import Jsonb

from app import events

CONSUMER = "reservation"


async def reserve(db, org_id, order_id, event_id, version, payload, correlation, before_transition=None):
    order = await (await db.execute("""SELECT status,version,delivery_region FROM fulfillment.orders
        WHERE organization_id=%s AND id=%s FOR UPDATE""", (org_id, order_id))).fetchone()
    if order is None or version != 1:
        raise ValueError("OrderCreated does not identify an existing order at version one")
    if order[0] != "pending" or order[1] != version:
        return False
    receipt = await db.execute("""INSERT INTO fulfillment.event_receipts
        (consumer,event_id,order_id,order_version,event_type,canonical_payload)
        VALUES (%s,%s,%s,%s,'OrderCreated',%s) ON CONFLICT DO NOTHING""",
        (CONSUMER, event_id, order_id, version, Jsonb(payload)))
    if not receipt.rowcount:
        return False

    warehouses = await (await db.execute("""SELECT id FROM fulfillment.warehouses
        WHERE organization_id=%s AND status='active' AND %s=ANY(regions)
        ORDER BY priority,id FOR SHARE""", (org_id, order[2]))).fetchall()
    line_count, = await (await db.execute("""SELECT count(*) FROM fulfillment.order_lines
        WHERE organization_id=%s AND order_id=%s""", (org_id, order_id))).fetchone()
    for (warehouse_id,) in warehouses:
        lines = await (await db.execute("""SELECT i.sku_id,l.quantity,i.available
            FROM fulfillment.inventory i JOIN fulfillment.order_lines l
              ON l.organization_id=i.organization_id AND l.sku_id=i.sku_id
            WHERE i.organization_id=%s AND i.warehouse_id=%s AND l.order_id=%s
            ORDER BY i.sku_id FOR UPDATE OF i""", (org_id, warehouse_id, order_id))).fetchall()
        if not line_count or len(lines) != line_count or any(qty > available for _, qty, available in lines):
            continue
        for sku_id, quantity, _ in lines:
            await db.execute("""WITH hold AS (
                INSERT INTO fulfillment.reservations (organization_id,order_id,warehouse_id,sku_id,quantity)
                VALUES (%s,%s,%s,%s,%s) RETURNING *
            ), changed AS (
                UPDATE fulfillment.inventory i SET reserved=i.reserved+h.quantity FROM hold h
                WHERE (i.organization_id,i.warehouse_id,i.sku_id)=(h.organization_id,h.warehouse_id,h.sku_id)
                RETURNING i.on_hand,i.reserved,h.*
            )
            INSERT INTO fulfillment.stock_movements (
                organization_id,warehouse_id,sku_id,on_hand_delta,reserved_delta,reason,
                on_hand_after,reserved_after,correlation_id,reservation_id
            ) SELECT organization_id,warehouse_id,sku_id,0,quantity,'Order reservation',on_hand,reserved,%s,id
            FROM changed""", (org_id, order_id, warehouse_id, sku_id, quantity, correlation))
        if before_transition:
            await before_transition()
        await db.execute("UPDATE fulfillment.orders SET status='inventory_reserved' WHERE id=%s", (order_id,))
        await events.append_event(db, org_id, order_id, "InventoryReserved",
                                  {"warehouse_id": str(warehouse_id)}, correlation)
        return True

    reason = "insufficient_stock" if warehouses else "unsupported_region"
    await db.execute("UPDATE fulfillment.orders SET status='failed',failure_reason=%s WHERE id=%s",
                     (reason, order_id))
    await events.append_event(db, org_id, order_id, "InventoryReservationFailed", {"reason": reason}, correlation)
    return True


async def delivery(pool, channel, message, *, before_transition=None, after_commit=None):
    async with message.process(requeue=True):
        correlation = message.headers.get("x-correlation-id")
        try:
            event = json.loads(message.body)
            if event["kind"] != "event" or event["event_type"] != "OrderCreated" or not correlation:
                raise ValueError("Invalid reservation event")
            payload = events.canonical(event)
            async with pool.connection() as db:
                applied = await reserve(db, UUID(event["organization_id"]), UUID(event["order_id"]),
                                        UUID(message.message_id), event["order_version"], payload,
                                        correlation, before_transition)
        except (ValueError, KeyError, TypeError):
            await events.redirect(channel, message, events.DLQ,
                                  {**message.headers, "reason": "invalid_event", "original_queue": CONSUMER})
            return
        if applied and after_commit:
            await after_commit()
