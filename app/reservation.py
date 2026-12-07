"""Reserve all lines across eligible warehouses in the same transaction as the inbox and outbox."""
import asyncio
import json

from psycopg.errors import LockNotAvailable
from uuid import UUID

from psycopg.types.json import Jsonb

from app import events
from app.allocation import plan_order

CONSUMER = "reservation"


class AllocationMismatch(Exception):
    pass


async def record_legs(db, org_id, order_id, attempt, legs, amounts, correlation, *, ttl_seconds=None, after_leg=None):
    status = "committed" if ttl_seconds is None else "active"
    for (warehouse_id, lines), amount in zip(legs, amounts, strict=True):
        await db.execute("""INSERT INTO fulfillment.allocation_legs
            (organization_id,order_id,attempt_version,warehouse_id,amount_minor)
            VALUES (%s,%s,%s,%s,%s)""", (org_id, order_id, attempt, warehouse_id, amount))
        for sku_id, quantity in lines.items():
            await db.execute("""WITH hold AS (
                INSERT INTO fulfillment.reservations (organization_id,order_id,warehouse_id,sku_id,quantity,attempt_version,status,expires_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,clock_timestamp()+make_interval(secs => %s)) RETURNING *
            ), changed AS (
                UPDATE fulfillment.inventory i SET reserved=i.reserved+h.quantity FROM hold h
                WHERE (i.organization_id,i.warehouse_id,i.sku_id)=(h.organization_id,h.warehouse_id,h.sku_id)
                RETURNING i.on_hand,i.reserved,h.*
            )
            INSERT INTO fulfillment.stock_movements (
                organization_id,warehouse_id,sku_id,on_hand_delta,reserved_delta,reason,
                on_hand_after,reserved_after,correlation_id,reservation_id
            ) SELECT organization_id,warehouse_id,sku_id,0,quantity,'Order reservation',on_hand,reserved,%s,id
            FROM changed""", (org_id, order_id, warehouse_id, sku_id, quantity, attempt, status, ttl_seconds, correlation))
        if after_leg:
            await after_leg()


async def reserve(db, org_id, order_id, event_id, version, payload, correlation, before_transition=None, after_leg=None,
                  event_type="OrderCreated"):
    order = await (await db.execute("""SELECT status,version,delivery_region,total_minor,hold_ttl_seconds,allocation_attempt FROM fulfillment.orders
        WHERE organization_id=%s AND id=%s FOR UPDATE""", (org_id, order_id))).fetchone()
    if order is None or not isinstance(version, int) or version < 1 or (event_type == "OrderCreated" and version != 1):
        raise ValueError("OrderCreated does not identify an existing order at its expected version")
    if order[0] != "pending" or order[1] != version:
        return False
    if event_type != "OrderCreated" and await (await db.execute("""SELECT 1 FROM fulfillment.reservations
        WHERE organization_id=%s AND order_id=%s AND status IN ('active','committed') LIMIT 1""",
        (org_id, order_id))).fetchone():
        return False
    receipt = await db.execute("""INSERT INTO fulfillment.event_receipts
        (consumer,event_id,order_id,order_version,event_type,canonical_payload)
        VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
        (CONSUMER, event_id, order_id, version, event_type, Jsonb(payload)))
    if not receipt.rowcount:
        return False

    legs, prices, reason = await plan_order(db, org_id, order[2], order_id)
    amounts = [sum(prices[sku] * quantity for sku, quantity in lines.items()) for _, lines in legs]
    if legs and sum(amounts) != order[3]:
        raise AllocationMismatch("Allocation amounts do not reconcile to order total")
    attempt = (order[5] or 0) + 1
    await record_legs(db, org_id, order_id, attempt, legs, amounts, correlation,
                      ttl_seconds=order[4], after_leg=after_leg)
    if legs:
        if before_transition:
            await before_transition()
        await db.execute("""UPDATE fulfillment.orders SET status='inventory_reserved',allocation_attempt=%s
            WHERE id=%s""", (attempt, order_id))
        result = {"legs": [{"warehouse_id": str(w), "amount_minor": amount}
                           for (w, _), amount in zip(legs, amounts, strict=True)],
                  "attempt_version": attempt}
        if len(legs) == 1:
            result["warehouse_id"] = str(legs[0][0])
        await events.append_event(db, org_id, order_id, "InventoryReserved", result, correlation, schema=2)
        return True

    await db.execute("UPDATE fulfillment.orders SET status='failed',failure_reason=%s WHERE id=%s",
                     (reason, order_id))
    await events.append_event(db, org_id, order_id, "InventoryReservationFailed", {"reason": reason}, correlation)
    return True


async def delivery(pool, channel, message, *, before_transition=None, after_commit=None, after_leg=None):
    async with message.process(requeue=True):
        correlation = message.headers.get("x-correlation-id")
        try:
            event = json.loads(message.body)
            kind, event_type = event["kind"], event["event_type"]
            if not isinstance(correlation, str) or not correlation:
                raise ValueError("Missing reservation correlation ID")
            if (kind, event_type) == ("event", "OrderCreated"):
                payload, version = events.canonical(event), event["order_version"]
            elif (kind, event_type) == ("command", "AllocateOrder"):
                payload = event["payload"]
                version = payload["expected_order_version"]
            else:
                raise ValueError("Invalid reservation delivery")
            for attempt in range(3):
                try:
                    async with pool.connection() as db:
                        await db.execute("SET LOCAL lock_timeout='2s'")
                        applied = await reserve(db, UUID(event["organization_id"]), UUID(event["order_id"]),
                                                UUID(message.message_id), version, payload, correlation,
                                                before_transition, after_leg, event_type)
                    break
                except LockNotAvailable:
                    if attempt == 2:
                        raise
                    await asyncio.sleep(.1 * (attempt + 1))
        except AllocationMismatch:
            await events.redirect(channel, message, events.DLQ,
                                  {**message.headers, "reason": "allocation_mismatch", "original_queue": CONSUMER})
            return
        except (ValueError, KeyError, TypeError):
            await events.redirect(channel, message, events.DLQ,
                                  {**message.headers, "reason": "invalid_event", "original_queue": CONSUMER})
            return
        if applied and after_commit:
            await after_commit()
