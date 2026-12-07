"""Durable outbox, direct delivery lanes and the order audit consumer."""
import asyncio
import json
import time
from datetime import datetime, timezone
from uuid import UUID, uuid4

import aio_pika
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.common import log

EXCHANGE = "fulfillment.events"
AUDIT = "order.audit"
DLQ = "fulfillment.dead"
MAINTENANCE = "maintenance"
ROUTES = {
    "OrderCreated": ("order.created", "reservation"),
    "InventoryReservationFailed": ("reservation.failed", AUDIT),
    "InventoryReserved": ("inventory.reserved", "payment"),
    "ReservationExpired": ("reservation.expired", AUDIT),
    "PaymentDeclined": ("payment.declined", AUDIT),
    "PaymentRefunded": ("payment.refunded", AUDIT),
    "OrderReallocated": ("order.reallocated", AUDIT),
    "OrderFulfillmentFailed": ("order.fulfillment_failed", AUDIT),
    "OrderPartiallyFulfilled": ("order.partially_fulfilled", AUDIT),
    "PaymentConfirmed": ("payment.confirmed", "fulfillment"),
    "ShipmentDispatched": ("shipment.dispatched", AUDIT),
    "ShipmentDelivered": ("shipment.delivered", AUDIT),
    "ShipmentFailed": ("shipment.failed", AUDIT),
    "ShipmentCreated": ("shipment.created", "notification"),
    "OrderCancelled": ("order.cancelled", "compensation"),
}
STEPS = (1000, 4000, 16000)
MAX_DEFERRAL_AGE = 120
TARGETS = {AUDIT, MAINTENANCE, *(q for _, q in ROUTES.values())}


async def topology(channel):
    exchange = await channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
    for routing, target in ROUTES.values():
        queue = await channel.declare_queue(target, durable=True)
        await queue.bind(exchange, routing)
    audit = await channel.declare_queue(AUDIT, durable=True)
    await audit.bind(exchange, "#")
    await channel.declare_queue(MAINTENANCE, durable=True)
    await channel.declare_queue(DLQ, durable=True)
    for target in sorted(TARGETS):
        await declare_delay_lanes(channel, target)


async def declare_delay_lanes(channel, target):
    for lane in ("retry", "defer"):
        for ttl in STEPS:
            await channel.declare_queue(f"{target}.{lane}.{ttl}", durable=True, arguments={
                "x-queue-type": "quorum", "x-overflow": "reject-publish",
                "x-dead-letter-strategy": "at-least-once", "x-message-ttl": ttl, "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": target,
            })


async def append_event(db, org, order, event_type, payload, correlation, schema=1):
    # The update takes the aggregate row lock inside the caller's transaction.
    version, = await (await db.execute("""UPDATE fulfillment.orders SET version=version+1
        WHERE organization_id=%s AND id=%s RETURNING version""", (org, order))).fetchone()
    await write_event(db, org, order, version, event_type, payload, correlation, schema)


async def write_event(db, org, order, version, event_type, payload, correlation, schema):
    await db.execute("""INSERT INTO fulfillment.outbox
        (kind,exchange_name,routing_key,organization_id,order_id,order_version,event_type,schema_version,correlation_id,payload)
        VALUES ('event',%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (EXCHANGE, ROUTES[event_type][0], org, order, version, event_type, schema, correlation, Jsonb(payload)))


async def command(db, org, order, name, key, target, payload, correlation):
    if target not in TARGETS:
        raise ValueError("Unknown command destination")
    await db.execute("""INSERT INTO fulfillment.outbox
        (kind,exchange_name,routing_key,organization_id,order_id,event_type,business_key,schema_version,correlation_id,payload)
        VALUES ('command','',%s,%s,%s,%s,%s,1,%s,%s)
        ON CONFLICT (organization_id,event_type,business_key) WHERE kind='command' DO NOTHING""",
        (target, org, order, name, key, correlation, Jsonb(payload)))


async def publish_one(pool, channel, *, after_confirm=None):
    token = uuid4()
    async with pool.connection() as db, db.cursor(row_factory=dict_row) as cur:
        await cur.execute("""WITH candidate AS (
            SELECT pending.event_id FROM fulfillment.outbox pending
            WHERE pending.published_at IS NULL AND (pending.lease_until IS NULL OR pending.lease_until<=now())
            AND (pending.kind='command' OR NOT EXISTS (
                SELECT 1 FROM fulfillment.outbox prior
                WHERE prior.kind='event' AND prior.order_id=pending.order_id
                AND prior.order_version<pending.order_version AND prior.published_at IS NULL
            ))
            ORDER BY pending.created_at,pending.order_version NULLS LAST,pending.event_id
            LIMIT 1 FOR UPDATE OF pending SKIP LOCKED)
            UPDATE fulfillment.outbox o SET lease_token=%s,lease_until=now()+interval '10 seconds'
            FROM candidate c WHERE o.event_id=c.event_id RETURNING o.*""", (token,))
        row = await cur.fetchone()
    if not row:
        return False
    envelope = {key: row[key] for key in ("kind","event_type","schema_version","organization_id",
                                           "order_id","order_version","business_key","payload")}
    headers = {"x-correlation-id": row["correlation_id"]}
    message = aio_pika.Message(json.dumps(envelope, default=str).encode(), headers=headers,
                               message_id=str(row["event_id"]), delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
    exchange = await channel.get_exchange(row["exchange_name"], ensure=False) if row["exchange_name"] else channel.default_exchange
    await exchange.publish(message, routing_key=row["routing_key"], mandatory=True, timeout=3)
    if after_confirm:
        await after_confirm(row["event_id"])
    async with pool.connection() as db:
        await db.execute("""UPDATE fulfillment.outbox SET published_at=now(),lease_token=NULL,lease_until=NULL
            WHERE event_id=%s AND lease_token=%s""", (row["event_id"], token))
    return True


async def publisher_loop(pool, channel):
    while True:
        try:
            if await publish_one(pool, channel):
                continue
        except Exception as exc:
            log("publish_attempt_failed", level="warning", error=type(exc).__name__)
        await asyncio.sleep(0.25)


def canonical(event):
    payload = event["payload"]
    if event["event_type"] == "OrderCreated":
        if event["schema_version"] == 1:
            return {"channel": payload["channel"], "order_id": str(event["order_id"])}
        if event["schema_version"] == 2:
            return {"channel": payload["sales_channel"], "order_id": str(event["order_id"])}
    elif event["event_type"] == "InventoryReserved" and event["schema_version"] == 2:
        return payload
    elif event["event_type"] in ROUTES and event["schema_version"] == 1:
        return payload
    raise ValueError("Unsupported event schema")


async def apply_audit(db, event_id, event):
    payload = canonical(event)
    order = UUID(event["order_id"])
    aggregate = await (await db.execute("""SELECT version FROM fulfillment.orders
        WHERE id=%s AND organization_id=%s FOR UPDATE""", (order, UUID(event["organization_id"])))).fetchone()
    if not aggregate or aggregate[0] < event["order_version"]:
        return False
    previous, = await (await db.execute("""SELECT coalesce(max(order_version),0) FROM fulfillment.event_receipts
        WHERE consumer=%s AND order_id=%s""", (AUDIT, order))).fetchone()
    if event["order_version"] > previous + 1:
        return False
    await db.execute("""INSERT INTO fulfillment.event_receipts
        (consumer,event_id,order_id,order_version,event_type,canonical_payload) VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (consumer,event_id) DO NOTHING""",
        (AUDIT, event_id, order, event["order_version"], event["event_type"], Jsonb(payload)))
    return True


async def redirect(channel, message, target, headers):
    copy = aio_pika.Message(message.body, message_id=message.message_id, headers=headers,
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
    await channel.default_exchange.publish(copy, routing_key=target, mandatory=True, timeout=3)


async def audit_delivery(pool, channel, message):
    async with message.process(requeue=True):
        headers = dict(message.headers)
        try:
            event = json.loads(message.body)
            async with pool.connection() as db:
                applied = await apply_audit(db, UUID(message.message_id), event)
            if applied:
                return
            count = int(headers.get("x-deferrals", 0))
            started = float(headers.get("x-first-deferred", time.time()))
            if count < len(STEPS) and time.time() - started < MAX_DEFERRAL_AGE:
                headers.update({"x-deferrals": count+1, "x-first-deferred": started})
                await redirect(channel, message, f"{AUDIT}.defer.{STEPS[count]}", headers)
                return
            reason = "prerequisite_missing"
        except (ValueError, KeyError, TypeError):
            reason = "invalid_event"
        await redirect(channel, message, DLQ, {**headers, "reason": reason, "original_queue": AUDIT})


async def schedule_retention(pool):
    day = datetime.now(timezone.utc).date().isoformat()
    async with pool.connection() as db:
        await command(db, None, None, "OutboxRetention", day, MAINTENANCE, {}, f"retention-{day}")


async def maintain(pool, channel, message):
    async with message.process(requeue=True):
        try:
            event = json.loads(message.body)
            valid = (event["kind"] == "command" and event["event_type"] == "OutboxRetention"
                     and event["organization_id"] is None)
        except (ValueError, KeyError, TypeError):
            valid = False
        if not valid:
            await redirect(channel, message, DLQ, {**message.headers, "reason": "unsupported_command",
                                                   "original_queue": MAINTENANCE})
            return
        async with pool.connection() as db:
            await db.execute("""DELETE FROM fulfillment.outbox
                WHERE published_at < now()-interval '7 days' AND lease_token IS NULL""")
