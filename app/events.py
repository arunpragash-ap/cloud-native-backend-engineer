"""Durable outbox, direct delivery lanes and the order audit consumer."""
import asyncio
import base64
import json
import time
from contextlib import contextmanager
from uuid import UUID, uuid4

import aio_pika
from aiormq.exceptions import PublishError
from opentelemetry.trace import SpanKind
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app import telemetry
from app.common import QUEUE, correlation_id, log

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
JOB_TIMEOUT = 20
MAX_PUBLISH_FAILURES = 4


class InvalidMessageError(Exception):
    pass


class BrokerPublishUnavailable(Exception):
    pass


@contextmanager
def message_input():
    try:
        yield
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise InvalidMessageError() from exc


class PermanentDeliveryError(Exception):
    pass


class DeliveryHandoffError(Exception):
    pass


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
    for target in sorted(TARGETS | {DLQ, QUEUE}):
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
        (kind,exchange_name,routing_key,organization_id,order_id,order_version,event_type,schema_version,correlation_id,payload,traceparent)
        VALUES ('event',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
        (EXCHANGE, ROUTES[event_type][0], org, order, version, event_type, schema, correlation, Jsonb(payload), telemetry.traceparent()))


async def command(db, org, order, name, key, target, payload, correlation):
    if target not in TARGETS:
        raise ValueError("Unknown command destination")
    await db.execute("""INSERT INTO fulfillment.outbox
        (kind,exchange_name,routing_key,organization_id,order_id,event_type,business_key,schema_version,correlation_id,payload,traceparent)
        VALUES ('command','',%s,%s,%s,%s,%s,1,%s,%s,%s)
        ON CONFLICT (organization_id,event_type,business_key) WHERE kind='command' DO NOTHING""",
        (target, org, order, name, key, correlation, Jsonb(payload), telemetry.traceparent()))


async def publish_one(pool, channel, *, after_confirm=None):
    token = uuid4()
    async with pool.connection() as db, db.cursor(row_factory=dict_row) as cur:
        await cur.execute("""WITH candidate AS (
            SELECT pending.event_id FROM fulfillment.outbox pending
            WHERE pending.published_at IS NULL AND pending.publish_failed_at IS NULL
            AND (pending.lease_until IS NULL OR pending.lease_until<=now())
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
    carrier = {"traceparent": row["traceparent"]} if row["traceparent"] else {}
    if not carrier and row["event_type"] == "ReplayFailedJob":
        payload = row["payload"]
        if isinstance(payload, dict) and isinstance(payload.get("headers"), dict):
            original = payload["headers"].get("traceparent")
            if isinstance(original, str):
                carrier["traceparent"] = original
    token_context = correlation_id.set(row["correlation_id"])
    try:
        with telemetry.span("outbox publish", SpanKind.PRODUCER, carrier, {
            "messaging.system": "rabbitmq", "messaging.operation.name": "publish",
            "messaging.message.id": str(row["event_id"]),
        }):
            await publish_leased(pool, channel, row, token)
    finally:
        correlation_id.reset(token_context)
    if after_confirm:
        await after_confirm(row["event_id"])
    async with pool.connection() as db:
        await db.execute("""UPDATE fulfillment.outbox SET published_at=now(),lease_token=NULL,lease_until=NULL
            WHERE event_id=%s AND lease_token=%s""", (row["event_id"], token))
    return True


async def publish_leased(pool, channel, row, lease_token):
    try:
        message = outbox_message(row)
    except (ValueError, TypeError, KeyError, OverflowError) as exc:
        await record_publish_failure(pool, row, lease_token, exc)
        raise
    try:
        exchange = (await channel.get_exchange(row["exchange_name"], ensure=False)
                    if row["exchange_name"] else channel.default_exchange)
        await exchange.publish(message, routing_key=row["routing_key"], mandatory=True, timeout=3)
    except PublishError as exc:
        # aiormq raises PublishError on basic.return for mandatory, unroutable messages.
        await record_publish_failure(pool, row, lease_token, exc)
        raise
    except Exception as exc:
        telemetry.PUBLISH_FAILURE.labels("transport").inc()
        async with pool.connection() as db:
            await db.execute("""UPDATE fulfillment.outbox SET lease_token=NULL,lease_until=NULL
                WHERE event_id=%s AND lease_token=%s""", (row["event_id"], lease_token))
        raise BrokerPublishUnavailable() from exc


def outbox_message(row):
    envelope = {key: row[key] for key in ("kind", "event_type", "schema_version", "organization_id",
                                         "order_id", "order_version", "business_key", "payload")}
    headers = {"x-correlation-id": row["correlation_id"]}
    body, message_id = json.dumps(envelope, default=str).encode(), row["event_id"]
    if row["kind"] == "command" and row["event_type"] == "ReplayFailedJob":
        payload = row["payload"]
        body = base64.b64decode(payload["body"], validate=True)
        message_id = UUID(payload["message_id"])
        headers = {**payload["headers"], "x-replay-id": row["business_key"]}
        if any(not isinstance(key, str) or not isinstance(value, str) for key, value in headers.items()):
            raise ValueError("Invalid replay headers")
    telemetry.PROPAGATOR.inject(headers)
    return aio_pika.Message(body, headers=headers, message_id=str(message_id),
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT)


async def record_publish_failure(pool, row, token, exc):
    telemetry.PUBLISH_FAILURE.labels("message").inc()
    async with pool.connection() as db:
        failure = await (await db.execute("""UPDATE fulfillment.outbox
            SET publish_attempts=publish_attempts+1,publish_failure=%s,
                publish_failed_at=CASE WHEN publish_attempts+1 >= %s THEN now() END,
                lease_until=CASE WHEN publish_attempts+1 < %s THEN lease_until END,
                lease_token=CASE WHEN publish_attempts+1 < %s THEN lease_token END
            WHERE event_id=%s AND lease_token=%s RETURNING publish_failed_at""",
            (type(exc).__name__, MAX_PUBLISH_FAILURES, MAX_PUBLISH_FAILURES, MAX_PUBLISH_FAILURES,
             row["event_id"], token))).fetchone()
    if failure and failure[0]:
        log("outbox_publish_parked", level="error", event_id=str(row["event_id"]),
            order_id=str(row["order_id"]), destination=row["routing_key"], error=type(exc).__name__,
            correlation_id=row["correlation_id"])


async def publisher_loop(pool, channel):
    backoff = 1
    while True:
        try:
            # RobustChannel.ready waits for both the connection and topology restoration.
            await channel.ready()
            published = await publish_one(pool, channel)
            backoff = 1
            if published:
                continue
        except BrokerPublishUnavailable as exc:
            log("publish_broker_unavailable", level="warning", error=type(exc.__cause__).__name__)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 10)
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


async def apply_audit(db, event_id, order, org, version, name, payload):
    aggregate = await (await db.execute("""SELECT version FROM fulfillment.orders
        WHERE id=%s AND organization_id=%s FOR UPDATE""", (order, org))).fetchone()
    if not aggregate or aggregate[0] < version:
        return False
    previous, = await (await db.execute("""SELECT coalesce(max(order_version),0) FROM fulfillment.event_receipts
        WHERE consumer=%s AND order_id=%s""", (AUDIT, order))).fetchone()
    if version > previous + 1:
        return False
    await db.execute("""INSERT INTO fulfillment.event_receipts
        (consumer,event_id,order_id,order_version,event_type,canonical_payload) VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (consumer,event_id) DO NOTHING""",
        (AUDIT, event_id, order, version, name, Jsonb(payload)))
    return True


async def redirect(channel, message, target, headers):
    copy = aio_pika.Message(message.body, message_id=message.message_id, headers=headers,
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
    try:
        await channel.default_exchange.publish(copy, routing_key=target, mandatory=True, timeout=3)
    except Exception as exc:
        raise DeliveryHandoffError(target) from exc


def attempt_count(headers, key):
    count = headers.get(key, 0)
    if type(count) is not int or not 0 <= count <= len(STEPS):
        raise ValueError("Invalid delivery counter")
    return count


async def delivery_attempt(channel, message, target, invalid_reason, handle):
    headers = dict(message.headers)
    correlation = headers.get("x-correlation-id")
    valid_correlation = (isinstance(correlation, str) and 0 < len(correlation) <= 128
                         and "\x00" not in correlation)
    token = correlation_id.set(correlation if valid_correlation else None)
    try:
        completed = False
        try:
            with message_input():
                retries = attempt_count(headers, "x-retries")
                UUID(str(message.message_id))
                if not valid_correlation:
                    raise ValueError("Invalid correlation ID")
            async with asyncio.timeout(JOB_TIMEOUT):
                outcome = await handle()
        except DeliveryHandoffError:
            raise
        except PermanentDeliveryError as exc:
            reason = str(exc)
        except InvalidMessageError:
            reason = invalid_reason
        except Exception as exc:
            log("delivery_attempt_failed", level="warning", consumer=target,
                message_id=message.message_id, attempt=retries + 1, error=type(exc).__name__)
            if retries < len(STEPS):
                await redirect(channel, message, f"{target}.retry.{STEPS[retries]}",
                               {**headers, "x-retries": retries + 1})
                reason = None
            else:
                reason = "retry_exhausted"
        else:
            reason = None
            completed = True
        if reason:
            await redirect(channel, message, DLQ, {**headers, "reason": reason, "original_queue": target})
    except Exception as exc:
        # Preserve the original if the broker cannot confirm a retry or DLQ handoff.
        log("delivery_handoff_failed", level="error", consumer=target, error=type(exc).__name__)
        await asyncio.sleep(1)
        await message.reject(requeue=True)
        return "handoff_error"
    else:
        await message.ack()
        if completed and retries:
            log("delivery_retry_completed", consumer=target, message_id=message.message_id, attempt=retries + 1)
        if completed:
            return outcome or "processed"
        return "dead_letter" if reason else "retry"
    finally:
        correlation_id.reset(token)


async def audit_delivery(pool, channel, message):
    async def handle():
        headers = dict(message.headers)
        with message_input():
            event = json.loads(message.body)
            order, org = UUID(event["order_id"]), UUID(event["organization_id"])
            version, name, payload = event["order_version"], event["event_type"], canonical(event)
            if event["kind"] != "event" or type(version) is not int or version < 1:
                raise ValueError("Invalid audit envelope")
            count = attempt_count(headers, "x-deferrals")
            started = float(headers.get("x-first-deferred", time.time()))
        async with pool.connection() as db:
            applied = await apply_audit(db, UUID(message.message_id), order, org, version, name, payload)
        if applied:
            return
        if count >= len(STEPS) or time.time() - started >= MAX_DEFERRAL_AGE:
            raise PermanentDeliveryError("prerequisite_missing")
        headers.update({"x-deferrals": count + 1, "x-first-deferred": started})
        await redirect(channel, message, f"{AUDIT}.defer.{STEPS[count]}", headers)
        return "deferred"

    return await delivery_attempt(channel, message, AUDIT, "invalid_event", handle)
