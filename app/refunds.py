"""Persist refund intent and reconcile a fake provider call by its stable capture reference."""
import json
from uuid import UUID

from app import events
from app.common import log

QUEUE = "compensation"


async def request(db, org, order, reference, amount, reason, correlation):
    inserted = await db.execute("""INSERT INTO fulfillment.refund_operations
        (provider_ref,organization_id,order_id,amount_minor,reason,status)
        VALUES (%s,%s,%s,%s,%s,'pending') ON CONFLICT DO NOTHING""",
        (reference, org, order, amount, reason))
    if inserted.rowcount:
        await events.command(db, org, order, "RefundPayment", str(reference), QUEUE,
                             {"provider_ref": str(reference)}, correlation)
    else:
        existing = await (await db.execute("""SELECT amount_minor FROM fulfillment.refund_operations
            WHERE provider_ref=%s""", (reference,))).fetchone()
        if existing and existing[0] != amount:
            log("refund_amount_conflict", level="error", provider_ref=str(reference),
                existing_amount_minor=existing[0], requested_amount_minor=amount)



async def execute(pool, org, order, reference, correlation, after_provider=None, *, replay=False, message_id=None):
    # The simulated provider's ledger commits separately from the application outcome.
    async with pool.connection() as db:
        op = await (await db.execute("""SELECT amount_minor,status,attention_message_id FROM fulfillment.refund_operations
            WHERE provider_ref=%s AND organization_id=%s AND order_id=%s
                AND status IN ('pending','needs_attention') FOR UPDATE""",
                                    (reference, org, order))).fetchone()
        if not op:
            return
        amount, status, original_failure = op
        if status == "needs_attention" and not replay:
            if message_id and original_failure == message_id:
                raise events.PermanentDeliveryError("refund_amount_mismatch")
            return
        await db.execute("""INSERT INTO fulfillment.payment_refunds (provider_ref,amount_minor)
            VALUES (%s,%s) ON CONFLICT DO NOTHING""", (reference, amount))
        stored, = await (await db.execute("""SELECT amount_minor FROM fulfillment.payment_refunds
            WHERE provider_ref=%s""", (reference,))).fetchone()
        if stored != amount:
            await db.execute("""UPDATE fulfillment.refund_operations SET status='needs_attention',attention_message_id=%s
                WHERE provider_ref=%s AND status='pending'""", (message_id, reference))
    if stored != amount:
        raise events.PermanentDeliveryError("refund_amount_mismatch")
    if after_provider:
        await after_provider()
    async with pool.connection() as db:
        await db.execute("SELECT id FROM fulfillment.orders WHERE organization_id=%s AND id=%s FOR UPDATE",
                         (org, order))
        updated = await db.execute("""UPDATE fulfillment.refund_operations SET status='refunded',attention_message_id=NULL
            WHERE provider_ref=%s AND organization_id=%s AND order_id=%s AND status IN ('pending','needs_attention')""",
                                   (reference, org, order))
        if updated.rowcount:
            await events.append_event(db, org, order, "PaymentRefunded",
                                      {"provider_ref": str(reference), "amount_minor": amount}, correlation)


async def delivery(pool, channel, message):
    async def handle():
        with events.message_input():
            event = json.loads(message.body)
            routing = event["kind"], event["event_type"]
            if routing == ("event", "OrderCancelled"):
                # Cancellation effects were committed atomically with this event.
                return
            if routing != ("command", "RefundPayment"):
                raise ValueError("Unexpected compensation message")
            org, order = UUID(event["organization_id"]), UUID(event["order_id"])
            reference = UUID(event["payload"]["provider_ref"])
        await execute(pool, org, order, reference, message.headers["x-correlation-id"],
                      replay="x-replay-id" in message.headers, message_id=UUID(message.message_id))

    return await events.delivery_attempt(channel, message, QUEUE, "invalid_compensation", handle)
