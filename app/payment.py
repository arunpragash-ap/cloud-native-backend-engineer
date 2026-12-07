"""Deterministic payment provider and reservation expiry, serialized on the order."""
import json
from uuid import UUID

from app import events, refunds

QUEUE = "payment"


async def lock_order(db, org, order):
    return await (await db.execute("""SELECT status,allocation_attempt,total_minor,currency,payment_scenario
        FROM fulfillment.orders WHERE organization_id=%s AND id=%s FOR UPDATE""", (org, order))).fetchone()


async def release(db, org, order, attempt, reason, correlation, *, include_committed=False):
    statuses = ["active", "committed"] if include_committed else ["active"]
    # Match the inventory lock order used by allocation before changing stock.
    await db.execute("""SELECT i.sku_id FROM fulfillment.inventory i JOIN fulfillment.reservations r
        USING (organization_id,warehouse_id,sku_id)
        WHERE r.organization_id=%s AND r.order_id=%s AND r.attempt_version=%s AND r.status=ANY(%s)
        ORDER BY i.warehouse_id,i.sku_id FOR UPDATE OF i""", (org, order, attempt, statuses))
    await db.execute("""WITH released AS (
        UPDATE fulfillment.reservations SET status='released',expires_at=NULL
        WHERE organization_id=%s AND order_id=%s AND attempt_version=%s AND status=ANY(%s) RETURNING *
    ), changed AS (
        UPDATE fulfillment.inventory i SET reserved=i.reserved-r.quantity FROM released r
        WHERE (i.organization_id,i.warehouse_id,i.sku_id)=(r.organization_id,r.warehouse_id,r.sku_id)
        RETURNING i.on_hand,i.reserved,r.*
    )
    INSERT INTO fulfillment.stock_movements
        (organization_id,warehouse_id,sku_id,on_hand_delta,reserved_delta,reason,
         on_hand_after,reserved_after,correlation_id,reservation_id)
    SELECT organization_id,warehouse_id,sku_id,0,-quantity,%s,on_hand,reserved,%s,id FROM changed""",
        (org, order, attempt, statuses, reason, correlation))


async def expire(db, org, order, attempt, correlation):
    state = await lock_order(db, org, order)
    if not state or state[0] != "inventory_reserved" or state[1] != attempt:
        return False
    due = await (await db.execute("""SELECT 1 FROM fulfillment.reservations WHERE
        organization_id=%s AND order_id=%s AND attempt_version=%s
        AND status='active' AND expires_at<=clock_timestamp() LIMIT 1""", (org, order, attempt))).fetchone()
    if not due:
        return False
    await release(db, org, order, attempt, "Reservation expired", correlation)
    await db.execute("UPDATE fulfillment.orders SET status='cancelled',failure_reason='reservation_expired' WHERE id=%s",
                     (order,))
    await events.append_event(db, org, order, "ReservationExpired", {"attempt_version": attempt}, correlation)
    return True


async def apply_result(db, org, order, provider_ref, captured, correlation):
    """Apply a simulator result. The provider reference comes from durable payment state."""
    state = await lock_order(db, org, order)
    if not state:
        return
    payment = await (await db.execute("""SELECT status,attempt_version,amount_minor
        FROM fulfillment.payments WHERE provider_ref=%s AND organization_id=%s AND order_id=%s""",
                                       (provider_ref, org, order))).fetchone()
    if not payment or payment[0] == "captured" or (not captured and payment[0] == "declined"):
        return
    _, attempt, amount = payment
    current = state[0] == "inventory_reserved" and state[1] == attempt
    if current and await expire(db, org, order, attempt, correlation):
        current = False
    await db.execute("UPDATE fulfillment.payments SET status=%s,ready_at=NULL WHERE provider_ref=%s",
                     ("captured" if captured else "declined", provider_ref))
    if captured and not current:
        await refunds.request(db, org, order, provider_ref, amount, "late_capture", correlation)
        return
    if not current:
        return
    if captured:
        await db.execute("""UPDATE fulfillment.reservations SET status='committed',expires_at=NULL
            WHERE organization_id=%s AND order_id=%s AND attempt_version=%s AND status='active'""",
            (org, order, attempt))
        await db.execute("""UPDATE fulfillment.orders SET status='payment_confirmed',confirmed_payment_ref=%s
            WHERE id=%s""", (provider_ref, order))
        await events.append_event(db, org, order, "PaymentConfirmed",
                                  {"provider_ref": str(provider_ref), "amount_minor": amount,
                                   "currency": state[3], "attempt_version": attempt}, correlation)
    else:
        await release(db, org, order, attempt, "Payment declined", correlation)
        await db.execute("UPDATE fulfillment.orders SET status='failed',failure_reason='payment_declined' WHERE id=%s",
                         (order,))
        await events.append_event(db, org, order, "PaymentDeclined", {"provider_ref": str(provider_ref)}, correlation)


class ProviderUnavailable(Exception):
    pass


async def verify_payment(db, org, order, attempt, correlation, retries=0):
    state = await lock_order(db, org, order)
    if not state or state[:2] != ("inventory_reserved", attempt):
        return
    if await expire(db, org, order, attempt, correlation):
        return
    scenario = state[4]
    if scenario == "outage" and retries < 2:
        raise ProviderUnavailable("Simulated payment provider outage")
    delay = 5 if scenario == "delay" else None
    row = await (await db.execute("""INSERT INTO fulfillment.payments
        (organization_id,order_id,attempt_version,amount_minor,currency,scenario,status,ready_at)
        VALUES (%s,%s,%s,%s,%s,%s,%s,clock_timestamp()+make_interval(secs => %s))
        ON CONFLICT (organization_id,order_id,attempt_version) DO NOTHING RETURNING provider_ref""",
        (org, order, attempt, state[2], state[3], scenario,
         "pending", delay))).fetchone()
    if row and scenario in ("success", "fail", "outage"):
        await apply_result(db, org, order, row[0], scenario != "fail", correlation)


async def schedule_due(pool):
    async with pool.connection() as db:
        candidates = await (await db.execute("""SELECT DISTINCT r.organization_id,r.order_id,r.attempt_version
            FROM fulfillment.reservations r JOIN fulfillment.orders o ON o.id=r.order_id
            WHERE r.status='active' AND r.expires_at<=clock_timestamp()
            AND o.status='inventory_reserved' AND o.allocation_attempt=r.attempt_version
            AND NOT EXISTS (SELECT 1 FROM fulfillment.outbox e WHERE e.kind='command'
                AND e.organization_id=r.organization_id AND e.event_type='ExpireReservation'
                AND e.business_key=r.order_id::text || ':' || r.attempt_version::text)
            ORDER BY r.organization_id,r.order_id,r.attempt_version LIMIT 100""")).fetchall()
        for org, order, attempt in candidates:
            key = f"{order}:{attempt}"
            await events.command(db, org, order, "ExpireReservation", key, QUEUE,
                                 {"attempt_version": attempt}, f"expiry:{key}")
        ready = await (await db.execute("""SELECT p.organization_id,p.order_id,p.provider_ref
            FROM fulfillment.payments p WHERE p.ready_at<=clock_timestamp()
            AND NOT EXISTS (SELECT 1 FROM fulfillment.outbox e WHERE e.kind='command'
                AND e.organization_id=p.organization_id AND e.event_type='CompletePayment'
                AND e.business_key=p.provider_ref::text)
            ORDER BY p.ready_at,p.provider_ref LIMIT 100""")).fetchall()
        for org, order, provider_ref in ready:
            reference = str(provider_ref)
            await events.command(db, org, order, "CompletePayment", reference, QUEUE,
                                 {"provider_ref": reference}, f"payment:{reference}")


async def delivery(pool, channel, message):
    async def handle():
        correlation = message.headers["x-correlation-id"]
        with events.message_input():
            envelope = json.loads(message.body)
            org = UUID(envelope["organization_id"])
            order = UUID(envelope["order_id"])
            routing = envelope["kind"], envelope["event_type"]
            if routing == ("event", "InventoryReserved"):
                payload = events.canonical(envelope)
                # Version one predates reallocation and always refers to the initial hold.
                attempt = 1 if envelope["schema_version"] == 1 else int(payload["attempt_version"])
            elif routing == ("command", "ExpireReservation"):
                attempt = int(envelope["payload"]["attempt_version"])
            elif routing == ("command", "CompletePayment"):
                reference = UUID(envelope["payload"]["provider_ref"])
            else:
                raise ValueError("Invalid payment delivery")
        async with pool.connection() as db:
            if routing == ("event", "InventoryReserved"):
                await verify_payment(db, org, order, attempt, correlation,
                                     events.attempt_count(message.headers, "x-retries"))
            elif routing == ("command", "ExpireReservation"):
                await expire(db, org, order, attempt, correlation)
            else:
                due = await (await db.execute("""SELECT 1 FROM fulfillment.payments
                    WHERE provider_ref=%s AND organization_id=%s AND order_id=%s
                    AND ready_at<=clock_timestamp()""", (reference, org, order))).fetchone()
                if due:
                    await apply_result(db, org, order, reference, True, correlation)

    await events.delivery_attempt(channel, message, QUEUE, "invalid_payment_message", handle)
