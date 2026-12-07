"""Cancellation, permanent shipment failures, and reallocation before dispatch."""
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request

from app import events, payment, refunds, reservation
from app.allocation import plan_order
from app.auth import Action, Principal, require, tenant
from app.common import correlation_id

router = APIRouter()


async def lock_order(db, org, order):
    return await (await db.execute("""SELECT status,allocation_attempt,confirmed_payment_ref,delivery_region,total_minor
        FROM fulfillment.orders WHERE organization_id=%s AND id=%s FOR UPDATE""", (org, order))).fetchone()


async def void_undispatched(db, org, order, attempt):
    await db.execute("""WITH voided AS (
        UPDATE fulfillment.shipments SET status=CASE WHEN status='failed' THEN status ELSE 'cancelled' END,
            next_update_at=NULL
        WHERE organization_id=%s AND order_id=%s AND attempt_version=%s
          AND dispatched_at IS NULL AND status IN ('created','failed') RETURNING provider_ref
    ) INSERT INTO fulfillment.label_voids (provider_ref) SELECT provider_ref FROM voided ON CONFLICT DO NOTHING""",
        (org, order, attempt))


async def settle_failed_shipments(db, org, order, correlation):
    state = await lock_order(db, org, order)
    if not state or state[0] not in ("processing", "shipped"):
        return
    _, attempt, reference, _, total = state
    counts = await (await db.execute("""SELECT
        count(*) FILTER (WHERE s.status IN ('created','dispatched')),
        count(*) FILTER (WHERE s.status='delivered'),
        count(*) FILTER (WHERE s.status IN ('failed','cancelled')),
        coalesce(sum(l.amount_minor) FILTER (WHERE s.status='delivered'),0)
        FROM fulfillment.shipments s JOIN fulfillment.allocation_legs l
          USING (organization_id,order_id,attempt_version,warehouse_id)
        WHERE s.organization_id=%s AND s.order_id=%s AND s.attempt_version=%s""", (org, order, attempt))).fetchone()
    open_legs, delivered, failed, retained_amount = counts
    if open_legs or not failed:
        return
    status = "partially_fulfilled" if delivered else "failed"
    await db.execute("UPDATE fulfillment.orders SET status=%s,failure_reason='shipment_failed' WHERE id=%s",
                     (status, order))
    await events.append_event(db, org, order, "OrderPartiallyFulfilled" if delivered else "OrderFulfillmentFailed",
                              {"reason": "shipment_failed"}, correlation)
    if reference:
        await refunds.request(db, org, order, reference, total-int(retained_amount), "shipment_failed", correlation)


async def on_shipment_failure(db, org, order, attempt, correlation):
    await void_undispatched(db, org, order, attempt)
    await payment.release(db, org, order, attempt, "Compensation stock release", correlation, include_committed=True)
    await settle_failed_shipments(db, org, order, correlation)
    await db.execute("""UPDATE fulfillment.shipments SET failure_settled=true
        WHERE order_id=%s AND attempt_version=%s AND status='failed' AND NOT failure_settled""", (order, attempt))


async def replace_offline_allocation(db, org, order, state, correlation):
    # Locked order and inventory are shared with dispatch and release.
    status, attempt, _, region, total = state
    if status != "processing":
        return False
    legs, prices, _ = await plan_order(db, org, region, order, reclaim_attempt=attempt)
    if not legs:
        return False
    amounts = [sum(prices[sku]*qty for sku, qty in lines.items()) for _, lines in legs]
    if sum(amounts) != total:
        raise ValueError("Replacement total does not match the captured order")
    await void_undispatched(db, org, order, attempt)
    await payment.release(db, org, order, attempt, "Reallocation stock release", correlation, include_committed=True)
    await reservation.record_legs(db, org, order, attempt + 1, legs, amounts, correlation)
    await db.execute("""UPDATE fulfillment.orders SET status='payment_confirmed',allocation_attempt=%s
        WHERE id=%s""", (attempt + 1, order))
    await events.append_event(db, org, order, "OrderReallocated",
                              {"previous_attempt": attempt, "attempt_version": attempt + 1}, correlation)
    return True


@router.post("/organizations/{org_id}/orders/{order_id}/cancel")
async def cancel(org_id: UUID, order_id: UUID, request: Request,
                 actor: Principal = Depends(require(Action.ORDER_CANCEL))):
    tenant(actor, org_id)
    correlation = correlation_id.get()
    async with request.app.state.db.connection() as db:
        state = await lock_order(db, org_id, order_id)
        if not state:
            raise HTTPException(404, "Order unavailable")
        status, attempt, reference, _, amount = state
        if status == "cancelled":
            return {"status": status}
        if status not in ("pending", "inventory_reserved", "payment_confirmed", "processing"):
            raise HTTPException(409, "Order cannot be cancelled after dispatch or terminal fulfillment")
        if attempt:
            await void_undispatched(db, org_id, order_id, attempt)
            await payment.release(db, org_id, order_id, attempt, "Compensation stock release", correlation,
                                  include_committed=True)
        await db.execute("UPDATE fulfillment.orders SET status='cancelled',failure_reason='cancelled_by_admin' WHERE id=%s",
                         (order_id,))
        await events.append_event(db, org_id, order_id, "OrderCancelled", {"reason": "cancelled_by_admin"}, correlation)
        if reference:
            await refunds.request(db, org_id, order_id, reference, amount, "cancelled_by_admin", correlation)
    return {"status": "cancelled"}
