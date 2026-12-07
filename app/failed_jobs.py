"""Persist dead letters and enqueue a role-checked, targeted replay."""
import asyncio
import base64
import hashlib
import json
from uuid import NAMESPACE_URL, UUID, uuid5

from fastapi import APIRouter, Depends, HTTPException, Request
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app import events
from app.auth import Action, Principal, require, tenant
from app.common import QUEUE, correlation_id, log

router = APIRouter()
REPLAY_REASONS = {"retry_exhausted", "prerequisite_missing", "allocation_mismatch", "refund_amount_mismatch"}
REPLAY_WINDOW_DAYS = 7
SAFE_HEADERS = ("x-correlation-id", "traceparent", "x-replay-id")


def as_uuid(value):
    try:
        return UUID(str(value))
    except ValueError:
        return None


async def persist(db, message):
    headers = message.headers
    consumer = headers.get("original_queue")
    if not isinstance(consumer, str) or consumer not in events.TARGETS | {QUEUE}:
        consumer = "unknown"
    message_id = as_uuid(message.message_id)
    identity = message_id or hashlib.sha256(message.body).hexdigest()
    failure_id = uuid5(NAMESPACE_URL, f"fulfillment:{consumer}:{identity}:{as_uuid(headers.get('x-replay-id'))}")
    try:
        envelope = json.loads(message.body)
        org = as_uuid(envelope.get("organization_id"))
        order_ref = envelope.get("order_id")
        order = as_uuid(order_ref)
        if order_ref is not None and not order:
            org = None
    except (ValueError, AttributeError):
        org, order = None, None
    if org:
        # An order reference is authoritative for the tenant. Quarantine mismatches.
        row = await (await db.execute("""SELECT 1 FROM fulfillment.organizations o WHERE o.id=%s
            AND (%s::uuid IS NULL OR EXISTS(SELECT 1 FROM fulfillment.orders
                WHERE id=%s AND organization_id=o.id))""", (org, order, order))).fetchone()
        if not row:
            org = None
    reason = headers.get("reason")
    if not isinstance(reason, str) or not reason.isascii() or not reason.isidentifier() or len(reason) > 64:
        reason = "unknown_failure"
    retry_count = headers.get("x-retries", 0)
    safe_headers = {key: headers[key] for key in SAFE_HEADERS
                    if isinstance(headers.get(key), str) and len(headers[key]) <= 128 and "\x00" not in headers[key]}
    await db.execute("""INSERT INTO fulfillment.failed_jobs
        (id,organization_id,consumer,message_id,body,headers,reason,retries)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (id) DO NOTHING""",
        (failure_id, org, consumer, message_id, message.body, Jsonb(safe_headers), reason,
         retry_count if type(retry_count) is int and 0 <= retry_count <= len(events.STEPS) else 0))


async def delivery(pool, channel, message):
    try:
        async with asyncio.timeout(events.JOB_TIMEOUT):
            async with pool.connection() as db:
                await persist(db, message)
    except Exception as exc:
        log("dead_letter_persist_failed", level="error", error=type(exc).__name__, message_id=message.message_id)
        headers = dict(message.headers)
        count = headers.get("x-storage-retries", 0)
        count = count if type(count) is int and 0 <= count < len(events.STEPS) else len(events.STEPS) - 1
        delay = events.STEPS[count]
        try:
            await events.redirect(channel, message, f"{events.DLQ}.retry.{delay}",
                                  {**headers, "x-storage-retries": min(count + 1, len(events.STEPS) - 1)})
        except Exception:
            await asyncio.sleep(1)
            await message.reject(requeue=True)
            return "handoff_error"
        await message.ack()
        return "retry"
    await message.ack()
    return "processed"


@router.get("/organizations/{org_id}/failed-jobs")
async def list_jobs(org_id: UUID, request: Request, actor: Principal = Depends(require(Action.JOB_REPLAY))):
    tenant(actor, org_id)
    return await fetch_jobs(request, org_id)


@router.get("/failed-jobs")
async def list_all_jobs(request: Request, actor: Principal = Depends(require(Action.JOB_OPERATE))):
    return await fetch_jobs(request, None)


async def fetch_jobs(request, org_id):
    async with request.app.state.db.connection() as db, db.cursor(row_factory=dict_row) as cur:
        await cur.execute("""SELECT f.id,f.organization_id,f.consumer,f.message_id,f.reason,f.retries,
            f.failed_at,r.requested_at
            FROM fulfillment.failed_jobs f LEFT JOIN fulfillment.job_replays r ON r.failed_job_id=f.id
            WHERE (%s::uuid IS NULL OR f.organization_id=%s) ORDER BY f.failed_at DESC,f.id LIMIT 100""",
            (org_id, org_id))
        return await cur.fetchall()


async def recoverable_after_window(db, org, consumer, reason, body):
    try:
        event = json.loads(body)
        if event["kind"] != "command" or UUID(event["organization_id"]) != org:
            return False
        name = event["event_type"]
        order = UUID(event["order_id"])
        payload = event["payload"]
        if not isinstance(payload, dict):
            return False
        if name in {"RefundPayment", "CompletePayment", "UpdateShipment"}:
            ref = UUID(payload["provider_ref"])
    except (ValueError, KeyError, TypeError):
        return False
    if (consumer, reason, name) == ("compensation", "refund_amount_mismatch", "RefundPayment"):
        query = """SELECT 1 FROM fulfillment.refund_operations WHERE organization_id=%s
            AND order_id=%s AND provider_ref=%s AND status='needs_attention'"""
        args = (org, order, ref)
    elif (consumer, reason, name) == ("payment", "retry_exhausted", "ExpireReservation"):
        attempt = payload.get("attempt_version")
        if type(attempt) is not int or not 0 < attempt < 2**63:
            return False
        query = """SELECT 1 FROM fulfillment.orders WHERE organization_id=%s AND id=%s
            AND allocation_attempt=%s AND status='inventory_reserved' AND expiry_redrives=6"""
        args = (org, order, attempt)
    elif (consumer, reason, name) == ("payment", "retry_exhausted", "CompletePayment"):
        query = """SELECT 1 FROM fulfillment.payments WHERE organization_id=%s AND order_id=%s
            AND provider_ref=%s AND status IN ('pending','unavailable') AND completion_redrives=6"""
        args = (org, order, ref)
    elif (consumer, reason, name) == ("fulfillment", "retry_exhausted", "UpdateShipment"):
        expected = payload.get("expected")
        if expected not in ("created", "dispatched"):
            return False
        query = """SELECT 1 FROM fulfillment.shipments s JOIN fulfillment.orders o ON o.id=s.order_id
            WHERE s.organization_id=%s AND s.order_id=%s AND s.provider_ref=%s AND s.status=%s
                AND o.allocation_attempt=s.attempt_version AND s.poll_redrives=6"""
        args = (org, order, ref, expected)
    else:
        return False
    return bool(await (await db.execute(query, args)).fetchone())


@router.post("/organizations/{org_id}/failed-jobs/{job_id}/replay", status_code=202)
async def replay(org_id: UUID, job_id: UUID, request: Request, actor: Principal = Depends(require(Action.JOB_REPLAY))):
    tenant(actor, org_id)
    correlation = correlation_id.get()
    async with request.app.state.db.connection() as db:
        row = await (await db.execute("""SELECT consumer,message_id,body,headers,reason,
            failed_at >= now() - make_interval(days => %s) FROM fulfillment.failed_jobs
            WHERE organization_id=%s AND id=%s""", (REPLAY_WINDOW_DAYS, org_id, job_id))).fetchone()
        if not row:
            raise HTTPException(404, "Failed job unavailable")
        consumer, message_id, body, headers, reason, recent = row
        if consumer not in events.TARGETS or reason not in REPLAY_REASONS or not message_id:
            raise HTTPException(409, "Failed job is ineligible for replay")
        if not recent and not await recoverable_after_window(db, org_id, consumer, reason, body):
            raise HTTPException(409, "Failed job is ineligible for replay")
        inserted = await db.execute("""INSERT INTO fulfillment.job_replays
            (failed_job_id,actor_id,correlation_id) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
            (job_id, actor.id, correlation))
        if inserted.rowcount:
            headers.setdefault("x-correlation-id", correlation)
            await events.command(db, org_id, None, "ReplayFailedJob", str(job_id), consumer,
                                 {"message_id": str(message_id), "headers": headers,
                                  "body": base64.b64encode(body).decode("ascii")}, correlation)
    return {"job_id": job_id, "status": "enqueued"}


@router.post("/outbox/{event_id}/republish", status_code=202)
async def republish(event_id: UUID, request: Request, actor: Principal = Depends(require(Action.JOB_OPERATE))):
    async with request.app.state.db.connection() as db:
        row = await (await db.execute("""SELECT published_at,publish_failed_at,publish_attempts,publish_failure
            FROM fulfillment.outbox WHERE event_id=%s FOR UPDATE""", (event_id,))).fetchone()
        if row is None:
            raise HTTPException(404, "Outbox event unavailable")
        published, parked, attempts, reason = row
        if published or not parked:
            raise HTTPException(409, "Outbox event is not parked")
        await db.execute("""INSERT INTO fulfillment.outbox_republishes
            (event_id,actor_id,correlation_id,previous_attempts,previous_failure) VALUES (%s,%s,%s,%s,%s)""",
            (event_id, actor.id, correlation_id.get(), attempts, reason))
        await db.execute("""UPDATE fulfillment.outbox
            SET publish_attempts=0,publish_failed_at=NULL,publish_failure=NULL,lease_token=NULL,lease_until=NULL
            WHERE event_id=%s""", (event_id,))
    return {"event_id": event_id, "status": "enqueued"}
