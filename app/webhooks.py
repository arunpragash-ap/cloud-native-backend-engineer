"""Authenticate provider callbacks before resolving tenant ownership."""
import hashlib
import hmac
import os
import argparse
import shlex
import time
from pathlib import Path
from typing import Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, ValidationError

from app import payment, shipping
from app.auth import Action, Principal, require, tenant, warehouse_access
from app.common import correlation_id
from app.signing import WEBHOOK_PATH

router = APIRouter()
MAX_CLOCK_SKEW = 300


class Update(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: UUID
    provider_ref: UUID
    status: Literal["captured", "declined", "dispatched", "delivered", "failed"]
    org_id: UUID | None = None


def load_secret():
    encoded = os.getenv("WEBHOOK_SIGNING_KEY")
    secret = bytes.fromhex(encoded if encoded is not None else Path(WEBHOOK_PATH).read_text().strip())
    if len(secret) < 32:
        raise ValueError("Webhook signing key must contain at least 32 bytes")
    return secret


def signature(secret, provider, timestamp, body):
    provider_key = hmac.digest(secret, f"fulfillment-webhook:{provider}".encode(), "sha256")
    return hmac.new(provider_key, timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()


@router.post("/webhooks/{provider}")
async def webhook(provider: Literal["payment", "shipping"], request: Request):
    timestamp = request.headers.get("x-webhook-timestamp", "")
    supplied = request.headers.get("x-webhook-signature", "")
    try:
        if abs(time.time() - int(timestamp)) > MAX_CLOCK_SKEW:
            raise ValueError("Webhook timestamp is stale")
    except ValueError:
        raise HTTPException(401, "Invalid webhook signature or timestamp") from None
    body = await request.body()
    expected = signature(request.app.state.webhook_secret, provider, timestamp, body)
    if not supplied.isascii() or not hmac.compare_digest(expected, supplied):
        raise HTTPException(401, "Invalid webhook signature or timestamp")
    try:
        update = Update.model_validate_json(body)
    except ValidationError:
        raise HTTPException(422, "Invalid webhook payload") from None
    payment_event = provider == "payment"
    allowed = ("captured", "declined") if payment_event else ("dispatched", "delivered", "failed")
    if update.status not in allowed:
        raise HTTPException(422, "Unexpected provider status")

    async with request.app.state.db.connection() as db:
        table = "payments" if payment_event else "shipments"
        row = await (await db.execute(f"""SELECT organization_id,order_id FROM fulfillment.{table}
            WHERE provider_ref=%s""", (update.provider_ref,))).fetchone()
        if not row or (update.org_id is not None and update.org_id != row[0]):
            raise HTTPException(404, "Provider reference unavailable")
        org, order = row
        digest = hashlib.sha256(body).digest()
        inserted = await db.execute("""INSERT INTO fulfillment.webhook_receipts
            (provider,event_id,organization_id,payload_hash) VALUES (%s,%s,%s,%s)
            ON CONFLICT DO NOTHING""", (provider, update.event_id, org, digest))
        if not inserted.rowcount:
            stored, = await (await db.execute("""SELECT payload_hash FROM fulfillment.webhook_receipts
                WHERE provider=%s AND event_id=%s""", (provider, update.event_id))).fetchone()
            if stored != digest:
                raise HTTPException(409, "Webhook event ID already used")
            return {"duplicate": True}
        if payment_event:
            await payment.apply_result(db, org, order, update.provider_ref,
                                       update.status == "captured", correlation_id.get())
        else:
            await shipping.apply_update(db, org, order, update.provider_ref, update.status, correlation_id.get())
    return {"duplicate": False}


class DispatchResult(BaseModel):
    status: Literal["dispatched", "reallocated", "failed"]


@router.post("/organizations/{org_id}/orders/{order_id}/shipments/{provider_ref}/dispatch")
async def dispatch(org_id: UUID, order_id: UUID, provider_ref: UUID, request: Request,
                   actor: Principal = Depends(require(Action.SHIPMENT_DISPATCH))) -> DispatchResult:
    tenant(actor, org_id)
    async with request.app.state.db.connection() as db:
        row = await (await db.execute("""SELECT warehouse_id FROM fulfillment.shipments
            WHERE organization_id=%s AND order_id=%s AND provider_ref=%s""", (org_id, order_id, provider_ref))).fetchone()
        if not row:
            raise HTTPException(404, "Shipment unavailable")
        await warehouse_access(db, actor, org_id, row[0])
        result = await shipping.apply_update(db, org_id, order_id, provider_ref, "dispatched", correlation_id.get())
        if not result:
            raise HTTPException(409, "Shipment is no longer eligible for dispatch")
    return DispatchResult(status=result)

def sign_command():
    parser = argparse.ArgumentParser(description="Sign a local demo webhook and print a curl command.")
    parser.add_argument("command", choices=["sign"])
    parser.add_argument("provider", choices=["payment", "shipping"])
    parser.add_argument("body")
    parser.add_argument("--base-url", default="http://localhost:8000")
    args = parser.parse_args()
    Update.model_validate_json(args.body)
    timestamp = str(int(time.time()))
    signed = signature(load_secret(), args.provider, timestamp, args.body.encode())
    print(shlex.join(["curl", "-sS", "-X", "POST", args.base_url.rstrip("/") + "/webhooks/" + args.provider,
                      "-H", "Content-Type: application/json", "-H", "X-Webhook-Timestamp: " + timestamp,
                      "-H", "X-Webhook-Signature: " + signed, "--data-binary", args.body]))


if __name__ == "__main__":
    sign_command()
