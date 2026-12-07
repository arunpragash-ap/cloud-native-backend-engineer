import hashlib
import json
import os
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from app.auth import Action, Principal, require, tenant
from app.common import correlation_id
from app.events import write_event

router = APIRouter(prefix="/organizations/{org_id}/orders")
Channel = Literal["storefront", "marketplace"]


class OrderLine(BaseModel):
    model_config = ConfigDict(extra="forbid")
    sku_id: UUID
    quantity: int = Field(strict=True, ge=1, le=1_000_000)
    unit_price_minor: int = Field(strict=True, ge=0, le=1_000_000_000)


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid")
    external_order_id: Annotated[str, StringConstraints(strip_whitespace=True, pattern=r"^[^\x00]+$", min_length=1, max_length=128)]
    delivery_region: Annotated[str, StringConstraints(strip_whitespace=True, to_lower=True, pattern=r"^[^\x00]+$", min_length=1, max_length=200)]
    currency: Literal["USD", "INR", "EUR"]
    shipping_scenario: Literal["success", "fail", "delay", "timeout", "outage"] = "success"
    payment_scenario: Literal["success", "fail", "delay", "timeout", "outage"] = "success"
    lines: list[OrderLine] = Field(min_length=1, max_length=100)

    @field_validator("lines")
    @classmethod
    def normalize_lines(cls, lines):
        if len({line.sku_id for line in lines}) != len(lines):
            raise ValueError("Each SKU must appear only once")
        return sorted(lines, key=lambda line: line.sku_id)


async def ingest(db, org_id, channel, body, key, correlation, schema=2, *, hold_ttl_seconds=900):
    payload = body.model_dump(mode="json", exclude_defaults=True)
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).digest()
    total = sum(line.quantity * line.unit_price_minor for line in body.lines)
    # Both natural keys arbitrate concurrent submissions inside PostgreSQL.
    row = await (await db.execute("""INSERT INTO fulfillment.orders
        (organization_id,channel,external_order_id,idempotency_key,payload_hash,delivery_region,currency,total_minor,payment_scenario,hold_ttl_seconds,shipping_scenario)
        SELECT id,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s FROM fulfillment.organizations WHERE id=%s
        ON CONFLICT DO NOTHING RETURNING id""",
        (channel, body.external_order_id, key, digest, body.delivery_region, body.currency, total, body.payment_scenario, hold_ttl_seconds, body.shipping_scenario, org_id))).fetchone()
    if not row:
        if key is not None:
            previous = await (await db.execute("""SELECT id,payload_hash FROM fulfillment.orders
                WHERE organization_id=%s AND channel=%s AND idempotency_key=%s""",
                (org_id, channel, key))).fetchone()
            if previous:
                if bytes(previous[1]) != digest:
                    raise HTTPException(409, "Idempotency key already used for another order payload")
                return previous[0], True
        if not await (await db.execute("SELECT 1 FROM fulfillment.organizations WHERE id=%s", (org_id,))).fetchone():
            raise HTTPException(404, "Organization unavailable")
        raise HTTPException(409, "External order ID already submitted")

    order_id = row[0]
    # Join by tenant as well as SKU. A missing line aborts the entire transaction.
    result = await db.execute("""INSERT INTO fulfillment.order_lines
        (organization_id,order_id,sku_id,quantity,unit_price_minor)
        SELECT s.organization_id,%s,s.id,l.quantity,l.unit_price_minor
        FROM jsonb_to_recordset(%s) AS l(sku_id uuid,quantity integer,unit_price_minor bigint)
        JOIN fulfillment.skus s ON s.id=l.sku_id AND s.organization_id=%s""",
        (order_id, Jsonb(payload["lines"]), org_id))
    if result.rowcount != len(body.lines):
        raise HTTPException(422, "One or more SKUs are unavailable in this organization")
    field = "channel" if schema == 1 else "sales_channel"
    await write_event(db, org_id, order_id, 1, "OrderCreated",
                      {"order_id": str(order_id), field: channel}, correlation, schema)
    return order_id, False


@router.post("", status_code=201)
async def submit(org_id: UUID, channel: Channel, body: Submission, request: Request, response: Response,
                 idempotency_key: Annotated[str | None, Header(min_length=1, max_length=128)] = None,
                 actor: Principal = Depends(require(Action.ORDER_SUBMIT))):
    tenant(actor, org_id)
    if body.payment_scenario != "success" and os.getenv("DEMO_PAYMENT_SCENARIOS") != "true":
        raise HTTPException(422, "Simulated payment scenarios are disabled")
    if body.shipping_scenario != "success" and os.getenv("DEMO_SHIPPING_SCENARIOS") != "true":
        raise HTTPException(422, "Simulated shipping scenarios are disabled")
    async with request.app.state.db.connection() as db:
        order_id, replay = await ingest(db, org_id, channel, body, idempotency_key, correlation_id.get())
    if replay:
        response.headers["Idempotent-Replayed"] = "true"
    return {"order_id": order_id, "external_order_id": body.external_order_id, "status": "pending"}


@router.get("/{order_id}")
async def detail(org_id: UUID, order_id: UUID, request: Request, actor: Principal = Depends(require(Action.ORDER_READ))):
    tenant(actor, org_id)
    async with request.app.state.db.connection() as db:
        await db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute("""SELECT id,channel,external_order_id,status,failure_reason,version,delivery_region,currency,total_minor
                FROM fulfillment.orders WHERE organization_id=%s AND id=%s""", (org_id, order_id))
            order = await cur.fetchone()
            if not order:
                raise HTTPException(404, "Order unavailable")
            await cur.execute("""SELECT sku_id,quantity,unit_price_minor FROM fulfillment.order_lines
                WHERE organization_id=%s AND order_id=%s ORDER BY sku_id""", (org_id, order_id))
            lines = await cur.fetchall()
            await cur.execute("""SELECT warehouse_id,amount_minor,attempt_version FROM fulfillment.allocation_legs
                WHERE organization_id=%s AND order_id=%s ORDER BY attempt_version,warehouse_id""",
                (org_id, order_id))
            legs = await cur.fetchall()
            await cur.execute("""SELECT provider_ref,warehouse_id,attempt_version,status FROM fulfillment.shipments
                WHERE organization_id=%s AND order_id=%s ORDER BY attempt_version,warehouse_id""", (org_id, order_id))
            shipments = await cur.fetchall()
            await cur.execute("""SELECT provider_ref,amount_minor,reason,status FROM fulfillment.refund_operations
                WHERE organization_id=%s AND order_id=%s ORDER BY created_at,provider_ref""", (org_id, order_id))
            return {**order, "lines": lines, "allocation_legs": legs, "shipments": shipments,
                    "refunds": await cur.fetchall()}
