from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from psycopg.errors import ForeignKeyViolation, UniqueViolation
from psycopg.rows import dict_row
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from app.common import correlation_id
from app.auth import Action, Principal, require, tenant, warehouse_access

router = APIRouter(prefix="/organizations/{org_id}")
Label = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200)]
PageSize = Annotated[int, Query(ge=1, le=200)]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Product(Input):
    name: Label
    sku_codes: list[Label] = Field(min_length=1, max_length=100)


class Warehouse(Input):
    name: Label
    address: Label
    regions: list[Label] = Field(min_length=1, max_length=100)
    priority: int = Field(default=100, ge=0, le=2147483647)


    @field_validator("regions")
    @classmethod
    def normalize_regions(cls, values):
        return sorted({region.lower() for region in values})


class AllocationRules(Input):
    allow_split: bool
    max_legs: int = Field(ge=1, le=10)
    region_fallback: bool


@router.get("/allocation-rules")
async def get_allocation_rules(org_id: UUID, request: Request,
                               actor: Principal = Depends(require(Action.ALLOCATION_MANAGE))):
    tenant(actor, org_id)
    async with request.app.state.db.connection() as db, db.cursor(row_factory=dict_row) as cur:
        await cur.execute("""SELECT allow_split,max_legs,region_fallback
            FROM fulfillment.organizations WHERE id=%s""", (org_id,))
        rules = await cur.fetchone()
        if rules is None:
            raise HTTPException(404, "Organization unavailable")
        return rules


@router.put("/allocation-rules")
async def update_allocation_rules(org_id: UUID, body: AllocationRules, request: Request,
                                  actor: Principal = Depends(require(Action.ALLOCATION_MANAGE))):
    tenant(actor, org_id)
    async with request.app.state.db.connection() as db:
        result = await db.execute("""UPDATE fulfillment.organizations
            SET allow_split=%s,max_legs=%s,region_fallback=%s WHERE id=%s""",
            (body.allow_split, body.max_legs, body.region_fallback, org_id))
        if not result.rowcount:
            raise HTTPException(404, "Organization unavailable")
    return body


class Adjustment(Input):
    delta: int = Field(strict=True, ge=-2147483647, le=2147483647)
    reason: Label


@router.post("/products", status_code=201)
async def product(org_id: UUID, body: Product, request: Request, actor: Principal = Depends(require(Action.CATALOG_MANAGE))):
    tenant(actor, org_id)
    try:
        async with request.app.state.db.connection() as db:
            product_id, = await (await db.execute(
                "INSERT INTO fulfillment.products (organization_id,name) VALUES (%s,%s) RETURNING id",
                (org_id, body.name))).fetchone()
            rows = await (await db.execute("""
                INSERT INTO fulfillment.skus (organization_id,product_id,code)
                SELECT %s,%s,unnest(%s::text[]) RETURNING id,code
            """, (org_id, product_id, body.sku_codes))).fetchall()
    except UniqueViolation:
        raise HTTPException(409, "Duplicate SKU code")
    except ForeignKeyViolation:
        raise HTTPException(404, "Organization unavailable")
    return {"id": product_id, "name": body.name, "skus": [{"id": i, "code": c} for i, c in rows]}


@router.get("/skus")
async def skus(org_id: UUID, request: Request, limit: PageSize = 100, after: UUID | None = None,
               actor: Principal = Depends(require(Action.INVENTORY_READ))):
    tenant(actor, org_id)
    async with request.app.state.db.connection() as db:
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute("""SELECT s.id,s.code,s.product_id,p.name AS product_name
                FROM fulfillment.skus s JOIN fulfillment.products p
                ON (p.organization_id,p.id)=(s.organization_id,s.product_id)
                WHERE s.organization_id=%s AND (%s::uuid IS NULL OR s.id>%s)
                ORDER BY s.id LIMIT %s""", (org_id, after, after, limit))
            return await cur.fetchall()


@router.post("/warehouses", status_code=201)
async def create_warehouse(org_id: UUID, body: Warehouse, request: Request,
                           actor: Principal = Depends(require(Action.CATALOG_MANAGE))):
    tenant(actor, org_id)
    try:
        async with request.app.state.db.connection() as db:
            row = await (await db.execute("""INSERT INTO fulfillment.warehouses
                (id,organization_id,name,address,regions,priority) VALUES (gen_random_uuid(),%s,%s,%s,%s,%s)
                RETURNING id""", (org_id, body.name, body.address, body.regions, body.priority))).fetchone()
    except ForeignKeyViolation:
        raise HTTPException(404, "Organization unavailable")
    return {"id": row[0], "organization_id": org_id, "status": "active", **body.model_dump()}


stock_path = "/warehouses/{warehouse_id}/inventory/{sku_id}"


@router.get("/warehouses/{warehouse_id}/inventory")
async def warehouse_inventory(org_id: UUID, warehouse_id: UUID, request: Request,
                              limit: PageSize = 100, after: UUID | None = None,
                              actor: Principal = Depends(require(Action.INVENTORY_READ))):
    async with request.app.state.db.connection() as db:
        await warehouse_access(db, actor, org_id, warehouse_id)
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute("""SELECT i.sku_id,s.code,i.on_hand,i.reserved,i.available
                FROM fulfillment.inventory i JOIN fulfillment.skus s
                ON (s.organization_id,s.id)=(i.organization_id,i.sku_id)
                WHERE i.organization_id=%s AND i.warehouse_id=%s AND (%s::uuid IS NULL OR i.sku_id>%s)
                ORDER BY i.sku_id LIMIT %s""", (org_id, warehouse_id, after, after, limit))
            return await cur.fetchall()


@router.get(stock_path)
async def balance(org_id: UUID, warehouse_id: UUID, sku_id: UUID, request: Request,
                  actor: Principal = Depends(require(Action.INVENTORY_READ))):
    async with request.app.state.db.connection() as db:
        await warehouse_access(db, actor, org_id, warehouse_id)
        # A catalog SKU has zero stock at a warehouse before its first adjustment.
        row = await (await db.execute("""SELECT coalesce(i.on_hand,0),coalesce(i.reserved,0),coalesce(i.available,0)
            FROM fulfillment.skus s LEFT JOIN fulfillment.inventory i
            ON (i.organization_id,i.sku_id)=(s.organization_id,s.id) AND i.warehouse_id=%s
            WHERE s.organization_id=%s AND s.id=%s""", (warehouse_id, org_id, sku_id))).fetchone()
        if not row:
            raise HTTPException(404, "SKU unavailable")
        return dict(on_hand=row[0], reserved=row[1], available=row[2])


@router.post(stock_path + "/adjustments", status_code=201)
async def adjust(org_id: UUID, warehouse_id: UUID, sku_id: UUID, body: Adjustment, request: Request, response: Response,
                 idempotency_key: Annotated[str | None, Header(min_length=1, max_length=128)] = None,
                 actor: Principal = Depends(require(Action.INVENTORY_ADJUST))):
    if body.delta == 0:
        raise HTTPException(422, "Adjustment must be nonzero")
    key = (org_id, warehouse_id, sku_id)
    async with request.app.state.db.connection() as db:
        await warehouse_access(db, actor, org_id, warehouse_id)
        if idempotency_key is not None:
            # Serialize the lookup and first write even when the inventory row does not yet exist.
            await db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                             (f"adjust:{org_id}:{idempotency_key}",))
            previous = await (await db.execute("""SELECT warehouse_id,sku_id,on_hand_delta,reason,
                id,on_hand_after,reserved_after FROM fulfillment.stock_movements
                WHERE organization_id=%s AND idempotency_key=%s""", (org_id, idempotency_key))).fetchone()
            if previous:
                if previous[:4] != (warehouse_id, sku_id, body.delta, body.reason):
                    raise HTTPException(409, "Idempotency key already used for another adjustment")
                response.headers["Idempotent-Replayed"] = "true"
                movement, on_hand, reserved = previous[4:]
                return dict(movement_id=movement, on_hand=on_hand, reserved=reserved, available=on_hand-reserved)
        try:
            await db.execute("""INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id)
                                VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""", key)
        except ForeignKeyViolation:
            raise HTTPException(404, "SKU unavailable")
        row = await (await db.execute("""UPDATE fulfillment.inventory SET on_hand=on_hand+%s
            WHERE (organization_id,warehouse_id,sku_id)=(%s,%s,%s) AND available >= %s
            RETURNING on_hand,reserved,available""", (body.delta, *key, -body.delta))).fetchone()
        if not row:
            raise HTTPException(409, "Adjustment exceeds available stock")
        movement, = await (await db.execute("""INSERT INTO fulfillment.stock_movements
            (organization_id,warehouse_id,sku_id,on_hand_delta,reason,actor_id,
             idempotency_key,on_hand_after,reserved_after,correlation_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
            (*key, body.delta, body.reason, actor.id, idempotency_key, row[0], row[1], correlation_id.get()))).fetchone()
        return dict(movement_id=movement, on_hand=row[0], reserved=row[1], available=row[2])


@router.get(stock_path + "/movements")
async def movements(org_id: UUID, warehouse_id: UUID, sku_id: UUID, request: Request,
                    before: int | None = None, limit: PageSize = 100,
                    actor: Principal = Depends(require(Action.INVENTORY_READ))):
    async with request.app.state.db.connection() as db:
        await warehouse_access(db, actor, org_id, warehouse_id)
        async with db.cursor(row_factory=dict_row) as cur:
            await cur.execute("""SELECT id,on_hand_delta,reserved_delta,on_hand_after,reserved_after,correlation_id,reason,actor_id,created_at
                FROM fulfillment.stock_movements WHERE (organization_id,warehouse_id,sku_id)=(%s,%s,%s)
                AND (%s::bigint IS NULL OR id<%s) ORDER BY id DESC LIMIT %s""",
                              (org_id, warehouse_id, sku_id, before, before, limit))
            return await cur.fetchall()
