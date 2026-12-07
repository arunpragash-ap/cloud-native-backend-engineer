from enum import StrEnum
from anyio import to_thread
from redis.exceptions import RedisError
import hashlib
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal
from uuid import UUID

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field

router = APIRouter()
passwords = PasswordHasher()
dummy_hash = passwords.hash("unused-dummy-password")
bearer = HTTPBearer(auto_error=False)
api_key = APIKeyHeader(name="X-API-Key", auto_error=False)
issuer = "fulfillment-api"
audience = "fulfillment"
ttl_seconds = 900


class Login(BaseModel):
    model_config = ConfigDict(extra="forbid")
    username: str = Field(min_length=1, max_length=128)
    password: str = Field(min_length=1, max_length=256)


class WarehouseStatus(BaseModel):
    model_config = ConfigDict(extra="forbid")
    status: Literal["active", "offline"]


@dataclass(frozen=True)
class Principal:
    id: UUID
    organization_id: UUID | None
    role: str


def invalid():
    return HTTPException(401, "Invalid credentials", headers={"WWW-Authenticate": "Bearer"})


# Atomically start a 60-second window on the first request for each dimension.
LOGIN_LIMIT = """
local blocked = 0
for i, key in ipairs(KEYS) do
    local n = redis.call('INCR', key)
    if n == 1 then redis.call('EXPIRE', key, 60) end
    if n > tonumber(ARGV[i]) then blocked = 1 end
end
return blocked
"""


@router.post("/auth/login")
async def login(body: Login, request: Request):
    ip = request.client.host if request.client else "unknown"
    user_digest = hashlib.sha256(body.username.encode()).hexdigest()
    try:
        blocked = await request.app.state.login_limit(
            keys=[f"login:ip:{ip}", f"login:user:{user_digest}"], args=[60, 15])
    except RedisError:
        raise HTTPException(503, "Login temporarily unavailable")
    if blocked:
        raise HTTPException(429, "Login limit reached", headers={"Retry-After": "60"})
    async with request.app.state.db.connection() as db:
        row = await (await db.execute(
            "SELECT id, password_hash FROM fulfillment.principals WHERE username=%s AND active",
            (body.username,))).fetchone()
    try:
        await to_thread.run_sync(passwords.verify, row[1] if row else dummy_hash, body.password,
                                 limiter=request.app.state.login_slots)
    except VerifyMismatchError:
        raise invalid()
    if not row:
        raise invalid()
    now = datetime.now(timezone.utc)
    claims = dict(sub=str(row[0]), iss=issuer, aud=audience, iat=now,
                  exp=now + timedelta(seconds=ttl_seconds))
    return {"access_token": request.app.state.keyring.encode(claims),
            "token_type": "bearer", "expires_in": ttl_seconds}


async def authenticate(request: Request, token: HTTPAuthorizationCredentials = Depends(bearer),
                       key: str = Depends(api_key)):
    if bool(token) == bool(key):
        raise invalid()
    async with request.app.state.db.connection() as db:
        if key:
            predicate = "key_hash=%s AND role='api_client'"
            value = hashlib.sha256(key.encode()).digest()
        else:
            try:
                claims = request.app.state.keyring.decode(token.credentials)
                value = UUID(claims["sub"])
            except (jwt.InvalidTokenError, ValueError):
                raise invalid()
            predicate = "id=%s AND role <> 'api_client'"
        row = await (await db.execute(
            f"SELECT id, organization_id, role FROM fulfillment.principals WHERE active AND {predicate}",
            (value,))).fetchone()
    if not row:
        raise invalid()
    return Principal(*row)


class Action(StrEnum):
    JOB_OPERATE = "job.operate"
    JOB_REPLAY = "job.replay"
    INVENTORY_READ = "inventory.read"
    INVENTORY_ADJUST = "inventory.adjust"
    ALLOCATION_MANAGE = "allocation.manage"
    ORDER_CANCEL = "order.cancel"
    SHIPMENT_DISPATCH = "shipment.dispatch"
    CATALOG_MANAGE = "catalog.manage"
    ORDER_SUBMIT = "order.submit"
    ORDER_READ = "order.read"
    SELF_READ = "self.read"
    ORGANIZATION_READ = "organization.read"
    WAREHOUSE_READ = "warehouse.read"
    WAREHOUSE_STATUS = "warehouse.change_status"


READ = frozenset((Action.SELF_READ, Action.ORGANIZATION_READ, Action.WAREHOUSE_READ, Action.INVENTORY_READ))
WAREHOUSE_OPERATIONS = READ | {Action.WAREHOUSE_STATUS, Action.INVENTORY_ADJUST, Action.SHIPMENT_DISPATCH}
PERMISSIONS = {
    "super_admin": WAREHOUSE_OPERATIONS | {Action.JOB_OPERATE, Action.JOB_REPLAY, Action.ORDER_CANCEL, Action.CATALOG_MANAGE, Action.ALLOCATION_MANAGE, Action.ORDER_SUBMIT, Action.ORDER_READ},
    "organization_admin": WAREHOUSE_OPERATIONS | {Action.JOB_REPLAY, Action.ORDER_CANCEL, Action.CATALOG_MANAGE, Action.ALLOCATION_MANAGE, Action.ORDER_SUBMIT, Action.ORDER_READ},
    "warehouse_manager": WAREHOUSE_OPERATIONS,
    "api_client": READ | {Action.ORDER_SUBMIT, Action.ORDER_READ},
}


def require(action: Action):
    async def authorize(actor: Principal = Depends(authenticate)):
        if action not in PERMISSIONS.get(actor.role, ()):
            raise HTTPException(403, "Insufficient permission")
        return actor
    return authorize


@router.get("/auth/me")
async def me(actor: Principal = Depends(require(Action.SELF_READ))):
    return actor


def tenant(actor, org_id):
    if actor.role != "super_admin" and actor.organization_id != org_id:
        raise HTTPException(404, "Organization unavailable")


@router.get("/organizations/{org_id}")
async def organization(org_id: UUID, request: Request, actor: Principal = Depends(require(Action.ORGANIZATION_READ))):
    tenant(actor, org_id)
    async with request.app.state.db.connection() as db:
        row = await (await db.execute("SELECT name FROM fulfillment.organizations WHERE id=%s",
                                      (org_id,))).fetchone()
    if not row:
        raise HTTPException(404, "Organization unavailable")
    return {"id": org_id, "name": row[0]}


WAREHOUSE_SCOPE = """
    w.organization_id=%s AND w.id=%s AND (%s OR EXISTS (
        SELECT 1 FROM fulfillment.warehouse_assignments a
        WHERE a.warehouse_id=w.id AND a.principal_id=%s))
"""
WAREHOUSE_FIELDS = "w.name, w.status, w.address, w.regions, w.priority"


def scope_params(actor, org_id, warehouse_id):
    tenant(actor, org_id)
    return org_id, warehouse_id, actor.role != "warehouse_manager", actor.id


def warehouse_result(row, org_id, warehouse_id):
    if not row:
        raise HTTPException(404, "Warehouse unavailable")
    return {"id": warehouse_id, "organization_id": org_id, "name": row[0], "status": row[1],
            "address": row[2], "regions": row[3], "priority": row[4]}


async def warehouse_access(db, actor, org_id, warehouse_id):
    row = await (await db.execute(
        f"SELECT {WAREHOUSE_FIELDS} FROM fulfillment.warehouses w WHERE {WAREHOUSE_SCOPE}",
        scope_params(actor, org_id, warehouse_id))).fetchone()
    return warehouse_result(row, org_id, warehouse_id)


@router.get("/organizations/{org_id}/warehouses/{warehouse_id}")
async def warehouse(org_id: UUID, warehouse_id: UUID, request: Request,
                    actor: Principal = Depends(require(Action.WAREHOUSE_READ))):
    async with request.app.state.db.connection() as db:
        return await warehouse_access(db, actor, org_id, warehouse_id)


@router.patch("/organizations/{org_id}/warehouses/{warehouse_id}")
async def change_warehouse(org_id: UUID, warehouse_id: UUID, body: WarehouseStatus,
                           request: Request, actor: Principal = Depends(require(Action.WAREHOUSE_STATUS))):
    async with request.app.state.db.connection() as db:
        row = await (await db.execute(
            f"UPDATE fulfillment.warehouses w SET status=%s WHERE {WAREHOUSE_SCOPE} RETURNING {WAREHOUSE_FIELDS}",
            (body.status, *scope_params(actor, org_id, warehouse_id)))).fetchone()
    return warehouse_result(row, org_id, warehouse_id)
