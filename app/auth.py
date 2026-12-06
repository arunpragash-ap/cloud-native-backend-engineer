import asyncio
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


async def signer(db):
    row = await (await db.execute("SELECT secret FROM fulfillment.jwt_signer")).fetchone()
    return bytes(row[0])


@router.post("/auth/login")
async def login(body: Login, request: Request):
    async with request.app.state.db.connection() as db:
        row = await (await db.execute(
            "SELECT id, password_hash FROM fulfillment.principals WHERE username=%s AND active",
            (body.username,))).fetchone()
        secret = await signer(db)
    try:
        await asyncio.to_thread(passwords.verify, row[1] if row else dummy_hash, body.password)
    except VerifyMismatchError:
        raise invalid()
    if not row:
        raise invalid()
    now = datetime.now(timezone.utc)
    claims = dict(sub=str(row[0]), iss=issuer, aud=audience, iat=now,
                  exp=now + timedelta(seconds=ttl_seconds))
    return {"access_token": jwt.encode(claims, secret, algorithm="HS256"),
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
                claims = jwt.decode(token.credentials, await signer(db), algorithms=["HS256"],
                                    issuer=issuer, audience=audience,
                                    options={"require": ["sub", "iat", "exp"]})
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


@router.get("/auth/me")
async def me(actor: Principal = Depends(authenticate)):
    return actor


def tenant(actor, org_id):
    if actor.role != "super_admin" and actor.organization_id != org_id:
        raise HTTPException(404, "Organization unavailable")


@router.get("/organizations/{org_id}")
async def organization(org_id: UUID, request: Request, actor: Principal = Depends(authenticate)):
    tenant(actor, org_id)
    async with request.app.state.db.connection() as db:
        row = await (await db.execute("SELECT name FROM fulfillment.organizations WHERE id=%s",
                                      (org_id,))).fetchone()
    if not row:
        raise HTTPException(404, "Organization unavailable")
    return {"id": org_id, "name": row[0]}


async def warehouse_access(db, actor, org_id, warehouse_id, *, change_status=False):
    tenant(actor, org_id)
    if change_status and actor.role not in ("super_admin", "organization_admin", "warehouse_manager"):
        raise HTTPException(403, "Warehouse status permission required")
    row = await (await db.execute("""
        SELECT w.name,w.status FROM fulfillment.warehouses w
        WHERE w.organization_id=%s AND w.id=%s AND (%s OR EXISTS (
          SELECT 1 FROM fulfillment.warehouse_assignments a
          WHERE a.warehouse_id=w.id AND a.principal_id=%s))
        """, (org_id, warehouse_id, actor.role != "warehouse_manager", actor.id))).fetchone()
    if not row:
        raise HTTPException(404, "Warehouse unavailable")
    return {"id": warehouse_id, "organization_id": org_id, "name": row[0], "status": row[1]}


@router.get("/organizations/{org_id}/warehouses/{warehouse_id}")
async def warehouse(org_id: UUID, warehouse_id: UUID, request: Request,
                    actor: Principal = Depends(authenticate)):
    async with request.app.state.db.connection() as db:
        return await warehouse_access(db, actor, org_id, warehouse_id)


@router.patch("/organizations/{org_id}/warehouses/{warehouse_id}")
async def change_warehouse(org_id: UUID, warehouse_id: UUID, body: WarehouseStatus,
                           request: Request, actor: Principal = Depends(authenticate)):
    async with request.app.state.db.connection() as db:
        result = await warehouse_access(db, actor, org_id, warehouse_id, change_status=True)
        await db.execute("UPDATE fulfillment.warehouses SET status=%s WHERE organization_id=%s AND id=%s",
                         (body.status, org_id, warehouse_id))
    return {**result, "status": body.status}
