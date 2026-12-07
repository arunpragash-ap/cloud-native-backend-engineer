"""Exercise the live API against explicitly seeded Compose services."""
import asyncio
import os
import time
import unittest

import httpx
import jwt
import psycopg

from app.seed import fixture
from app.signing import KeyRing
from app.auth import Action, PERMISSIONS, Principal, require
from fastapi import HTTPException


class TenantAccessTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.http = httpx.Client(base_url="http://api:8000", timeout=10)
        cls.addClassCleanup(cls.http.close)
        cls.headers = {}
        for name in ("super", "admin", "manager"):
            r = cls.http.post("/auth/login", json={"username": name, "password": "local-interview-only"})
            r.raise_for_status()
            cls.headers[name] = {"Authorization": "Bearer " + r.json()["access_token"]}
        cls.headers["client"] = {"X-API-Key": "local-demo-north-key"}

    def test_authentication(self):
        for name, role in (("super", "super_admin"), ("admin", "organization_admin"),
                           ("manager", "warehouse_manager"), ("client", "api_client")):
            self.assertEqual(self.http.get("/auth/me", headers=self.headers[name]).json()["role"], role)
        for headers in ({}, {"X-API-Key": "invalid"}, {"Authorization": "Bearer forged"},
                        {**self.headers["client"], **self.headers["super"]}):
            self.assertEqual(self.http.get("/auth/me", headers=headers).status_code, 401)
        self.assertEqual(self.http.post("/auth/login", json={"username": "super", "password": "bad"}).status_code, 401)

    def test_expired_and_wrong_audience(self):
        ring = KeyRing.load()
        claims = {"iss": "fulfillment-api", "aud": "fulfillment", "sub": str(fixture("super")),
                  "iat": int(time.time()) - 60, "exp": int(time.time()) - 1}
        for overrides in ({}, {"exp": int(time.time()) + 60, "aud": "other"},
                          {"exp": int(time.time()) + 60, "sub": str(fixture("retired"))}):
            token = ring.encode({**claims, **overrides})
            self.assertEqual(self.http.get("/auth/me", headers={"Authorization": "Bearer " + token}).status_code, 401)

    def test_tenant_and_assignment_boundaries(self):
        north = "/organizations/" + str(fixture("north"))
        south = "/organizations/" + str(fixture("south"))
        assigned = north + "/warehouses/" + str(fixture("north-a"))
        unassigned = north + "/warehouses/" + str(fixture("north-b"))
        swapped = north + "/warehouses/" + str(fixture("south-a"))
        for name in ("admin", "manager", "client"):
            headers = self.headers[name]
            self.assertEqual(self.http.get(north, headers=headers).status_code, 200)
            self.assertEqual(self.http.get(south, headers=headers).status_code, 404)
            self.assertEqual(self.http.get(swapped, headers=headers).status_code, 404)
        self.assertEqual(self.http.get(south, headers=self.headers["super"]).status_code, 200)
        self.assertEqual(self.http.get(unassigned, headers=self.headers["manager"]).status_code, 404)
        for name, path, status in (("client", assigned, 403), ("manager", unassigned, 404),
                                   ("admin", swapped, 404),
                                   ("manager", south + "/warehouses/" + str(fixture("south-a")), 404),
                                   ("super", south + "/warehouses/" + str(fixture("south-a")), 200), ("manager", assigned, 200),
                                   ("admin", unassigned, 200)):
            with self.subTest(name=name, path=path):
                if status == 200:
                    original = self.http.get(path, headers=self.headers[name]).json()["status"]
                    self.addCleanup(self.http.patch, path, headers=self.headers[name], json={"status": original})
                r = self.http.patch(path, headers=self.headers[name], json={"status": "offline"})
                self.assertEqual(r.status_code, status)
                if status == 200:
                    self.assertEqual(self.http.get(path, headers=self.headers[name]).json()["status"], "offline")



    def test_runtime_privileges(self):
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            self.assertIsNone(db.execute("SELECT to_regclass('fulfillment.jwt_signer')").fetchone()[0])
            for table in ("fulfillment.organizations", "fulfillment.warehouses"):
                self.assertFalse(db.execute("SELECT has_table_privilege(%s,'DELETE')", (table,)).fetchone()[0])

    def test_input_validation_and_unsigned_token(self):
        response = self.http.post("/auth/login", json={"username": "super", "password": "bad", "role": "super_admin"})
        self.assertEqual(response.status_code, 422)
        path = f"/organizations/{fixture('north')}/warehouses/{fixture('north-a')}"
        self.assertEqual(self.http.patch(path, headers=self.headers["super"],
                                         json={"status": "active", "extra": True}).status_code, 422)
        token = jwt.encode({"sub": str(fixture("super"))}, "", algorithm="none",
                           headers={"kid": KeyRing.load().active})
        self.assertEqual(self.http.get("/auth/me", headers={"Authorization": "Bearer " + token}).status_code, 401)

    def test_matrix(self):
        # An explicit expectation for each action makes additions require a test decision.
        everyone = {"super_admin", "organization_admin", "warehouse_manager", "api_client"}
        expected = {Action.JOB_OPERATE: {"super_admin"},
                    Action.JOB_REPLAY: {"super_admin", "organization_admin"},
                    Action.ORDER_SUBMIT: everyone - {"warehouse_manager"},
                    Action.ORDER_READ: everyone - {"warehouse_manager"}, Action.SELF_READ: everyone, Action.ORGANIZATION_READ: everyone,
                    Action.INVENTORY_READ: everyone, Action.INVENTORY_ADJUST: everyone - {"api_client"},
                    Action.ORDER_CANCEL: {"super_admin", "organization_admin"}, Action.SHIPMENT_DISPATCH: everyone - {"api_client"}, Action.ALLOCATION_MANAGE: {"super_admin", "organization_admin"}, Action.CATALOG_MANAGE: {"super_admin", "organization_admin"}, Action.WAREHOUSE_READ: everyone, Action.WAREHOUSE_STATUS: everyone - {"api_client"}}
        self.assertEqual(set(Action), set(expected))
        self.assertEqual(set(PERMISSIONS), everyone)
        for role in everyone:
            actor = Principal(fixture("matrix"), fixture("north"), role)
            for action in Action:
                with self.subTest(role=role, action=action):
                    if role in expected[action]:
                        self.assertIs(asyncio.run(require(action)(actor)), actor)
                    else:
                        with self.assertRaises(HTTPException) as denied:
                            asyncio.run(require(action)(actor))
                        self.assertEqual(denied.exception.status_code, 403)

    def test_rotation(self):
        import base64
        import secrets
        keys = {kid: base64.b64encode(secrets.token_bytes(32)).decode() for kid in ("old", "new")}
        claims = dict(sub=str(fixture("admin")), aud="fulfillment", iss="fulfillment-api",
                      iat=int(time.time()), exp=int(time.time()) + 900)
        before = KeyRing({"active": "old", "keys": keys})
        after = KeyRing({"active": "new", "keys": keys})
        retired = KeyRing({"active": "new", "keys": {"new": keys["new"]}})
        old, new = before.encode(claims), after.encode(claims)
        self.assertEqual(after.decode(old), claims)
        self.assertEqual(before.decode(new), claims)
        self.assertEqual(retired.decode(new), claims)
        with self.assertRaises(jwt.InvalidTokenError):
            retired.decode(old)

    def test_username_limit(self):
        from uuid import uuid4
        username = str(uuid4())
        for _ in range(15):
            self.assertEqual(self.http.post("/auth/login", json={"username": username, "password": "bad"}).status_code, 401)
        self.assertEqual(self.http.post("/auth/login", json={"username": username, "password": "bad"}).status_code, 429)
