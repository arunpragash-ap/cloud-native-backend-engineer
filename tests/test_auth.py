"""Exercise the live API against explicitly seeded Compose services."""
import os
import time
import unittest

import httpx
import jwt
import psycopg

from app.seed import fixture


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
        with psycopg.connect(os.environ["DATABASE_URL"]) as db:
            secret = bytes(db.execute("SELECT secret FROM fulfillment.jwt_signer").fetchone()[0])
        claims = {"iss": "fulfillment-api", "aud": "fulfillment", "sub": str(fixture("super")),
                  "iat": int(time.time()) - 60, "exp": int(time.time()) - 1}
        for overrides in ({}, {"exp": int(time.time()) + 60, "aud": "other"}):
            token = jwt.encode({**claims, **overrides}, secret, algorithm="HS256")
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
                                   ("admin", swapped, 404), ("manager", assigned, 200),
                                   ("admin", unassigned, 200)):
            with self.subTest(name=name, path=path):
                r = self.http.patch(path, headers=self.headers[name], json={"status": "offline"})
                self.assertEqual(r.status_code, status)
                if status == 200:
                    self.assertEqual(self.http.get(path, headers=self.headers[name]).json()["status"], "offline")
                    self.http.patch(path, headers=self.headers[name], json={"status": "active"}).raise_for_status()
