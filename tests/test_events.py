import json
import os
import unittest
from uuid import uuid4

import psycopg

from app.events import append_event, canonical, command
from app.seed import fixture


class EventContracts(unittest.IsolatedAsyncioTestCase):
    async def test_commands_and_event_versioning(self):
        db = await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"])
        try:
            org = fixture("north")
            order, version = await (await db.execute("""SELECT id,version FROM fulfillment.orders
                WHERE organization_id=%s LIMIT 1 FOR UPDATE""", (org,))).fetchone()
            key = str(uuid4())
            for scope in (None, org):
                for _ in range(2):
                    await command(db, scope, None, "ReconciliationSweep", key, "maintenance", {}, "test")
            for name in ("VoidLabel", "Refund"):
                await command(db, org, order, name, key, "compensation", {}, "test")
            n, = await (await db.execute("SELECT count(*) FROM fulfillment.outbox WHERE business_key=%s",(key,))).fetchone()
            self.assertEqual(n, 4)
            current, = await (await db.execute("SELECT version FROM fulfillment.orders WHERE id=%s",(order,))).fetchone()
            self.assertEqual(current, version)
            with self.assertRaises(psycopg.errors.CheckViolation):
                # Isolate the failed SQL statement using a savepoint.
                async with db.transaction():
                    await command(db, None, None, "Refund", key, "compensation", {}, "test")
            await append_event(db, org, order, "ShipmentCreated", {"leg":"demo"}, "test")
            with self.assertRaises(psycopg.errors.UniqueViolation):
                async with db.transaction():
                    await db.execute("""UPDATE fulfillment.outbox SET order_version=1
                        WHERE order_id=%s AND order_version=%s""",(order, version+1))
        finally:
            await db.rollback()
            await db.close()

    async def test_seed_versions_have_same_contract(self):
        async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"]) as db:
            rows = await (await db.execute("""SELECT o.channel,e.schema_version,e.payload,o.id FROM fulfillment.orders o
                JOIN fulfillment.outbox e ON e.order_id=o.id WHERE o.external_order_id='demo-channel-001'
                AND e.event_type='OrderCreated'""")).fetchall()
        self.assertEqual({r[1] for r in rows}, {1,2})
        for channel,schema,payload,order in rows:
            self.assertEqual(canonical(dict(event_type="OrderCreated", schema_version=schema,
                                            payload=payload, order_id=order)),
                             {"channel":channel,"order_id":str(order)})

    async def test_seeded_failure_preserves_original_event_contract(self):
        async with await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"]) as db:
            body, schema, payload = await (await db.execute("""SELECT f.body,e.schema_version,e.payload
                FROM fulfillment.failed_jobs f JOIN fulfillment.outbox e ON e.event_id=f.message_id
                WHERE f.id=%s""",(fixture("demo-failed-audit"),))).fetchone()
        envelope = json.loads(body)
        self.assertEqual(envelope["schema_version"], schema)
        self.assertEqual(envelope["payload"], payload)
        self.assertEqual(canonical(envelope)["channel"], "storefront")


class DeliveryFailures(unittest.IsolatedAsyncioTestCase):
    async def test_handler_bug_retries_but_invalid_input_does_not(self):
        from types import SimpleNamespace
        from unittest.mock import AsyncMock, patch
        from app import events

        message = SimpleNamespace(headers={"x-correlation-id": "failure-test"},
                                  message_id=str(uuid4()), ack=AsyncMock())
        with patch("app.events.redirect", new_callable=AsyncMock) as redirect:
            await events.delivery_attempt(None, message, events.AUDIT, "invalid_event", AsyncMock(side_effect=KeyError))
            self.assertEqual(redirect.await_args.args[2], f"{events.AUDIT}.retry.{events.STEPS[0]}")
            message.headers["x-retries"] = len(events.STEPS)
            await events.delivery_attempt(None, message, events.AUDIT, "invalid_event", AsyncMock(side_effect=TypeError))
            self.assertEqual(redirect.await_args.args[2:], (events.DLQ, {**message.headers,
                "reason": "retry_exhausted", "original_queue": events.AUDIT}))

            async def malformed():
                with events.message_input():
                    raise KeyError("missing field")

            await events.delivery_attempt(None, message, events.AUDIT, "invalid_event", malformed)
            self.assertEqual(redirect.await_args.args[3]["reason"], "invalid_event")
            self.assertEqual(message.ack.await_count, 3)
