"""Submit reproducible workloads through nginx and reconcile after drain."""
import argparse
import asyncio
import json
import math
import os
from collections import Counter
from time import monotonic
from uuid import uuid4

import httpx
import psycopg

from app import scheduling, telemetry
from app.common import pool
from app.seed import fixture

ORG, SITE = fixture("north"), fixture("north-a")


def p95(values):
    return round(sorted(values)[math.ceil(.95 * len(values)) - 1], 3) if values else None


async def metrics_cost(db):
    timings = {"outbox_and_operator_metrics_ms": [], "reconciliation_sweep_sql_ms": []}
    runtime = pool()
    await runtime.open()
    try:
        await telemetry.sample_outbox(runtime)
        for _ in range(20):
            start = monotonic()
            await telemetry.sample_outbox(runtime)
            timings["outbox_and_operator_metrics_ms"].append((monotonic()-start)*1000)
            start = monotonic()
            async with db.transaction(force_rollback=True):
                sweep = uuid4()
                await db.execute("""INSERT INTO fulfillment.maintenance_receipts(message_id,job_type)
                    VALUES (%s,'ReconciliationSweep')""", (sweep,))
                await scheduling.reconcile_inventory(db, sweep)
                await scheduling.reconcile_refunds(db)
                await scheduling.reconcile_orders(db)
                await scheduling.redrive_scheduled(db)
            timings["reconciliation_sweep_sql_ms"].append((monotonic()-start)*1000)
    finally:
        await runtime.close()
    return {name: p95(values) for name, values in timings.items()}


async def benchmark(args):
    run_id, sku, product = uuid4(), uuid4(), uuid4()
    prefix = f"load-{args.mode}-{run_id}"
    opening = args.orders if args.mode == "normal" else args.stock
    request_times, responses = [], Counter()
    started = monotonic()
    async with (await psycopg.AsyncConnection.connect(os.environ["DATABASE_URL"], autocommit=True) as db,
                httpx.AsyncClient(base_url=args.url, timeout=15, limits=httpx.Limits(
                    max_connections=args.concurrency, max_keepalive_connections=args.concurrency)) as client):
        async with db.transaction():
            await db.execute("INSERT INTO fulfillment.products VALUES (%s,%s,'Load fixture')", (ORG, product))
            await db.execute("INSERT INTO fulfillment.skus VALUES (%s,%s,%s,%s)", (ORG, sku, product, str(sku)))
            await db.execute("""INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand)
                VALUES (%s,%s,%s,%s)""", (ORG, SITE, sku, opening))
            await db.execute("""INSERT INTO fulfillment.stock_movements
                (organization_id,warehouse_id,sku_id,on_hand_delta,reason,on_hand_after,reserved_after)
                VALUES (%s,%s,%s,%s,'Load opening stock',%s,0)""", (ORG, SITE, sku, opening, opening))

        remaining = iter(range(args.orders))
        async def send():
            for i in remaining:
                name = f"{prefix}-{i}"
                before = monotonic()
                try:
                    response = await client.post(f"/organizations/{ORG}/orders?channel=storefront", headers={
                        "X-API-Key": "local-demo-north-key", "Idempotency-Key": name, "X-Correlation-ID": name,
                    }, json={"external_order_id": name, "delivery_region": "central", "currency": "USD",
                             "lines": [{"sku_id": str(sku), "quantity": 1, "unit_price_minor": 100}]})
                    responses[str(response.status_code)] += 1
                except httpx.RequestError as exc:
                    responses[type(exc).__name__] += 1
                finally:
                    request_times.append((monotonic()-before)*1000)
        started = monotonic()
        await asyncio.gather(*(send() for _ in range(args.concurrency)))
        submitted = monotonic()
        accepted = responses["201"]
        async with asyncio.timeout(args.drain_timeout):
            while True:
                [(found, delivered, rejected, active, unpublished)] = await (await db.execute("""WITH cohort AS (
                    SELECT id,status,failure_reason FROM fulfillment.orders WHERE organization_id=%s AND starts_with(external_order_id,%s)
                ) SELECT count(*),count(*) FILTER (WHERE status='delivered'),
                    count(*) FILTER (WHERE status='failed' AND failure_reason='insufficient_stock'),
                    count(*) FILTER (WHERE status NOT IN ('delivered','failed','cancelled','partially_fulfilled')),
                    (SELECT count(*) FROM fulfillment.outbox e JOIN cohort o ON o.id=e.order_id WHERE e.published_at IS NULL)
                FROM cohort""", (ORG, prefix))).fetchall()
                if active == 0 and unpublished == 0 and found >= accepted:
                    break
                await asyncio.sleep(.5)
        drained = monotonic()
        rows = await (await db.execute("""SELECT
            extract(epoch FROM (r.received_at-o.created_at))*1000,
            greatest(0,extract(epoch FROM (r.received_at-e.published_at))*1000),
            extract(epoch FROM (e.published_at-e.created_at))*1000
            FROM fulfillment.orders o JOIN fulfillment.event_receipts r ON r.order_id=o.id AND r.consumer='reservation'
            JOIN fulfillment.outbox e ON e.event_id=r.event_id
            WHERE o.organization_id=%s AND starts_with(o.external_order_id,%s)""", (ORG, prefix))).fetchall()
        [(stock, reserved, ledger_stock, ledger_reserved, holds, movements)] = await (await db.execute("""SELECT
            i.on_hand,i.reserved,sum(m.on_hand_delta)::bigint,sum(m.reserved_delta)::bigint,
            (SELECT count(*) FROM fulfillment.reservations WHERE sku_id=i.sku_id),
            count(*) FROM fulfillment.inventory i JOIN fulfillment.stock_movements m
                USING (organization_id,warehouse_id,sku_id)
            WHERE i.sku_id=%s GROUP BY i.organization_id,i.warehouse_id,i.sku_id""", (sku,))).fetchall()
        result = {"mode": args.mode, "orders": args.orders, "concurrency": args.concurrency,
            "opening_stock": opening, "http_statuses": dict(responses), "submitted_seconds": round(submitted-started,3),
            "request_rate_per_second": round(args.orders/(submitted-started),2), "http_p95_ms": p95(request_times),
            "reservation_p95_ms": p95([float(row[0]) for row in rows]),
            "broker_to_worker_p95_ms": p95([float(row[1]) for row in rows]),
            "outbox_to_broker_p95_ms": p95([float(row[2]) for row in rows]),
            "reservation_jobs_per_second": round(len(rows)/(drained-started),2),
            "drain_seconds_after_last_response": round(drained-submitted,3), "delivered": delivered,
            "insufficient_stock": rejected, "stored_orders": found,
            "inventory": {"on_hand":stock, "reserved":reserved, "ledger_on_hand":ledger_stock,
                          "ledger_reserved":ledger_reserved, "holds":holds, "movements":movements}}
        result["queries_p95_ms"] = await metrics_cost(db)
        print(json.dumps(result, indent=2), flush=True)
        expected = min(accepted, opening)
        assert responses["502"] == 0, f"nginx returned {responses['502']} HTTP 502 responses"
        assert accepted == args.orders and found == len(rows) == accepted and delivered == expected
        assert rejected == accepted-delivered and (stock, reserved, ledger_stock, ledger_reserved) == (
            opening-delivered, 0, opening-delivered, 0)
        assert holds == delivered and movements == 1+2*delivered


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("normal", "scarce"))
    parser.add_argument("--orders", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=24)
    parser.add_argument("--stock", type=int, default=50)
    parser.add_argument("--drain-timeout", type=int, default=420)
    parser.add_argument("--url", default="http://nginx:8080")
    args = parser.parse_args()
    if not (args.orders >= 1 and args.concurrency >= 1 and args.stock >= 1):
        parser.error("orders, concurrency and stock must be positive")
    asyncio.run(benchmark(args))
