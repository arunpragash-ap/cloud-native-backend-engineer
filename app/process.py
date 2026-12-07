from functools import partial
from contextlib import suppress
import argparse
import asyncio
import os
import logging
import signal
import time
from uuid import UUID

import aio_pika
from opentelemetry.trace import SpanKind, Status, StatusCode

from app.common import QUEUE, database_check, log, pool
from app import events, failed_jobs, payment, refunds, reservation, scheduling, shipping, telemetry
from app.health import ProcessHealth


async def run(role):
    os.environ["PROCESS_ROLE"] = role
    telemetry.configure_tracing(role)
    for logger in ("aio_pika.tools", "aio_pika.robust_connection", "aiormq.connection"):
        logging.getLogger(logger).addFilter(telemetry.BrokerTransportFilter())
    health = ProcessHealth(role)
    server = health.serve()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    db = pool()
    await db.open()
    broker = None
    publisher = None
    sample_at = 0

    workers = set()
    subscriptions = []
    slots = asyncio.Semaphore(max(1, int(os.environ.get("WORKER_CONCURRENCY", "4"))))
    prefetch = max(1, int(os.environ.get("WORKER_PREFETCH_PER_QUEUE", "1")))

    async def consume(channel, message):
        async def handle():
            message_id = UUID(message.message_id)
            async with db.connection() as conn:
                await conn.execute("""INSERT INTO fulfillment.worker_receipts
                    (message_id, correlation_id) VALUES (%s,%s) ON CONFLICT DO NOTHING""",
                                   (message_id, message.headers["x-correlation-id"]))
            log("foundation_delivery", message_id=str(message_id))

        value = message.headers.get("x-correlation-id")
        try:
            UUID(str(message.message_id))
            if not isinstance(value, str) or not value or len(value) > 128 or "\x00" in value:
                raise ValueError("invalid correlation header")
        except ValueError:
            log("malformed_delivery", level="warning",
                correlation_id=str(value)[:128] if value is not None else None)
        return await events.delivery_attempt(channel, message, QUEUE, "malformed_delivery", handle)

    async def tracked(queue_name, handler, message):
        task = asyncio.current_task()
        workers.add(task)
        try:
            async with slots:
                if stop.is_set():
                    # Closing the channel returns untouched deliveries to the broker.
                    return
                started = time.monotonic()
                health.inflight[task] = started
                outcome = "error"
                carrier = {key: value for key, value in message.headers.items()
                           if key == "traceparent" and isinstance(value, str)}
                with telemetry.span(f"process {queue_name}", SpanKind.CONSUMER, carrier, {
                    "messaging.system": "rabbitmq", "messaging.operation.name": "process",
                    "messaging.destination.name": queue_name,
                }) as span:
                    try:
                        outcome = await handler(message) or "processed"
                    finally:
                        if outcome in {"error", "retry", "dead_letter", "handoff_error"}:
                            span.set_status(Status(StatusCode.ERROR))
                        telemetry.JOBS.labels(queue_name, outcome).observe(time.monotonic()-started)
        finally:
            health.inflight.pop(task, None)
            workers.discard(task)

    try:
        while not stop.is_set():
            try:
                async with asyncio.timeout(3):
                    await database_check(db)
                database_ok = True
            except Exception:
                database_ok = False
            if role != "scheduler" and broker is None:
                try:
                    broker = await aio_pika.connect_robust(os.environ["BROKER_URL"], timeout=2)
                    channel = await broker.channel(on_return_raises=True)
                    await events.topology(channel)
                    if role == "publisher":
                        publisher = asyncio.create_task(events.publisher_loop(db, channel))
                    if role == "worker":
                        await channel.set_qos(prefetch_count=prefetch)
                        await channel.declare_queue(QUEUE, durable=True)
                        handlers = {
                            QUEUE: partial(consume, channel),
                            events.AUDIT: partial(events.audit_delivery, db, channel),
                            reservation.CONSUMER: partial(reservation.delivery, db, channel),
                            payment.QUEUE: partial(payment.delivery, db, channel),
                            refunds.QUEUE: partial(refunds.delivery, db, channel),
                            events.MAINTENANCE: partial(scheduling.maintain, db, channel),
                            events.DLQ: partial(failed_jobs.delivery, db, channel),
                        }
                        for name in (shipping.FULFILLMENT, shipping.NOTIFICATION):
                            handlers[name] = partial(shipping.delivery, db, channel, queue=name)
                        for name, handler in handlers.items():
                            queue = await channel.get_queue(name)
                            tag = await queue.consume(partial(tracked, name, handler))
                            subscriptions.append((queue, tag))
                except Exception as exc:
                    log("broker_setup_failed", error=type(exc).__name__)
                    if broker:
                        await broker.close()
                    broker = None
                    subscriptions.clear()
            if role == "publisher" and database_ok and time.monotonic() >= sample_at:
                try:
                    async with asyncio.timeout(3):
                        await telemetry.sample_outbox(db)
                except Exception as exc:
                    log("outbox_metrics_sample_failed", level="warning", error=type(exc).__name__)
                sample_at = time.monotonic() + 2
            if role == "scheduler" and database_ok:
                await scheduling.tick(db)
            broker_ok = None if role == "scheduler" else bool(broker and broker.connected.is_set())
            health.update(database_ok, broker_ok)
            try:
                await asyncio.wait_for(stop.wait(), timeout=1)
            except TimeoutError:
                pass
    finally:
        if subscriptions and broker and broker.connected.is_set():
            with suppress(Exception):
                await asyncio.wait_for(asyncio.gather(*(q.cancel(t) for q, t in subscriptions)), timeout=2)
        if workers:
            _, pending = await asyncio.wait(tuple(workers), timeout=events.JOB_TIMEOUT + 4)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        if publisher:
            publisher.cancel()
            with suppress(asyncio.CancelledError):
                await publisher
        if broker:
            await broker.close()
        await db.close()
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=["worker", "publisher", "scheduler"])
    asyncio.run(run(parser.parse_args().role))
