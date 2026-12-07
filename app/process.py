from functools import partial
from contextlib import suppress
import argparse
import asyncio
import os
import signal
import time
from uuid import UUID

import psycopg
from psycopg_pool import PoolTimeout

import aio_pika

from app.common import QUEUE, correlation_id, database_check, log, pool
from app import events, payment, refunds, reservation, shipping
from app.health import ProcessHealth


async def run(role):
    os.environ["PROCESS_ROLE"] = role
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
    last_retention = 0

    async def consume(message):
        value = message.headers.get("x-correlation-id")
        try:
            message_id = UUID(str(message.message_id))
            if not isinstance(value, str) or not value or len(value) > 128 or "\x00" in value:
                raise ValueError("invalid correlation header")
        except ValueError:
            log("malformed_delivery", level="warning",
                correlation_id=str(value)[:128] if value is not None else None)
            await message.reject(requeue=False)
            return

        token = correlation_id.set(value)
        health.delivery_started = time.monotonic()  # prefetch_count=1
        try:
            async with db.connection() as conn:
                await conn.execute("""INSERT INTO fulfillment.worker_receipts
                    (message_id, correlation_id) VALUES (%s,%s) ON CONFLICT DO NOTHING""",
                                   (message_id, value))
        except (psycopg.OperationalError, psycopg.InterfaceError, PoolTimeout):
            log("delivery_database_unavailable", level="warning")
            await message.reject(requeue=True)
        except Exception as exc:
            log("delivery_failed", level="error", error=type(exc).__name__)
            await message.reject(requeue=False)
        else:
            await message.ack()
            log("foundation_delivery", message_id=str(message_id))
        finally:
            health.delivery_started = None
            correlation_id.reset(token)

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
                        await channel.set_qos(prefetch_count=1)
                        queue = await channel.declare_queue(QUEUE, durable=True)
                        await queue.consume(consume)
                        audit = await channel.get_queue(events.AUDIT)
                        await audit.consume(partial(events.audit_delivery, db, channel))
                        reservations = await channel.get_queue(reservation.CONSUMER)
                        await reservations.consume(partial(reservation.delivery, db, channel))
                        payments = await channel.get_queue(payment.QUEUE)
                        await payments.consume(partial(payment.delivery, db, channel))
                        for name in (shipping.FULFILLMENT, shipping.NOTIFICATION):
                            destination = await channel.get_queue(name)
                            await destination.consume(partial(shipping.delivery, db, channel, queue=name))
                        compensation_queue = await channel.get_queue(refunds.QUEUE)
                        await compensation_queue.consume(partial(refunds.delivery, db, channel))
                        maintenance = await channel.get_queue(events.MAINTENANCE)
                        await maintenance.consume(partial(events.maintain, db, channel))
                except Exception as exc:
                    log("broker_setup_failed", error=type(exc).__name__)
                    if broker:
                        await broker.close()
                    broker = None
            if role == "scheduler" and database_ok and time.monotonic() >= last_retention:
                try:
                    await events.schedule_retention(db)
                    last_retention = time.monotonic() + 60
                except Exception as exc:
                    log("retention_schedule_failed", level="warning", error=type(exc).__name__)
            if role == "scheduler" and database_ok:
                try:
                    await payment.schedule_due(db)
                    await shipping.schedule_due(db)
                except Exception as exc:
                    log("fulfillment_schedule_failed", level="warning", error=type(exc).__name__)
            broker_ok = None if role == "scheduler" else bool(broker and broker.connected.is_set())
            health.update(database_ok, broker_ok)
            try:
                await asyncio.wait_for(stop.wait(), timeout=1)
            except TimeoutError:
                pass
    finally:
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
