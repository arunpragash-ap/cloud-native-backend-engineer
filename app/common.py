import json
import os
import socket
from datetime import datetime, timezone
from contextvars import ContextVar
from uuid import uuid4

import aio_pika
from psycopg_pool import AsyncConnectionPool

from app.telemetry import trace_id

correlation_id = ContextVar("correlation_id", default=None)
QUEUE = "foundation.check"


def log(event, level="info", **fields):
    print(json.dumps({"timestamp": datetime.now(timezone.utc).isoformat(),
                      "level": level, "role": os.getenv("PROCESS_ROLE", "api"),
                      "replica": socket.gethostname(), "event": event, "correlation_id": correlation_id.get(),
                      "trace_id": trace_id(), **fields}), flush=True)


def pool():
    return AsyncConnectionPool(os.environ["DATABASE_URL"], open=False, min_size=0,
                               max_size=4, timeout=2, kwargs={"connect_timeout": 2, "keepalives_idle": 15,
                                            "keepalives_interval": 5, "keepalives_count": 3,
                                            "options": "-c idle_in_transaction_session_timeout=15000"})


async def database_check(db):
    async with db.connection() as conn:
        await conn.execute("SELECT 1")


async def publish_check(channel):
    message_id = str(uuid4())
    message = aio_pika.Message(b"{}", message_id=message_id,
                               headers={"x-correlation-id": correlation_id.get()},
                               delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
    await channel.declare_queue(QUEUE, durable=True)
    await channel.default_exchange.publish(message, routing_key=QUEUE, mandatory=True, timeout=3)
    return message_id
