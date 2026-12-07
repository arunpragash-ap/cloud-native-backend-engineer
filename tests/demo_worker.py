"""Opt-in Compose worker that pauses a single correlated reservation for the demo."""
import asyncio
import os

from app import reservation
from app.common import log
from app.process import run

original_delivery = reservation.delivery
PHASE = os.getenv("DEMO_CRASH_PHASE")


async def demo_delivery(pool, channel, message):
    correlation = message.headers.get("x-correlation-id")
    if PHASE not in ("before_transition", "after_commit") or correlation != f"demo-crash-{PHASE}":
        return await original_delivery(pool, channel, message)
    if message.redelivered:
        log("demo_broker_redelivery", message_id=message.message_id, correlation_id=correlation, phase=PHASE)
        return await original_delivery(pool, channel, message)

    async def pause():
        log("demo_reservation_paused", message_id=message.message_id, correlation_id=correlation, phase=PHASE)
        await asyncio.Future()

    return await original_delivery(pool, channel, message, **{PHASE: pause})


if __name__ == "__main__":
    reservation.delivery = demo_delivery
    asyncio.run(run("worker"))
