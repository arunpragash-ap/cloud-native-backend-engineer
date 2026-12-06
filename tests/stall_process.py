"""CI-only entry point. SIGUSR1 blocks the asyncio thread while HTTP stays responsive."""
import asyncio
import signal
import sys
import time

from app.process import run


async def main():
    asyncio.get_running_loop().add_signal_handler(signal.SIGUSR1, time.sleep, 24)
    await run(sys.argv[1])


if __name__ == "__main__":
    asyncio.run(main())
