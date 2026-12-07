"""Run client one and client two from two different Compose containers."""
import asyncio
import os
import socket
import sys
from uuid import uuid4

import httpx
from redis.asyncio import Redis


async def verify(client):
    own_ip = socket.gethostbyname(socket.gethostname())
    fake = "198.51.100.7"
    peer_key, fake_key = f"login:ip:{own_ip}", f"login:ip:{fake}"
    async with (Redis(host="redis", password=os.getenv("REDIS_PASSWORD", "local_redis")) as redis,
                httpx.AsyncClient(base_url="http://nginx:8080", timeout=15) as proxy):
        await redis.delete(peer_key, fake_key)
        async def login(url, index):
            return await proxy.post(url, headers={"X-Correlation-ID": f"ci-proxy-{client}-{index}",
                "X-Forwarded-For": fake}, json={"username": str(uuid4()), "password": "ci-demo-invalid"})

        if client == "first":
            assert (await proxy.get("/metrics")).status_code == 404
            statuses = []
            for start in range(0, 61, 4):
                responses = await asyncio.gather(*(login("/auth/login", i) for i in range(start, min(start+4, 61))))
                statuses.extend(r.status_code for r in responses)
            assert statuses.count(401) == 60 and statuses.count(429) == 1, statuses
            assert int(await redis.get(peer_key) or 0) == 61
            assert not await redis.exists(fake_key)
        else:
            assert (await login("/auth/login", 0)).status_code == 401
            assert int(await redis.get(peer_key) or 0) == 1
            addresses = {row[4][0] for row in socket.getaddrinfo("api", 8000, type=socket.SOCK_STREAM,
                                                              family=socket.AF_INET)}
            rivals = addresses - {own_ip}
            assert rivals, addresses
            assert (await login(f"http://{min(rivals)}:8000/auth/login", 1)).status_code == 401
            assert int(await redis.get(peer_key) or 0) == 2
            assert not await redis.exists(fake_key)
    print(f"Verified proxy forwarding and client-IP rate limits from the {client} replica.")


if __name__ == "__main__":
    asyncio.run(verify(sys.argv[1]))
