"""Run with the seeder credential against the disposable CI database."""
import httpx

from app.seed import fixture, main as seed


def verify():
    with httpx.Client(base_url="http://api:8000", timeout=10) as client:
        login = client.post("/auth/login", json={"username": "manager", "password": "local-interview-only"})
        login.raise_for_status()
        client.headers["Authorization"] = "Bearer " + login.json()["access_token"]
        path = (f"/organizations/{fixture('north')}/warehouses/{fixture('north-a')}"
                f"/inventory/{fixture('north-sku-2')}")
        adjustment = client.post(path + "/adjustments", json={"delta": 3, "reason": "Seed replay check"})
        adjustment.raise_for_status()
        try:
            def snapshot():
                result = []
                for url in (path, path + "/movements"):
                    response = client.get(url)
                    response.raise_for_status()
                    result.append(response.json())
                return result

            before = snapshot()
            seed(small=True)
            assert snapshot() == before, "Re-seeding changed adjusted inventory or its movement history"
        finally:
            client.post(path + "/adjustments", json={"delta": -3, "reason": "Restore seed check"}).raise_for_status()


if __name__ == "__main__":
    verify()
