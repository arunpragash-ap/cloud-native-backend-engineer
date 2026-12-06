"""Inspect all live health endpoints from the Compose network."""
import json
import sys
import time
from urllib.error import HTTPError
from urllib.request import urlopen


def report(role):
    try:
        response = urlopen(f"http://{role}:9100/healthz", timeout=2)
    except HTTPError as exc:
        response = exc
    with response:
        return response.status, json.load(response)


def verify(mode):
    expected = {"healthy": (200, "heartbeat", True),
                "db-down": (503, "database_pool", False),
                "stalled": (503, "heartbeat", False)}
    status, field, value = expected[mode]
    deadline = time.monotonic() + 45
    while True:
        reports = {role: report(role) for role in ("worker", "publisher", "scheduler")}
        if all(code == status and body[field] is value for code, body in reports.values()):
            print(mode, reports)
            return
        if time.monotonic() >= deadline:
            raise AssertionError((mode, reports))
        time.sleep(0.5)


if __name__ == "__main__":
    verify(sys.argv[1])
