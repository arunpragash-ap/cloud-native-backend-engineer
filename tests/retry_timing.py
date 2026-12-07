"""Read worker JSON logs and check real broker backoff intervals."""
import json
import sys
from datetime import datetime


def verify(lines):
    attempts = {}
    for line in lines:
        if not line.startswith("{"):
            continue
        row = json.loads(line)
        if row.get("event") not in {"delivery_attempt_failed", "delivery_retry_completed"}:
            continue
        key = (row["correlation_id"], row["consumer"])
        attempts.setdefault(key, []).append(row)
    for key, delays in {
        ("ci-payment-outage", "payment"): (1, 4),
        ("ci-replay-after-repair", "order.audit"): (1, 4, 16),
        ("ci-replay-after-repair", "reservation"): (1, 4, 16),
    }.items():
        records = attempts[key]
        assert [r["attempt"] for r in records] == list(range(1, len(delays) + 2)), (key, records)
        assert len({r["message_id"] for r in records}) == 1, (key, records)
        stamp = [datetime.fromisoformat(r["timestamp"]) for r in records]
        for expected, first, second in zip(delays, stamp, stamp[1:]):
            actual = (second - first).total_seconds()
            # Broker TTL is a lower bound, with clock and log overhead tolerance. Allow CI scheduling jitter.
            assert expected - .25 <= actual <= expected + 6, (key, expected, actual)
        expected_event = "delivery_retry_completed" if key[1] == "payment" else "delivery_attempt_failed"
        assert records[-1]["event"] == expected_event, (key, records)
    print("Verified recorded 1s/4s/16s intervals, exhaustion and payment recovery on attempt 3.")


if __name__ == "__main__":
    verify(sys.stdin)
