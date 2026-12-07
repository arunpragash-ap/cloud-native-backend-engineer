"""Verify the collector received linked server, producer and consumer spans."""
import re
import sys

TRACE_ID = "aabbccddeeff00112233445566778899"


def verify(logs):
    blocks = re.split(r"Span #[0-9]+", logs)
    by_name = {}
    for block in blocks:
        if not re.search(r"Trace ID\s*:\s*" + TRACE_ID, block):
            continue
        name = re.search(r"Name\s*:\s*(.+)", block)
        span = re.search(r"^[ \t]*(?:Span )?ID[ \t]*:[ \t]*(\w+)", block, re.MULTILINE)
        parent = re.search(r"Parent ID\s*:\s*(\w+)", block)
        if name and span and parent:
            by_name.setdefault(name[1], []).append((span[1], parent[1]))
    requests = by_name.get("POST /organizations/{org_id}/orders", [])
    assert requests, by_name
    request = requests[0][0]
    producers = {span for span, parent in by_name.get("outbox publish", []) if parent == request}
    assert producers and any(parent in producers for _, parent in by_name.get("process reservation", [])), by_name
    print("Collector received linked API, outbox publisher and reservation worker spans.")


if __name__ == "__main__":
    verify(sys.stdin.read())
