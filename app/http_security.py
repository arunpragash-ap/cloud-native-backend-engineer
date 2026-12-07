"""Bound request bodies before parsing and apply the browser response policy."""
import os
import re
from time import monotonic
from uuid import uuid4

from opentelemetry.trace import SpanKind, Status, StatusCode
from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse

from app import telemetry
from app.common import correlation_id, log

SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=()",
    "Cache-Control": "no-store",
}


class HttpSecurity:
    def __init__(self, app):
        self.app = app
        self.max_body = int(os.getenv("MAX_REQUEST_BYTES", "65536"))
        if self.max_body <= 0:
            raise ValueError("MAX_REQUEST_BYTES must be positive")

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)
        supplied = headers.get("x-correlation-id", "")
        value = supplied if re.fullmatch(r"[A-Za-z0-9._-]{1,128}", supplied) else str(uuid4())
        token = correlation_id.set(value)
        status = 500
        started = monotonic()
        method = scope["method"]

        async def send_headers(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                response_headers = MutableHeaders(scope=message)
                response_headers.update(SECURITY_HEADERS)
                response_headers["X-Correlation-ID"] = value
            await send(message)

        with telemetry.span("HTTP request", SpanKind.SERVER, headers) as span:
            try:
                length = headers.get("content-length")
                if length and (not length.isdecimal() or len(length) > 12 or int(length) > self.max_body):
                    await JSONResponse({"detail": "Request body too large"}, status_code=413)(scope, receive, send_headers)
                    return
                body = bytearray()
                while True:
                    chunk = await receive()
                    if chunk["type"] == "http.disconnect":
                        status = 499
                        return
                    data = chunk.get("body", b"")
                    if len(body) + len(data) > self.max_body:
                        await JSONResponse({"detail": "Request body too large"}, status_code=413)(scope, receive, send_headers)
                        return
                    body.extend(data)
                    if not chunk.get("more_body"):
                        break
                consumed = False

                async def bounded_receive():
                    nonlocal consumed
                    if consumed:
                        return await receive()
                    consumed = True
                    return {"type": "http.request", "body": bytes(body), "more_body": False}

                await self.app(scope, bounded_receive, send_headers)
            finally:
                route = getattr(scope.get("route"), "path", "unmatched")
                label_method = method if method in {"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"} else "OTHER"
                span.update_name(f"{label_method} {route}")
                span.set_attributes({"http.request.method": label_method, "http.route": route,
                                     "http.response.status_code": status})
                if status >= 500:
                    span.set_status(Status(StatusCode.ERROR))
                if route not in {"/metrics", "/healthz", "/readyz"}:
                    telemetry.HTTP.labels(label_method, route, str(status)).observe(monotonic() - started)
                    log("http_request", path=route, status=status)
                correlation_id.reset(token)
