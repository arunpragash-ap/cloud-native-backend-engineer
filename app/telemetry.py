"""Per-process metrics and W3C trace propagation."""
import logging
import os
from contextlib import contextmanager
from datetime import datetime, timezone

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Gauge, Histogram

PROPAGATOR = TraceContextTextMapPropagator()
TRACER = trace.get_tracer(__name__)
HTTP = Histogram("fulfillment_http_duration_seconds", "HTTP request duration", ("method", "route", "status"))
JOBS = Histogram("fulfillment_worker_job_duration_seconds", "Worker delivery duration", ("queue", "outcome"))
PUBLISH_FAILURE = Counter("fulfillment_outbox_publish_failures", "Publisher failures", ("category",))
PENDING = Gauge("fulfillment_outbox_pending", "Unpublished, unparked rows, including leased rows")
PENDING_AGE = Gauge("fulfillment_outbox_oldest_pending_seconds", "Age of oldest pending row")
PARKED = Gauge("fulfillment_outbox_parked", "Rows parked after repeated delivery failures")
PARKED_AGE = Gauge("fulfillment_outbox_oldest_parked_seconds", "Time since the oldest terminal publish failure")
BLOCKED = Gauge("fulfillment_outbox_blocked_events", "Later events waiting on parked predecessors")
REFUNDS_ATTENTION = Gauge("fulfillment_refunds_needing_attention", "Refunds held for operator attention")
FAILED_JOBS = Gauge("fulfillment_failed_jobs_stored", "Stored dead letters, including replay history")
RECENT_FAILURES = Gauge("fulfillment_failed_jobs_recent", "Live dead letters received in the past hour")
OLDEST_FAILURE = Gauge("fulfillment_failed_jobs_oldest_seconds", "Age of the oldest stored dead letter")
SCHEDULED_EXHAUSTED = Gauge("fulfillment_scheduled_redrives_exhausted", "Stuck scheduled jobs at their automatic redrive limit")
CLAIM_LAG = Histogram("fulfillment_scheduler_claim_lag_seconds", "Lag from due time at successful claim", ("job",),
                      buckets=(.1, .5, 1, 2, 5, 10, 30, 60, 120, 300, 600))


def configure_tracing(role):
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
    if endpoint and not isinstance(trace.get_tracer_provider(), TracerProvider):
        provider = TracerProvider(resource=Resource.create({"service.name": f"fulfillment-{role}"}))
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint, timeout=3)))
        trace.set_tracer_provider(provider)


@contextmanager
def span(name, kind, carrier, attributes=None):
    context = PROPAGATOR.extract(carrier)
    with TRACER.start_as_current_span(name, context=context, kind=kind, attributes=attributes,
                                      record_exception=False, set_status_on_exception=False) as current:
        try:
            yield current
        except Exception:
            current.set_status(Status(StatusCode.ERROR))
            raise


def traceparent():
    carrier = {}
    PROPAGATOR.inject(carrier)
    return carrier.get("traceparent")


def trace_id():
    ctx = trace.get_current_span().get_span_context()
    return format(ctx.trace_id, "032x") if ctx.is_valid else None


def claim_lag(job, due):
    CLAIM_LAG.labels(job).observe(max(0, (datetime.now(timezone.utc) - due).total_seconds()))


async def sample_outbox(pool):
    async with pool.connection() as db:
        row = await (await db.execute("""SELECT
            count(*) FILTER (WHERE publish_failed_at IS NULL),
            coalesce(extract(epoch FROM clock_timestamp()-min(created_at)
                FILTER (WHERE publish_failed_at IS NULL)),0),
            count(*) FILTER (WHERE publish_failed_at IS NOT NULL),
            coalesce(extract(epoch FROM clock_timestamp()-min(publish_failed_at)),0),
            count(*) FILTER (WHERE kind='event' AND publish_failed_at IS NULL AND EXISTS (
                SELECT 1 FROM fulfillment.outbox p WHERE p.kind='event' AND p.order_id=o.order_id
                    AND p.order_version<o.order_version AND p.publish_failed_at IS NOT NULL))
            FROM fulfillment.outbox o WHERE published_at IS NULL""")).fetchone()
        operators = await (await db.execute("""SELECT
            (SELECT count(*) FROM fulfillment.refund_operations WHERE status='needs_attention'),
            f.stored,f.oldest,f.recent,
            (SELECT count(*) FROM fulfillment.orders WHERE status='inventory_reserved' AND expiry_redrives=6)
            + (SELECT count(*) FROM fulfillment.payments
                WHERE status IN ('pending','unavailable') AND completion_redrives=6)
            + (SELECT count(*) FROM fulfillment.shipments s JOIN fulfillment.orders o ON o.id=s.order_id
                WHERE s.poll_redrives=6 AND s.status IN ('created','dispatched')
                    AND o.status IN ('processing','shipped') AND o.allocation_attempt=s.attempt_version)
            FROM (SELECT count(*) AS stored,coalesce(extract(epoch FROM clock_timestamp()-min(failed_at)),0) AS oldest,
                    count(*) FILTER (WHERE NOT is_demo_fixture AND failed_at>=now()-interval '1 hour') AS recent
                  FROM fulfillment.failed_jobs) f""")).fetchone()
    for metric, value in zip((PENDING, PENDING_AGE, PARKED, PARKED_AGE, BLOCKED), row, strict=True):
        metric.set(value)
    for metric, value in zip((REFUNDS_ATTENTION, FAILED_JOBS, OLDEST_FAILURE, RECENT_FAILURES, SCHEDULED_EXHAUSTED), operators, strict=True):
        metric.set(value)


class BrokerTransportFilter(logging.Filter):
    def filter(self, record):
        # Keep one warning for the callback transport error. Preserve unexpected exceptions.
        if record.exc_info and isinstance(record.exc_info[1], (OSError, TimeoutError)):
            from app.common import log
            log("broker_callback_transport_failure", level="warning", error=type(record.exc_info[1]).__name__)
            return False
        return True
