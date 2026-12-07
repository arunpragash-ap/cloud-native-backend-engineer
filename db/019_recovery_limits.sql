ALTER TABLE fulfillment.orders ADD COLUMN expiry_redrives smallint NOT NULL DEFAULT 0
    CHECK (expiry_redrives BETWEEN 0 AND 6);
GRANT UPDATE (expiry_redrives) ON fulfillment.orders TO fulfillment_app;

ALTER TABLE fulfillment.payments ADD COLUMN completion_redrives smallint NOT NULL DEFAULT 0
    CHECK (completion_redrives BETWEEN 0 AND 6);
ALTER TABLE fulfillment.shipments ADD COLUMN poll_redrives smallint NOT NULL DEFAULT 0
    CHECK (poll_redrives BETWEEN 0 AND 6);

CREATE INDEX outbox_pending_commands_by_order ON fulfillment.outbox (order_id,event_type)
    WHERE kind='command' AND published_at IS NULL AND publish_failed_at IS NULL;
CREATE INDEX outbox_parked_events_by_order ON fulfillment.outbox (order_id,order_version)
    WHERE kind='event' AND publish_failed_at IS NOT NULL;
ALTER TABLE fulfillment.event_receipts ADD COLUMN received_at timestamptz;
ALTER TABLE fulfillment.event_receipts ALTER COLUMN received_at SET DEFAULT clock_timestamp();
CREATE INDEX refund_operations_attention ON fulfillment.refund_operations (provider_ref)
    WHERE status='needs_attention';
