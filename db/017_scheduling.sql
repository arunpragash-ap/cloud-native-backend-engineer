ALTER TABLE fulfillment.orders
    ADD COLUMN expiry_queued_attempt bigint,
    ADD COLUMN reconcile_after timestamptz NOT NULL DEFAULT now();
GRANT UPDATE (expiry_queued_attempt,reconcile_after) ON fulfillment.orders TO fulfillment_app;
CREATE INDEX orders_reconciliation_due ON fulfillment.orders (reconcile_after,id)
    WHERE status IN ('processing','shipped');
CREATE INDEX reservations_due_by_order ON fulfillment.reservations (order_id,attempt_version,expires_at)
    WHERE status='active';

ALTER TABLE fulfillment.shipments ADD COLUMN created_at timestamptz NOT NULL DEFAULT now();

ALTER TABLE fulfillment.payments ADD COLUMN completion_enqueued boolean NOT NULL DEFAULT false;
ALTER TABLE fulfillment.refund_operations
    ADD COLUMN reconcile_after timestamptz NOT NULL DEFAULT (now() + interval '2 minutes');
CREATE INDEX refunds_reconciliation_due ON fulfillment.refund_operations (reconcile_after,provider_ref)
    WHERE status='pending';

CREATE TABLE fulfillment.scheduled_jobs (
    job_type text PRIMARY KEY CHECK (job_type IN ('OutboxRetention','ReconciliationSweep')),
    next_run_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO fulfillment.scheduled_jobs (job_type) VALUES ('OutboxRetention'),('ReconciliationSweep');

CREATE TABLE fulfillment.maintenance_receipts (
    message_id uuid PRIMARY KEY,
    job_type text NOT NULL REFERENCES fulfillment.scheduled_jobs,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE fulfillment.inventory_reconciliation_findings (
    sweep_id uuid NOT NULL REFERENCES fulfillment.maintenance_receipts,
    organization_id uuid NOT NULL,
    warehouse_id uuid NOT NULL,
    sku_id uuid NOT NULL,
    expected_on_hand bigint NOT NULL,
    actual_on_hand integer NOT NULL,
    expected_reserved bigint NOT NULL,
    actual_reserved integer NOT NULL,
    PRIMARY KEY (sweep_id,organization_id,warehouse_id,sku_id)
);
REVOKE UPDATE, DELETE ON fulfillment.event_receipts, fulfillment.webhook_receipts,
    fulfillment.maintenance_receipts FROM fulfillment_app;
REVOKE UPDATE ON fulfillment.inventory_reconciliation_findings FROM fulfillment_app;
