ALTER TABLE fulfillment.refund_operations
    DROP CONSTRAINT refund_operations_status_check,
    ADD CHECK (status IN ('pending','refunded','needs_attention')),
    ADD COLUMN attention_message_id uuid,
    ADD COLUMN reconcile_attempts int NOT NULL DEFAULT 0 CHECK (reconcile_attempts >= 0);

ALTER TABLE fulfillment.orders ADD COLUMN expiry_retry_after timestamptz;
GRANT UPDATE (expiry_retry_after) ON fulfillment.orders TO fulfillment_app;
ALTER TABLE fulfillment.payments ADD COLUMN completion_retry_after timestamptz;
ALTER TABLE fulfillment.shipments
    ADD COLUMN poll_retry_after timestamptz,
    ADD COLUMN failure_settled boolean NOT NULL DEFAULT false;
