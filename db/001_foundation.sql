CREATE TABLE fulfillment.worker_receipts (
    message_id uuid PRIMARY KEY,
    correlation_id text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
