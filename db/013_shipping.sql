ALTER TABLE fulfillment.orders ADD COLUMN shipping_scenario text NOT NULL DEFAULT 'success'
    CHECK (shipping_scenario IN ('success','fail','delay','timeout','outage'));

ALTER TABLE fulfillment.reservations DROP CONSTRAINT reservations_status_check,
    ADD CONSTRAINT reservations_status_check CHECK (status IN ('active','committed','released','consumed'));

CREATE TABLE fulfillment.shipments (
    provider_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    attempt_version bigint NOT NULL,
    warehouse_id uuid NOT NULL,
    status text NOT NULL CHECK (status IN ('created','dispatched','delivered','failed')),
    next_update_at timestamptz,
    dispatched_at timestamptz,
    UNIQUE (organization_id,order_id,attempt_version,warehouse_id),
    FOREIGN KEY (organization_id,order_id,attempt_version,warehouse_id)
        REFERENCES fulfillment.allocation_legs
);
CREATE INDEX shipments_due ON fulfillment.shipments (next_update_at) WHERE next_update_at IS NOT NULL;

CREATE TABLE fulfillment.webhook_receipts (
    provider text NOT NULL CHECK (provider IN ('payment','shipping')),
    event_id uuid NOT NULL,
    organization_id uuid NOT NULL REFERENCES fulfillment.organizations,
    payload_hash bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider,event_id)
);
CREATE TABLE fulfillment.notifications (
    event_id uuid PRIMARY KEY,
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    provider_ref uuid NOT NULL REFERENCES fulfillment.shipments,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (organization_id,order_id) REFERENCES fulfillment.orders (organization_id,id)
);
