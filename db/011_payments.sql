ALTER TABLE fulfillment.orders
    ADD COLUMN payment_scenario text NOT NULL DEFAULT 'success'
        CHECK (payment_scenario IN ('success','fail','delay','timeout','outage')),
    ADD COLUMN hold_ttl_seconds integer NOT NULL DEFAULT 900 CHECK (hold_ttl_seconds > 0);

ALTER TABLE fulfillment.reservations ADD COLUMN expires_at timestamptz;
UPDATE fulfillment.reservations r
SET expires_at = r.created_at + make_interval(secs => o.hold_ttl_seconds)
FROM fulfillment.orders o
WHERE r.order_id = o.id AND r.status='active';
ALTER TABLE fulfillment.reservations ADD CONSTRAINT active_reservation_expires
    CHECK (status <> 'active' OR expires_at IS NOT NULL);
CREATE INDEX reservations_due ON fulfillment.reservations (expires_at) WHERE status='active';

CREATE TABLE fulfillment.payments (
    provider_ref uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    attempt_version bigint NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    currency text NOT NULL,
    scenario text NOT NULL CHECK (scenario IN ('success','fail','delay','timeout','outage')),
    status text NOT NULL CHECK (status IN ('pending','unavailable','captured','declined')),
    ready_at timestamptz,
    UNIQUE (organization_id, order_id, attempt_version),
    FOREIGN KEY (organization_id,order_id) REFERENCES fulfillment.orders (organization_id,id)
);
CREATE INDEX payments_due ON fulfillment.payments (ready_at) WHERE ready_at IS NOT NULL;

CREATE TABLE fulfillment.payment_refunds (
    provider_ref uuid PRIMARY KEY REFERENCES fulfillment.payments,
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    refunded_at timestamptz NOT NULL DEFAULT now()
);
