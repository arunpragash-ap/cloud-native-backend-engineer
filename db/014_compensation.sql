ALTER TABLE fulfillment.shipments DROP CONSTRAINT shipments_status_check,
    ADD CONSTRAINT shipments_status_check CHECK (status IN ('created','dispatched','delivered','failed','cancelled'));

ALTER TABLE fulfillment.orders ADD COLUMN confirmed_payment_ref uuid REFERENCES fulfillment.payments;
UPDATE fulfillment.orders o SET confirmed_payment_ref=p.provider_ref
FROM fulfillment.payments p
WHERE p.order_id=o.id AND p.organization_id=o.organization_id AND p.attempt_version=o.allocation_attempt
    AND p.status='captured' AND o.status IN ('payment_confirmed','processing','shipped','delivered','partially_fulfilled');
GRANT UPDATE (confirmed_payment_ref) ON fulfillment.orders TO fulfillment_app;

CREATE TABLE fulfillment.refund_operations (
    provider_ref uuid PRIMARY KEY REFERENCES fulfillment.payments,
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    reason text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending','refunded')),
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (organization_id,order_id) REFERENCES fulfillment.orders (organization_id,id)
);
INSERT INTO fulfillment.refund_operations (provider_ref,organization_id,order_id,amount_minor,reason,status)
SELECT p.provider_ref,p.organization_id,p.order_id,r.amount_minor,'late_capture','refunded'
FROM fulfillment.payment_refunds r JOIN fulfillment.payments p USING (provider_ref);

CREATE TABLE fulfillment.label_voids (
    provider_ref uuid PRIMARY KEY REFERENCES fulfillment.shipments,
    voided_at timestamptz NOT NULL DEFAULT now()
);

-- Record historical refunds in order history without calling the provider again.
WITH counts AS (
    SELECT organization_id,order_id,count(*) AS refunds
    FROM fulfillment.refund_operations GROUP BY organization_id,order_id
), affected AS (
    UPDATE fulfillment.orders o SET version=o.version+c.refunds
    FROM counts c WHERE (o.organization_id,o.id)=(c.organization_id,c.order_id)
    RETURNING o.organization_id,o.id,o.version-c.refunds AS prior_version
)
INSERT INTO fulfillment.outbox
    (kind,exchange_name,routing_key,organization_id,order_id,order_version,event_type,schema_version,correlation_id,payload)
SELECT 'event','fulfillment.events','payment.refunded',a.organization_id,a.id,
       a.prior_version+row_number() OVER (PARTITION BY a.id ORDER BY r.provider_ref),
       'PaymentRefunded',1,'refund-backfill',
       jsonb_build_object('provider_ref',r.provider_ref,'amount_minor',r.amount_minor)
FROM affected a JOIN fulfillment.refund_operations r
  ON (r.organization_id,r.order_id)=(a.organization_id,a.id);

-- Recover terminal leg updates recorded before this compensation worker existed.
INSERT INTO fulfillment.outbox
    (kind,exchange_name,routing_key,organization_id,order_id,event_type,business_key,
     schema_version,correlation_id,payload)
SELECT 'command','','fulfillment',o.organization_id,o.id,'SettleLegacyShipmentFailure',
       o.id::text || ':' || o.allocation_attempt::text,1,'shipment-failure-backfill',
       jsonb_build_object('attempt_version',o.allocation_attempt)
FROM fulfillment.orders o
WHERE o.status IN ('processing','shipped') AND EXISTS (
    SELECT 1 FROM fulfillment.shipments s
    WHERE (s.organization_id,s.order_id,s.attempt_version)=(o.organization_id,o.id,o.allocation_attempt)
      AND s.status='failed'
);
