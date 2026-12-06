ALTER TABLE fulfillment.outbox
    DROP CONSTRAINT outbox_order_id_order_version_key,
    ALTER COLUMN organization_id DROP NOT NULL,
    ALTER COLUMN order_id DROP NOT NULL,
    ALTER COLUMN order_version DROP NOT NULL,
    ADD COLUMN kind text,
    ADD COLUMN exchange_name text,
    ADD COLUMN routing_key text,
    ADD COLUMN business_key text,
    ADD COLUMN traceparent text,
    ADD COLUMN lease_token uuid,
    ADD COLUMN lease_until timestamptz;
UPDATE fulfillment.outbox SET kind='event', exchange_name='fulfillment.events', routing_key='order.created'
WHERE event_type='OrderCreated';
ALTER TABLE fulfillment.outbox
    ALTER COLUMN kind SET NOT NULL,
    ALTER COLUMN exchange_name SET NOT NULL,
    ALTER COLUMN routing_key SET NOT NULL,
    ADD FOREIGN KEY (organization_id) REFERENCES fulfillment.organizations,
    ADD CHECK (length(routing_key)>0),
    ADD CHECK ((lease_until IS NULL)=(lease_token IS NULL)),
    ADD CHECK (
      (kind='event' AND organization_id IS NOT NULL AND order_id IS NOT NULL AND order_version IS NOT NULL
       AND order_version>0 AND exchange_name='fulfillment.events' AND business_key IS NULL)
      OR (kind='command' AND exchange_name='' AND order_version IS NULL AND business_key IS NOT NULL
          AND length(business_key)>0 AND (organization_id IS NOT NULL OR
              (order_id IS NULL AND event_type IN ('OutboxRetention','ReconciliationSweep'))))
    );
CREATE UNIQUE INDEX outbox_event_version ON fulfillment.outbox(order_id,order_version) WHERE kind='event';
CREATE UNIQUE INDEX outbox_command_key ON fulfillment.outbox(organization_id,event_type,business_key)
    NULLS NOT DISTINCT WHERE kind='command';
CREATE INDEX outbox_pending ON fulfillment.outbox(created_at,event_id) WHERE published_at IS NULL;
CREATE TABLE fulfillment.event_receipts (
    consumer text NOT NULL,
    event_id uuid NOT NULL,
    order_id uuid NOT NULL REFERENCES fulfillment.orders,
    order_version bigint NOT NULL,
    event_type text NOT NULL,
    canonical_payload jsonb NOT NULL,
    PRIMARY KEY (consumer,event_id),
    UNIQUE (consumer,order_id,order_version)
);
