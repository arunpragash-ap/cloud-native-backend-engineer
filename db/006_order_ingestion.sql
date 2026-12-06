CREATE TABLE fulfillment.orders (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id uuid NOT NULL REFERENCES fulfillment.organizations,
    channel text NOT NULL CHECK (channel IN ('storefront','marketplace')),
    external_order_id text NOT NULL,
    idempotency_key text,
    payload_hash bytea NOT NULL CHECK (octet_length(payload_hash)=32),
    delivery_region text NOT NULL,
    currency text NOT NULL CHECK (currency IN ('USD','INR','EUR')),
    total_minor bigint NOT NULL CHECK (total_minor >= 0),
    status text NOT NULL DEFAULT 'pending',
    version bigint NOT NULL DEFAULT 1 CHECK (version > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (organization_id,id),
    UNIQUE (organization_id,channel,external_order_id),
    UNIQUE (organization_id,channel,idempotency_key)
);
CREATE TABLE fulfillment.order_lines (
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    sku_id uuid NOT NULL,
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price_minor bigint NOT NULL CHECK (unit_price_minor >= 0),
    PRIMARY KEY (order_id,sku_id),
    FOREIGN KEY (organization_id,sku_id) REFERENCES fulfillment.skus,
    FOREIGN KEY (organization_id,order_id) REFERENCES fulfillment.orders (organization_id,id)
);
CREATE TABLE fulfillment.outbox (
    event_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    order_version bigint NOT NULL,
    event_type text NOT NULL,
    schema_version integer NOT NULL,
    correlation_id text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    FOREIGN KEY (organization_id,order_id) REFERENCES fulfillment.orders (organization_id,id),
    UNIQUE (order_id,order_version)
);
REVOKE UPDATE, DELETE ON fulfillment.order_lines, fulfillment.orders FROM fulfillment_app;
GRANT UPDATE (status,version) ON fulfillment.orders TO fulfillment_app;
