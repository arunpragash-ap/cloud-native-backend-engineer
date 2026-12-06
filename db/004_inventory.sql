ALTER TABLE fulfillment.warehouses
    ADD COLUMN address text,
    ADD COLUMN regions text[] NOT NULL DEFAULT '{}',
    ADD COLUMN priority integer NOT NULL DEFAULT 100 CHECK (priority >= 0);

CREATE TABLE fulfillment.products (
    organization_id uuid NOT NULL REFERENCES fulfillment.organizations,
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    name text NOT NULL,
    PRIMARY KEY (organization_id, id)
);
CREATE TABLE fulfillment.skus (
    organization_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    product_id uuid NOT NULL,
    code text NOT NULL,
    PRIMARY KEY (organization_id, id),
    UNIQUE (organization_id, code),
    FOREIGN KEY (organization_id, product_id) REFERENCES fulfillment.products
);
CREATE TABLE fulfillment.inventory (
    organization_id uuid NOT NULL,
    warehouse_id uuid NOT NULL,
    sku_id uuid NOT NULL,
    on_hand bigint NOT NULL DEFAULT 0,
    reserved bigint NOT NULL DEFAULT 0,
    available bigint GENERATED ALWAYS AS (on_hand - reserved) STORED,
    PRIMARY KEY (organization_id, warehouse_id, sku_id),
    FOREIGN KEY (organization_id, warehouse_id) REFERENCES fulfillment.warehouses (organization_id, id),
    FOREIGN KEY (organization_id, sku_id) REFERENCES fulfillment.skus,
    CHECK (on_hand >= 0 AND reserved >= 0 AND reserved <= on_hand)
);
CREATE TABLE fulfillment.stock_movements (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    organization_id uuid NOT NULL,
    warehouse_id uuid NOT NULL,
    sku_id uuid NOT NULL,
    on_hand_delta bigint NOT NULL,
    reserved_delta bigint NOT NULL DEFAULT 0,
    reason text NOT NULL,
    actor_id uuid REFERENCES fulfillment.principals,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (organization_id, warehouse_id, sku_id) REFERENCES fulfillment.inventory,
    CHECK (on_hand_delta <> 0 OR reserved_delta <> 0)
);
CREATE INDEX ON fulfillment.stock_movements (organization_id, warehouse_id, sku_id, id DESC);
REVOKE UPDATE, DELETE, TRUNCATE ON fulfillment.stock_movements FROM fulfillment_app;
