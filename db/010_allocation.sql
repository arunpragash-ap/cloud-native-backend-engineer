ALTER TABLE fulfillment.organizations
    ADD COLUMN allow_split boolean NOT NULL DEFAULT true,
    ADD COLUMN max_legs integer NOT NULL DEFAULT 3 CHECK (max_legs BETWEEN 1 AND 10),
    ADD COLUMN region_fallback boolean NOT NULL DEFAULT false;
GRANT UPDATE (allow_split,max_legs,region_fallback) ON fulfillment.organizations TO fulfillment_app;

CREATE TABLE fulfillment.allocation_legs (
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    attempt_version bigint NOT NULL CHECK (attempt_version > 0),
    warehouse_id uuid NOT NULL,
    amount_minor bigint NOT NULL CHECK (amount_minor >= 0),
    PRIMARY KEY (organization_id,order_id,attempt_version,warehouse_id),
    FOREIGN KEY (organization_id,order_id) REFERENCES fulfillment.orders (organization_id,id),
    FOREIGN KEY (organization_id,warehouse_id) REFERENCES fulfillment.warehouses (organization_id,id)
);
INSERT INTO fulfillment.allocation_legs
    (organization_id,order_id,attempt_version,warehouse_id,amount_minor)
SELECT r.organization_id,r.order_id,1,r.warehouse_id,sum(r.quantity*l.unit_price_minor)
FROM fulfillment.reservations r JOIN fulfillment.order_lines l
  ON (l.organization_id,l.order_id,l.sku_id)=(r.organization_id,r.order_id,r.sku_id)
GROUP BY r.organization_id,r.order_id,r.warehouse_id;

ALTER TABLE fulfillment.reservations ADD COLUMN attempt_version bigint NOT NULL DEFAULT 1;
ALTER TABLE fulfillment.reservations ADD FOREIGN KEY (organization_id,order_id,attempt_version,warehouse_id)
    REFERENCES fulfillment.allocation_legs;
