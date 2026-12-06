ALTER TABLE fulfillment.orders ADD COLUMN failure_reason text;
GRANT UPDATE (failure_reason) ON fulfillment.orders TO fulfillment_app;

CREATE TABLE fulfillment.reservations (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id uuid NOT NULL,
    order_id uuid NOT NULL,
    warehouse_id uuid NOT NULL,
    sku_id uuid NOT NULL,
    quantity integer NOT NULL CHECK (quantity > 0),
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active','committed','released')),
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (organization_id,order_id) REFERENCES fulfillment.orders (organization_id,id),
    FOREIGN KEY (organization_id,warehouse_id,sku_id)
        REFERENCES fulfillment.inventory (organization_id,warehouse_id,sku_id)
);
CREATE UNIQUE INDEX reservations_active_line ON fulfillment.reservations
    (organization_id,order_id,warehouse_id,sku_id) WHERE status IN ('active','committed');

ALTER TABLE fulfillment.stock_movements ADD COLUMN reservation_id uuid REFERENCES fulfillment.reservations;
