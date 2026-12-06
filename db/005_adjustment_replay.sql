ALTER TABLE fulfillment.stock_movements
    ADD COLUMN idempotency_key text,
    ADD COLUMN on_hand_after bigint,
    ADD COLUMN reserved_after bigint,
    ADD COLUMN correlation_id text,
    ADD UNIQUE (organization_id, idempotency_key),
    ADD CHECK (idempotency_key IS NULL OR
               (on_hand_after IS NOT NULL AND reserved_after IS NOT NULL));

UPDATE fulfillment.warehouses w
SET regions = ARRAY(SELECT DISTINCT lower(trim(region))
                    FROM unnest(w.regions) AS region ORDER BY 1);
