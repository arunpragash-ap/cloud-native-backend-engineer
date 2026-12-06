ALTER TABLE fulfillment.orders
    ADD COLUMN allocation_attempt bigint CHECK (allocation_attempt > 0);
UPDATE fulfillment.orders o
SET allocation_attempt = latest.attempt
FROM (
    SELECT organization_id, order_id, max(attempt_version) AS attempt
    FROM fulfillment.allocation_legs
    GROUP BY organization_id, order_id
) latest
WHERE (o.organization_id, o.id) = (latest.organization_id, latest.order_id);
GRANT UPDATE (allocation_attempt) ON fulfillment.orders TO fulfillment_app;

UPDATE fulfillment.organizations SET max_legs=4 WHERE max_legs>4;
ALTER TABLE fulfillment.organizations DROP CONSTRAINT organizations_max_legs_check,
    ADD CONSTRAINT organizations_max_legs_check CHECK (max_legs BETWEEN 1 AND 4);
