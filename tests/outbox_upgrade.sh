#!/bin/sh
# Use the Compose test database owner to create an isolated pre-008 database.
set -eu
name=outbox_upgrade_test
docker compose exec -T postgres createdb -U postgres "$name"
trap 'docker compose exec -T postgres dropdb -U postgres "$name"' EXIT
sql() { docker compose exec -T postgres psql -Xq -v ON_ERROR_STOP=1 -U postgres -d "$name"; }
echo 'CREATE SCHEMA fulfillment AUTHORIZATION fulfillment_migrate' | sql
for file in db/00[1-7]_*.sql; do sql < "$file"; done
sql <<'SQL'
INSERT INTO fulfillment.organizations VALUES ('00000000-0000-0000-0000-000000000001','Upgrade');
INSERT INTO fulfillment.orders (organization_id,channel,external_order_id,payload_hash,delivery_region,currency,total_minor)
SELECT id,'storefront','legacy',sha256('test'),'central','USD',1 FROM fulfillment.organizations;
INSERT INTO fulfillment.outbox(event_id,organization_id,order_id,order_version,event_type,schema_version,correlation_id,payload,published_at)
SELECT '00000000-0000-0000-0000-000000000002',organization_id,id,1,'OrderCreated',1,'upgrade','{}','2025-01-01' FROM fulfillment.orders;
SQL
sql < db/008_outbox_routes.sql
sql <<'SQL'
DO $$ BEGIN
IF NOT EXISTS (SELECT FROM fulfillment.outbox WHERE event_id='00000000-0000-0000-0000-000000000002'
    AND kind='event' AND exchange_name='fulfillment.events' AND routing_key='order.created'
    AND published_at='2025-01-01' AND traceparent IS NULL) THEN RAISE EXCEPTION 'bad migration'; END IF;
END $$;
SQL
sql < db/009_reservations.sql
sql <<'SQL'
INSERT INTO fulfillment.warehouses (organization_id,id,name)
SELECT id,'00000000-0000-0000-0000-000000000003','Upgrade warehouse' FROM fulfillment.organizations;
INSERT INTO fulfillment.products (organization_id,id,name)
SELECT id,'00000000-0000-0000-0000-000000000004','Upgrade product' FROM fulfillment.organizations;
INSERT INTO fulfillment.skus (organization_id,id,product_id,code)
SELECT p.organization_id,gen_random_uuid(),p.id,s.status
FROM fulfillment.products p CROSS JOIN (VALUES ('active'), ('committed'), ('released')) s(status);
INSERT INTO fulfillment.inventory (organization_id,warehouse_id,sku_id,on_hand,reserved)
SELECT s.organization_id,w.id,s.id,5,CASE WHEN s.code='released' THEN 0 ELSE 1 END
FROM fulfillment.skus s JOIN fulfillment.warehouses w USING (organization_id);
INSERT INTO fulfillment.order_lines (organization_id,order_id,sku_id,quantity,unit_price_minor)
SELECT o.organization_id,o.id,s.id,1,1 FROM fulfillment.orders o JOIN fulfillment.skus s USING (organization_id);
INSERT INTO fulfillment.reservations (organization_id,order_id,warehouse_id,sku_id,quantity,status,created_at)
SELECT o.organization_id,o.id,w.id,s.id,1,s.code,'2025-01-01 UTC'
FROM fulfillment.orders o JOIN fulfillment.skus s USING (organization_id)
JOIN fulfillment.warehouses w USING (organization_id);
SQL
sql < db/010_allocation.sql
sql < db/011_payments.sql
sql <<'SQL'
DO $$ BEGIN
IF (SELECT count(*) FROM fulfillment.reservations WHERE status='active'
       AND expires_at=created_at+interval '15 minutes') <> 1
   OR (SELECT count(*) FROM fulfillment.reservations WHERE status<>'active' AND expires_at IS NULL) <> 2
THEN RAISE EXCEPTION 'bad hold expiry backfill'; END IF;
END $$;
SQL
sql <<'SQL'
UPDATE fulfillment.orders SET version=12;
UPDATE fulfillment.organizations SET max_legs=10;
SQL
sql < db/012_pin_allocation_attempt.sql
sql <<'SQL'
DO $$ BEGIN
IF (SELECT count(*) FROM fulfillment.orders WHERE version=12 AND allocation_attempt=1) <> 1
   OR (SELECT count(*) FROM fulfillment.organizations WHERE max_legs=4) <> 1
THEN RAISE EXCEPTION 'bad allocation attempt backfill'; END IF;
END $$;
SQL
sql < db/013_shipping.sql
sql <<'SQL'
WITH capture AS (
    INSERT INTO fulfillment.payments
        (organization_id,order_id,attempt_version,amount_minor,currency,scenario,status)
    SELECT organization_id,id,allocation_attempt,10,'USD','delay','captured'
    FROM fulfillment.orders RETURNING provider_ref
)
INSERT INTO fulfillment.payment_refunds (provider_ref,amount_minor)
SELECT provider_ref,10 FROM capture;
UPDATE fulfillment.orders SET status='processing';
INSERT INTO fulfillment.shipments (organization_id,order_id,attempt_version,warehouse_id,status)
SELECT organization_id,order_id,attempt_version,warehouse_id,'failed' FROM fulfillment.allocation_legs;
SQL
sql < db/014_compensation.sql
sql <<'SQL'
DO $$ BEGIN
IF (SELECT count(*) FROM fulfillment.refund_operations WHERE status='refunded' AND amount_minor=10) <> 1
   OR (SELECT count(*) FROM fulfillment.payment_refunds) <> 1
   OR (SELECT count(*) FROM fulfillment.outbox WHERE event_type='PaymentRefunded' AND order_version=13) <> 1
   OR (SELECT count(*) FROM fulfillment.orders WHERE version=13 AND confirmed_payment_ref IS NOT NULL) <> 1
   OR (SELECT count(*) FROM fulfillment.outbox WHERE event_type='SettleLegacyShipmentFailure'
       AND routing_key='fulfillment' AND payload->>'attempt_version'='1') <> 1
THEN RAISE EXCEPTION 'bad legacy refund backfill'; END IF;
END $$;
SQL
sql < db/015_failed_jobs.sql
sql <<'SQL'
UPDATE fulfillment.outbox SET publish_attempts=4,publish_failed_at=now(),
    publish_failure=CASE WHEN event_type='PaymentRefunded' THEN 'AMQPConnectionError' ELSE 'PublishError' END
WHERE published_at IS NULL;
SQL
sql < db/016_outbox_republish.sql
sql <<'SQL'
DO $$ BEGIN
IF (SELECT count(*) FROM fulfillment.outbox WHERE event_type='PaymentRefunded'
       AND publish_attempts=0 AND publish_failed_at IS NULL AND published_at IS NULL) <> 1
   OR (SELECT count(*) FROM fulfillment.outbox WHERE event_type='SettleLegacyShipmentFailure'
       AND publish_attempts=4 AND publish_failed_at IS NOT NULL) <> 1
THEN RAISE EXCEPTION 'bad outbox failure recovery backfill'; END IF;
END $$;
SQL
sql < db/017_scheduling.sql
sql <<'SQL'
DO $$ BEGIN
IF (SELECT count(*) FROM fulfillment.scheduled_jobs WHERE next_run_at IS NOT NULL) <> 2
   OR (SELECT count(*) FROM fulfillment.payments WHERE NOT completion_enqueued) <> 1
   OR (SELECT count(*) FROM fulfillment.shipments WHERE created_at IS NOT NULL) <> 1
THEN RAISE EXCEPTION 'bad scheduler migration'; END IF;
END $$;
SQL
sql < db/018_scheduled_recovery.sql
sql <<'SQL'
DO $$ BEGIN
IF (SELECT count(*) FROM fulfillment.refund_operations WHERE status='refunded' AND reconcile_attempts=0
       AND attention_message_id IS NULL) <> 1
   OR (SELECT count(*) FROM fulfillment.shipments WHERE NOT failure_settled AND poll_retry_after IS NULL) <> 1
THEN RAISE EXCEPTION 'bad scheduled recovery migration'; END IF;
END $$;
SQL
sql < db/019_recovery_limits.sql
sql <<'SQL'
DO $$ BEGIN
IF (SELECT count(*) FROM fulfillment.orders WHERE expiry_redrives=0) <> 1
   OR (SELECT count(*) FROM fulfillment.payments WHERE completion_redrives=0) <> 1
   OR (SELECT count(*) FROM fulfillment.shipments WHERE poll_redrives=0) <> 1
THEN RAISE EXCEPTION 'bad scheduled recovery counters'; END IF;
END $$;
SQL
sql < db/020_demo_failure_sources.sql
