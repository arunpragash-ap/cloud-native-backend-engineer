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
