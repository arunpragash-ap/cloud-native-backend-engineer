#!/bin/bash
# Invoked by Systems Manager on the dedicated temporary host.
set -euo pipefail
umask 077
cd /opt/fulfillment-demo
source ./endpoints.env
export AWS_REGION=ap-south-1
secret() { aws secretsmanager get-secret-value --secret-id "$1" --query SecretString --output text; }
work=$(mktemp -d /run/fulfillment.XXXXXX)
trap 'rm -rf "$work"' EXIT
db_password=$(secret "$DbSecret")
broker_password=$(secret "$BrokerSecret")
cache_password=$(secret "$CacheSecret")
migrate_password=$(openssl rand -hex 24)
app_password=$(openssl rand -hex 24)
cat > "$work/bootstrap" <<ENV
DATABASE_URL=postgresql://demoowner:$db_password@$DbHost/fulfillment?sslmode=verify-full
MIGRATION_PASSWORD=$migrate_password
RUNTIME_PASSWORD=$app_password
ENV
cat > "$work/migrate" <<ENV
DATABASE_URL=postgresql://fulfillment_migrate:$migrate_password@$DbHost/fulfillment?sslmode=verify-full
ENV
cat > "$work/runtime" <<ENV
DATABASE_URL=postgresql://fulfillment_app:$app_password@$DbHost/fulfillment?sslmode=verify-full
DEMO_PAYMENT_SCENARIOS=true
DEMO_SHIPPING_SCENARIOS=true
BROKER_URL=amqps://demoapp:$broker_password@${BrokerURL#amqps://}/
REDIS_URL=rediss://:$cache_password@$CacheHost:6379/0
ENV
curl -fsSL --retry 3 https://truststore.pki.rds.amazonaws.com/ap-south-1/ap-south-1-bundle.pem -o /opt/fulfillment-demo/rds.pem
chmod 644 /opt/fulfillment-demo/rds.pem
docker build -t fulfillment-demo .
docker network create fulfillment-demo
base=(--network fulfillment-demo -e PGSSLROOTCERT=/rds.pem -v /opt/fulfillment-demo/rds.pem:/rds.pem:ro)
docker run --rm -i "${base[@]}" --env-file "$work/bootstrap" fulfillment-demo python - <<'PY'
import os
import psycopg
from psycopg import sql
with psycopg.connect(os.environ["DATABASE_URL"]) as db:
    for role, var in (("fulfillment_migrate","MIGRATION_PASSWORD"),("fulfillment_app","RUNTIME_PASSWORD")):
        db.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(role),sql.Literal(os.environ[var])))
    db.execute("GRANT fulfillment_migrate TO demoowner")
    db.execute("REVOKE CREATE ON SCHEMA public FROM PUBLIC")
    db.execute("GRANT CREATE ON DATABASE fulfillment TO fulfillment_migrate")
    db.execute("SET ROLE fulfillment_migrate")
    db.execute("CREATE SCHEMA fulfillment")
    db.execute("GRANT USAGE ON SCHEMA fulfillment TO fulfillment_app")
    db.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA fulfillment GRANT SELECT,INSERT,UPDATE,DELETE ON TABLES TO fulfillment_app")
    db.execute("ALTER DEFAULT PRIVILEGES IN SCHEMA fulfillment GRANT USAGE,SELECT ON SEQUENCES TO fulfillment_app")
PY
docker run --rm "${base[@]}" --env-file "$work/migrate" fulfillment-demo python -m app.migrate
docker run --rm "${base[@]}" --env-file "$work/migrate" fulfillment-demo python -m app.seed
docker run --rm -v jwtkeys:/run/fulfillment-keys fulfillment-demo python -m app.signing
docker run -d --name api "${base[@]}" -v jwtkeys:/run/fulfillment-keys:ro --env-file "$work/runtime" fulfillment-demo
for role in worker publisher scheduler; do
  docker run -d --name "$role" "${base[@]}" --env-file "$work/runtime" fulfillment-demo python -m app.process "$role"
done
for role in worker publisher scheduler api; do
  port=9100; path=/healthz
  if [[ "$role" == api ]]; then port=8000; path=/readyz; fi
  for i in {1..60}; do
    if docker exec "$role" python -m app.probe "$port" "$path" 2>/dev/null; then break; fi
    sleep 2
  done
  docker exec "$role" python -m app.probe "$port" "$path"
done
docker run --rm -i "${base[@]}" --env-file "$work/runtime" -v jwtkeys:/run/fulfillment-keys:ro \
  -v /opt/fulfillment-demo/tests:/srv/tests:ro fulfillment-demo python -m unittest discover -s tests -v
docker run --rm -i "${base[@]}" --env-file "$work/runtime" -v jwtkeys:/run/fulfillment-keys:ro \
  -v /opt/fulfillment-demo/tests:/srv/tests:ro fulfillment-demo python -m tests.smoke
docker exec -i api python - <<'PY'
import os,time,psycopg
with psycopg.connect(os.environ["DATABASE_URL"],autocommit=True) as db:
    for _ in range(60):
        count,missing=db.execute("""SELECT count(*),count(*) FILTER (WHERE r.event_id IS NULL OR e.published_at IS NULL)
            FROM fulfillment.outbox e LEFT JOIN fulfillment.event_receipts r
            ON r.event_id=e.event_id AND r.consumer='order.audit' WHERE e.kind='event'""").fetchone()
        if count and not missing:break
        time.sleep(1)
    assert count and not missing,(count,missing)
    print("Verified confirmed publication and audit receipt for",count,"events")
PY
