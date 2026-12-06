#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
\getenv migration_password MIGRATION_PASSWORD
\getenv runtime_password RUNTIME_PASSWORD
CREATE ROLE fulfillment_migrate LOGIN PASSWORD :'migration_password';
CREATE ROLE fulfillment_app LOGIN PASSWORD :'runtime_password';
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA fulfillment AUTHORIZATION fulfillment_migrate;
GRANT USAGE ON SCHEMA fulfillment TO fulfillment_app;
ALTER DEFAULT PRIVILEGES FOR ROLE fulfillment_migrate IN SCHEMA fulfillment
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO fulfillment_app;
ALTER DEFAULT PRIVILEGES FOR ROLE fulfillment_migrate IN SCHEMA fulfillment
  GRANT USAGE, SELECT ON SEQUENCES TO fulfillment_app;
SQL
