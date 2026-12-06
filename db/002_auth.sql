CREATE TABLE fulfillment.organizations (
    id uuid PRIMARY KEY,
    name text NOT NULL
);
CREATE TABLE fulfillment.warehouses (
    id uuid PRIMARY KEY,
    organization_id uuid NOT NULL REFERENCES fulfillment.organizations,
    name text NOT NULL,
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'offline')),
    UNIQUE (organization_id, id)
);
CREATE TABLE fulfillment.principals (
    id uuid PRIMARY KEY,
    organization_id uuid REFERENCES fulfillment.organizations,
    role text NOT NULL CHECK (role IN ('super_admin','organization_admin','warehouse_manager','api_client')),
    username text UNIQUE,
    password_hash text,
    key_hash bytea UNIQUE,
    active boolean NOT NULL DEFAULT true,
    CHECK ((role = 'super_admin') = (organization_id IS NULL)),
    CHECK ((role = 'api_client' AND key_hash IS NOT NULL AND username IS NULL AND password_hash IS NULL)
        OR (role <> 'api_client' AND key_hash IS NULL AND username IS NOT NULL AND password_hash IS NOT NULL)),
    UNIQUE (organization_id, id)
);
CREATE TABLE fulfillment.warehouse_assignments (
    organization_id uuid NOT NULL,
    principal_id uuid NOT NULL,
    warehouse_id uuid NOT NULL,
    PRIMARY KEY (principal_id, warehouse_id),
    FOREIGN KEY (organization_id, principal_id) REFERENCES fulfillment.principals (organization_id, id),
    FOREIGN KEY (organization_id, warehouse_id) REFERENCES fulfillment.warehouses (organization_id, id)
);
-- Generate independent signing material per database, shared by all API replicas.
CREATE TABLE fulfillment.jwt_signer (
    singleton boolean PRIMARY KEY CHECK (singleton),
    secret bytea NOT NULL
);
INSERT INTO fulfillment.jwt_signer VALUES
    (true, sha256(convert_to(gen_random_uuid()::text || gen_random_uuid()::text || gen_random_uuid()::text, 'UTF8')));
REVOKE INSERT, UPDATE, DELETE ON fulfillment.jwt_signer, fulfillment.principals,
    fulfillment.warehouse_assignments FROM fulfillment_app;
