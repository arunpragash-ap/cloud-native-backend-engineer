CREATE TABLE fulfillment.failed_jobs (
    id uuid PRIMARY KEY,
    organization_id uuid REFERENCES fulfillment.organizations,
    consumer text NOT NULL,
    message_id uuid,
    body bytea NOT NULL,
    headers jsonb NOT NULL,
    reason text NOT NULL,
    retries integer NOT NULL CHECK (retries >= 0),
    failed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX failed_jobs_tenant ON fulfillment.failed_jobs (organization_id, failed_at DESC, id);
CREATE TABLE fulfillment.job_replays (
    failed_job_id uuid PRIMARY KEY REFERENCES fulfillment.failed_jobs,
    actor_id uuid NOT NULL REFERENCES fulfillment.principals,
    correlation_id text NOT NULL,
    requested_at timestamptz NOT NULL DEFAULT now()
);
REVOKE UPDATE, DELETE ON fulfillment.failed_jobs, fulfillment.job_replays FROM fulfillment_app;

ALTER TABLE fulfillment.outbox
    ADD COLUMN publish_attempts integer NOT NULL DEFAULT 0,
    ADD COLUMN publish_failed_at timestamptz,
    ADD COLUMN publish_failure text,
    ADD CHECK (publish_failed_at IS NULL OR published_at IS NULL);
DROP INDEX fulfillment.outbox_pending;
CREATE INDEX outbox_pending ON fulfillment.outbox(created_at,event_id)
    WHERE published_at IS NULL AND publish_failed_at IS NULL;
