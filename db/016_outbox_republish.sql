CREATE TABLE fulfillment.outbox_republishes (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id uuid NOT NULL,
    actor_id uuid NOT NULL REFERENCES fulfillment.principals,
    correlation_id text NOT NULL,
    previous_attempts integer NOT NULL,
    previous_failure text,
    requested_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX outbox_republishes_event ON fulfillment.outbox_republishes (event_id);
REVOKE UPDATE, DELETE ON fulfillment.outbox_republishes FROM fulfillment_app;

-- Earlier publishers counted connection/channel errors as row failures.
-- Leave known message failures parked for repair and retry the other rows.
UPDATE fulfillment.outbox
SET publish_attempts=0,publish_failed_at=NULL,publish_failure=NULL,lease_token=NULL,lease_until=NULL
WHERE published_at IS NULL AND publish_attempts > 0
    AND publish_failure NOT IN ('PublishError','ValueError','KeyError','TypeError','OverflowError');
