ALTER TABLE fulfillment.failed_jobs ADD COLUMN is_demo_fixture boolean NOT NULL DEFAULT false;
UPDATE fulfillment.failed_jobs SET is_demo_fixture=true WHERE headers->>'x-correlation-id'='demo-failed-audit'
    AND consumer='order.audit' AND reason='retry_exhausted';
