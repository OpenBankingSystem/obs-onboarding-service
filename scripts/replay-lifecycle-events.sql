-- Operator recovery after restoring a Kafka topic or rebuilding a projection.
-- psql "$PGDATABASE_URL" --set=ON_ERROR_STOP=1 --set=workflow_id=<UUID>
--   --file=scripts/replay-lifecycle-events.sql
-- Reuses original event IDs and payloads; no domain operation executes.
\if :{?workflow_id}
\else
  \echo 'workflow_id is required; no events changed.'
  \quit 2
\endif

BEGIN;
UPDATE onboarding.outbox_events
SET state='PENDING',available_at=clock_timestamp(),published_at=NULL,
    lease_owner=NULL,lease_until=NULL
WHERE workflow_id=:'workflow_id'::uuid AND state='PUBLISHED';
COMMIT;
