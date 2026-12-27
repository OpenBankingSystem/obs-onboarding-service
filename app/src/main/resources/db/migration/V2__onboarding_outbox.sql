ALTER TABLE onboarding.workflows
    ADD COLUMN event_sequence bigint NOT NULL DEFAULT 0 CHECK (event_sequence >= 0);

CREATE TABLE onboarding.outbox_events (
    id uuid PRIMARY KEY,
    workflow_id uuid NOT NULL REFERENCES onboarding.workflows(id),
    event_sequence bigint NOT NULL CHECK (event_sequence > 0),
    event_type varchar(100) NOT NULL,
    payload text NOT NULL CHECK (jsonb_typeof(payload::jsonb) = 'object'),
    state varchar(16) NOT NULL DEFAULT 'PENDING' CHECK (state IN ('PENDING','LEASED','PUBLISHED')),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_owner uuid,
    lease_until timestamptz,
    published_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (workflow_id,event_sequence),
    CHECK ((state='PENDING' AND lease_owner IS NULL AND lease_until IS NULL AND published_at IS NULL)
        OR (state='LEASED' AND lease_owner IS NOT NULL AND lease_until IS NOT NULL AND published_at IS NULL)
        OR (state='PUBLISHED' AND lease_owner IS NULL AND lease_until IS NULL AND published_at IS NOT NULL))
);
CREATE INDEX outbox_pending ON onboarding.outbox_events(available_at,created_at,id) WHERE state='PENDING';
CREATE INDEX outbox_expired_leases ON onboarding.outbox_events(lease_until) WHERE state='LEASED';
CREATE INDEX outbox_unpublished_workflow ON onboarding.outbox_events(workflow_id,event_sequence) WHERE state<>'PUBLISHED';

CREATE TABLE onboarding.processed_events (
    consumer_name text NOT NULL,
    event_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    event_sequence bigint NOT NULL CHECK (event_sequence > 0),
    payload_fingerprint char(64) NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer_name,event_id),
    UNIQUE (consumer_name,workflow_id,event_sequence)
);
CREATE TABLE onboarding.event_projection (
    workflow_id uuid PRIMARY KEY,
    last_sequence bigint NOT NULL CHECK (last_sequence > 0),
    state text NOT NULL,
    completed_step integer NOT NULL CHECK (completed_step BETWEEN 0 AND 5),
    legal_entity_id uuid NOT NULL,
    user_id uuid,
    profile_id uuid,
    failure_reason text,
    occurred_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
