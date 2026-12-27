CREATE SCHEMA IF NOT EXISTS onboarding;
CREATE TABLE onboarding.workflows (
    id uuid PRIMARY KEY,
    caller varchar(512) NOT NULL,
    idempotency_key varchar(128) NOT NULL,
    fingerprint varchar(64) NOT NULL,
    request bytea NOT NULL,
    legal_entity_id uuid NOT NULL,
    login_identifier varchar(64) NOT NULL UNIQUE,
    source_system varchar(100) NOT NULL,
    source_subject_id varchar(255) NOT NULL,
    user_id uuid,
    profile_id uuid,
    state varchar(32) NOT NULL CHECK (state IN ('PENDING','RUNNING','RETRYABLE_FAILURE','REJECTED','COMPLETED')),
    completed_step smallint NOT NULL DEFAULT 0 CHECK (completed_step BETWEEN 0 AND 5),
    fencing_revision bigint NOT NULL DEFAULT 0 CHECK (fencing_revision >= 0),
    lease_owner uuid,
    lease_until timestamptz,
    encrypted_receipt bytea,
    activation_expires_at timestamptz,
    failure_reason varchar(100),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT workflow_request_unique UNIQUE (caller,idempotency_key),
    CONSTRAINT workflow_source_unique UNIQUE (source_system,source_subject_id),
    CONSTRAINT workflow_lease_consistent CHECK ((lease_owner IS NULL) = (lease_until IS NULL)),
    CONSTRAINT workflow_completion_consistent CHECK (state != 'COMPLETED' OR (completed_step = 5 AND user_id IS NOT NULL AND profile_id IS NOT NULL AND encrypted_receipt IS NOT NULL AND activation_expires_at IS NOT NULL))
);
CREATE INDEX workflow_recovery_candidates ON onboarding.workflows(lease_until) WHERE state = 'RUNNING';
CREATE TABLE onboarding.audit_events (
    id uuid PRIMARY KEY,
    workflow_id uuid NOT NULL REFERENCES onboarding.workflows(id),
    caller varchar(512) NOT NULL,
    operation varchar(32) NOT NULL,
    completed_step smallint NOT NULL,
    fencing_revision bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX audit_workflow_history ON onboarding.audit_events(workflow_id,created_at,id);
