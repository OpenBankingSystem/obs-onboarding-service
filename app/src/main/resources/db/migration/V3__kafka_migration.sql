CREATE TABLE onboarding.migration_batches (
    id uuid PRIMARY KEY,
    caller varchar(512) NOT NULL,
    idempotency_key varchar(128) NOT NULL,
    fingerprint char(64) NOT NULL,
    request bytea NOT NULL,
    legal_entity_id uuid,
    state varchar(32) NOT NULL CHECK (state IN ('RUNNING','REJECTED','COMPLETED')),
    current_command_id uuid,
    current_operation varchar(64),
    failure_reason varchar(100),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(caller,idempotency_key)
);
ALTER TABLE onboarding.workflows
    ADD COLUMN workflow_mode varchar(16) NOT NULL DEFAULT 'LEGACY' CHECK (workflow_mode IN ('LEGACY','KAFKA')),
    ADD COLUMN migration_id uuid REFERENCES onboarding.migration_batches(id),
    ADD COLUMN async_phase smallint NOT NULL DEFAULT 0 CHECK (async_phase BETWEEN 0 AND 6),
    ADD COLUMN current_command_id uuid,
    ADD COLUMN current_operation varchar(64),
    ADD COLUMN rules_version varchar(100),
    ADD COLUMN migration_classification varchar(32),
    ADD COLUMN approved_policy bytea;
CREATE INDEX migration_employees ON onboarding.workflows(migration_id,id);

-- Reserve selected identities before the company command can create external state.
-- Reservations are retained with the bank snapshot, including permanent rejection.
CREATE TABLE onboarding.migration_employee_reservations (
    migration_id uuid NOT NULL REFERENCES onboarding.migration_batches(id),
    source_system varchar(100) NOT NULL,
    source_subject_id varchar(255) NOT NULL,
    login_identifier varchar(255) NOT NULL UNIQUE,
    PRIMARY KEY(source_system,source_subject_id)
);
