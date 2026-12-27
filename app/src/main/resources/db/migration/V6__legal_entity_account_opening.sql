-- New primary onboarding is isolated from employee migration workflows.
CREATE TABLE onboarding.opening_applications (
    id uuid PRIMARY KEY,
    applicant_index varchar(64) NOT NULL UNIQUE,
    actor_id uuid NOT NULL,
    state varchar(32) NOT NULL CHECK (state IN ('OTP_PENDING','DRAFT','IDENTITY_PENDING','IDENTITY_VERIFIED',
        'DOCUMENTS_READY','SIGNING_PENDING','SIGNED','UNDER_REVIEW','NEEDS_CORRECTION','APPROVED','OPENING','OPENED','REJECTED')),
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    encrypted_payload bytea NOT NULL,
    active_operation uuid,
    otp_attempts integer NOT NULL DEFAULT 0 CHECK (otp_attempts >= 0),
    otp_locked_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE onboarding.opening_sessions (
    id uuid PRIMARY KEY,
    application_id uuid NOT NULL REFERENCES onboarding.opening_applications(id),
    token_hash varchar(64) NOT NULL UNIQUE,
    revision bigint NOT NULL DEFAULT 0,
    encrypted_challenge bytea NOT NULL,
    active_operation uuid,
    verified boolean NOT NULL DEFAULT false,
    revoked boolean NOT NULL DEFAULT false,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX opening_sessions_application ON onboarding.opening_sessions(application_id);
CREATE TABLE onboarding.opening_session_receipts (
    applicant_index varchar(64) NOT NULL,
    idempotency_key varchar(64) NOT NULL,
    fingerprint varchar(64) NOT NULL,
    encrypted_response bytea NOT NULL,
    PRIMARY KEY (applicant_index, idempotency_key)
);
CREATE TABLE onboarding.opening_operations (
    id uuid PRIMARY KEY,
    application_id uuid NOT NULL REFERENCES onboarding.opening_applications(id),
    session_id uuid NOT NULL REFERENCES onboarding.opening_sessions(id),
    idempotency_key varchar(64) NOT NULL,
    fingerprint varchar(64) NOT NULL,
    operation varchar(32) NOT NULL,
    claim_revision bigint NOT NULL,
    encrypted_request bytea,
    encrypted_response bytea,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    UNIQUE (session_id, idempotency_key)
);
ALTER TABLE onboarding.opening_applications ADD CONSTRAINT opening_active_operation_fk
    FOREIGN KEY (active_operation) REFERENCES onboarding.opening_operations(id);
ALTER TABLE onboarding.opening_sessions ADD CONSTRAINT opening_session_operation_fk
    FOREIGN KEY (active_operation) REFERENCES onboarding.opening_operations(id);
CREATE TABLE onboarding.opening_phone_limits (
    phone_index varchar(64) NOT NULL,
    window_seconds integer NOT NULL,
    window_start timestamptz NOT NULL,
    attempts integer NOT NULL,
    PRIMARY KEY (phone_index, window_seconds)
);
