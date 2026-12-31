# API and recovery

The internal mTLS API is `obs.onboarding.v1.OnboardingService`, defined in
`api/src/main/proto/obs/onboarding/v1/onboarding.proto`. Only allowlisted bank
workloads can call it. The bank must authorize the human operation and supply an
approved snapshot; this service does not fetch arbitrary legacy data.

| Method | Behavior in Kafka mode |
| --- | --- |
| `BeginCompanyMigration` | Atomically saves the company/selected employee snapshot, reserves subjects/logins and enqueues the Corporate command; returns RUNNING. |
| `GetCompanyMigration` | Returns company progress and employee workflow results; includes source subject IDs for correlation. |
| `BeginOnboarding` | Saves one employee for an existing company, asks Rules, and starts Kafka orchestration. |
| `ResumeOnboarding` | Returns durable progress; Kafka workers recover automatically. |
| `GetOnboarding` | Reads the workflow, pending operation and completed receipt. |

The original authenticated caller owns its migration/workflows. Another caller
gets `NOT_FOUND`, including another allowlisted administrator. Repeating the same
caller/idempotency key/normalized snapshot returns the original migration.
Changed input under the same key returns `FAILED_PRECONDITION`. Subjects and
logins are globally unique in this onboarding registry. Selected employees are
reserved before Corporate can create external state; another migration/onboarding
for those identities returns `ALREADY_EXISTS`. Linking an already onboarded user
to another company remains an explicit Access administration operation.

Supply exactly one of `legalEntityId` and `companyDetails`. Existing companies
must be ACTIVE. Details use Corporate's complete `ClientDetails` contract,
including immutable business identifier and bank reference. The selected list
contains 1–100 employees; the whole snapshot is limited to 512,000 bytes. Only
selected employees are migrated. Personal data/settings follow Profile validation;
Corporate remains authoritative for company details.

Example snapshot for an existing company:

```json
{
  "idempotencyKey": "bank-migration-2026-0001",
  "sourceSystem": "OLD_DBO",
  "legalEntityId": "01900000-0000-7000-8000-000000000011",
  "rulesVersion": "migration-v1",
  "employees": [
    {
      "sourceSubjectId": "employee-owner",
      "loginIdentifier": "company.owner",
      "personal": {"firstName": "Юлія", "lastName": "Коваленко", "email": "owner@example.test"},
      "legacyRoles": ["Owner"],
      "legacyPermissions": []
    },
    {
      "sourceSubjectId": "employee-accountant",
      "loginIdentifier": "company.accountant",
      "personal": {"firstName": "Іван", "lastName": "Коваленко", "email": "accountant@example.test"},
      "legacyRoles": ["Accountant"],
      "legacyPermissions": ["OLD_ACCOUNT_READ"]
    }
  ]
}
```

For new companies, replace `legalEntityId` with approved `companyDetails`, e.g.:

```json
{
  "kind": "CLIENT_KIND_LIMITED_LIABILITY",
  "legalName": "Компанія1",
  "identifier": {"countryCode": "UA", "scheme": "IDENTIFIER_SCHEME_EDRPOU", "value": "12345678"},
  "bankReference": {"providerCode": "OLD_DBO", "bankClientId": "company-1"},
  "resident": true
}
```

For one employee, `BeginOnboarding` uses the same source/personal/rules fields plus
an existing `legalEntityId`. `membershipPolicy` is rejected in Kafka mode; only
Rules can decide the migration policy. `rulesVersion` is required and recorded
with the actual policy and classification. Unknown rule versions become retained
`REJECTED` workflows with `RULES_VERSION_UNSUPPORTED`.

All internal IDs are canonical UUID v7. Login is normalized to lowercase ASCII
and permits 3–64 characters, letters/digits and `._-` after the first alphanumeric.
Do not expose this bank API directly to browsers or log its responses.

Each employee progresses independently after company validation. One rejection
marks the aggregate REJECTED and records `EMPLOYEE_REJECTED`; the remaining
employees continue. Completed results and partial IDs are retained. A permanent
rejection is terminal and needs explicit bank remediation, rather than changing
input under an old key. Reservations are retained with rejected snapshots.

Kafka outages and transient service failures leave the current command/inbox
pending; the workflow remains RUNNING. Delivery retries indefinitely. Malformed,
authentication-failed or mismatched replies never advance state and require
operator correction. `pendingOperation`, inbox/outbox attempts and backlog age
expose where progress stopped.

An activation response is sealed in Onboarding with AES-GCM, bound to workflow
and caller. Only the original caller receives the secret after completion, and
`DeliverActivation` sends it to the customer's phone without returning it. Reads
are audited; Auth consumes the secret once. If the reply arrives after expiry,
its receipt is still retained, but GET returns an empty secret with
`ACTIVATION_EXPIRED`. The bank must issue a fresh grant through Auth's authorized
administration flow; repeating the same command cannot refresh its stored receipt.
MFA enrollment and the approved secret delivery channel are separate workflows.

State, audit, public lifecycle event and the next private command commit in one
local transaction. Accepted replies are persisted before Kafka acknowledgment;
a crash after state commit is safe because the same reply is harmless on replay.
The latest approved snapshot and all inbox/outbox rows are retained.

Workflows predating this change are tagged LEGACY and can still be recovered via
their original gRPC steps and stable `onboarding:<workflow-id>:<step>` keys. Setting
`ONBOARDING_KAFKA_WORKFLOW_ENABLED=false` restores legacy new-request behavior for
controlled compatibility use; Kafka workflows must be resumed with Kafka enabled.
