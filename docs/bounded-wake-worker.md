# Bounded wake worker

The API can start a bounded background drain after its authenticated wake
receipt commits. `CONTINUUM_ENABLE_WAKE_WORKER=0` remains the default in both
`.env.example` and the Render Blueprint. No hosted execution is claimed.

Apply migrations through `20261223_35` with the separate migration identity. Provision
`continuum_wake_worker` as a LOGIN NOINHERIT with its own password and no role memberships;
its connection goes only in `CONTINUUM_WAKE_WORKER_DATABASE_URL`. The migration
uses the NOLOGIN NOINHERIT `continuum_wake_worker_owner` for narrow SECURITY DEFINER
functions with forced row security. Neither the ingress, Edge dispatcher nor
wake receiver can consume an inbox row or write the completion watermark.
Remote worker connections require verified TLS. Never give this role raw table
write access or reuse a receiver/runtime connection. The migration identity must
be a superuser or a trusted member of the NOLOGIN owner role; no other inbound
memberships are accepted, and the owner must not inherit any parent role.

Enable the worker only after configuring the normal runtime connection, GitHub
App identity/private key, encrypted owner OAuth tokens, encryption keyring,
private object storage, sandbox accounting period and immutable profile images.
Model keys remain owner-scoped encrypted credentials. Missing configuration
leaves committed work pending; it cannot manufacture completion.

The host retains at most one asynchronous drain task per API process. PostgreSQL
provides a separate global, renewable 120-second lease across processes. Each
claim is bound to the latest accepted wake attempt; after claiming, worker
heartbeats use their own token and generation. A later Edge dispatch cannot
invalidate a still-current worker merely by advancing its dispatch generation.
A replacement worker can adopt an expired lease; the old token cannot consume
or finish work.

One default drain processes at most five inbox deliveries and two runs, with
at most two jobs per run and a 300-second outer deadline, which is long enough
for a full candidate validation. It starts another run only while 180 seconds
remain, and a validation that would not fit is left for the next drain. It
performs no idle keepalive loop.

Each drain first expires overdue runs and approvals and closes unprocessed
deliveries past their deadline, 20 of each at most. Overdue runs therefore end,
and free their account and admission seat, without an operator. Expiry erases no
content; [retention](retention.md) does that later. Inbox parsing accepts only strict public issue-comment events;
normal owner, repository, command, credential, quota and approval controls still
apply. A persisted command result precedes consumption, including a durable
command rejection. A failed inbox or workflow callback leaves the drain partial.
Later items can still run within the same drain budget. Expired job leases go
through normal recovery before workflow execution. Cancellation and cleanup
failures cannot claim success.

The wake API can report `scheduled/not_started`, `running/running`,
`partial/partial`, or `drained/completed`. Scheduling and HTTP 202 are receipts,
not completion. Only the fenced SQL finish transaction can update
`last_successful_drain_at`, after checking for remaining inbox deliveries and
due workflow jobs. The inbox check uses the App ID bound to the lease. Deliveries
from a retired App remain stored under their original identity. A completed
watermark covers the actionable queue snapshot. Future-dated jobs wait for a
later due tick.

The existing five-minute database dispatcher now considers due workflow jobs
expired leases, and overdue runs and approvals as well as inbox deliveries. Jobs
of an overdue run no longer count as work, because they can never start. Capacity holds and persistent
backoff still apply. New work after a completed wake receives a new wake ID.
Shutdown cancels retained tasks and awaits bounded cleanup; abrupt process death
relies on persisted leases and the next due dispatch.

Migration `20261023_32` adds a [bounded status-comment phase](status-comment-drain.md)
after workflow execution, with persisted cooldowns, three automatic attempts per
notification target and lookup-only reconciliation of unknown creates. Held and
future-due comments may remain after a queue-drain watermark. PR publication
retains its explicit execution controls. Keep public admission closed and use
an isolated qualification deployment for synthetic admission exercises.

## App rotation and queue ordering

When installing or rotating the GitHub App, pause wake dispatch and let any
active worker lease expire or finish. Set the public App ID in the database
through the migration identity and configure the same App ID for ingress and
the worker before resuming dispatch.

```sql
UPDATE wake_private.dispatch_control
SET github_app_id = <github-app-id>
WHERE singleton;
```

The configured App ID scopes ticket issuance and validation, and workers using
a different App ID cannot claim a drain. Until the field is set, ticket issuance
can consider any App's inbox. Worker completion always uses its own lease's App
ID. Due workflow jobs and status comments remain eligible independently.

The database keeps the last offer time for each pending delivery and each
offered run across worker restarts and drain generations. Due work is ordered
by availability and most recent offer, so a failed item goes behind work
already waiting for its turn. An offer alone makes no change to the underlying
delivery or job state.

A delivery still unprocessed after 72 hours loses its body to retention cleanup.
The same step closes it, so it cannot hold up newer deliveries.

## Verification

Local checks include worker orchestration and host lifecycle unit tests, actual
PostgreSQL role/fence/consumption tests, and an owned subprocess death/reclaim
test. Hosted cold starts, quota holds, provider execution and deployed recovery
remain qualification work in the [completion guide](process/completion-guide.md).
