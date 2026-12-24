# Engineering walkthrough

This page explains how the code works, in the order a run passes through it. The
[runbooks and contracts](README.md) hold the details; this is the map.

## The problem

A model can write a patch quickly, but a pull request is a write to someone
else's system. Continumm separates the two. A run produces a candidate, tests it
against a pinned baseline, and stops. The repository owner then approves the
exact bytes that will be published. The worker can crash, lose its connection to
GitHub, or lose its lease at any point without publishing twice or publishing
something nobody approved.

## Processes and entry points

| Process | Starts at | Job |
| --- | --- | --- |
| API and console | `python -m continuum_api` → [`app.py`](../src/continuum_api/app.py) `create_app` | HTTP API, built React console, wake receiver |
| Operator worker | `python -m continuum_api.worker` → [`worker.py`](../src/continuum_api/worker.py) | Drains one run, or one retention batch, then exits |
| Bounded wake worker | A background task in the API process: [`wake_worker.py`](../src/continuum_api/runtime/wake_worker.py) | Drains a few deliveries and runs, at most 300 seconds |
| Edge functions | [`supabase/functions/`](../supabase/functions/) | Webhook intake, wake dispatch, failed-delivery recovery |

`create_app` only wires routers and guards. Without GitHub settings the
principal resolver answers 401; without the admission flag new runs are refused.
A missing setting closes a feature; it never opens one.

## One run, step by step

```mermaid
flowchart LR
  A[Admission] --> S[source_preparation]
  S --> T[agent_turn]
  T <--> U[agent_tool]
  T --> V[candidate_validation]
  V --> F[approval_freeze]
  F --> O{{Owner decides}}
  O -- changes --> T
  O -- approve --> P[publish_approved]
  P --> G[GitHub PR]
```

Each box is an **activity**: a row in `runtime_private.jobs` plus a handler
registered in [`workflow_registry.py`](../src/continuum_api/runtime/workflow_registry.py).
Callers cannot add or replace handlers.

1. **Admission** ([`admission.py`](../src/continuum_api/runtime/admission.py)).
   Network checks run first. One transaction then rechecks the account and
   defaults and commits the run, its immutable inputs, its first job, the
   idempotency record, and a queue seat. There are ten seats, and one active run
   per account.
2. **Source preparation** ([`source_preparation.py`](../src/continuum_api/runtime/source_preparation.py)).
   Downloads the pinned commit, checks it against its Git tree, and stores it as
   the first checkpoint.
3. **Agent turns and tools** ([`agent_loop.py`](../src/continuum_api/runtime/agent_loop.py),
   [`source_tools.py`](../src/continuum_api/tools/source_tools.py)). A turn
   reserves tokens, sends one model request, and stores the reply. Its tool calls
   run as separate jobs over the archived source. The model gets no shell, no
   network, and no way to edit protected files such as baseline tests and
   lockfiles.
4. **Validation** ([`validation/service.py`](../src/continuum_api/validation/service.py)).
   Runs the same fixed test command on the baseline and on the candidate, in two
   separate managed sandboxes.
5. **Freeze and decision** ([`approvals.py`](../src/continuum_api/runtime/approvals.py)).
   Builds the Git tree and commit in process and stores a canonical manifest.
   The owner approves its SHA-256, not a description of it.
6. **Publication** ([`publication_activity.py`](../src/continuum_api/runtime/publication_activity.py),
   [`external_ledger.py`](../src/continuum_api/runtime/external_ledger.py)).
   Uploads the Git objects, creates the branch, then opens the PR. Every write is
   recorded before it is sent.

## The three ideas that carry the design

### Leases with a generation

[`leases.py`](../src/continuum_api/runtime/leases.py) claims a job with
`FOR UPDATE SKIP LOCKED`, increases its `generation`, and gives it a 60-second
lease that the worker renews. Every later write calls `lock_current_execution`,
which checks the owner, the generation, and the expiry against the database
clock. A paused worker that wakes up after another one took over holds an old
generation, so its write is refused.

### One transaction per step

[`transitions.py`](../src/continuum_api/runtime/transitions.py) commits the
accepted result, the new state, the audit event, and the next job together.
There is no moment where a result exists without its next step. Repeating the
same commit returns the stored receipt.

### Prepare, dispatch, observe

A lease cannot stop a request that GitHub already received. For external writes
the ledger stores the intent, grants **one** dispatch, and then records what was
observed. If the response is lost, the run stops in `needs_attention`. Recovery
only reads GitHub, and looks for the recorded marker or SHA. It never sends the
create again.

## Data and persistence

| Where | What |
| --- | --- |
| `runtime_private` | Users, sessions, runs, steps, jobs, attempts, events, approvals, ledgers |
| `ingress_private`, `wake_private`, `recovery_private` | Webhook inbox, wake dispatch and leases, redelivery scan state |
| Private object storage | Source archives and patches, addressed by digest |

Every table the runtime role can read or change has forced row-level security,
keyed on the signed-in account; a
[coverage test](../tests/security/test_account_isolation.py) fails when a new
table lacks it. Work that has to look across accounts goes through narrow
`SECURITY DEFINER` functions that return only the fields their caller needs, never
task content. Workers then act as the owner they were given, under row security.

Content has a deadline. A run may work for seven days and stays readable for
seven more; [retention](retention.md) then scrubs it and keeps only identifiers
and digests.

## Failure handling

| What goes wrong | What happens |
| --- | --- |
| Worker dies | The lease expires; the next claim continues from the last checkpoint |
| Worker was only paused | Its writes are refused by the generation check |
| A handler fails before any write | Recorded at once, retried after 60 and then 300 seconds, failed after three attempts |
| The model runs out of budget, or changes nothing | The run fails at once with a reason the console can explain |
| A GitHub write has no clear answer | `needs_attention`; the owner reconciles by reading GitHub |
| An abandoned sandbox holds the only slot | The next validation stops it once its lease has ended |
| The owner never answers | The approval expires, and the wake worker closes the run |
| The base branch moves | Approval is refused; the owner can still reject |

[`activity_failures.py`](../src/continuum_api/runtime/activity_failures.py) is the
single place that turns an exception into one of these outcomes.

## The console

React Query holds server state and `openapi-typescript` generates its types, so a
backend change that breaks the contract fails the type check. Run history comes
from pages plus a server-sent event stream; both are merged by sequence number.
The server ends each stream after 60 seconds so that access is checked again.
Loaded data survives a failed refresh, but a 401 or 404 removes it.

## Decisions and alternatives

| Decision | Alternative | Why |
| --- | --- | --- |
| PostgreSQL as queue and state store | Redis or a broker | Result, state, event, and next job commit together. Costs careful SQL and limits throughput. [ADR 2](adr/0002-postgresql-authority.md) |
| Own runtime | Temporal or a similar engine | The runtime is the subject of the project; a product team should normally choose the engine. [ADR 1](adr/0001-custom-runtime.md) |
| Managed sandbox per test phase | Containers on the API host | Untrusted code never shares a host with credentials. [ADR 3](adr/0003-managed-isolation.md) |
| Stop on an unknown write | Retry with a marker check | A missing result does not prove that an earlier request cannot still land. [ADR 4](adr/0004-approval-and-unknown-effects.md) |
| Wake on demand, 300-second drains | A worker that is always on | Fits a free host that sleeps. Adds up to five minutes of delay. [ADR 5](adr/0005-pausable-free-hosting.md) |

## Limitations

- No live model, managed sandbox, or real GitHub publication has been recorded.
  Controlled tests use scripted models and fake transports.
- One sandbox slot is shared by the whole deployment, so validations run one at
  a time.
- Large tool results fill the 64 KiB model context well before the 30-turn limit.
- Validation is not checkpointed: a validation that is cut off starts again.
- The run list shows the newest runs only, repositories are registered by numeric GitHub ID,
  and sign-in returns to the start page.
- The `status` command posts no reply, and a command from an account that never
  signed in is dropped silently.

## How to extend it

- **A model provider:** add an adapter beside
  [`adapters/openai.py`](../src/continuum_api/adapters/openai.py) with the same
  response contract, and its model ID in `agent_loop.py`.
- **A language profile:** add a profile in
  [`sandbox/`](../src/continuum_api/sandbox/) and [`profiles/`](../profiles/), with
  its eligibility rules in [`preflight.py`](../src/continuum_api/repositories/preflight.py).
- **A workflow step:** write a handler, register it in `workflow_registry.py`,
  and return its successor as `NextWork`. Mark it `replay_safe` only if running it
  twice is harmless.
- **A public failure reason:** add the code in `activity_failures.py` and its
  sentence in [`runGuidance.ts`](../frontend/src/components/runGuidance.ts), then
  run `make openapi`.
- **A table:** add a migration with forced row security and explicit grants. Run
  `make test-db`.

Recent changes and their reasons are in [changes since v1.0.1](process/unreleased-changes.md).
