# Deployed launch qualification

## Local foundation check — 21 November 2026

On reviewed base `9510352`, local `make check` passed with 949 backend tests,
37 console tests and 31 Edge tests; 222 optional database tests were skipped.
`make eval-corpus` completed 12 deterministic boundary fixtures. A separate
PostgreSQL 17 test rejected pending approval before remote mutation, and the
lost-create-response reconciliation test passed. The frontend browser suite
passed 13 tests on a serial retry; the initial parallel run timed out in three
tests under host load. These results use fixtures and do not establish live model
quality, real GitHub publication, managed sandbox behavior, or hosted readiness.

The complete `make demo-local` rerun passed all five cases on a dedicated local
PostgreSQL 17 cluster: both worker recovery cases, lost-create reconciliation,
and the normal and response-lost revision-to-publication journeys. The report
identified base `9510352` and a dirty worktree, so it is not clean-commit
reproducible evidence. An earlier run failed the standalone reconciliation case;
the direct test and the complete rerun passed afterward.

Follow-up verification of clean commit `743b3e1` passed all five demo cases with
`tested_source_reproducible=true`. The [clean local evidence](evidence/local-foundation-20261121.md)
records the complete checks and their limits.

The [first Local quality run](https://github.com/marsh15/continumm/actions/runs/45924104070)
passed on 27 November 2026 for commit `d3daf4e`. GitHub Actions verified the build,
Chromium console tests, local demo and owner controls against a disposable
runner-local PostgreSQL 17 service. Deployed qualification uses separate evidence.

Status on 20 October 2026: **BLOCKED / NOT RUN**. Public admission remains off.
The owner deferred T34's live demonstration until service setup is available.
A local configuration-presence check found no runtime database, GitHub App ID/key,
or Supabase URL/key. No secret values were inspected or recorded.

On 28 November 2026 the owner confirmed that an isolated hosted qualification
environment is unavailable. The hosted gates below remain open.

Local tests, rendered screenshots, fixture evaluations and queue benchmarks do
not qualify a deployed release. The following must run against the actual
owner-configured Render/Supabase/GitHub/sandbox/provider environment:

| Gate | Evidence required | Current result |
|---|---|---|
| Connectivity | Dated `make smoke-hosted` result and private object hash/cleanup proof | Not run |
| Sandbox | Actual server-side timeout, API death and no stale result acceptance | Not run |
| Sleep/wake | Render asleep while Edge ingress commits; bounded wake/drain | Not run |
| Delivery recovery | Failed App deliveries, rate limits and inspection-history gap | Local fixtures only |
| Restoration | Private object restoration and quarantine before writes | Local fixtures only |
| OpenAI | One Python and one Node admitted-run smoke using owner BYOK | Not run |
| Anthropic | One Python and one Node admitted-run smoke using owner BYOK | Not run |
| Signature demo | Real generation, revision, exact approval and normal GitHub publication | T34 deferred |
| Public lifecycle | Fresh account completes console and comment journeys | Not run |
| Hidden correctness | Managed independent checker outside the writable workspace | CLI, service, fenced activity and observer implemented; hosted execution missing |
| Adversarial corpus | Twelve deterministic tasks covering the required failure and attack classes | Local scripted coverage; model behavior unmeasured |
| Final acceptance | Every acceptance item in `tasks/plan.md` evidenced | Open |

Before qualification, follow hosting, ingress, wake, credential, operator and
retention setup documents. Keep `CONTINUUM_ENABLE_PUBLIC_ADMISSION=0`. Confirm
operator/model/sandbox allowances and explicit opt-ins before a paid or hosted
smoke. Record the immutable release commit, UTC time, redacted service identity,
resource usage, authoritative intermediate/final state and cleanup outcome.
Never turn a configuration example or expected result into measured evidence.

Only after all gates pass should the operator explicitly enable public admission.
The independent [status/help document](../STATUS.md) must remain reachable if
Render sleeps or is suspended. No automatic release or admission enablement is
part of the local test commands.

Use the [final acceptance evidence map](acceptance-evidence.md) to locate local
proof and the remaining release experiment for each plan item.
