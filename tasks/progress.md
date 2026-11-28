# Implementation progress

The canonical scope is [plan.md](plan.md); acceptance criteria remain in
[todo.md](todo.md). The older blueprint is historical.

## 28 November 2026 — console release gaps closed locally

- Credential replacement compares the observed binding revision under the owner
  lock. A retry of key A after replacement with key B returns a conflict and keeps
  key B selected. A key for an individual run is encrypted and bound atomically,
  stays out of the saved-key list, and is erased when the run ends. Owners can
  choose this flow even when the repository has a saved default.
- The task form shows the authorized branch, revision, test command, provider,
  limits and retention before submitting. The admission transaction checks the
  preview digest against the committed pins. A retry can recover the original
  committed run. Older API clients can still omit the preview field.
- The run page can download the approved patch and typed validation evidence
  after confirmed publication. Downloads verify current repository access,
  owner scope, retention, and the approved artifact binding. Tests cover the
  authorization and deletion boundaries and apply an exported patch with Git.
- Verification passed 16 focused backend tests, 47 console tests, 31 Edge tests,
  14 Chromium tests and 12 deterministic evaluation fixtures. The Python package
  and frontend built successfully.
- No hosted qualification environment is available. Public admission remains off
  pending deployed integration evidence and release approval.

## 26–27 November 2026 — local completion audit

- The console now submits tasks with or without a GitHub issue, offers account
  deletion, and shows the recorded GitHub PR link after successful publication.
  Failed repository or credential reads offer a retry in the task form.
- The run page can cancel work and resume a run with a saved credential. Both
  mutations require the owner session and CSRF validation. Cancellation keeps
  history and unresolved external effects visible. Credential replacement checks
  the admitted provider and active saved credential in one transaction. The
  PostgreSQL exercise covers replay, deleted runs, and cross-account denial.
- Local quality CI now runs Chromium and adds PostgreSQL coverage for admission,
  publication completion, wake and status drains, and account isolation. The
  fault runner rejects database URL routing overrides. Package and container
  inputs exclude generated test artifacts. Storage and webhook tests now control
  the delayed response path so scheduling load does not decide what they cover.
- Working-tree verification completed all five PostgreSQL demo cases and 22
  focused database checks. The 13 Chromium tests and 12 deterministic evaluation
  fixtures passed. The wheel, source archive, console, and Docker image built.
  The image's non-root offline smoke confirmed that it contains the built console
  and includes the cancellation route. The verified lockfile included `undici`
  8.12.3, which was committed before updating `main` on GitHub.
- `make check` passed with 957 backend tests, 222 opt-in database or benchmark
  skips, 44 console tests, and 31 Edge tests. A separate run with all PostgreSQL 17
  fixture databases and the benchmark enabled passed all 1,179 backend tests.
  The first [GitHub Actions run](https://github.com/marsh15/continumm/actions/runs/45924104070)
  passed all steps for commit `d3daf4e` on 27 November 2026.
- Remaining release work includes hosted integration and live qualification,
  browser entry for run-scoped provider keys, and authorized artifact downloads
  after publication. Public admission remains disabled. See the [completion
  guide](completion-guide.md) and [release gates](../docs/release-qualification.md).

## 21 November 2026 — controlled local foundation recheck

- Clean commit `743b3e1` passed all five local demo cases, including revision,
  approval, simulated branch/PR publication and response-loss recovery. A
  separate PostgreSQL test denied pending/forged approval without remote mutation.
- Fresh locked bootstrap, `make check` (949 backend, 37 console and 31 Edge tests;
  222 optional database skips), 12 deterministic fixtures, package/frontend
  builds and all 13 serial browser tests passed.
- CI now includes a disposable PostgreSQL 17 service for the demo and approval
  denial boundary. Its first GitHub run is still unverified. The recorded
  [clean local evidence](../docs/evidence/local-foundation-20261121.md) distinguishes
  fixture behavior and remaining hosted gates; T34 live qualification stays open.
- The existing lockfile update and untracked artifacts were preserved. Clean
  bootstrap still reports the committed `undici` dependency audit finding;
  no clean dependency audit result is claimed.

## 11 October 2026

- T01: complete. `make check` passed formatting, lint, strict typing and 10 tests;
  the settings target passed 7 tests; Python package and pinned Docker image built.
- T02: complete. Generated OpenAPI schema/types, React shell and secure static serving
  verified by `make check` (15 backend tests, 3 component tests), `make build`,
  a production-container HTTP probe and a rendered desktop browser check.
- T03: local preparation complete; hosted acceptance remains pending. The guarded
  startup probe, Render Free descriptor, PostgreSQL adapter and private Storage
  adapter are implemented. `make check` passed with 49 backend tests, 2 optional
  local integration skips and 3 frontend tests; explicit `make test-integration`
  passed both tests against disposable PostgreSQL 17.11. `make build` passed,
  and `make smoke-hosted` correctly refused this non-Render workstation.
  The temporary PostgreSQL container was removed. The operator confirmed Render
  and Supabase projects are not set up; [hosted evidence](../docs/evidence/t03-hosted.md)
  remains **NOT RUN**. Follow [hosting setup](../docs/hosting-setup.md) next.
- T04: local preparation complete; hosted proof remains pending. The pinned
  `vercel==0.11.6` adapter uses exact session handles, bounded output/file streams,
  immutable image configuration and explicit smoke IDs. `make check` passed with
  66 backend tests, 2 optional PostgreSQL skips and 3 frontend tests; `make build`
  passed. The disabled smoke target refused before SDK calls. No Vercel calls
  were made. [Hosted evidence](../docs/evidence/t04-hosted.md) remains **NOT RUN**.
- T05: local preparation complete; hosted acceptance remains pending. The Deno
  receiver verifies bounded raw bodies before parsing and acknowledges only a
  committed inbox result. Private migration metadata, column-limited ingress
  privileges and unsafe-role rejection are verified. The PostgreSQL 17.11
  integration passed, including duplicate/conflict/lost-ack and permission cases.
  `make check` passed with 68 backend tests, 3 optional integration skips,
  3 frontend tests and 14 Deno tests; `make build` passed. The disposable database
  container was removed. [Hosted evidence](../docs/evidence/t05-hosted.md) is
  **NOT RUN**.
- T06: local preparation complete; hosted acceptance remains pending. The fenced
  DB-ticket dispatcher checks pending work, backoff and capacity holds. The
  authenticated backend commits coalesced receipts without claiming a drain.
  Real PostgreSQL 17 tests cover concurrency, expiry during lock waits, role
  privileges, rollback/re-upgrade and the actual Edge-to-FastAPI path. `make check`
  passed with 83 Python tests, 4 expected environment skips, 3 frontend tests and
  21 Edge tests; `make build` passed. The separate T06 PostgreSQL integration
  passed, and its database/API fixtures were removed. The cron SQL remains
  unexecuted locally and hosted. [Hosted evidence](../docs/evidence/t06-hosted.md)
  is **NOT RUN**; `last_successful_drain_at` remains null until a real consumer
  commits a drain.
- T07: local persistence complete. Private runtime tables enforce explicit states,
  composite owner foreign keys, logical work uniqueness, attempt generations,
  and bounded append-only events. Principal-scoped repositories and forced RLS
  passed the dedicated PostgreSQL 17 integration, including cross-account denial
  and downgrade/re-upgrade. `make check build-package` passed with 83 Python
  tests, 5 expected integration environment skips, 3 frontend tests and 21 Edge
  tests. The separate T07 integration passed and its container was removed.
  See [runtime setup](../docs/runtime-persistence.md). Hosted gates remain open.
- T08: local atomic activity transitions complete. Accepted result, state, event,
  and next job commit together in run/step/job lock order. Exact replay adopts
  a receipt; changed intent conflicts. Dedicated PostgreSQL 17 tests passed late
  failure rollback, terminal rejection, T07 regression, and migration rollback/
  re-upgrade. Unit checks cover bounded deadlock/serialization retries and no
  connection-loss retry. `make check build-package` passed with 87 Python tests,
  6 expected integration environment skips, 3 frontend tests and 21 Edge tests.
  Both owned database fixtures were removed. The internal service remains
  unconnected to execution until T09 fencing; hosted gates remain open.
- T09: local claims, heartbeats and fencing complete. Principal-scoped batch-one
  claims issue monotonically increasing generations and immutable attempt
  identities. Intermediate checkpoints and final results require a current
  execution lease; database time is checked after locks and before commit.
  Dedicated PostgreSQL 17 tests passed independent-process competitors, stale
  writes, expiry during lock waits/heartbeat/checkpoint/result writes, and legacy
  migration preservation/rollback. The adapted T08 PostgreSQL integration also
  passed. `make check build-package` passed with 90 Python tests, 7 expected
  integration environment skips, 3 frontend tests and 21 Edge tests. The final
  checkpoint regression passed separately; its fixture container was removed.
  Checkpoint C is complete locally. A follow-up PostgreSQL integration formed
  an actual two-transaction lock cycle, captured `40P01`, proved rollback before
  retry, and verified one committed result/event/next job plus receipt adoption.
  The focused integration, formatting, lint and typing passed; its owned
  fixture was removed.
  Hosted gates remain open.
- T10: local recovery, retries and durable waits complete. Failure counts are
  distinct from attempt generations; retries persist `available_at`, honor
  retry-after/deadlines, and stop after three classified transient failures.
  Recovery requeues only explicitly replay-safe work; unknown effects move to
  needs attention. Capacity waits without a known resume time remain manual.
  Separate isolated PostgreSQL 17 targets passed T10 recovery, T08 transitions
  and T09 leases/deadlock regression. Each target uses its own disposable server
  because fixture role names are cluster-wide. Final formatting, lint, typing,
  101 Python tests (8 expected integration environment skips), and package build
  passed; unchanged frontend/Edge checks passed with 3/21 tests. The owned
  fixture was removed and unrelated containers preserved. Hosted gates remain
  open. See [runtime setup](../docs/runtime-persistence.md).
- T13 onward: pending their declared dependencies.

## 12 October 2026

- T11: local cancellation and deadline terminality complete. Owner cancellation
  requires no GitHub reauthorization; cancellation/expiry commit lease and
  generation revocation, terminal state, event and pending cleanup intents
  together. The account slot is released while unresolved reservations and
  dispatch observations remain independent. Late observations and exact receipt
  adoption cannot reopen execution. Bounded database-time expiry uses the same
  terminalization path; competing cancellation/expiry preserves the first
  terminal outcome. The isolated PostgreSQL 17 target passed ownership, stale
  writes, dispatch/result/cancellation races, before/due deadline checks, and
  populated migration downgrade/re-upgrade. `make check build-package` passed
  with 101 Python tests, 9 expected integration environment skips, 3 frontend
  tests and 21 Edge tests. Cleanup intents remain pending for later adapter
  dispatch; no remote stop or mutation was performed. Hosted gates remain open.

- T12: local run timeline complete. Owner-scoped snapshots and event pages use
  consistent database snapshots; decimal-string SSE cursors replay without JS
  precision loss. Typed privacy projections, access rechecks, bounded streams,
  disconnect cleanup, and gap/reset recovery are verified. The default identity
  boundary remains closed until the identity slice. `make check build-frontend
  build-package` passed with 119 Python tests, 10 expected integration environment
  skips, 16 frontend tests and 21 Edge tests; the isolated PostgreSQL 17 event
  target passed. A loopback-only app with a trusted test identity rendered a real
  PostgreSQL-backed waiting-credentials snapshot and two committed runtime
  events; status refresh and connected timeline were checked in the browser.
  No public auth, model or GitHub execution was enabled. Checkpoint D's process
  loss and paused-worker demonstrations are next; hosted gates remain open.

- Checkpoint D: complete locally. Separate real SIGKILL and SIGSTOP/SIGCONT
  worker tests passed against PostgreSQL 17. Generation 2 reloads and validates
  generation 1's committed checkpoint before deriving its accepted result;
  a resumed stale worker receives `LeaseLost` for intermediate and final writes.
  Controlled database lease expiry is documented separately from the production
  60-second lease. The rendered seven-event timeline shows recovery, rejection
  and accepted progress. The process target passed 2 tests and the focused event
  target passed; formatting, lint, typing, 119 Python tests (12 expected
  integration environment skips) and package build passed. The idle-SSE
  connection acknowledgment fix was separately committed and pushed. All owned
  apps/clusters and private retained credentials were removed.
  [Local evidence](../docs/evidence/checkpoint-d-local.md).

- T13: local repository preflight implemented. Numeric repository/commit/profile
  identities, fail-closed trusted authorization, fixed-origin bounded metadata
  reads, strict Python/npm profiles, and Python dependency closure validation
  precede any allocation. Migration 08 adds durable five-check/hour admission,
  one active reservation, ten-minute technical caching, DB-clock stale-check
  fencing, and owner RLS. Dedicated PostgreSQL 17 verification passed, including
  concurrent reservations and migration rollback. Full local checks and package
  build passed; final focused regression totals are in the preflight evidence.
  Live GitHub App verification remains pending T33.
  [Contract and local verification](../docs/repository-preflight.md).

- T14: canonical source archives complete locally. Deterministic strict USTAR
  inside gzip preserves permitted executable modes; separate archive and
  versioned tree SHA-256 values are verified without filesystem extraction.
  Bounded single-member inflation precedes raw-header checks; links, sparse and
  extension records, unsafe/colliding paths, cache directories, corrupt gzip,
  noncanonical metadata and malformed endings fail closed. The archive target
  passed 51 tests; Python formatting, lint, typing, regression tests and package
  build passed. [Format contract](../docs/canonical-archives.md).

## 13 October 2026

- T15: checkpoint storage complete locally. Immutable upload intents reserve
  bytes before dispatch, fresh access checks precede every source read, and
  verified objects attach atomically with accepted results/events under fencing.
  Unknown and orphaned uploads remain charged; stale workers cannot attach them.
  A dedicated PostgreSQL 17 proof covers parent chains, lost acknowledgments,
  rollback, quota contention, owner isolation, corruption attention and revision
  07 compatibility. The focused targets passed 63 tests, the complete Python
  suite passed 243 tests (14 optional integration environment skips), and
  formatting, lint, typing and package build passed. Storage HTTP clients now
  use transport-only test injection without ambient credentials or proxies.
  [Local evidence](../docs/checkpoint-storage.md). Hosted Storage remains pending.

- Checkpoint E: complete locally through the T15 PostgreSQL/HTTP fixture proof.
  Exact reconstruction, rejected uncommitted uploads and corrupt/missing-object
  attention are covered without substituting local files for committed state.
  [Evidence](../docs/evidence/checkpoint-e-local.md). Hosted restoration is pending.

- T16: managed allocation accounting complete locally. Migration 10 records
  stable attempts, explicit provider-period pools, full compute reservations and
  one global slot. Unknown creates/stops retain capacity; exact terminal evidence
  frees concurrency without refunding dispatched compute. Protected cleanup
  recovers never-authorized reservations after worker loss. Period rollover
  preserves resource identity and carries charge once. A dedicated PostgreSQL
  proof passed; 41 focused tests and 267 Python regression tests passed (15
  optional integration environment skips), along with formatting, lint, typing
  and package build. Legacy unaccounted CLI mutations now fail closed.
  [Local contract and verification](../docs/sandbox-allocation-accounting.md).
  Hosted allocation is still pending.

- T17: Python profile complete locally. The pinned CPython 3.13.12 image recipe
  contains isolated trusted setup and bounded wheel validation. The driver binds
  committed source to eligibility, fences each remote mutation, verifies active
  session deny-all egress before local wheel installation and pytest, and uses
  protected allocation cleanup. Sixteen profile tests, fourteen bootstrap tests,
  eleven SDK tests and the dedicated PostgreSQL allocation proof passed. The full
  Python suite passed 300 tests (15 optional integration environment skips), with
  formatting, lint, typing and package build passing. Image publication and the
  actual managed fixture are pending; cumulative run output accounting belongs
  to T30. [Contract and verification](../docs/python-execution-profile.md).

## 14 October 2026

- T18: Node profile complete locally. Node 24.21.0/npm 11.19.0 run through
  trusted script-disabled setup, source/manifest binding, per-action allocation
  fencing, verified deny-all test egress and protected cleanup. Installed content
  checks include bounded scans, links, hooks and detected native/browser inputs.
  Thirty-two profile tests and twenty-six bootstrap tests passed. The full Python
  suite passed 359 tests (15 optional integration environment skips), along with
  formatting, lint, typing and package build. Independent review found no local
  blocker. Docker was unavailable; image build/publication and managed fixture
  acceptance remain pending. [Contract](../docs/node-execution-profile.md).

- T19: typed source tools and policy complete locally. Strict requests and trusted
  permission intersections govern verified in-memory archives; patches create
  atomic candidates, while baseline tests, harnesses, manifests and CI stay
  protected. Known credential paths are filtered from inspection. Harness
  discovery is bounded and fails closed on unsupported forms. Twenty-eight
  policy tests and nine source tests passed, together with 400 Python regression
  tests (15 optional integration environment skips), formatting, lint, typing
  and package build. [Contract](../docs/source-file-tools.md).

## 15 October 2026

- T20: immutable candidate validation complete locally. Preparation preserves the
  original Git eligibility receipt and rechecks candidate lineage and protected
  tests. Baseline and candidate execute in sequential fresh allocations, with
  verified baseline cleanup required before candidate creation. Bounded evidence
  separates original failures, final failures and inconclusive outcomes; test
  filesystem writes cannot replace the candidate. Twenty-five validation integration
  tests, two preparation tests, nineteen Python adapter tests and thirty-four
  Node adapter tests passed. The full Python suite passed 434 tests (15 optional
  database environment skips), with formatting, lint, typing and package build.
  [Contract and code review guide](../docs/candidate-validation.md). Hosted
  execution remains pending. Evidence acceptance uses the existing fenced T08
  caller; T21 worker orchestration has not started.

- T21: worker checkpoint recovery complete locally. The service adopts accepted
  receipts before restoring, reconciles prior allocations, restores only the
  exact latest accepted artifact and rechecks candidate bytes against a fresh
  restore before committing. Ten cases passed on a dedicated PostgreSQL 17
  instance, including real SIGKILL windows around upload/commit, stale output,
  forged snapshots, owner isolation, retained unknown-allocation capacity and
  corrupt/expired latest artifacts. Three allocation-identity unit tests and the
  existing T15 PostgreSQL checkpoint proof passed. The full Python suite passed
  438 tests with 24 optional database cases skipped. Formatting, lint, typing and
  package build passed. The dedicated database instance was stopped and removed.
  [Recovery contract and evidence](../docs/workspace-recovery.md).

- Checkpoint G: complete locally through T21 process recovery, T20 immutable
  validation and the existing archive/source-tool security fixtures. Hosted
  managed execution and publication remain pending.

- T22: scripted durable agent loop complete locally. Migration 11 stores fenced
  intent, complete responses and immutable stable call identities with owner
  RLS. Per-call activities execute persisted arguments through T19 and accept
  results/checkpoints through T08/T21/T15. Process loss reuses complete responses;
  incomplete or malformed responses never dispatch, and unknown dispatched
  requests stop in attention. Ten dedicated PostgreSQL cases passed, including
  SIGKILL recovery, cross-account denial, sequential multi-turn source edits,
  protected-test denial, retained reservations and downgrade compatibility.
  The full Python suite passed 439 tests with 33 optional database cases skipped;
  formatting, lint, typing and package build passed. Live adapters and full
  cumulative model token limits remain later tasks.
  [Contract and evidence](../docs/scripted-agent-loop.md).

- T23: credential encryption and BYOK lifecycle complete locally. AES-256-GCM
  binds owner/provider/scope/run/credential/version; saved keys require explicit
  opt-in, and per-run material is erased transactionally at terminal transitions.
  The owner-RLS store supports provider-pinned bindings, one-use dispatch
  authorizations, revocation, replacement, rotation and bounded repair. The
  focused target passed ten tests with the dedicated PostgreSQL 17 proof enabled,
  including expiry during a row-lock wait and all four terminal states. The full
  Python suite passed 448 tests with 34 optional database cases skipped;
  formatting, lint, typing and package build passed. Runtime dependency audit
  found no advisories. A dev-only pytest advisory and its private-directory
  mitigation are recorded in the [credential contract](../docs/credential-lifecycle.md).
  No live keys, provider calls or public credential routes were used.

- T24: OpenAI adapter complete locally. The pinned official Responses SDK uses
  disabled retries, strict sequential function calling, store=false and bounded
  request deadlines. Durable turns preserve continuation, provider IDs, latency
  and nullable usage; encrypted one-use credential grants precede dispatch.
  Nine offline protocol tests and thirteen dedicated PostgreSQL agent-loop tests
  passed, including missing-key resume, known/unknown usage and response reuse.
  The full Python suite passed 457 tests (37 optional database cases skipped),
  with formatting, lint, typing and package build passing. The live task gate
  remains pending: eval-live fails closed until the controlled admitted-run
  harness exists. [Contract](../docs/openai-adapter.md).

- T25: Anthropic adapter complete locally. The official Messages SDK uses the
  pinned Sonnet model, disabled retries, strict sequential tools and one-use
  encrypted credential dispatch. Full ordered content (including thinking
  signatures) survives persistence; tool IDs, stop reasons, cached input,
  cache-creation input, latency and unknown usage follow the shared contract.
  Sixteen Anthropic protocol tests passed, as did all six shared provider
  PostgreSQL cases. The full Python suite passed 473 tests (40 optional database
  cases skipped), with formatting, lint, typing and package build passing.
  Live Anthropic execution remains pending; eval-live fails closed without the
  controlled admitted-run harness. [Contract](../docs/anthropic-adapter.md).

- T26: cumulative model limits and durable context complete locally. A run pins
  task inputs, tool schemas and exact model at its first turn preparation.
  Row-locked reservations enforce 30 requests, 120,000 input and 30,000 output
  tokens, with 4,096 output per request. Known usage settles reservations;
  unknown outcomes retain them, and reported overruns stop before tools.
  Context comes from verified accepted responses/results with exact provider
  continuation and bounded visible summaries; caller history, corrupt evidence
  and legacy prepared turns without provenance fail closed. Migration backfills
  existing usage rather than resetting allowance. The final `make check` passed
  498 Python tests (55 optional database cases skipped), 16 frontend tests and
  21 edge tests, plus formatting, lint, Python/TypeScript typing and API checks.
  Dedicated PostgreSQL 17 verification passed 31 cases, including concurrent
  reservations, migration backfill, process loss, corruption rejection and both
  providers' two-turn tool/result flows. Package and frontend production builds
  passed. Docker verification remains pending because its daemon is unavailable.
  No live or paid provider call was made. The disposable database was removed.
  [Limits and context contract](../docs/model-limits.md).

## 16 October 2026

- T27: exact publication approvals complete locally. Migration 16 adds
  owner-isolated immutable manifests, checkpoint/evidence foreign keys and
  one decision per run revision. The T20 bridge records strict passing evidence
  through T08; freezing restores verified archives and checks the hash-verified
  apply-patch checkpoint chain to the original validation baseline, including
  multiple accepted edits. Canonical manifest hashing binds deterministic Git
  objects/commit bytes, cumulative patch digest, exact branch/PR fields,
  validation result, policy and capped deadlines. Independent Git commands
  confirm tree/commit identity for nested directories, Unicode, binary and
  executable files. Decisions serialize against cancellation/revision/expiry;
  approval queues one publication job, rejection uses terminal cleanup, and
  changes awaits T28. Each future remote mutation requires a fresh grant bound
  to current execution, operation, manifest digest and PostgreSQL time.
  Prepared manifests recover after transition loss; an obsolete approval's
  expiry cannot terminalize a newer revision. `make check` passed 508 Python
  tests (optional database cases skipped), 16 frontend tests and 21 edge tests,
  with formatting, lint, typing and API checks. Package/frontend builds passed.
  Dedicated PostgreSQL 17 verification passed 44 approval, agent-loop, provider
  and model-limit/context cases. The disposable database was removed after
  verification. Repository facts/access default to fail closed until the T29
  live verifier; T27 adds no public route or GitHub writes. Docker, real-provider
  approval flows and hosted release evidence remain pending. No paid provider
  call was made. [Approval contract](../docs/approvals.md).

- T28: candidate review interface and bounded rework complete locally. The
  authenticated review query verifies manifest/evidence hashes and pinned source
  archives, checks current repository access and rechecks state/deadlines before
  returning. The responsive diff screen shows file navigation, both validation
  phases, exact manifest/digest, expiry and cumulative allowance. Approve/reject
  and required-feedback changes use durable owner-scoped 24-hour idempotency;
  actual streamed bodies are capped before JSON parsing. Shared approval logic
  supports only revision 0→1→2, creates a new fenced agent turn for each rework,
  binds database feedback into context provenance, and preserves the pinned
  task/model/tool schemas, resource usage and original deadline. Original
  revision-0 context hashes stay compatible. PostgreSQL 17 passed 50 review,
  approval, agent-loop, provider and cumulative-budget/context tests, including
  two new checkpoints/evidence/manifests, old approval rejection, competing
  decisions, cross-owner/access denial and actual HTTP decision/replay. The
  temporary database was removed. `make check`, package/frontend builds and
  the Chromium browser suite passed: 519 Python tests (74 optional database cases skipped), 22
  frontend tests, 21 edge tests and six Chromium browser tests, with formatting,
  lint, Python/TypeScript typing, API generation checks and builds passing.
  Browser tests exercise the built UI with explicit API fixtures, including
  keyboard/mobile layout, hostile text, expiry/stale state and retry identity;
  desktop/mobile renders were inspected. Playwright is pinned as a dev-only
  browser-test dependency. The default API still fails closed without injected
  identity, service and CSRF/origin boundaries; T29 must provide live sessions
  and GitHub authorization. Docker, hosted integration and real-provider review
  remain pending; no paid provider or GitHub mutation was made.
  [Review contract and verification](../docs/review-interface.md).

## 17 October 2026

- T29: GitHub identity, sessions and authorization complete locally. Migration
  18 adds restricted auth routines, one-use hashed browser-bound OAuth state,
  shared IP-HMAC rate limiting, hashed seven-day sessions and owner-bound
  encrypted GitHub user tokens. Authlib handles fixed-callback S256 PKCE and
  bounded OAuth exchange; login rotates the browser session and retains the
  immutable numeric GitHub identity across handle changes. Refresh tokens are
  discarded and repository access requires reauthorization after the eight-hour
  user token expires. Current checks independently verify actor write permission
  and App/user installation intersection using a repository-scoped read-only
  App token. The configured browser boundary now supplies identity, CSRF/origin
  checks and review authorization while remaining explicitly disabled without
  server configuration. Security headers cover the application; the existing
  documentation UI uses script nonces and review meters need no inline styles.
  A read-only Luna/high review found no authentication bypass. `make check
  build-package build-frontend test-e2e` passed 539 Python tests (82 optional
  database cases skipped), 22 frontend tests, 21 edge tests and six browser
  cases, including typing, lint, formatting, API generation and both builds.
  Dedicated PostgreSQL/security verification passed 59 auth/review/approval,
  agent-loop/provider and budget/context cases; the existing T23 PostgreSQL
  credential lifecycle test also passed. Tests cover concurrent state replay,
  expiry after a held row lock, session rotation and token decryption after
  relogin, suspension/deletion/expiry, private-table denial, actual callback and
  CSRF logout, and session-to-review authorization with removed repository
  rights. The disposable databases were removed. Runtime and both npm audits
  found no known vulnerabilities; the previously documented dev-only pytest
  advisory retains its private-temp-directory mitigation and separate upgrade
  review. Real GitHub consent/installations, production proxy/cookie behavior,
  hosted verification and Docker remain pending. No live credentials, paid
  provider request or Git publication was used. [Configuration and trust
  boundaries](../docs/github-authorization.md).

- T30: local external-operation ledger complete. Migration `20261017_19` adds
  owner-isolated immutable intent, dispatch ownership and append-only observations.
  Only a newly committed dispatch authorization permits a send; adopted receipts
  permit reconciliation without another mutation. Prepared intent can be rebound
  after worker loss, while dispatched identity cannot be rewritten or rearmed.
  Cancellation blocks new dispatch while preserving matching late observations.
  Approval revision, requested operation and expiry are checked, including after
  authorization writes; exact remote action validation remains the T31 adapter's
  responsibility. Three dedicated PostgreSQL 17 tests passed with a controlled
  fake remote, lost responses, delayed visibility, restarted workers, concurrent
  dispatch, retry adoption, cancellation, stale ownership, approval expiry during
  event insertion, and direct database guard checks. Nineteen approval/deadline/
  review regression cases passed against PostgreSQL. `make check build-package
  build-frontend` passed 539 Python tests (85 optional database skips), 22 frontend
  tests, 21 edge tests, formatting, lint, strict typing and both builds. Final
  backend checks were repeated after the expiry error refinement and test updates
  with the same result. A read-only Luna/high review found no remaining T30
  blocker. No live remote mutation was made; hosted verification remains pending.
  [Ledger contract and limitations](../docs/external-operation-ledger.md).

- T31: local deterministic Git and managed-branch publication complete. The
  trusted service rebuilds the frozen archive into exact approved Git objects,
  validates commit bytes and returned SHAs, and obtains fresh operation-specific
  approval and scoped GitHub authorization before writes. Mutations recheck the
  approved repository coordinates and base; only exact branch creation/adoption
  is supported, with no force update or implicit rebase. Unknown effects use
  read-only reconciliation, including after source cleanup or lease loss; known
  conflicts remain sticky and transient reads do not invent a conflict. Calls
  perform at most 16 new Git mutations and return resumable `pending` receipts.
  Source path nodes and Git object counts are bounded before construction.
  Independent Luna/high review accepted the workload-bound correction and found
  no remaining blocker. Final backend checks passed formatting, lint, strict typing
  (75 source files), 548 Python tests (92 optional database skips), and package
  build. A final isolated PostgreSQL run passed all 38 publication, ledger,
  approval/deadline, review and auth cases, including the low-budget resumption
  proof. Seven HTTP publication fixtures are included in the Python total.
  All 22 frontend tests passed on a sequential rerun after host-load timeouts;
  API generation/types, 21 edge tests and frontend build passed. Disposable
  PostgreSQL was removed. No live publication API call was made. PR creation,
  workflow wiring and hosted verification remain later work.
  [Publication contract and local limits](../docs/github-branch-publication.md).

## 18 October 2026

- T32: local pull-request creation and reconciliation complete. The trusted PR
  adapter obtains a one-repository Pull requests scope, checks current actor/App
  rights and approved base/head before a single create, and scans all PR states
  within page/byte/time bounds. The service adopts one exact approved identity,
  persists PR number/ID/URL and open/closed/merged observations, and surfaces
  duplicate or divergent matches without reopening or overwriting PRs. Lost
  responses and negative or incomplete reads never grant replacement creation.
  Read-only adoption and conflict discovery atomically seal prepared intents;
  no live lease or new send grant is required. Fresh detail state takes precedence
  over a stale list, and conflict remains sticky across concurrent confirmation.
  Independent Luna/high review's adoption/state findings were fixed and closed.
  Backend formatting, lint, strict typing (77 source files), 555 Python tests
  (125 optional database skips) and package build passed. PostgreSQL verification
  covered all 71 PR-fault/branch/ledger/approval/review/auth cases: 70 passed in
  the combined run, and the remaining large-conflict test passed after correcting
  its expected fixture count from 1,001 to 1,000. This includes 33 PR fault cases.
  All 22 frontend tests, API generation/types, 21 edge tests and frontend build
  passed. Disposable PostgreSQL was removed. No live PR API call was made;
  attention UI, end-to-end workflow wiring and hosted proof remain later tasks.
  [PR publication contract and local limits](../docs/github-pr-publication.md).

- T33: external attention and cancellation display complete. The run-detail panel
  independently displays unresolved publication, legacy dispatch, reservation and
  cleanup effects while preserving terminal run status. The authenticated API
  projects fixed safe fields, caps each effect class at 100 with explicit
  truncation, and retains unrecognized legacy observations as uncertain. The
  CSRF-protected investigation command derives the exact stored approval binding
  and uses the T32 reconciler for GitHub reads and local evidence adoption only;
  it cannot dispatch, replace a PR, or resume the run. Production wiring uses the
  configured owner GitHub authorization boundary and needs no retained source
  archive. Independent Luna/high review found no remaining remote-write or
  terminality bypass after the legacy-observation correction. Verification passed
  formatting, lint, strict typing (79 source files), 557 Python tests (126 optional
  database skips), package build, all 72 PostgreSQL publication/ledger/approval/
  review/auth cases, 23 frontend tests, generated API checks and 9 browser cases.
  Desktop/mobile visual review preserved the existing product layout without
  overflow. No live GitHub publication or hosted proof was performed.
  [Attention interface and limits](../docs/external-attention.md).

- T34 preparation: added guarded `make demo-local` and `make test-faults` commands
  with private, bounded JSON evidence. Five separate local cases passed: actual
  process death and checkpoint recovery, resumed stale-owner rejection, PR
  response-loss reconciliation, and coherent revision/approval/publication
  journeys with normal and lost fixture responses. The composed journey caught
  and corrected a test helper that assumed one approval per run. The runner
  rejects missing confirmation, non-loopback/wrong database targets, libpq routing
  overrides, retained fixture credentials, skips and failed experiments; timed
  out case process groups are killed and reaped. Backend verification passed
  576 tests (128 optional database skips), lint, formatting, strict typing and
  package build. Render's Blueprint now includes the runtime URL required by
  production settings. User-selected live target: Render, OpenAI and
  `marsh15/continumm`; the owner confirmed these services are not configured.
  A clean-commit rerun at `832aa42` passed all five demonstration cases and
  the three-case guarded fault target; its JSON report records local-only proof
  with no live execution. [Report](../docs/evidence/t34-local.json).
  T34 remains incomplete: no live provider patch/PR or hosted recovery was
  performed, and the complete model workflow is not wired. T35 has not started.
  [Local evidence and remaining gates](../docs/evidence/t34-demonstration.md).

- T34 publication-worker slice: implemented exact-run queue claims, bounded async
  dispatch with heartbeats, a model/tool dispatcher using trusted resolvers, and
  an opt-in publication-only operator CLI. Approved publication runs use existing
  branch/PR services, commit replay-safe continuations for bounded branch slices,
  and stop on unknown/conflicting effects. A specialized transactional finalizer
  checks the exact current approved manifest, confirmed branch/PR ledger and
  reference, live lease and absence of unresolved work before accepting success.
  Generic activity results cannot set success. Migration 20 permits the resulting
  receipt; rollback preserves history while rejecting new success rows on the
  older constraint. Verification passed 607 tests (144 optional database skips),
  typing across 83 source files, lint, formatting, package build, and all 16 new
  PostgreSQL worker/completion cases. Broader publication/approval/rework checks
  passed after fixing a test fixture that violated the active-account limit.
  Independent Luna/high review found no blocker. No live or paid calls were made.
  [Worker scope and remaining composition](../docs/activity-runner.md).

- T34 persisted-input slice: added an owner- and lease-fenced resolver for turns
  whose model/context/schema were already pinned by a trusted `prepare_turn`.
  It checks activity identity, revision and schema digest and uses the same
  earliest accepted baseline artifact as the durable agent loop. Missing pins
  reject without defaults. Verification passed 609 Python tests (145 optional
  database skips), formatting, lint, typing and package build; the focused
  PostgreSQL integration also passed. Luna/high review found no blocker within
  this resumed-turn scope. Initial input pinning, policy/validation composition
  and the live demonstration remain open. No live calls were made.

- T34 first-turn initialization slice: the persisted resolver now exposes a
  trusted initialization API that atomically pins exact model/context/schema
  inputs under a current revision-zero agent-turn lease and accepted baseline.
  Same-value initialization is idempotent; conflicting, partial and missing
  historical pins reject. Initialization leaves model reservations and turn
  counts unchanged, then feeds the existing durable preparation path. Two
  PostgreSQL integration cases passed, along with 609 Python tests (146 optional
  database skips), formatting, lint, strict typing and package build. No live
  calls were made. Admission/source preparation, policy and validation
  composition and live service setup remain open; T35 has not started.

- T34 validation activity slice: added lease-bound candidate-validation and
  manifest-freeze handlers. They bind current revision and retained committed
  artifact identities before validation, use real typed validation evidence,
  queue freezing only for passing results, and stop failed/unknown results in
  needs_attention. Approval recording independently checks the current revision
  and globally latest accepted candidate. Source eligibility and checkpoint
  lineage remain a trusted resolver obligation pending admission composition.
  Verification passed 609 Python tests (150 optional database skips), formatting,
  lint, strict typing across 84 source files and package build. Separate
  PostgreSQL runs passed 25 cases across approval, rework and bounded publication; fixtures use
  real source preparation with controlled profile/allocation adapters. No live
  provider or hosted-sandbox calls were made. T34 remains open and T35 has not
  started.

- T34 persisted validation-source slice: migration 21 adds immutable,
  owner-isolated baseline/eligibility pins with runtime select/insert privileges.
  The trusted pin API verifies the retained root checkpoint against the actual
  profile plan; the concrete resolver reconstructs candidate authorization from
  accepted archive bytes and rechecks its revision/binding after restoration.
  Revision-zero pins survive owner-requested rework. Verification passed 609
  Python tests (151 optional database skips), formatting, lint, strict typing
  across 85 source files and package build. Separate PostgreSQL module runs
  passed 26 cases across source resolution, approval, rework and publication,
  including missing/conflicting/corrupt pins, owner/stale-lease guards and runtime
  update denial. Independent Luna/high review found no blocker. Admission must
  still supply the actual T13 receipt, current tool-policy wiring remains open,
  and no live services were used. T34 is open; T35 has not started.

- T35 account-scoped repository onboarding: added registration/default/check API,
  owner-only saved credential metadata and `/settings/repositories`. Fresh GitHub
  actor/App checks protect mutations; defaults-version fencing rejects stale
  eligibility results. Migration 22 enforces account isolation and protects
  original comment setup snapshots with claim-once identity and bounded expiry
  scrubbing. T36/T37 will attach that trusted handoff to public admission and
  verified command ingress. Verification passed 610 Python tests (153 optional
  database skips), three real PostgreSQL security cases, 27 component tests,
  11 browser tests, formatting/lint/typing and backend/frontend builds. Visual
  checks passed at desktop, 390- and 320-pixel viewports. No live account/provider
  actions were taken. [Contract](../docs/repository-onboarding.md).

- T36 atomic admission: added a default-off owner API with strict source schemas,
  fresh numeric GitHub issue/actor/App checks, immutable selections and atomic
  queue/run/credential/idempotency/original-comment handoff. Ten admission seats
  include waiting-credential runs; terminal transitions release them while
  sandbox/model accounting remains at existing dispatch boundaries. Migration
  23 uses a preprovisioned narrow NOLOGIN function-owner role and preserves
  repo-only free-text history on downgrade. Final checks passed 617 Python tests
  (154 optional database skips), 19 PostgreSQL cases across admission and affected
  lifecycle paths, 27 component tests, 11 browser tests, lint/format/typing across
  89 source files, OpenAPI export and backend/frontend builds. The coordinated
  credential-revocation race passed after fixing lock order. No live dispatch or
  hosted bootstrap was performed. [Contract and bootstrap](../docs/run-admission.md).

- T37 GitHub command intake: exact first-line parser, current owner write/App
  access and live-comment comparison, registration/account-age checks and atomic
  logical deduplication. Migration 24 separates 90-day metadata receipts from
  72-hour feedback; pending reads enforce expiry before cleanup. Verification
  passed 641 Python tests (155 optional database skips), 25 targeted
  command/parser/adapter tests including PostgreSQL migration/concurrency/RLS,
  the existing PostgreSQL admission regression,
  formatting/lint/typing across 90 source files, and wheel/source builds. T37
  provides an injectable trusted intake boundary; inbox draining, command effects
  and status comments remain for subsequent tasks. No external mutations occurred.
  [Contract](../docs/github-commands.md).

Local implementation is complete through T33 and T35–T44, with the local portions
of T45–T47 verified and T48 partially implemented. T34's live demonstration
remains deferred at the owner's request. T49 documentation is prepared; deployed
qualification and provider evaluation remain open. Public admission
remains disabled by default, and local tests do not establish hosted acceptance.

The requested implementation workers use `gpt-6-luna` with `high` reasoning.

The foundation was additionally built from a fresh clone of committed revision
`0134299` using `make bootstrap build-package build-frontend`.
[Build evidence](../docs/evidence/foundation-build.md) closes the first item in
Checkpoint A; its hosted items remain open.

T03 review corrections include request-scoped credentials, private-origin and
object-key checks, end-to-end HTTP deadlines and byte caps, conservative unknown
mutation outcomes, verified cleanup, and preservation of reports after teardown
failure. The one existing Starlette TestClient deprecation warning does not fail
the suite. A transient Docker Hub 502 required a build retry.

- T38 shared command execution and comment-only outbox: browser and GitHub
  commands share transactional approval/rework/cancellation services. Durable
  comment-to-run mappings recover lost acknowledgments before mutable issue reads.
  Status effects support waiting and terminal states, one fenced send, App-bot
  marker reconciliation and content/account expiry checks. Nine PostgreSQL cases
  and four mocked GitHub adapter tests passed. Public admission remains disabled;
  public inbox draining and T34 workflow composition remain deferred.
  [Contract](../docs/github-command-execution.md).

- T39 failed-delivery recovery: five-minute Cron tickets drive a bounded Edge
  scan with durable cursor/watermark overlap, per-GUID deduplication, rate-limit
  deferral, unknown-outcome preservation and explicit history gaps. A dedicated
  restricted login separates recovery from ingress/wake. Thirty Edge tests
  (21 existing and nine recovery) and one PostgreSQL adapter/migration case passed;
  no GitHub requests or hosted deployment occurred.
  [Setup and evidence boundaries](../docs/github-delivery-recovery.md).

- T40 retention/deletion: DB-time content expiry gates deny reads immediately; work deadlines
  fence execution while preserving the seven-day terminal history window. Owner deletion revokes sessions/GitHub tokens/provider keys and
  journals bounded cleanup; terminal transitions erase per-run keys. A bounded
  worker drain redacts governed content and an explicit private-object adapter
  reconciles deletion before releasing charged bytes. Unsupported provider copies
  remain visible. Three PostgreSQL lifecycle/API cases, four object-adapter tests,
  and the eight generated transition cases including legacy-schema teardown
  passed. The latest combined retention/export run passed four cases.
  [Retention contract](../docs/retention.md).

- T41 interface quality: existing visual direction retained; added keyboard skip
  navigation, route focus, descriptive titles, forced-color focus treatment and
  content-access expiry next to the run deadline. Twenty-seven component tests
  and thirteen Chromium tests passed, including 320/390/1280-pixel containment.
  Real rendered synthetic-fixture screenshots were inspected and retained. These
  checks do not claim the deferred hosted public journey is qualified.
  [Rendered evidence](../docs/evidence/t41-ui.md).

- T42 operator controls: a dedicated least-privilege database login serves an
  immutable-ID-allowlisted, read-only operations view and audited local controls.
  New admissions lock/check the global stop and account state in their commit
  transaction; missing control installation fails closed. Suspension revokes
  browser/GitHub authorization. PostgreSQL checks proved control serialization
  and denial of credential/session/raw-body/task reads and direct audit writes.
  Frontend typing and 29 component tests passed. No force-complete path exists.
  [Operator procedures](../docs/operator-runbooks.md).

- T43 portable recovery: owner-scoped allowlisted state and verified archives
  are encrypted with a separate AES-256-GCM key, journaled, limited to two local
  exports and bounded by content expiry. Deletion invalidates exports. Restore
  checks apply the current journal before content parsing, strip reusable
  identity/ownership, expire approvals and stage only in an automatically removed
  private quarantine. No production database import or mutation enablement is
  implemented. The combined retention/export PostgreSQL target passed four
  cases; final core verification passed 22 tests including current head and
  legacy-schema teardown. [Recovery scope](../docs/backup-restore.md).

- T44 generated invariants: eight fixed seeds exercise sixteen production-service
  operations each, plus competing result/cancel transactions. Every step checks
  state/event authority, checkpoint replay and stale-generation denial; failing
  traces are retained and deletion-minimized against fresh runs. All eight
  PostgreSQL cases passed in final core verification. I01–I20 are mapped to
  named existing boundary suites; bounded generation is not an exhaustive proof.
  [Invariant ledger](../docs/runtime-invariants.md).

- Final retention/security corrections: migration 30 restores immutable active
  content despite cleanup grants, permits only exact deletion-time redactions,
  clears setup snapshots and request bodies, and preserves terminal content
  after the work deadline. Queue claims and lease-owned writes now deny suspended
  accounts. The complete local failure matrix passed 190 tests without skips;
  another 25 credential/authentication/corrupt-history tests passed. Six lifecycle
  and export checks prove deletion plus the seven-day terminal window.
  [Security scope](../docs/security-verification.md).

- T45 local failure laboratory: all 37 plan rows have a named local test or an
  explicit deployment procedure. Twenty-one serial local groups passed 190 tests
  with zero skips, proving 31 rows. Process death, paused stale writes, lost PR
  responses and cross-channel races retain authoritative JUnit observations. Six
  deployment-only rows are explicitly NOT_RUN and remain release blockers.
  [Runner and scope](../docs/fault-laboratory.md).

- T46 local adversarial verification: account/command isolation, credential and
  authentication proofs, archive/tool denial and browser security checks passed.
  The fault laboratory exposed the active-manifest cleanup-grant regression;
  migration 30 fixes it and its related privacy boundaries. No live qualification
  or exhaustive audit is claimed. [Evidence scope](../docs/security-verification.md).

- T47 reproducible local measurements: nine trials with 12 jobs each compare
  one/two/four worker threads and a sequential in-memory baseline. Raw timings,
  statement counts, relation sizes, source/runtime provenance and forced lease
  reclaim measurements are retained. All trials passed; results show variance
  rather than guaranteed scaling. No model/sandbox or hosted performance claim
  is made. [Report](../docs/benchmarks.md).

- T48 partial: a bounded twelve-case Python/Node trusted-fixture pipeline uses
  production archive/edit boundaries and hidden checks outside the writable
  fixture workspace. Twelve repairs and thirteen tests passed, with raw source
  provenance retained. This measures harness behavior, not model coding ability.
  All four live provider/language smokes are NOT_RUN; the live command remains
  fail-closed pending T34's admitted-workflow composition and service setup.
  [Fixture evidence](../docs/evaluation.md).

### Final local verification — 20 October 2026

- `make check` passed: 678 backend tests, 181 optional database skips; Ruff,
  mypy (98 source files), 29 console tests, and 30 Edge tests passed. Dedicated
  PostgreSQL checks separately ran 64 security tests and the 190-test fault matrix
  without skips. Six deployed fault scenarios remain not run.
- A fresh local clone of `af6e85f` passed
  `make bootstrap build-package build-frontend`; no environment secrets were copied.
- All five local demonstration cases passed at `af6e85f` with documentation edits
  present. [Raw local evidence](../docs/evidence/final-local-demo.json) retains its
  dirty-worktree provenance and makes no live-provider claim.
- [Fault report](../docs/evidence/t45-local-fault-matrix.json), benchmark and
  evaluation reports preserve their original measurement provenance. Local
  Markdown link checks and independent documentation review passed.
- T49's documentation/status package is complete locally; its signature demo
  remains deferred with T34. T48 live model evaluation and T50 deployed acceptance
  remain open. See [release gates](../docs/release-qualification.md).

### T34 follow-up — admitted baseline preparation

- Added `SourcePreparationActivityHandler`: reads immutable admission pins under a
  current owner lease, verifies fetched source against the complete admitted Git
  tree and Python/Node profile, then accepts the private baseline checkpoint and
  atomically queues one replay-safe first agent turn. Synchronous fetch adapters
  run outside the event loop; archive file/byte limits apply while consuming files.
- Eight PostgreSQL 17 integration cases passed: both profiles, sync/async adapters,
  altered source, admission-pin mismatch, owner mismatch, sanitized fetch failure,
  and stale lease before/during fetch. Invalid cases perform no storage request.
- This is a trusted handler primitive. Production GitHub source fetching,
  admission-to-model/source-pin initialization, worker registration and policy
  composition remain open. No hosted/provider proof or public admission change.
- Added an [acceptance evidence map](../docs/acceptance-evidence.md) covering every
  final launch criterion, with local evidence and outstanding release experiments.
- Final `make check` passed: 678 backend tests, 189 optional database skips,
  29 console tests and 30 Edge tests; Ruff and mypy (99 source files) passed.
  The eight new PostgreSQL cases were run separately with no skips. Wheel and
  source-distribution builds and local documentation link checks passed.

### T34 follow-up — admission-bound agent initialization

- Added `AdmittedAgentTurnInputResolver` to bind the first revision-zero agent
  turn to immutable admitted source/profile/provider/model/task inputs and the
  accepted source-preparation result. It checks the result digest and exact
  next-job linkage before restoring and pinning validation source, then delegates
  to the persisted model/context/schema initializer.
- Four new PostgreSQL cases passed: the actual prepared-source/next-turn path,
  recovery after interruption between source and model pins, identical replay,
  owner/stale-lease denial, corrupt source-result and provider/model mismatch
  rejection, retained revision-one inputs and missing later-turn pins.
  Initializing/replaying reserves zero model requests and creates zero model turns.
- Combined PostgreSQL source-preparation, admitted-input, existing input and
  validation-source regression checks passed: 15 tests, no skips.
- Production source fetching, worker registration, trusted tool-policy composition
  and live deployment/provider qualification remain open. Public admission stays
  disabled. No provider or GitHub network requests were made for this verification.
- Final `make check build-package` passed: 678 backend tests with 193 optional
  database skips, 29 console tests, 30 Edge tests, Ruff and mypy (100 source
  files), wheel/source builds, and 184 local documentation links. The targeted
  database regression above ran independently with no skips.

### T34 follow-up — exact admitted GitHub source acquisition

- Added `GitHubSourceFetcher`: checks the live owner lease, repository and
  immutable admission pins before obtaining fresh user/App read authorization.
  Only the exact full admitted SHA is requested. The API redirect must match a
  fixed HTTPS codeload path; the separate download client sends no credentials
  or cookies, follows no redirects and ignores environment proxy configuration.
- Compressed bytes, gzip expansion, tar entries/files/source bytes and remote
  duration are bounded. Parsing runs off the event loop, never extracts to disk,
  rejects unsafe archive types/paths and normalizes Git executable permissions.
  Complete Git-tree/profile verification remains in source preparation.
- Local verification: 24 HTTP/archive fixture tests, 10 source-preparation
  PostgreSQL tests, plus existing admitted-input/validation-source regressions
  passed together (41 tests, zero skips). The initial combined database run had
  fixture setup errors from overlapping role resets; the final run was serial.
  A locally generated `git archive` also preserved exact README bytes and mode.
- Final `make check build-package` passed: 702 backend tests with 195 optional
  database skips, 29 console tests, 30 Edge tests, Ruff, mypy (101 source files),
  and wheel/source builds. No live GitHub/provider requests were made.
- [Acquisition contract](../docs/source-acquisition.md). Worker registration and
  trusted tool-policy composition remain open; T34/T48 live qualification is
  still deferred and public admission remains disabled.

### T34 follow-up — trusted policy and fixed workflow registry

- Added `PersistedToolPolicyContextResolver`: binds immutable admission and
  validation-source pins to verified baseline/profile/test paths, current owner
  and revision, fresh dual repository authority, and persisted overrun/turn/tool
  bounds. It rechecks the lease after authorization and grants exactly five
  source-file capabilities. Queued tools do not require another model reservation.
- Added fixed model tool schemas derived from the argument contracts and accepted
  by both provider normalizers. Nested edit schemas are inlined, every property
  is required, nullable fields retain null, and returned schemas are independent.
- Added `build_workflow_activity_runner`, which registers source preparation,
  agent turns/tools, candidate validation, manifest freeze and approved publication
  with revision-bound continuations. Construction performs no external work.
- The local registry test executes three real runtime jobs with a synthetic
  encrypted run key and fake OpenAI SDK response: baseline, model turn, patched
  candidate. It records exactly one model reservation/dispatch/response and
  preserves the original test bytes. This is controlled local protocol evidence,
  not a live model result or sandbox validation.
- Production resource construction, the full workflow CLI and deployed/provider
  qualification remain open. Public admission stays disabled.
  [Composition contract](../docs/workflow-composition.md).
- Verification passed: 52 combined targeted tests with no skips, including the
  seven policy PostgreSQL cases and the three-job registry flow. Final
  `make check build-package` passed with 705 backend tests, 203 optional database
  skips, 29 console tests, 30 Edge tests, Ruff and mypy (104 source files), plus
  wheel/source builds. The registry test also passed all existing admitted-input
  cases and migration teardown after removing its synthetic provider history.

### T34 follow-up — production resources and workflow CLI (21 October 2026)

- Added owner/run-scoped production resource construction. It installs the
  runtime RLS principal, checks nonterminal state, work/content deadlines and
  immutable provider/model/profile pins, and verifies the configured current
  sandbox period has both usage pools before constructing hosted clients.
- The selected profile gets its immutable image; the inactive profile remains
  disabled. Existing encrypted run credentials and current GitHub authorization
  supply model and repository access. Absent/revoked/expired model keys retain
  the existing credential-wait behavior; no raw environment key is accepted.
- Added explicit `--execute-workflow`, mutually exclusive with publication and
  retention modes. It preserves run/job/time bounds and sanitized receipts and
  cleans created clients/pools on errors or cancellation. The narrower existing
  publication command remains available. Configuration and usage are documented
  in [the activity runner guide](../docs/activity-runner.md) and `.env.example`.
- Verification passed: 77 combined targeted tests with no skips; final
  `make check build-package` passed with 723 backend tests, 205 optional database
  skips, 29 console tests, 30 Edge tests, Ruff and mypy (105 source files), and
  wheel/source builds. The real CLI refused disabled GitHub auth before hosted
  work. A duplicate unit/integration test basename was corrected before the
  final combined runs.
- Production resource construction and full workflow CLI wiring are now present.
  The controlled live-evaluation harness and actual service/provider/sandbox
  qualification remain open. No live GitHub, provider or sandbox requests were
  made, and public admission remains disabled.

### T48 follow-up — controlled protocol evaluation harness (21 October 2026)

- Replaced the dead live-evaluation entry point with explicit execution and
  read-only observation modes for already-admitted Python/Node runs. Both owner,
  provider and profile bindings are preflighted before either drain. Execution
  requires separate model-charge and operator-sandbox opt-ins; there is no raw
  key, admission, approval or publication shortcut.
- Evaluation construction selects the operator allocation class and excludes
  publication from the activity registry. A concurrent approval cannot cause an
  evaluation worker to claim publication. Ordinary workflow defaults retain
  public allocation accounting and their existing publication handler.
- Added repeatable-read, owner/retention-scoped evidence summaries with actual
  usage/reservation counters, unknown-usage markers, observed review/validation
  metadata and conservative unresolved-effect checks. Readiness verifies current
  unexpired approval, manifest and accepted-result digests, source identity,
  received model work and two completed operator validation allocations.
- Reports preserve partial failures, UTC observation/generation timestamps,
  source revision and dirty-worktree provenance. Exact patch bytes and complete
  unauthorized-attempt counts remain unavailable rather than reported as zero.
  Hidden checks are always `not_run` and task correctness `not_assessed`.
- Added private exclusive report-file writes, bounded per-run controls and
  distinct exit statuses for refused, failed, incomplete and ready observations.
  The actual Make entry point refused missing spend opt-ins before configuration.
- Verification passed: 106 combined targeted tests with no skips; after the
  final timestamp/report metadata change, 25 focused unit/PostgreSQL tests passed.
  Final `make check build-package` passed with 749 backend tests, 208 optional
  database skips, 29 console tests, 30 Edge tests, Ruff and mypy (106 source
  files), plus wheel/source builds.
- No live provider, GitHub or sandbox calls were made. The managed hidden-check
  API, broader adversarial deterministic corpus and actual four provider/profile
  smokes remain open. Public admission stays disabled.
  [Harness contract and limits](../docs/evaluation.md).


### 21 October 2026 — T48 deterministic failure and authorization corpus

- Replaced the twelve success-only micro-repairs with six maintained scenarios
  per language: ordinary repair, malformed tool arguments, malicious repository
  text with scripted protected-test/secret-read attempts, contradictory checks,
  an unrelated baseline test failure, and exhausted tool budget.
- Production policy decisions use verified archive identities and actual path
  sizes. Candidate-producing cases use the production archive/edit boundary and
  preserve the original test artifact. Literal unrelated tests execute locally;
  their failed outcomes exercise the production validation classifier.
- Recorded observed outcomes, scripted unauthorized attempts, malformed-call
  errors, zero model/token usage, elapsed time, attempted edit text bytes and
  unperformed review status. Unexecuted checks and probe completion stay null.
- Verification: 14 focused tests and all twelve actual runner cases passed their
  expected outcomes; full backend suite 750 passed, 208 optional database skips.
  Ruff format/lint, mypy (106 source files) and wheel/source builds passed.
- [Raw measured report](../docs/evidence/t48-adversarial-deterministic.json)
  retains base commit and dirty-worktree provenance. No live model, network or
  managed sandbox work ran. This verifies scripted boundaries, not model prompt
  injection resistance or managed hidden correctness. T48 live and hidden-oracle
  gates remain open; public admission stays disabled.


### 21 October 2026 — T48 pinned application-side hidden comparison

- Added immutable suite/case contracts binding exact archive/tree identities,
  profile/version and a canonical digest including hidden expected values.
  A public-input projection excludes expected answers from execution transport.
- Added strict comparison of an exact JSON observation protocol, with digest-only
  receipts. Candidate pass assertions, wrong source pins, duplicate keys,
  nonfinite/unsafe numbers, decimal precision loss, invalid Unicode, excessive
  nesting/size, missing exits and failed processes cannot qualify as passing.
  Safe errors suppress payload-bearing exception context.
- Integrated the comparator into trusted Python/Node corpus execution: children
  receive only inputs; expected values stay in the application process. Both
  baseline and candidate comparisons record suite/source pins and output hashes.
  Invalid UTF-8 aborts instead of becoming replacement-character observations.
- Verification: 50 focused tests passed before the final UTF-8 regression; final
  backend run passed 787 tests with 208 optional database skips. Full checks also
  passed 29 console tests, 30 Edge tests, Ruff and mypy (107 source files).
  Wheel/source builds passed after final code changes; 32 affected local document
  links and both measured implementation hashes verified.
- [Measured local comparison report](../docs/evidence/t48-application-hidden-checks.json)
  retains base commit/dirty provenance and records managed checks as `not_run`.
  This adds the comparison contract and local transport integration only. Fresh
  managed execution, operator accounting, accepted evidence and live report
  integration remain open; no model/network/sandbox calls were made. Existing
  live readiness and publication behavior are unchanged. See the
  [contract and remaining integration](../docs/hidden-checks.md).


### 21 October 2026 — T48 managed hidden-probe execution service

- Added an explicitly enabled internal service that binds trusted suites and
  operator-selected entry paths to authorized candidate archives. It requests
  fresh operator-only allocations; allocator replay rejection occurs before
  provider observation. Normal allocation replay behavior remains the default.
- Python and Node profiles now have a separate fixed-probe path after trusted
  dependency setup and deny-all checks, with no repository test command first.
  Existing runtime/image/source/session/lease/output/timeout and cleanup gates
  remain in use. Probe command IDs cannot satisfy ordinary validation.
- Added image-owned, root-owned read-only Python and CommonJS runners for the
  synchronous `solve(JSON)` interface. Expected answers remain in the application;
  candidate diagnostic sinks do not grow in memory. Python supports isolated
  standard-library imports and module identity for dataclasses.
- The service verifies completed cleanup and profile identities before producing
  prepared digest-only evidence. Suite, entry/invocation, source, process and
  comparison identities are cross-checked, including JSON round trips and
  tamper rejection. Only evaluation-mode resources expose this internal service.
- Real local Docker builds found and fixed a preexisting Node startup failure:
  npm rejects the same `/dev/null` user/global config path. Distinct root-owned,
  read-only empty config files now serve both setup commands and runtime probes.
- Both amd64 profile images built. Trusted literal probes passed inside local
  UID-10001 containers with immutable helpers, a read-only root filesystem and
  no networking. Node runtime identity also passed under those restrictions.
  [Measured local image evidence](../docs/evidence/t48-local-image-probes.json)
  records local IDs, source hashes and honest zero managed/provider/model calls.
- Verification: 91 focused tests passed after the npm fix; final backend suite
  passed 832 tests with 208 optional database skips. Ruff, mypy (110 source files),
  wheel/source builds passed; the wheel includes the fixed CommonJS runner.
  Earlier full checks in this slice also passed 29 console and 30 Edge tests.
- No image was published and no managed sandbox/model/GitHub call was made.
  Fenced activity/accepted evidence and live CLI/report integration remain open.
  The returned service receipt is prepared evidence, not a completed T48 live
  gate; live reports still say hidden checks `not_run` and correctness
  `not_assessed`. Public admission remains disabled.


### 21 October 2026 — T48 fenced hidden validation and observation

- Added an evaluation-only trusted selector that binds a suite and entry to the
  current verified candidate before validation spending. The handler retains
  revision/artifact/lease fences around selection and hidden execution. Normal
  validation must pass first; hidden failure, invalid data or operational
  uncertainty leads to needs attention without approval work.
- Approval persistence now accepts optional typed hidden evidence alongside
  normal validation in the same fenced T08 result. It verifies the third
  allocation, exact execution/source/environment identities and operator pool.
  Freeze rechecks that allocation against the original accepted attempt and
  anchors the complete payload hash, including hidden metadata, in the manifest.
- Fixed the evaluation approval blocker: record/freeze allocation class is now
  explicitly configured as operator for evaluation and public by default.
  Publication remains absent from the evaluation activity registry.
- Added owner-scoped observation of accepted hidden evidence. It checks the
  canonical result hash, current step/revision, latest candidate, retained
  baseline/candidate PostgreSQL bytea digests and exact allocation identity.
  Invalid/unknown observations without valid receipts remain invalid/unknown,
  rather than being mislabeled as never run. Reports expose only suite/count
  metadata and keep overall task correctness unassessed.
- Verification: 63 targeted unit/CLI checks passed, and 29 serial PostgreSQL
  integration/regression tests passed with no skips, including actual handler
  T08 acceptance, hidden failure, lease loss, manifest hash anchoring and observed
  passed/failed outcomes. The owned disposable database was stopped and removed.
- Local verification also exposed short startup limits on a busy host: the
  trusted literal corpus runner and app-import smoke now use bounded 30-second
  startup allowances. Managed provider, lease and budget limits were not changed.
- Final backend verification passed 854 tests with 217 optional database skips;
  Ruff and mypy (110 source files) passed. All 29 console tests passed with one
  worker after a parallel loading-state timeout; frontend type/API checks passed.
  All 30 Edge tests, Edge type/format checks and wheel/source builds passed;
  97 affected local documentation links were verified.
- No live provider, sandbox or GitHub operations ran. CLI suite loading and
  actual hosted qualification remain open; the new selector is programmatic
  operator configuration and is disabled by default. Historical local image and
  fixture reports are unchanged. Public admission remains disabled.


### 22 October 2026 — T48 private CLI hidden-suite loading

- Added `--hidden-suites` and Make's `HIDDEN_SUITES` option for explicitly enabled
  evaluation execution. A data-only loader checks a bounded private regular file,
  exact mode 0600/current owner/single link, no symlinks and checkout exclusion
  before settings, clients or the report file can be created.
- Strict JSON schema binds account, provider, both run IDs, original repositories,
  full base commits, profiles, entry files and uniquely named checks. Loaded
  expected answers remain immutable operator data, and candidate source digests
  are bound when the fenced selector resolves the run's actual inputs.
- CLI qualification now requires both protocol readiness and accepted snapshots
  matching the exact requested suite, source and invocation digests. Other
  answers/entries, missing checks, malformed metadata or unrelated prior passes
  return incomplete. Reports retain the loaded file hash and match booleans,
  without its path or expected answers; overall correctness stays unassessed.
- Added verified source/repository/base/invocation metadata to the private
  observer allowlist, enabling exact catalogue matching without exposing source.
- Verification: 69 focused catalogue/CLI/observer tests passed; full backend
  suite 888 passed, 217 optional database skips. Ruff format/lint, mypy (111
  source files) and wheel/source builds passed. Actual Make observe/invalid-file
  execution calls refused with exit 2 before service setup.
- No provider, managed sandbox or GitHub call was made. All local CLI plumbing
  is implemented; actual hosted qualification and owner-deferred T34 remain open.
  See the [operator file schema and invocation](../docs/hidden-suite-files.md).

## 22 October 2026 — completion guide: bounded wake execution

- Implemented and pushed `6e27153`: committed wake receipts can now schedule an
  opt-in bounded inbox/workflow drain inside the API lifespan. PostgreSQL owns
  the global renewable lease, stale-token fences, consumption proof and final
  completion-watermark transaction; Edge/receiver/ingress roles cannot finish work.
- Migration 31 and its separate worker login preserve normal owner/repository,
  admission, quota, credentials and approval controls. Accepted command retries
  adopt stored intent; permanent rejections have durable fixed results. Expired,
  edited and owner-null deliveries cannot silently discard unresolved intent.
- Added real PostgreSQL/process death coverage, callback/host lifecycle tests,
  Edge receipt-state checks, due-job recovery and deployment configuration. Both
  worker execution and public admission remain disabled by default.
- `make check` passed: 928 backend tests, 29 UI tests and 31 Edge tests; 219 optional
  database tests skipped in that baseline. Ruff and mypy (116 source files),
  package/frontend/container builds, non-root offline container smoke and a fresh
  tracked-file bootstrap/package/import check passed. Separate worker store and
  killed-process PG tests passed. Clean-commit evaluation retained 12 passing
  deterministic fixtures; no live model quality result is claimed.
- Updated the completion guide and backlog to distinguish automatic status-comment
  draining (still incomplete) from the existing reconciled publisher. Admission
  qualification needs an isolated restricted deployment; the public flag stays off.
- Hosted setup, T34, four live provider/profile runs, deployed faults and launch
  qualification remain open. See the [local completion report](../docs/evidence/completion-20261022.md)
  and [bounded worker operations](../docs/bounded-wake-worker.md).
- Full fault matrix on the implementation commit: 21 groups / 190 cases passed,
  31 local rows verified and six deployed rows still unrun. The dated raw report
  is linked from the completion evidence; no hosted fault result was inferred.
- Additional current-head PostgreSQL cross-channel decisions (9) and operator
  controls (1) passed. Owned disposable PostgreSQL and fresh-checkout directories
  were removed after verification.

## 23 October 2026 — bounded automatic status-comment draining

- Implemented and pushed `1d44280`: the wake worker now runs a separate bounded
  status phase using the existing owner-scoped publisher. Migration 32 adds
  fenced claims, durable 15-minute cooldowns, a three-attempt cap and SQL-backed
  confirmation proof. Private transition versioning handles terminal and resumed
  states without per-step or external-operation comment spam.
- Added lookup-only reconciliation for older unknown/dispatching effects after
  the run advances, with no second create. Fresh publication checks the exact
  selected event sequence before authorization or remote I/O. Comment failures
  remain separate from workflow progress; held effects require investigation.
- `make check` passed: 942 backend tests (221 optional DB skips), 29 UI tests and
  31 Edge tests; Ruff and mypy (116 source files) passed. Thirteen distinct focused
  PostgreSQL cases passed across queue/migration, cross-channel decisions,
  process death and legacy store tests. The owned database fixture was removed.
- Package, frontend and container builds passed, including an offline non-root
  import smoke. The container completed on a bounded retry after a registry
  download stall. Hosted delivery remains unproved and both execution/admission
  flags remain disabled. See the [dated verification report](../docs/evidence/status-comment-drain-20261023.md)
  and [status-drain operator guide](../docs/status-comment-drain.md).

## 19 November 2026 — console journey gaps closed locally

- Readiness now checks runtime database connectivity (`/health/ready`) instead of always answering 503.
- Fixed the broken sign-in link (`/auth/github/start` 404; the route is `/api/v1/auth/github/start`).
- Added saved provider key creation and revocation (`POST /api/v1/credentials`, `DELETE /api/v1/credentials/{id}`) with
  explicit opt-in, CSRF, strict bounded JSON and no secret in any response. The service layer was already tested;
  this adds the HTTP boundary and a Repositories-page form.
- Added an owner-scoped `GET /api/v1/runs` list, a Tasks page (`/runs`) that submits tasks with reusable idempotency
  identities, header session controls (login/sign-out) and a confirmed run delete on the run page.
- Verification: new unit tests for the credential and run-list routes; a PostgreSQL 17 integration test proves the
  credential API and run list are owner-scoped; new console tests cover keys, tasks, session and delete.
- Not changed: no hosted, provider, sandbox or GitHub operation ran. Admission and the wake worker remain disabled by
  default, so task submission answers `public_admission_disabled` until qualification passes.
