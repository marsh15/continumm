# Clean local foundation verification — 21 November 2026

Verified source: `743b3e1ed9fd89a13bc3525c644c62fead5f05ba`, from a fresh local
clone with no tracked or untracked changes. The original checkout's existing
lockfile edit and `.artifacts/` were excluded and preserved. The follow-up commit
adds this evidence, prerequisite clarification and the CI database gate; it does
not change application or test code from the verified snapshot.

Local tools were Python 3.13, PostgreSQL 17.11, Node.js 26.10.0, npm 11.19.1 and
uv 0.12.19 on macOS arm64. CI selects Node.js 24 and Ubuntu; that environment and
the new GitHub Actions workflow have not run on GitHub.

## Observed checks

- `make bootstrap`: locked Python, frontend and Edge dependencies installed.
- `make check`: Ruff format/lint and mypy passed; 949 backend tests passed,
  222 optional database-dependent tests skipped; 37 console and 31 Edge tests
  passed, including generated API, TypeScript and Edge format/type checks.
- `make eval-corpus`: all 12 deterministic boundary fixtures completed.
- `make build-package build-frontend`: source distribution, wheel and console
  production build passed.
- `npm run test:e2e -- --workers=1` from `frontend/`: 13 passed in 15.6 seconds
  with the normal test timeout and no retries. Browser tests use API fixtures;
  missing backend session proxy messages do not establish a running backend.
- `make demo-local CONFIRM_DISPOSABLE_FAULT_DATABASES=1`: all five cases passed.
  The [raw controller report](local-foundation-20261121.json) records the clean
  source commit, UTC time, `local_only=true` and `live_not_run=true`.
- `make test-target TARGET=tests/integration/test_github_publication.py::test_forged_approval_pending_action_and_corrupt_source_bytes_are_denied`:
  passed against PostgreSQL, rejecting pending/forged approval before remote
  mutation and rejecting corrupt publication source bytes.

## Isolation and CI

The destructive database checks used a new dedicated PostgreSQL 17 cluster in a
private temporary directory, listening on `127.0.0.1:55449`. Both configured
databases were created and inspected before the demo: exactly
`continuum_checkpoint_d_test` and `continuum_t22_test`. Only that cluster's
disposable administration identity was used. The cluster was stopped and removed
after verification. No hosted database or user data was used.

The updated [workflow](../../.github/workflows/local-quality.yml) retains the
existing quality/corpus/build checks and adds a fresh PostgreSQL 17 service with
test-only local trust authentication, exact-name databases, the five-case demo
and the pending-approval rejection test. Database suites run sequentially because
they create and remove cluster-wide roles. Workflow YAML was parsed locally and
the gate commands passed locally; GitHub service provisioning and the first
Actions run remain unverified. There is no deployment or paid-provider step.

## Limits and remaining dependency edit

The demo starts from fixture-supplied candidate code, uses a fixture revision and
validation boundary, submits a controlled reviewer decision, and simulates GitHub
branch/PR responses. It demonstrates the durable review/publication protocol and
recovery boundaries, not live generation or a real human's GitHub authorization.
Real providers, live publication, hosting, production readiness, broad T34
composition, managed sandbox/hidden checks and a full optional database/Edge
integration matrix remain outside this verification. No Docker build ran.

Clean bootstrap's npm audit reported a high-severity finding in transitive
`undici` 8.11.2. The original checkout already has an uncommitted lockfile change
to 8.12.3, outside the audit's reported affected range. That user change remains
untouched and outside the verified commit. Dependency audit is not a passing
gate claimed by this report or workflow.
