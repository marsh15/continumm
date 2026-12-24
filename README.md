# Continumm

Continumm is a reference implementation for turning bounded coding tasks into
owner-approved GitHub pull requests. A durable worker checkpoints the run, tests
a candidate against a pinned baseline, and hands the diff and evidence to a
React console. The repository owner can request a revision or approve the exact
candidate before the system writes a branch or opens a PR.

Continumm is the product name. The Python package is `continuum-api`, and
configuration uses the `CONTINUUM_` prefix.

[Case study](docs/case-study.md) · [Engineering walkthrough](docs/engineering-walkthrough.md) ·
[Controlled demo](docs/demonstration.md) ·
[Documentation](docs/README.md)

## Console

![Candidate review showing a fixture diff and baseline and candidate test results.](docs/evidence/screenshots/review-desktop.png)

[Controlled console walkthrough (MP4)](docs/evidence/controlled-console-demo.mp4) ·
[Mobile candidate review](docs/evidence/screenshots/review-390.png) ·
[Reconciliation](docs/evidence/screenshots/reconciliation-desktop.png) ·
[Local status](docs/evidence/screenshots/status-1440.png) ·
[Mobile status](docs/evidence/screenshots/status-390.png) ·
[Repository setup](docs/evidence/screenshots/repositories-1440.png) ·
[Mobile repository setup](docs/evidence/screenshots/repositories-390.png)

## What the project demonstrates

- **Exact approval.** The owner approves a manifest tied to the candidate, validation evidence, and publication target. [Approval contract](docs/approvals.md)
- **Recovery after worker loss.** Expiring leases and fencing reject stale writes. Replacement workers resume from committed checkpoints. [Runtime invariants](docs/runtime-invariants.md)
- **Recovery after a lost GitHub response.** A durable operation ledger records an uncertain remote outcome and reconciles against observed GitHub state before reporting success. [Publication ledger](docs/external-operation-ledger.md)

The local evidence includes [20 property-tested runtime invariants](docs/runtime-invariants.md),
[a five-case recovery and publication demonstration](docs/evidence/local-foundation-20261121.md),
and [measured PostgreSQL queue benchmarks](docs/benchmarks.md). The v1.0.1 release
passed 959 Python tests, 48 console unit tests, 33 Edge tests, and 14 Chromium
tests. [Verification record](docs/evidence/portfolio-verification-20261202.md) ·
[Changes since v1.0.1](docs/process/unreleased-changes.md)

## Scope and limits

The reference implementation runs locally. Controlled demonstrations use
scripted changes and simulated remote effects. Live model generation, managed
sandbox behavior, and real GitHub publication require an owner-configured
environment. Public hosting and admission are outside the portfolio scope.
[Hosted qualification](docs/release-qualification.md)

## Quick start

Use Python 3.13, [uv](https://docs.astral.sh/uv/), Make, and Node.js with npm.
CI and the container use Node.js 26.10.0. The frontend also supports Node.js
22.22.2+ on the 22 line and 24.15.0+ on the 24 line. Bootstrap installs the
locked Python, frontend, and Edge toolchains, including Deno.

```sh
make bootstrap
make dev
```

In a second terminal:

```sh
make dev-web
```

Open the URL Vite prints (normally `http://127.0.0.1:5173`). Vite proxies
`/api` and `/health` to FastAPI at `http://127.0.0.1:8000`. The API serves its
reference at `/docs` and the OpenAPI contract at `/openapi.json`.
`GET /health/live` checks the process. `GET /health/ready` runs a query through
the runtime database pool and returns `503` until that connection works.
Readiness covers connectivity only.

The status page and liveness endpoint run with the default development settings.
For database-backed features, copy [`.env.example`](.env.example) to `.env` and
configure a disposable PostgreSQL 17 database. Use a separate migration identity
for `make migrate-up` and the restricted `continuum_runtime` login for API
requests. The API and worker read `.env` themselves. Migrations, the operator
CLI, and the wake receiver read only the process environment, so export the file
in that shell first with `set -a; . ./.env; set +a`. GitHub sign-in and workflow execution require additional configuration.
See [runtime persistence](docs/runtime-persistence.md),
[GitHub authorization](docs/github-authorization.md), and [worker setup](docs/activity-runner.md).

## Architecture

![Continumm architecture. The React console and Supabase Edge Functions connect to
the FastAPI service and bounded worker on Render. PostgreSQL holds durable state,
Supabase Storage holds checkpoints, model adapters handle turns, and Vercel Sandbox
validates candidates before owner-approved GitHub publication.](docs/architecture.svg)

[Editable Excalidraw source](docs/architecture.excalidraw)

1. **Admit a run.** The console previews the repository revision, test command,
   model, limits, and retention. Admission checks those inputs and commits the
   run and its first job together. A verified GitHub issue command can use the
   same admission service. Owners can select a saved key or enter a run-scoped
   key after admission. [Admission](docs/run-admission.md) · [Credentials](docs/credential-lifecycle.md)
2. **Wake and execute.** Supabase Edge verifies GitHub webhook signatures and
   writes deliveries to a durable inbox. Scheduled dispatch can wake Render
   using a one-use ticket. The opt-in worker processes due work under expiring
   leases, checkpoints the pinned source, and dispatches bounded model turns
   and source tools. A separate recovery function requests redelivery of failed
   webhooks. [Ingress](docs/ingress-setup.md) · [Wake worker](docs/bounded-wake-worker.md) · [Delivery recovery](docs/github-delivery-recovery.md)
3. **Validate and review.** The worker tests the baseline and candidate in
   separate managed sandbox allocations. The console shows the candidate and
   evidence. A change request starts a new revision. An approval binds publication
   to the reviewed candidate, evidence, and target. [Validation](docs/candidate-validation.md) · [Review](docs/review-interface.md) · [Approval](docs/approvals.md)
4. **Publish and reconcile.** Publication records branch and PR operations in
   the durable external-operation ledger. When a create outcome is unknown,
   the service checks GitHub for the recorded operation before reporting
   success. After confirmed publication, authorized owners can download the
   approved patch and validation evidence while the artifacts are retained.
   [Publication](docs/github-pr-publication.md) · [Reconciliation](docs/external-operation-ledger.md) · [Downloads](docs/frontend.md#frontend-and-api-contract)

## Repository layout

| Path | Responsibility |
| --- | --- |
| [`src/continuum_api/`](src/continuum_api/) | FastAPI, GitHub authorization, durable runtime, model adapters, tools, validation, and publication |
| [`frontend/`](frontend/) | React and Vite console, OpenAPI types, and Chromium tests |
| [`supabase/`](supabase/) | Deno Edge Functions and Cron SQL for ingress, wake dispatch, and failed-delivery recovery |
| [`migrations/`](migrations/) | Alembic revisions for the private PostgreSQL schemas, roles, and queues |
| [`profiles/`](profiles/) | Python and Node.js sandbox profile images and trusted test inputs |
| [`tests/`](tests/) | Python unit, integration, security, fault, and evaluation tests |
| [`scripts/`](scripts/) · [`tools/edge/`](tools/edge/) | Local verification, OpenAPI generation, demos, and the pinned Deno toolchain |
| [`docs/`](docs/) · [`docs/process/`](docs/process/) | Runbooks, architecture decisions, acceptance evidence, and the implementation plan |

## Verify and build

| Command | What it runs |
| --- | --- |
| `make check` | Backend formatting, lint, types, and tests, plus the console and Edge checks |
| `make test-target TARGET=tests/unit/test_settings.py` | A single backend test file |
| `make test-db` | The full backend suite with every PostgreSQL 17 fixture, on a throwaway local cluster |
| `make demo-db` | The five-case controlled demo on a throwaway local PostgreSQL 17 cluster |
| `make eval-corpus` | Deterministic Python and Node.js fixtures without model calls |
| `make openapi` | Regenerates the checked-in API schema and TypeScript types |
| `make build-package build-frontend` | Builds the Python distributions and static console |
| `make test-e2e` | Builds the console and exercises it in Chromium after browser installation |
| `make build` | Builds the distributions, console, and `continuum-api:local` Docker image |

Install the test browser with `npm --prefix frontend exec -- playwright install chromium`.
The [CI workflow](.github/workflows/local-quality.yml) runs `make check`, the demo,
the builds, and the console tests in one job, and `make test-db` in another.

Use the [controlled demo](docs/demonstration.md) to exercise revision, approval,
simulated GitHub publication, response-loss reconciliation, and worker crash
recovery with fixtures. `make demo-db` runs it on a throwaway PostgreSQL 17
cluster that is deleted afterwards. The `make demo-local CONFIRM_DISPOSABLE_FAULT_DATABASES=1`
target instead resets and drops the configured test databases. Run it only against
the dedicated local databases documented in the demo guide.

## Configuration and deployment

Server settings use the `CONTINUUM_` prefix. The Docker image runs as an
unprivileged user and serves the built console and API together. The
[`render.yaml`](render.yaml) blueprint prepares hosting, with public admission
and the wake worker disabled by default. Keep database, GitHub, Supabase, Vercel,
and encryption credentials server-side. Submit provider keys through the
authenticated console.

Start with the [hosting guide](docs/hosting-setup.md) and the
[documentation index](docs/README.md) for deployment, operator, and recovery
runbooks. The [architecture decisions](docs/adr/README.md) explain the durable
runtime and authorization boundaries. The
[acceptance evidence map](docs/acceptance-evidence.md) tracks local proof and
remaining deployed checks.

## License

[MIT](LICENSE)
