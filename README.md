# Continumm

Continumm is a service under development for turning bounded coding tasks into reviewed GitHub pull requests. The current implementation includes its Python API, React review console, durable runtime and locally verified publication services. The public service has not launched.

The [controlled demonstration](docs/demonstration.md) exercises local revision,
approval, branch/PR publication and response-loss recovery, with separate actual
worker-death and stale-worker experiments. Run it with `make demo-local` against
explicitly disposable local test databases. The opt-in [workflow worker](docs/activity-runner.md)
provides bounded execution for one existing admitted run. Real model generation
and GitHub publication on Render still require hosted setup and qualification.

## Local development

The backend requires Python 3.13 and [uv](https://docs.astral.sh/uv/). CI and the
container use Node.js 26.10.0. The frontend also supports Node.js 22.22.2+ on the
22 line and 24.15.0+ on the 24 line. Install the locked dependencies with the
bootstrap target.

```sh
make bootstrap
```

Run the API and Vite frontend in separate terminals:

```sh
make dev
```

```sh
make dev-web
```

The API binds to `127.0.0.1:8000`. `GET /health/live` reports process liveness. `GET /health/ready` checks connectivity through the runtime database pool and returns `503 not_ready` if its configuration or query fails. A successful check does not establish schema compatibility or availability of the complete workflow. The frontend displays these API responses.

The frontend build direction and generated OpenAPI workflow are documented in [docs/frontend.md](docs/frontend.md). Run all backend checks and frontend component tests with:

```sh
make test-target TARGET=tests/unit/test_settings.py
make check
make build
```

`make build` creates a Python distribution under `dist/`, a static frontend build, and the local Docker image `continuum-api:local`. The container serves the built frontend from the API process. The image defaults to production configuration and exits with a redacted configuration error until explicit deployment settings are provided. GitHub authentication is opt-in. The live activity runner and hosted end-to-end workflow remain unverified, so this foundation is not a public service.

## Configuration

Settings use the `CONTINUUM_` environment prefix. Local development defaults are loopback-only. Development and test modes reject non-loopback hosts. Production requires an explicit bind host, database URL, and encryption key. Settings values and request data are not written to access logs; application logs use JSON and redact common credential forms.

## Hosting preparation

The local T03 adapters and guarded startup probe prepare a controlled Render/Supabase
connectivity check. The hosted projects are not set up, so the hosted proof remains
pending. Follow [hosting setup](docs/hosting-setup.md) and retain results in the
[evidence report](docs/evidence/t03-hosted.md). The probe is disabled by default;
`make smoke-hosted` refuses a normal local process.

The complete product scope and ordered implementation backlog are in [tasks/plan.md](tasks/plan.md) and [tasks/todo.md](tasks/todo.md). Verified work and pending gates are recorded in [tasks/progress.md](tasks/progress.md).

## Local lifecycle and release evidence

The implementation includes owner-scoped repository registration, run admission,
cancellation, and saved credential replacement, along with verified GitHub command
intent, shared review decisions, failed-delivery recovery, retention controls,
and restricted operator tools. The hosted command drain and complete coding
workflow still need live qualification.

- [Command intake](docs/github-commands.md), [admission](docs/run-admission.md),
  and [retention](docs/retention.md)
- [Delivery recovery](docs/github-delivery-recovery.md) and [invariant evidence](docs/runtime-invariants.md)
- [Rendered interface checks](docs/evidence/t41-ui.md) and [fixture evaluation](docs/evaluation.md)
- [Independent service status/help](STATUS.md) and [deployed launch gates](docs/release-qualification.md)

`make eval-corpus` executes trusted deterministic fixtures without model calls.
`make benchmark CONFIRM_DISPOSABLE_BENCHMARK_DATABASE=1` requires the explicitly
configured disposable PostgreSQL database. These commands do not substitute for
`make eval-live` or deployed release evidence. Private content access expires
before physical cleanup; provider backups/logs and public GitHub comments have
separate retention. Never put model keys in issues or comments.
