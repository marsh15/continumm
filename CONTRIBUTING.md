# Contributing

Continumm v1 is a finished reference release. Bug reports, test gaps, and
small focused fixes are welcome. Large features are unlikely to be merged
without an issue discussing them first.

## Set up

Follow the [quick start](README.md#quick-start): Python 3.13, uv, Make, and
Node.js with npm. `make bootstrap` installs every locked toolchain.

## Before opening a pull request

| Change | Run |
| --- | --- |
| Any change | `make check` |
| Console | `make test-e2e` (install Chromium first: `npm --prefix frontend exec -- playwright install chromium`) |
| Migrations, grants, persistence, workers | `make test-db` |
| API shape | `make openapi`, then commit the regenerated schema and types |

`make test-db` needs PostgreSQL 17 server binaries (`postgres`, `initdb`,
`pg_ctl`). It starts a throwaway cluster on a free loopback port, creates the
dedicated test databases, runs the suite with every database fixture enabled,
then stops and deletes the cluster. It never connects to an existing server.
Set `PG_BINDIR` if the binaries are not found, and `TARGET=tests/integration`
(or any pytest path) to narrow the run. `TEST_DB_WORKERS=4`, which CI uses, runs
test files in parallel on four workers with one cluster each.

`make demo-db` runs the [controlled demo](docs/demonstration.md) the same way,
so it never needs a hand-configured database. The worker and migration tests use
10 to 30 second hang guards; `test_db.py` warns when the load average exceeds
twice the core count, because those guards can trip on a saturated machine.
Rerun such a failure in isolation before treating it as a defect.

## Conventions

- Keep invariants in the database where they already live there: grants,
  constraints, and guard triggers are part of the design, not incidental.
  Read [runtime invariants](docs/runtime-invariants.md) before changing them.
- Add a migration rather than editing an applied one.
- Each behavior change comes with a test that fails without it.
- Record a non-obvious design decision as an ADR in [`docs/adr`](docs/adr/README.md).
- Use the terms defined in the [glossary](GLOSSARY.md).

## Security issues

Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md),
not in a public issue.
