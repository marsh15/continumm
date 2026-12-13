# Portfolio verification · 2 December 2026

The checks ran on macOS with Python 3.13, Node.js 26.10.0, and disposable
loopback PostgreSQL 17.11 for the controlled demo. The fresh checkout started
at `6417f3a` and included the portfolio worktree changes.

| Check | Result |
| --- | --- |
| Bootstrap and quick start | Locked tools installed. The API returned 200 for liveness and 503 for readiness without a database. Vite served the console and favicon. |
| `make check` | Ruff, mypy, generated OpenAPI contracts, TypeScript, and Deno checks passed. 959 Python tests passed and 224 optional tests were skipped by the default configuration. All 48 console unit tests and 33 Edge tests passed. |
| Package and console builds | Python wheel, source distribution, and production console built successfully. |
| Chromium end-to-end suite | All 14 tests passed with one worker against the production build. |
| Deterministic evaluation | All 12 boundary fixtures completed. |
| Console route review | Chromium checked eight routes at 1440 and 390 pixels, including signed-out and unavailable states. |
| Frontend dependency audit | The updated React Router 8.5.3 lockfile returned zero npm audit findings. |
| Python dependency audit (9 December) | `pip-audit` found five advisories in transitive packages. The lock now uses certifi 2026.11.20, joserfc 1.8.0, opentelemetry-api 1.46.1, and semver 3.2.1. `make check` was rerun on the updated lock. |
| Full PostgreSQL suite (10 December) | `make test-db` ran every backend test with all database fixtures enabled on a throwaway PostgreSQL 17.11 cluster: 1,177 passed and the benchmark was skipped as designed. Five tests in `test_hidden_approval_commit_pg.py` hit their 30-second migration timeout while the host load average was about 50; all five passed in an isolated rerun. A Node profile cancellation test with a 2-second wait failed once under the same load; its wait was raised to 10 seconds and it passed five isolated reruns. |

## Controlled PostgreSQL demo

The full `make demo-local CONFIRM_DISPOSABLE_FAULT_DATABASES=1` rerun passed
all five cases on a dedicated PostgreSQL 17 cluster.

1. Replacement worker resumed after SIGKILL using a committed checkpoint.
2. A paused worker lost its lease and its stale writes were rejected.
3. An accepted PR create with a lost response was reconciled.
4. Revision and exact approval led to normal simulated publication.
5. Revision and exact approval led to read-only adoption after response loss.

An earlier batch passed three cases. The two other cases passed in isolated
reruns before the final full pass. The final report recorded a dirty worktree
and `tested_source_reproducible=false`. A separate
[clean-commit record](local-foundation-20261121.md) provides earlier reproducible
evidence.

The [console walkthrough](controlled-console-demo.mp4) shows the review and
reconciliation interfaces using browser fixtures. Live model calls, hosted
sandbox execution, and GitHub publication remain part of the
[signature demonstration](../demonstration.md#live-renderopenai-preparation).

## Fault matrix and queue benchmark · 11 December 2026

Both checks ran on a clean checkout of `b6f8c92` with disposable PostgreSQL 17.11.

- The fault matrix passed all 21 local test groups and 191 cases, verifying all
  31 local rows. Six deployment-only rows remain unrun. A worker-message timeout
  stopped an earlier run during the model group. The full rerun passed that group
  and every subsequent group. [Raw fault-matrix report](fault-matrix-20261211.json)
- The queue benchmark passed nine trials with 12 jobs per trial across one,
  two, and four worker threads. [Raw benchmark report](queue-benchmark-20261211.json)

## Fresh-checkout verification · 13 December 2026

A fresh clone of clean commit `8c8f4bf` ran every local target in sequence on
macOS with Python 3.13.12, Node.js 26.10.0, PostgreSQL 17.11, and Docker 29.8.2.
The worktree was still clean afterwards. Load averages of 13 to 35 on eight cores
did not cause any failures.

| Check | Result |
| --- | --- |
| `make bootstrap` | Locked Python, console, and Edge toolchains installed. |
| `make check` | Lint, types, and generated contracts passed. 959 Python tests passed, 224 optional tests skipped. All 48 console and 33 Edge tests passed. |
| `make build` | Wheel, source distribution, production console, and the `continuum-api:local` Docker image built. |
| `make test-db` | The full suite with every PostgreSQL fixture on a throwaway cluster: 1,182 passed; the benchmark was skipped as designed. |
| `make demo-db` | All five controlled cases passed with `tested_source_reproducible=true`. [Report](demo-local-20261213-fresh.json) |
| `make eval-corpus` | All 12 deterministic boundary fixtures completed. |
| Chromium suite | All 14 tests passed with one worker against the production build. |
| Dependency audits | `npm audit` and `pip-audit` on the locked dependencies found no known vulnerabilities after pytest moved to 9.2.0 for PYSEC-2026-1845. |

An earlier `make demo-db` run on clean commit `62f208f` also passed all five
cases. [Report](demo-local-20261213.json) The fault matrix and queue benchmark
above still apply, because no runtime source has changed since `b6f8c92`. These
results use fixtures and local databases. They do not establish live model
quality, managed sandbox behavior, real GitHub publication, or hosted readiness.
