# Controlled demonstration (T34)

The controlled demonstration exercises revision, exact approval, publication
reconciliation, and worker recovery with deterministic fixtures. The live
Render/OpenAI/GitHub workflow requires an isolated, owner-configured environment.

The [console walkthrough](evidence/controlled-console-demo.mp4) shows Chromium
captures from two browser fixtures. The first shows diff review, a revision
request, and approval. The second shows the reconciliation interface finding a
simulated pull request after an uncertain publication result.

## What the local cases demonstrate

The journey starts with a **fixture-supplied candidate**, requests a revision,
restores and edits the workspace through the existing rework fixture, validates
it, freezes a new immutable manifest, approves it, publishes its Git objects and
managed branch, then creates its PR. Normal creation and accepted-but-response-
lost creation run as separate cases. The latter appears in external attention
and is adopted by read-only investigation without a replacement create.

PostgreSQL, review, validation, approval, branch/PR orchestration and the attention
API are exercised through their implemented services. Candidate source edits,
model behavior, sandbox execution and GitHub responses are controlled fixtures.
This is not a live OpenAI-generated patch, hosted worker, or real GitHub PR.

Separate subprocess experiments cover actual worker death and a resumed stale
worker. One sends SIGKILL after a committed checkpoint and verifies a replacement
restores that checkpoint. The other sends SIGSTOP, expires the lease, claims a
replacement, resumes the old worker, and verifies both stale writes are rejected.
The tests move the fixture lease expiry using PostgreSQL time to avoid waiting
for a production lease interval. These experiments are distinct from simulated
remote response loss. See [process-proof details](evidence/checkpoint-d-local.md).

## Reproduce locally

Use a POSIX host with SIGKILL/SIGSTOP support and an isolated disposable
PostgreSQL 17 cluster. The fixtures create and remove
cluster-wide test roles, so do not share the cluster with an application database
or run these suites concurrently. Install Python 3.13, `uv`, Node.js 26.10.0,
and npm, then run `make bootstrap`. Create both empty databases in that
dedicated cluster before starting: the fixtures connect to them and reset their
contents; they do not create them. Use that disposable cluster's superuser
administration identity for the test URLs; the fixtures create separate restricted
runtime roles. Configure the two loopback URLs privately:

- `CONTINUUM_CHECKPOINT_D_TEST_DATABASE_URL`: database `continuum_checkpoint_d_test`.
- `CONTINUUM_T22_TEST_DATABASE_URL`: database `continuum_t22_test`.

For the full fault matrix, create the additional disposable databases and
configure their connections as described in the [failure laboratory](fault-laboratory.md).

```sh
make test-faults CONFIRM_DISPOSABLE_FAULT_DATABASES=1
```

The simplest way to run the complete local demonstration is `make demo-db`. It
starts a throwaway PostgreSQL 17 cluster on a free loopback port, runs the demo
against it and deletes the cluster, so no database needs configuring.

To use existing databases instead, run it with the two test URLs above and explicit
disposable-database confirmation (`make demo-local CONFIRM_DISPOSABLE_FAULT_DATABASES=1`).
**This resets and drops test data and cluster-wide test roles.**
Never use a hosted or shared cluster. The runner records actual
case outcomes and labels the report local-only. Missing configuration, skipped
cases and failed experiments cannot produce a successful demonstration report.
Neither target runs OpenAI, deploys Render, or creates GitHub resources.

For a private JSON evidence file, run the same controller directly with a new
output path:

```sh
CONFIRM_DISPOSABLE_FAULT_DATABASES=1 uv run --locked --python 3.13 \
  python scripts/demo_local.py --output /tmp/continuum-local-demo-new.json
```

The two test URLs must already be configured. Existing output files are rejected.
A dirty-worktree report explicitly marks its tested source non-reproducible;
retain a clean-commit run for reproducible evidence.

[Recorded local results and pending live gates](evidence/t34-demonstration.md).

## Live Render/OpenAI preparation

The existing [Render Blueprint](../render.yaml) starts the API web process only.
It now includes the runtime database URL required by production settings. This
addition does not create a worker, a database role, migrations, or a deployment.
The health endpoint `/health/live` proves process liveness; `/health/ready` checks
runtime database connectivity but does not establish that a live workflow is available.

The Blueprint sets uvicorn's `FORWARDED_ALLOW_IPS` to loopback and the private
address ranges. Render terminates TLS and reaches the container from a private
address. Without that setting, the app sees plain `http`, and every login request
fails the HTTPS origin check with `auth_origin_invalid`. The setting also keys the
login rate limit on the client IP that Render's edge appended. Any other host
behind a TLS proxy needs the equivalent setting for its proxy addresses. Do not
use `*`: uvicorn would then trust the leftmost `X-Forwarded-For` entry, which the
client writes itself.

Before the live demonstration can run:

1. Configure Render and Supabase, run the runtime migrations with a separate
   migration identity, provision the least-privilege runtime role, and configure
   private checkpoint storage. Follow [hosting setup](hosting-setup.md).
2. Configure GitHub App/OAuth for the final HTTPS origin, install it on
   `marsh15/continumm`, and authenticate the owner with current repository rights.
   Follow [GitHub authorization](github-authorization.md) and the server-only
   variable names in [.env.example](../.env.example). Keep all secret values in
   the hosting secret store.
3. Configure the managed sandbox and execution profile, and supply the OpenAI key
   through the existing encrypted credential service. A raw environment key must
   not bypass durable model reservations or credential dispatch.
4. Use the [opt-in full workflow worker](activity-runner.md) for the existing
   admitted run. The production resource builder selects immutable admitted
   provider/profile pins, private checkpoint storage, credential dispatch,
   managed validation, publication services and the fixed activity registry.
   Configure the actual current sandbox accounting period and selected profile
   image before invoking it. The Docker entrypoint still starts Uvicorn; operator
   worker execution is explicit. The [controlled protocol evaluation harness](evaluation.md)
   requires explicit model-charge and operator-sandbox opt-ins plus admitted
   Python/Node run IDs; the provider-only command continues to refuse execution.
5. Run a bounded task, request and validate one revision, inspect the exact new
   manifest, approve it, and publish normally to the managed branch and PR. Record
   real run/approval identifiers, approved commit, PR link, timestamps, provider
   usage and hosted recovery evidence. A real owner approval cannot be replaced
   by a fixture decision.

Render documents repository-backed Blueprint setup in its
[Blueprint guide](https://render.com/docs/infrastructure-as-code) and secret
variable declarations in its [YAML reference](https://render.com/docs/blueprint-spec).
Deploying the API foundation alone does not close T34 or authorize public signup.
