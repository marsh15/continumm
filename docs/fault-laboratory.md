# Failure laboratory

The complete 37-row requirement matrix from plan §13.2 is mapped in
[fault-matrix.json](fault-matrix.json). Each local row identifies real production
boundary tests; the six deployment-only rows include explicit procedures and
remain `not_run_deployed` until measured. A green local runner never qualifies
those rows or enables public admission.

`make test-faults CONFIRM_DISPOSABLE_FAULT_DATABASES=1` runs the local groups in
separate serial processes. It requires a dedicated disposable PostgreSQL 17
cluster and precreated databases with exactly the names in the manifest. Set each
group's database environment variable, or set
`CONTINUUM_FAULT_DATABASE_BASE_URL` to the explicit loopback admin URL; the runner
derives only the documented test database names. It rejects remote hosts and
libpq routing overrides. Fixture roles are cluster-wide and must not be shared
with unrelated work. These tests reset their databases and restricted roles.

The runner runs selected groups serially and stops on the first failed group.
A skipped case fails its group, and rows that depend on omitted groups remain
unverified. The JSON report contains source checksums, JUnit observations, test
counts, and separate local and deployed outcomes. Worker-death, paused-stale-worker and
cross-channel race cases capture intermediate/final authoritative properties;
other rows retain the named test assertions as evidence. Repository source,
credentials and raw prompts are not recorded. Every subprocess is bounded.

Reproduce a smaller group using
`uv run --locked --python 3.13 python scripts/fault_matrix.py --groups process cross`.
Omitted groups are explicitly unverified in that report. No model, managed
sandbox, GitHub, Render or Supabase production mutation occurs in local fixtures.

The original five-case `make demo-local` demonstration remains available with
its separate explicit database guards. Hosted fault and live T34/T48/T50
checks belong to [hosted qualification](release-qualification.md).

The 11 December 2026 run tested commit `b6f8c92`. All 21 local test groups
passed, covering 191 cases and all 31 local matrix rows. The six deployment-only
rows are recorded as unrun. [Full fault-matrix report](evidence/fault-matrix-20261211.json)
