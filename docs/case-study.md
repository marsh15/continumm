# Continumm case study

A coding agent can produce a plausible patch in seconds, but a pull request is
an external write with an owner, a destination, and a review history. Continumm
puts a durable boundary between generating a candidate and publishing it. The
owner can inspect the patch and test evidence, request changes, and approve the
candidate that will be used for publication.

## Decisions

- PostgreSQL owns run state, job leases, and audit events. Committed checkpoints
  let a replacement worker continue after a crash. [Runtime](adr/0001-custom-runtime.md) ·
  [Persistence](adr/0002-postgresql-authority.md) · [Isolation](adr/0003-managed-isolation.md)
- Approval binds candidate bytes, evidence, and target. A revision creates a
  new candidate for review. The external-operation ledger records ambiguous
  effects, such as GitHub accepting a request whose response never arrived.
  [Approval and reconciliation](adr/0004-approval-and-unknown-effects.md)
- The hosted design wakes for actionable work. Console and GitHub commands
  share authorization and transition rules. Model credentials are owner-scoped
  and artifacts have retention limits. [Wake policy](adr/0005-pausable-free-hosting.md) ·
  [Command boundary](adr/0006-shared-command-boundary.md) · [Credentials](adr/0007-byok-and-retention.md)

## Two recovery problems

A crashed worker can leave an operation in progress even though its lease
expires. Continumm recovers checkpointed work and preserves the ability to
observe a possible external write. The controlled demo kills a worker between
effects and recovery, pauses another long enough to lose ownership, and tests
publication when a successful create response is lost. [Fault laboratory](fault-laboratory.md)

A partial GitHub delivery scan used to risk advancing the recovery watermark
before every page had been inspected. The recovery scanner now resumes from its
saved page and advances the watermark after a complete scan. The wake dispatcher
handles a different failure pattern. It scopes each drain to the matching GitHub
App and rotates pending work so an unsuccessful callback yields to other due
work. Both fixes give a cursor or lease a precise meaning when work stops
mid-batch. [Delivery recovery](github-delivery-recovery.md) ·
[Wake setup](wake-setup.md) · [Status drain](status-comment-drain.md)

## Evidence and next experiment

The controlled demonstration passed five cases on a clean commit. The invariant
suite exercises twenty runtime rules, and a separate benchmark measures queue
dispatch and lease reclaim on local PostgreSQL. The model evaluation corpus
covers the fixture pipeline with twelve scripted cases. [Demo results](evidence/local-foundation-20261121.md) ·
[Invariants](runtime-invariants.md) · [Benchmark](benchmarks.md) · [Evaluation](evaluation.md)

The next experiment is an isolated run against a real provider, managed sandbox,
and GitHub App. It would show whether the same revision and approval flow reaches
a real pull request with the expected bytes and cleanup. [Hosted evidence requirements](release-qualification.md)
