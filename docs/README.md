# Continumm documentation

## Architecture

- [Portfolio case study](case-study.md) · [Engineering walkthrough](engineering-walkthrough.md)
- [Architecture decisions](adr/README.md) · [Domain glossary](../GLOSSARY.md)
- [Runtime invariants](runtime-invariants.md) · [PostgreSQL persistence](runtime-persistence.md) · [Workflow composition](workflow-composition.md)
- [Console and generated API contract](frontend.md) · [Repository onboarding](repository-onboarding.md) · [Run admission](run-admission.md)

## Execution and publication

- [Source acquisition](source-acquisition.md) · [Worker](activity-runner.md) · [Checkpoint recovery](workspace-recovery.md)
- [OpenAI adapter](openai-adapter.md) · [Anthropic adapter](anthropic-adapter.md) · [Run budgets](model-limits.md)
- [Python profile](python-execution-profile.md) · [Node.js profile](node-execution-profile.md) · [Candidate validation](candidate-validation.md)
- [Review and revision](review-interface.md) · [Exact approvals](approvals.md)
- [External-operation ledger](external-operation-ledger.md) · [Branch publication](github-branch-publication.md) · [PR publication](github-pr-publication.md)

## Security and operations

- [Security verification](security-verification.md) · [GitHub authorization](github-authorization.md) · [Credentials](credential-lifecycle.md) · [Retention](retention.md)
- [Hosting](hosting-setup.md) · [Managed sandbox](sandbox-setup.md) · [Webhook ingress](ingress-setup.md) · [GitHub commands](github-commands.md)
- [Wake setup](wake-setup.md) · [Bounded wake worker](bounded-wake-worker.md) · [Status-comment drain](status-comment-drain.md) · [Delivery recovery](github-delivery-recovery.md)
- [Operator runbooks](operator-runbooks.md) · [Backup and restore](backup-restore.md) · [Status and support](../STATUS.md)

## Demonstration and evidence

- [Controlled demo](demonstration.md) · [Portfolio verification](evidence/portfolio-verification-20261202.md) · [Acceptance evidence](acceptance-evidence.md)
- [Fault laboratory](fault-laboratory.md) · [Queue benchmark](benchmarks.md) · [Evaluation](evaluation.md)
- [Optional hosted qualification](release-qualification.md) · Hosted setup records for [connectivity](evidence/t03-hosted.md), [sandbox](evidence/t04-hosted.md), [ingress](evidence/t05-hosted.md), and [wakes](evidence/t06-hosted.md)

## How it was built

- [Product plan](process/plan.md) · [Implementation backlog](process/todo.md) · [Progress log](process/progress.md)
- [Changes since v1.0.1](process/unreleased-changes.md) · [v1.0.1 notes](process/v1.0.1-release-notes.md) · [v1.0.0 notes](process/v1.0.0-release-notes.md)
- [Hosted completion guide](process/completion-guide.md) · [Original design notes](process/IMPLEMENTATION_PLAN.md)
