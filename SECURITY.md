# Security policy

Continumm v1.0.0 is a reference release. Public admission is disabled and no
hosted instance is operated, so there is no production service to report
against. Reports about the code are still welcome.

## Reporting a vulnerability

Use GitHub's private vulnerability reporting:
[Report a vulnerability](https://github.com/marsh15/continumm/security/advisories/new).
Please do not open a public issue for a suspected vulnerability.

Include the affected file or endpoint, the steps or input that trigger the
problem, and what an attacker gains. A failing test is the most useful form.

## Supported versions

| Version | Supported |
| --- | --- |
| 1.0.x | Yes |
| Earlier tags | No |

## Scope

In scope: the API, worker, review console, Edge Functions, migrations and
database grants, sandbox tool policy, and the GitHub App authorization paths.
The [security verification notes](docs/security-verification.md) describe what
the adversarial suite already covers.

Out of scope: findings that need a deployment configured against the
documented setup guides, and dependency advisories without a reachable path
(open a normal issue for those).
