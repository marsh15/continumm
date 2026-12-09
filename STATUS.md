# Continumm status and support

Continumm is a reference implementation for local evaluation. Public admission
defaults to disabled. The [documentation](docs/README.md) describes local setup,
the controlled demonstration, and the qualification needed to operate a public
service.

## Support

Report reproducible problems in [GitHub Issues](https://github.com/marsh15/continumm/issues).
Include the commit, public error code, approximate UTC time, and request ID.
Keep credentials, private prompts, repository archives, and private logs out of
issue reports.

If a task or approval response is lost, look up the existing run or approval
before submitting it again. If publication is uncertain, follow the
[reconciliation runbook](docs/operator-runbooks.md) to verify the remote state.
GitHub webhook recovery can request redelivery within GitHub's inspection
window. Follow the [delivery recovery guide](docs/github-delivery-recovery.md)
for gaps outside that window.
