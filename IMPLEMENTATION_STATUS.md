# Implementation status

**Development prototype only. Do not use this branch for a production 400 TB migration.**

## Implemented
- Cross-platform Go configuration with INI/CLI overrides, disk multiplier default 2.25.
- btool-first discovery with default directory fallback and SQLite job tracking.
- Concurrent export, gzip, and local delivery workers with stage transitions.
- SSH password-authenticated SFTP with host-key verification, temporary upload, size check and rename.
- Read-only dashboard with file sorting/pagination and stage disk panels.
- GitHub Actions build and test workflow for Linux and Windows.

## Important remaining gaps
- SCP protocol remains unimplemented (an explicit error is returned).
- Remote destination space checks and complete transfer reconciliation are incomplete.
- Fit-aware scheduler currently favors small jobs; no starvation prevention/aging yet.
- Full crash recovery, rigorous artifact validation, retry tracking, and operational failure-injection tests need work.
- Splunk exporttool arguments and hot-bucket exclusion need real Splunk/Windows integration tests.
- Sample mode remains unimplemented.
- Full dashboard queue status and remote capacity monitoring are incomplete.
- Security and operational review of secrets, file paths, and daemonization is still required.

Passing a Go build is not equivalent to migration readiness. See the project README for the acceptance criteria.
