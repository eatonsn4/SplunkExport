# Implementation status

**Development prototype only. Do not use this branch for a production 400 TB migration.**

## Implemented
- Cross-platform Go configuration with INI/CLI overrides, disk multiplier default 2.25.
- btool-first discovery with default directory fallback and SQLite job tracking.
- Concurrent export, gzip, and local delivery workers with stage transitions.
- SSH password-authenticated SFTP with host-key verification, temporary upload, size check and rename.
- Read-only dashboard with file sorting/pagination and stage disk panels.
- GitHub Actions build and test workflow for Linux and Windows; an earlier workflow completed successfully on both platforms.\n- Added SQLite restart/retry tests and gzip test (new tests still require CI confirmation).

## Important remaining gaps
- Legacy SCP transfer now has an initial SSH sink-protocol implementation with acknowledgments and no-clobber finalization; it still requires integration tests against real SSH servers and does not yet reconcile an already-finalized SCP output after a crash.
- SFTP remote-space probing via statvfs is implemented and used for admission when supported; SCP remote probing and complete transfer reconciliation are incomplete.
- Scheduler now tries FIFO and skips candidates that cannot meet admission thresholds; rigorous starvation/fairness policy and scheduling concurrency tests are still needed.
- All three interrupted running stages reset to pending and retry attempts are persisted. Local and SFTP final-destination conflicts now use SHA-256 content comparison. Gzip CRC/truncation validation and regression tests are added. More complete crash-safe reconciliation, backoff, and failure-injection tests remain unfinished.
- Splunk exporttool arguments and hot-bucket exclusion need real Splunk/Windows integration tests.
- Sample mode remains unimplemented.
- Full dashboard queue status and remote capacity monitoring are incomplete.
- Security and operational review of secrets, file paths, and daemonization is still required.

Passing a Go build is not equivalent to migration readiness. See the project README for the acceptance criteria.
