# Implementation status

**Development prototype only. Do not use this branch for a production 400 TB migration.**

## Implemented
- Cross-platform Go configuration with INI/CLI overrides, disk multiplier default 2.25.
- btool-first discovery with default directory fallback and SQLite job tracking.
- Concurrent export, gzip, and local delivery workers with stage transitions.
- SSH password-authenticated SFTP with host-key verification, temporary upload, size check and rename.
- Read-only dashboard with file sorting/pagination and stage disk panels.
- GitHub Actions build and test workflow for Linux and Windows; an earlier workflow completed successfully on both platforms.
- Added SQLite restart/retry tests and gzip test (new tests still require CI confirmation).

## Important remaining gaps
- Legacy SCP transport is now wired into the delivery pipeline using the SSH sink protocol with acknowledgments and no-clobber finalization; it still needs real-server integration testing; existing finalized files can now be reconciled with a remote sha256sum/shasum digest if the destination supports those commands.
- SFTP remote-space probing via statvfs is implemented and used for admission when supported; SCP remote probing and complete transfer reconciliation remain incomplete.
- Scheduler now tries FIFO and skips candidates that cannot meet admission thresholds; rigorous starvation/fairness policy and scheduling concurrency tests are still needed.
- All three interrupted running stages reset to pending and retry attempts are persisted. Local and SFTP final-destination conflicts now use SHA-256 content comparison. Gzip CRC/truncation validation and regression tests are added. More complete crash-safe reconciliation, backoff, and failure-injection tests remain unfinished.
- Splunk exporttool arguments and hot-bucket exclusion need real Splunk/Windows integration tests.
- Sample mode remains unimplemented.
- Full dashboard queue status and remote capacity monitoring are incomplete.
- Security and operational review of secrets, file paths, and daemonization is still required.

Passing a Go build is not equivalent to migration readiness. See the project README for the acceptance criteria.

## Latest test additions

- Added a Unix mock-exporttool end-to-end test covering export, simulated gzip interruption/restart, gzip verification, local delivery and post-stage cleanup. It does not exercise a real Splunk installation or remote SSH destination.
- CI checks on both Linux and Windows remain the build gate. The latest integration-test commit must pass before it can be called validated.

## Scheduler hardening in this revision

- Added tests for FIFO skip-to-smaller admission, oversized-job preservation, and 24 competing SQLite claims with exactly one winner.
- Persisted stage-specific per-job insufficient-disk details in a separate SQLite disk_waits table. Every deferred job is logged with free/required bytes, with worker-local five-minute reminder suppression. The waiting record is cleared after a successful claim.
- Disk wait information is not yet shown in the dashboard; the scheduler still needs stronger transactionally serialized admission checks under concurrent workers and shared filesystems.
- These changes require the newest Linux/Windows CI run to pass before being regarded as verified.

## Serialized admission update

- The export, gzip, and transfer schedulers now claim jobs using a SQLite BEGIN IMMEDIATE transaction which reads the active worker count, active original-bucket maximum, pending candidates, and available capacity before changing the stage to running. This prevents parallel workers from independently admitting beyond the configured per-stage worker limit.
- Added a concurrent 12-worker regression test with a configured three-worker pool. Local transfer admission now checks the destination filesystem (rather than the staging filesystem), and the destination root is created at startup.
- Remote SFTP capacity probing currently occurs inside the transaction; performance/timeout, remote probe fallback, cross-process coordination, and real-world failure injection still require testing.

## Dashboard and remote capacity update

- The read-only paginated dashboard now displays individual persisted disk-wait records with free/required bytes and adds the local delivery destination's capacity panel. Disabled gzip is treated as a skipped/completed stage in progress counts.
- SFTP free-space probing was moved outside SQLite BEGIN IMMEDIATE to prevent SSH latency from holding the database write lock. This is an advisory pre-admission sample and may become stale before the claim; real remote writes must still handle insufficient-space failures.
- Remaining: test dashboard response and race scenarios, bounded remote probe cancellation, durable log suppression across restart, live Splunk and SSH-server integration tests.

## Dashboard verification update

- Extracted a testable HTTP handler and added a regression test that confirms per-bucket disk-wait/free/required information appears on a GET response, the local delivery panel is present, security headers are emitted, and POST requests are rejected.
- Tests use a temporary SQLite database and do not require running Splunk or an SSH server.

## SQLite and exporttool assumptions

- SQLite stores **metadata only**: source bucket path/name, index, original bucket size, CSV/gzip paths and byte counts, stage, retries/errors, and disk-wait status. CSV payloads are never inserted into SQLite.
- Workers now use an indexed EXISTS query to check completion instead of reading all jobs on every poll. Stage admission scans pending jobs in bounded 256-row keyset pages rather than materializing the entire queue. SQLite remains local to each indexer.
- A regression test checks that the scheduler finds a fitting candidate after more than 256 oversized queued buckets. Large capacity values are clamped when stored in signed SQLite integer status fields.
- For the time being, treat Splunk exporttool invocation and its CSV output as an **explicit unverified assumption**. This is not evidence that the command syntax works on actual Splunk releases.
- Outstanding scalability task: dashboard aggregation still loads all jobs into memory; convert to SQL aggregate queries before production deployments with very large bucket counts.

## Continuous bucket inventory

- Every independently running indexer maintains a complete, durable SQLite inventory of discovered eligible jobs, including completed, pending and retrying stages; CSV data remains on disk, not in SQLite.
- Initial discovery is followed by periodic warm/cold bucket rescans (default 60 seconds, `discovery_seconds=0` disables). Idle workers keep polling to accept new jobs. An initially empty inventory is allowed.
- Newly discovered jobs are inserted idempotently; existing progress is never reset. Logical index+bucket names are checked as well as paths to avoid duplicate exports if a bucket moves from warm to cold. Pending jobs may update their source path after a move.
- This continuous mode intentionally stays running until interrupted; set discovery interval to zero for a finite one-shot run.
- Live indexer testing and protection against filesystem races during hot-to-warm and warm-to-cold transitions remain prerequisites for production.

## Cold-only default

- Only buckets under `colddb` are discovered by default. Explicit `include_warm=true` in INI or `--include-warm` on CLI also enables closed warm buckets under `db`. Hot buckets remain excluded.
- The periodic discovery loop respects the same scope; a warm bucket becomes eligible on moving to `colddb` even with cold-only mode.
- SQLite unique index on `(idx,bucket)` retains one logical job regardless of whether it previously appeared in warm or cold. A regression test covers both discovery modes.

## Reliability and release updates

- Fixed Go syntax in the dashboard SQL and a concurrent-test fixture that duplicated bucket identities; follow-up cross-platform CI passed before further updates.
- Added persistent exponential failed-job retry scheduling (30 seconds to one hour); disk deferrals are separate and retry indefinitely.
- Dashboard progress now uses SQLite aggregate queries rather than reading every job into memory.
- Fresh-mode delivery rejects existing local and SSH outputs.
- Sample mode writes at most 100 CSV event rows, using a full temporary export first. It does not alter migration jobs, but is not a low-disk-cost sample and exporttool flags remain unverified.
- Manual/tag-triggered Linux amd64 and Windows amd64 release binary workflow added, with SHA-256 checksums.
- Newest changes still await CI confirmation. Live Splunk, SCP/SFTP integration, and sustained failure injection have not been verified.

## NFS destination transport

- Added `protocol=nfs` for OS-mounted NFS filesystems; existing `local`, `scp`, and `sftp` remain supported. NFS uses local file-copy delivery and mounted destination disk-space admission, with the same destination reconciliation as local output.
- Fail-closed NFS mount safety: required `.splunkexport-nfs-ready` sentinel on mounted share; Linux additionally verifies actual `nfs`/`nfs4` filesystem via `/proc/self/mountinfo`. NFS destination is **not** created automatically.
- The dashboard now shows NFS capacity rather than marking the destination as an opaque SSH remote. Added NFS configuration, filesystem detection and false-mount rejection tests.
- OS mounts, server availability, real NFS permissions, Linux/Windows mount reliability and interruption testing remain environment-dependent; the exporter does not implement an NFS protocol or mount a remote share itself.

## Verified resumable NFS/local delivery (latest)

- `.part` transfer artifacts are durable restart points. On retry the existing prefix is independently hashed against the staged source. A valid prefix is resumed; stale/corrupt/oversized partials restart at byte zero. Cancellation or loss of the mount before publication leaves the partial for retry.
- Each new filesystem delivery is synced, SHA-256 checked against source and destination, published via atomic no-overwrite hard link, and hashed again at the final path. Before marking the job `done`, the handler rechecks both digests and stores SHA-256, delivered bytes and verification timestamp in the `delivery_integrity` SQLite table in the same transaction as the stage transition.
- Reconciliation of previously published files is allowed only when the final path already exists and the SHA-256 content matches. Copy failures, mount errors and mismatches never silently become completed jobs. Fresh-mode final collisions remain rejected.
- Added tests for complete copies, resumed prefixes, wrong or oversized prefixes, mount-guard interruptions, cancellation, symlinks, atomic publication races, conflicting final files, and rejected integrity records.
- **Unverified production dependencies:** target NFS server must support hard links within the export; an NFS/client implementation lacking that feature fails safely and requires a supported mount. Test the exact Linux/Windows NFS client, mount-loss and reconnect behavior, permissions, crash consistency, throughput and control-plane restart on the actual destination before large-scale migration.
