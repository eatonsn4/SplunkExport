# SplunkExport Developer Guide

SplunkExport is a Go command-line program run independently on each Splunk indexer. It discovers eligible local bucket directories and orchestrates **export → optional gzip → delivery**. It does not issue distributed searches or require a search head.

> **Status:** implementation candidate, not a production-certified migration tool. Automated Linux/Windows tests do not prove real Splunk exporttool semantics or remote SSH interoperability.

## Source map

| Source | Responsibility |
| --- | --- |
| `main.go` | Program initialization; worker pools; export, compression, and delivery stage transitions |
| `config.go` | Default settings, INI parsing, CLI overrides and validation |
| `discover.go` | Index discovery through Splunk btool (with filesystem fallback), bucket enumeration and original-size calculation |
| `inventory.go` | Periodic discovery and idempotent SQLite inventory insertion, including warm/cold path changes |
| `state.go` | SQLite schema, compare-and-swap stage transitions, recovery and persistent retry scheduling |
| `claim.go` / `admission.go` / `disk.go` | Transactional worker claims; per-stage disk admission; filesystem capacity checks |
| `stages.go` / `validation.go` | Gzip, local copy and artifact integrity verification |
| `remote.go` | Password-authenticated SSH, SFTP/SCP delivery, destination checks and remote space probes |
| `dashboard.go` / `dashboard_stats.go` | Read-only status HTTP endpoint, paginated per-file views, SQL totals and disk panels |
| `sample.go` | Isolated sample CSV from a single eligible bucket (up to 100 CSV event rows) |
| `*_test.go` | Unit, SQLite concurrency, simulated-pipeline and dashboard tests |
| `.github/workflows/go.yml` | Linux/Windows checks |
| `.github/workflows/release.yml` | On-demand/tag-based cross-compilation and checksum artifacts |

## Execution model

1. Parse defaults, optional `[main]` INI, and CLI flags (CLI wins); create staging/output and database directories.
2. Open an indexer-local SQLite database in WAL mode; when resuming, reset leftover `*_running` jobs to the appropriate pending stage.
3. Discover closed bucket directories. **Only `colddb` and originating `db_*` buckets are scanned by default**; `--include-warm` or `include_warm=true` additionally scans `db`. Active hot buckets are not selected.
4. Insert new jobs in SQLite. Unique logical identity is **`(idx, bucket)`**. A directory move must not create another job.
5. Start independent export, gzip (if enabled), and transfer worker pools. Each worker repeatedly claims an admitted job and commits its next stage after success.
6. Unless `discovery_seconds=0`, an independent scanner wakes every 60 seconds by default. Idle workers keep waiting for newly eligible jobs; this is intended to be a long-running process.
7. For `discovery_seconds=0`, workers exit when no unfinished jobs remain.

### Job state machine

```text
export_pending -> export_running -> gzip_pending -> gzip_running
                                            \
                                             -> transfer_pending -> transfer_running -> done
```

The branch directly to `transfer_pending` applies when gzip is disabled. Failures return the job to its own pending stage and increment `attempts`; a separate `retry_schedule` row stores the next eligible time. Crashed `*_running` jobs are reset on restart. `disk_waits` records insufficient-capacity deferrals **without** counting them as failures.

**Important distinction:** A delivery or staging artifact can be present even if a crash prevented SQLite from recording completion. Stage code performs destination/content reconciliation before advancing. `--fresh` resets SQLite but deliberately does **not** remove old CSV/gzip/remote files; preexisting output paths are treated as collisions requiring operator action.

## SQLite schema and identity

SQLite stores **metadata only**, never CSV events. Tables include:

- `jobs`: logical index/bucket identity, source directory, original size, stage, staging paths, byte counts, attempts and last error. Unique indexes enforce source uniqueness and `(idx,bucket)` uniqueness.
- `disk_waits`: job ID, stage, free/required bytes, most recent check time.
- `retry_schedule`: job ID and next eligible Unix timestamp.
- `delivery_integrity`: verified filesystem delivery SHA-256 digest, delivered byte count, and verification timestamp. Inserted in the same SQLite transaction that marks a local/NFS job done; SSH deliveries do not yet populate this table.

The indexer-local database is intended to be retained between runs. Do not reset it when resuming a migration. When a bucket moves from warm `db` to cold `colddb`, a **pending** job's source can be updated; a completed job is never automatically exported again. The cold source is preferred if both directories are visible.

Workers do not load the entire pending queue into memory: claim admission pages by primary key, up to 256 pending rows per page. Dashboard progress is computed by SQLite aggregate queries and its file table is paginated. The discovery pass still creates an in-memory list of currently visible eligible buckets; this may merit streaming in very large deployments.

## Admission and disk accounting

Each stage has a separate worker count. A `BEGIN IMMEDIATE` SQLite transaction serializes active-job counts, selection, disk check and the pending-to-running state transition. Admission considers:

- The largest **original bucket size** among jobs running in that stage **and** the candidate.
- `export`: this size × `export_workers` × `export_space_multiplier` (default 2.25).
- `gzip`: original size × `gzip_workers`.
- `transfer`: original size × `transfer_workers` when destination free space is obtainable.
- The floor configured by `min_free_gb` (default 10 GiB), with the higher requirement enforced.

A large queued job that does not fit may be bypassed by a smaller one. Deferred jobs are retained in SQLite and reconsidered periodically. Already running jobs are not stopped because capacity later falls.

For SFTP, free space is advisory and depends on the remote server's `statvfs` extension; legacy SCP does not currently guarantee a comparable remote-space probe. A later real upload can still fail due to space. Remote network probes take place outside the SQLite write transaction.

## Artifacts and destination paths

Expected final relative paths are:

```text
<hostname>/<index>/<bucket>/<bucket>.csv
<hostname>/<index>/<bucket>/<bucket>.csv.gz
```

`stage` holds intermediate CSV and gzip data. For an NFS destination (`protocol=nfs`), `destination` is an **already mounted** share path; the exporter does not perform mount negotiation. NFS output is written using the same staged-copy and no-clobber reconciliation as local delivery; successful transfers can clean up staged final artifacts. The daemon checks for an administrator-created `.splunkexport-nfs-ready` sentinel inside the mounted directory before startup and transfers, and on Linux also verifies that the destination's underlying filesystem is `nfs`/`nfs4` using `/proc/self/mountinfo`. Missing mounts fail closed rather than falling back to local storage. On Windows, the sentinel is the portable guard and the share must be mounted by Windows in advance. Never create the sentinel before mounting. Capacity is obtained from the mounted filesystem through the same stage admission check.\n\nWith a local destination, completed files remain in the destination tree. With a remote destination, staged final artifacts may be removed after a successful recorded transfer, depending on retention configuration. Gzip output is CRC-validated. File conflicts are not automatically overwritten; SHA-256 checks help reconcile matching prior deliveries. SCP reconciliation requires the remote host to provide `sha256sum` or `shasum`.

## Configuration quick reference

| Setting | Default | Notes |
| --- | --- | --- |
| `include_warm` / `--include-warm` | `false` | Cold-only by default; no active hot bucket exports |
| `discovery_seconds` | `60` | Periodic new-bucket discovery; zero is one-shot |
| `export_workers`, `gzip_workers`, `transfer_workers` | `2` each | Independent pools |
| `export_space_multiplier` | `2.25` | Staging capacity allowance |
| `min_free_gb` | `10` | Disk admission floor |
| `retry_seconds` | `30` | Scheduler sleep/check interval; failed jobs also have persisted exponential delay |
| `protocol` | `local` | `local`, `nfs`, `sftp`, or legacy `scp`; choose `nfs` for the migration |
| `gzip` | `false` | Output compression is opt-in in the current code |
| `dashboard` | `false` | HTTP status; default bind `127.0.0.1:5050` |
| `fresh` | `false` | Reset only SQLite; destination conflicts are **not** erased |
| `sample` | `false` | Produces up to 100 CSV records, isolated from migration state |

Refer to `example.ini` and `config.go` for all settings, especially remote credentials and host-key verification. Protect the INI file and never commit secrets.

## Testing and local development

```sh
go mod tidy
go test ./...
go build -o splunkexport .
```

CI exercises Linux amd64 and Windows amd64. Tests cover SQLite state/restart behavior, concurrent claims, disk deferrals, warm/cold identity, CSV/gzip integrity, dashboard read-only responses, retry scheduling, sampling, and a mock-`exporttool` end-to-end local pipeline.

### Acceptance testing still required

Before unattended production migration, run a representative **small cold bucket** on the actual target Splunk Enterprise and operating system. Verify exporttool arguments and CSV rows, destination content, completed SQLite state, restart deduplication, and output collision behavior. For SSH delivery, validate known-host keys, authentication, interruption/resume, remote permissions, checksums, and remote filesystem capacity on the intended server.

Synthetic CI tests are not a substitute for live Splunk or SSH integration; no production-grade guarantee is implied by passing tests.

## NFS operator setup (preferred transfer mode)

1. Mount the NFS export using the indexer's operating system before launching SplunkExport. Provision NFS access, permissions, and compatible locking semantics outside the application. Linux example: `mount -t nfs4 nfs-server:/exports/splunk /mnt/splunkexport` (adapt to your environment). On Windows, configure the system NFS client and mounted destination path in advance.
2. **On the mounted share**, create the marker `.splunkexport-nfs-ready`. The marker should be a regular file; the exporter does not create it. A missing marker causes startup or transfer admission to fail instead of silently writing to the underlying mountpoint directory.
3. Set `protocol=nfs` and `destination=/mnt/splunkexport` (or the Windows mounted path). `remote_*` and `known_hosts` settings are **not required** for NFS. Keep the SQLite database and staging directory on reliable **local** storage, not on the NFS share.
4. Check capacity via the dashboard and confirm output is written under `<hostname>/<index>/<bucket>/`. Test a small cold bucket, mount disconnection, subsequent reconnection and restart before migration.
5. Note that NFS storage errors and network stalls depend on the mounted client's OS behavior; SplunkExport does not implement an NFS protocol client or mount-manager. On Linux it additionally verifies that the destination resolves to an actual NFS mount. Windows validates the sentinel but does not inspect the OS's network filesystem type.

SCP and SFTP remain alternative delivery protocols and are unchanged by NFS mode.

## Verified and resumable NFS/local transfers

- Filesystem deliveries (`protocol=nfs` and `protocol=local`) use `<final>.part` as a stable recovery artifact. On retry the exporter hashes the existing partial prefix and the corresponding source prefix; only matching bytes are reused. Corrupt or oversized partials are truncated and recopied. Any interrupted upload retains the partial file for the next attempt.
- After writing, the exporter `Sync`s the partial, computes SHA-256 over its entire contents, and verifies that digest against both the transferred stream and a fresh read of the source artifact. It then uses an **atomic hard-link operation** to publish the completed final path without replacing an existing file. It rehashes the published file before completion, and removes the `.part` name only after successful verification. The delivery handler subsequently rechecks source and destination SHA-256 and writes the digest/byte count into `delivery_integrity` atomically with `done`. If a final file already exists, the transfer stage reconciles it against its staged source using SHA-256; a conflicting final is never overwritten.
- **Filesystem requirement:** the target directory and the `.part` file must be on the same hard-link-capable mounted filesystem. If an NFS server or Windows NFS client rejects hard links, the exporter fails safely instead of risking an overwrite or exposing an incomplete final file. Validate this during the live NFS pilot.
- **Concurrency requirement:** do not run independent exporter processes with different SQLite inventories targeting the *same* hostname/index/bucket destination paths concurrently. Per-indexer SQLite claims serialize workers that share one inventory; the final no-overwrite hard link prevents replacing data but does not make a shared `.part` safe for unrelated writers.
- **Integrity versus durability:** SHA-256 verifies data equality at the time of the check; NFS crash consistency also depends on the server's stable-storage and export settings. This is not an end-to-end guarantee against later corruption or external modification. Back up destination data appropriately and validate a real NFS server and mount interruptions before large-scale use.
- **Performance:** every completed file is read again for integrity checks from both source and destination, resulting in additional local disk, network, and NFS read traffic. This is intentional for correctness and should be included in throughput sizing.

## Large indexer inventories (thousands of index directories)

- With `--index-root /data/splunk-var-lib`, the discovery pass enumerates the immediate child directories as filesystem index identifiers. There is no hard-coded index-count limit. This mode does **not** reconcile physical storage folder names with btool's logical index names: for example `_internaldb` and `_internal` may differ. Verify intended naming before a full migration.
- Initial discovery enumerates each eligible cold bucket and calculates its source size by walking files. On subsequent scans, `discoverWithState` looks up a known `(index, bucket)` identity in the indexed SQLite inventory; if the source path is unchanged, its stored size is reused rather than re-walking the bucket. Relocated/new buckets are sized again. This is a **performance optimization**, not a filesystem snapshot: it assumes unchanged closed buckets retain their size.
- Directory permission and traversal errors now abort the discovery pass with an explicit message, rather than silently treating unreadable indexes as empty. A disappearing bucket can be skipped when it rolls during discovery.
- The exporter still constructs a `[]Job` for the current scan and checks each discovered identity in SQLite. Thousands of index directories are covered by automated discovery tests; deployments with *millions of buckets* or frequent bucket churn still need real filesystem benchmarking and further bounded-memory inventory improvements.
- For first indexer tests, use `--sample --index-root /data/splunk-var-lib --indexes <physical-directory-name> --splunk /opt/splunk/bin/splunk`. Sample mode currently scans and sizes all eligible buckets in the selected index, then performs a full temporary export of its smallest bucket before retaining up to 100 CSV records.
- For live operation across thousands of indexes, consider a larger `discovery_seconds` (e.g. 300 or 900) after measuring cold bucket arrival frequency and how long the initial inventory takes. The interval is configurable, not an automatic performance guarantee. Use a representative pilot before enabling a full migration.

## Splunk raw-event journal formats

- Splunk bucket journals may be `rawdata/journal.zst` (Zstandard), `rawdata/journal.gz` (gzip), or `rawdata/journal.lz4` (LZ4), depending on the Splunk version and `indexes.conf` `journalCompression` setting. A filename check for `journal.gz` alone is invalid for modern indexes.
- Sample selection checks these journal filenames and chooses the smallest eligible bucket with a readable nonempty journal. It logs the selected index, bucket and journal path. The regular migration inventory **does not discard** buckets missing a recognizable journal: such conditions require investigation, not a silently successful export.
- SplunkExport invokes the installed Splunk `cmd exporttool` with the **bucket directory path**. It does not attempt to decompress a journal directly, since journals contain Splunk-specific records and metadata rather than CSV text. Recognition of `.zst` is not proof that the installed `exporttool` successfully exports the bucket: the observed `exit status 12 / no events` remains an open live integration failure requiring a targeted Splunk diagnostic.

## Indexer-cluster replication and migration completeness

**Default: skip `rb_*`**. Within a Splunk indexer cluster, `db_*` represents an originating bucket copy and `rb_*` represents a replicated copy. Exporting both from every peer would duplicate event data. The `include_replicas=false` INI setting / absence of `--include-replicas` is the safe default for a first pass.

**Important: `db_*` is not synonymous with Splunk's current primary searchable copy.** Splunk can elect a replica as searchable primary and may have replicas without a surviving originating `db_*` copy after peer loss or bucket recovery. A `db_*`-only export is **not** proof of complete cluster data coverage. Before accepting an export as complete, inventory unique logical bucket IDs across **all indexer peers**, reconcile origin and replica identities, identify buckets with only surviving `rb_*` copies, and export a single viable copy of each such bucket. No cluster-wide reconciliation service exists in this application yet.

`--include-replicas` is an explicit diagnostic/recovery opt-in. **Do not enable it fleet-wide for the production migration:** current SQLite uniqueness is local to each indexer, and output paths include the hostname, so exports from different peers are not cluster-wide deduplicated. A proper coordinator must canonicalize `db_`/`rb_` names to the same logical bucket ID and record the selected source peer, checksum, and completion status across the cluster. Document original and replicated availability, then use replicas only for missing originating copies.

Changing the flag on an existing SQLite database does not delete or cancel previously queued `rb_*` jobs: the inventory is durable. Before rolling out this protection, stop any ongoing export, inspect existing inventories for queued/running/done replica jobs, and plan safe remediation. Do **not** use `--fresh` casually: it resets local state while retaining delivered artifacts.

## Sample delivery validation (Azure Data Box and other mounted filesystems)

- `sample=true` / `--sample` now exports the smallest eligible journal-bearing bucket into a temporary CSV, keeps **up to 100 events**, and **delivers that sample using the configured filesystem destination and optional gzip**. It publishes a unique artifact under `<destination>/_validation/<hostname>/<index>/`, read-back validates SHA-256 and prints the destination path, byte count and digest. These outputs are isolated from normal migration destination paths and never mark a production bucket as `done`.
- `sample_local_only=true` / `--sample-local-only` implies sample mode and **only creates the local staging CSV**, with no destination transfer. Sample runs never open or mutate the migration SQLite state.
- For `protocol=local`, `destination=/mnt/splunkexport` **can refer to an NFS-mounted path**; the filesystem-copy code and checksum validation are the same, but the **NFS mount/sentinel safety checks are omitted**. If the share is disconnected and the local mountpoint remains writable, the exporter may accidentally write to the local filesystem. For mounted Azure Data Box storage use `protocol=nfs` and create `.splunkexport-nfs-ready` inside the actual writable destination directory after confirming the mount. The `nfs` protocol does not mount the share itself.
- The filesystem delivery path makes **one ordinary data copy** to a resumable `.part` file, verifies SHA-256, then publishes with a **same-filesystem rename (`mv`)** and verifies final SHA-256. No hard links, symlinks, or `chown` operations on the Data Box are required. A `.splunkexport-lock` directory at each destination serializes participating SplunkExport workers. A crash can leave a stale lock requiring operator review. **Portable `os.Rename` is not an atomic no-replace operation**: external writers ignoring that lock may still race and overwrite, so only SplunkExport-managed writers should touch destination paths during export. Completed matching files are reconciled by SHA-256; mismatched files are never silently accepted.
- End-to-end sample mode currently supports `local` and `nfs` destinations. An SSH `sftp`/`scp` destination fails with an explicit unsupported-verification error; production SSH modes remain separately implemented.
- Exporttool still processes the **entire selected bucket** before the 100-row sample is created. Ensure adequate staging space; this is not a bounded-time extraction. Local and delivered sample files are retained to permit inspection.

### Azure Data Box account permissions

If only root can create files on the mounted Data Box share, the exporter process doing delivery needs that access; running as `splunk` does not gain permissions from a locally writable staging directory. The application does not change Data Box ownership, and the server may reject chown. Keep local staging/SQLite on ordinary filesystems and verify read/write capability with the chosen process identity before running. Running the full exporter as root expands privileges and should be limited to a controlled pilot pending a delivery-identity solution.

## Optimized SHA-256 verification for large CSV exports

For an ordinary newly delivered CSV, the transfer reads the source once, calculating a **full SHA-256 while copying** into an NFS `.part` file; then it reads the entire `.part` once and compares the full checksum before a same-filesystem rename. After rename, SplunkExport checks the final file identity, size, and unchanged source metadata (inode, size, modification timestamp) and commits the previously verified SHA-256 into SQLite **without re-hashing either whole file**. The normal logical I/O is approximately one source read, one NFS write, and one NFS verification read. Existing partial transfers additionally read and hash their prefix on both files before resuming. Pre-existing final files after a crash still use **full SHA-256 reconciliation** before marking completion. No first/last-50-MB approximation is used.

**Assumption:** staged CSV content is not modified while copying. Metadata checks detect observed replacement, truncation and ordinary writes; they are not cryptographic proof against an adversarial in-place modification that preserves all file metadata. SplunkExport owns the staged CSV path for the duration of the transfer. Same-share rename preserves the verified file identity but does not replace the need for a real Azure Data Box end-to-end trial. Concurrent external writers ignoring the cooperative transfer lock remain unsupported.

## Transfer verification modes

Set `verification_mode = size` (the default) or `verification_mode = sha256` in `[main]`; the equivalent CLI flag is `--verification-mode=size|sha256`.

- **size (default)**: copies the full staged CSV to `.part` in a single stream, checks the number of bytes written, calls `Sync`, verifies source identity and unchanged metadata, compares the filesystem-reported `.part` byte count, renames within the same destination filesystem, and checks final file identity and size. It does not re-read the destination content or compute a checksum. This verifies **completion by byte count**, not byte-for-byte equality; corruption preserving file length can go undetected. Existing partial files restart from byte zero because their prior contents cannot be trusted without a checksum.
- **sha256**: streams the CSV to `.part` while calculating full SHA-256, hashes the destination once to confirm equality, renames within the share, and stores that digest. Existing partial transfers verify their entire prefix before resuming.
- **crash recovery**: if a final destination exists without a committed completion record, a full source/destination SHA-256 comparison is required regardless of the normal mode. This is a strict reconciliation path, not the normal copy path.

Delivery audits include `verification_mode`, byte count, verification timestamp, and a SHA-256 digest **only when actually calculated** (empty string for size mode). Existing SQLite audit rows are migrated in place and labeled `sha256`; do not reset the database to switch modes. The dashboard shows the mode explicitly. The NFS safety marker and mount checks apply independently of verification mode.

The two modes here cover only mounted `local`/`nfs` filesystem delivery; SSH SFTP/SCP delivery has separate code and does not yet implement this mode distinction. The default size mode should not be represented as cryptographically verified in customer acceptance reports.

## Staging retention settings (backward compatible)

Prefer these descriptive INI settings in `[main]`:

```ini
keep_uncompressed_after_gzip = false
keep_staged_file = false
```

- `keep_uncompressed_after_gzip` determines whether the original, uncompressed staged CSV remains after gzip succeeds. It does nothing when `gzip = false`.
- `keep_staged_file` determines whether the staged transfer artifact remains after successful transfer. For `protocol = nfs` and `false`, the local staged CSV or gzip is deleted **after the job is marked complete**; the Data Box destination and original Splunk bucket are never deleted by this setting. The existing `protocol = local` cleanup behavior is unchanged.

**Legacy aliases remain supported:** INI keys `keep_csv` and `keep_final`, and CLI flags `--keep-csv` and `--keep-final`. The preferred CLI flags are `--keep-uncompressed-after-gzip` and `--keep-staged-file`. Both default to `false`. If an INI contains an old and a new name for the same setting, the **new name takes precedence** irrespective of line ordering. Explicit CLI flags override INI settings; if multiple old/new aliases for the same setting occur on the command line, the **last flag wins**. Existing customer INI files require no changes.

## Command-line migration status

Use `splunkexport status --config /data/splunkexport-state/config.cfg` for a **read-only report** based on the configured SQLite inventory. Status does not discover Splunk buckets, test the Data Box mount, or run transfers. It shows completed/total buckets, delivered output bytes, jobs with errors, and a breakdown of every recorded stage with bucket counts and source-bucket GiB.

New transfers record a start timestamp in `transfer_timings`, and successful delivery records a completion timestamp and output-byte count. The CLI estimates **aggregate completed-transfer throughput over the last hour** as the sum of bytes for completed files in that window divided by elapsed wall time from the earliest included transfer start to the latest included completion. This accounts for overlapping workers without adding their elapsed times together. It is not instantaneous network speed, and can include idle time and export delays around the selected transfers. Historical completions from before this schema change have no start timing; they correctly report `N/A` until newly timed transfers complete. The web dashboard and CLI now both display this same completed-transfer throughput metric, calculated by the shared `collectStatus` function.

## CLI and web metrics parity

`splunkexport status --config <path>` and the HTTP dashboard use the **same `collectStatus` metrics collector**. Do not add independent SQL aggregation or different disk-admission arithmetic to either presentation. It provides export/compression/delivery counts and percentages, CSV and delivered bytes, error count, per-stage bucket counts and source bytes, recent completed-transfer throughput, and staging/destination free-space admission panels. Both views report N/A when there are no timed completed transfers. CLI never starts migration, bucket discovery or NFS mounts; a missing destination shows an unavailable disk panel. The web view additionally retains its paginated, sortable file status table. `status_parity_test.go` compares both renderings against the same database and collector.


## Per-worker observability

Each export, gzip (if enabled), and transfer worker is a Go goroutine with a stable process-local ID such as `export-01` or `transfer-02`. Worker lifecycle logs contain `stage=` and `worker=` and include bucket identity and elapsed time on completion/failure. These IDs are **not OS thread IDs**.

The exporter stores live worker assignments in `worker_activity`, and renews the `worker_runtime` heartbeat every two seconds. Both the CLI `splunkexport status --config ...` and HTTP dashboard display the same per-worker roster from `collectStatus`: configured/running/idle counts for each stage, worker ID, state, current bucket, and elapsed time. When there is no current runtime or the heartbeat is older than ten seconds, previous assignments are shown as **offline**, not running. A newly started worker may briefly appear as `starting`. On clean shutdown rows are removed; after a crash the heartbeat expires. A running transfer may last hours without updating its assignment row because the process-level heartbeat independently establishes liveness.

The configured counts come from the same configuration supplied to the status command; use the same INI file as the running exporter. Only one exporter process should operate on a given SQLite inventory.

### Why workers are idle

The CLI and web worker table include an idle reason from the worker's most recent scheduling attempt: `No jobs pending`, `Waiting for upstream stage`, `Retry backoff until HH:MM:SS`, `Disk too full to start` (based on recent SQLite disk-admission evidence), `Waiting for disk-admissible job`, `Waiting for scheduler` (ready jobs exist, but no specific blocker was proven), or an `Admission error:` such as a missing NFS mount. A worker handling failure backoff reports that explicitly. Reasons are snapshots, updated after scheduling attempts, not claims of continuous per-worker disk probing. The optional `worker_activity.reason` field is migrated in place, and both interfaces use the same persisted value.


## Terminal export failures and failure reporting

`max_exporter_retries = 20` is the default and accepts a nonnegative integer in `[main]` or `--max-exporter-retries` on the command line. The limit applies **only to failures returned by the Splunk exporttool command** (20 retries after the initial unsuccessful execution), using the existing exponential backoff (up to one hour). Disk-admission deferrals do not claim jobs and consume no attempts. Other stage errors (including staging filesystem, gzip, NFS, and transfer errors) follow the usual backoff and do not consume the exporttool retry budget. `exporttool_attempts` is persisted separately from total `attempts` and `no_events_attempts`. A successful stage transition follows the existing pipeline; terminal outcomes cannot be claimed by workers unless rechecked on a restart.

An `exporttool` failure is specifically classified as `no events` when its **combined output contains the literal phrase `no events`, case-insensitively**. Exit code 12 alone is not the classifier, and no `.tsidx` checks are performed. The first occurrence retries once under standard scheduling; the second occurrence for an `rb_*` bucket enters `skipped_nonsearchable_replica`, and the second for a `db_*` bucket enters `skipped_no_events_in_bucket`. All other errors exhaust the general retry limit and enter `failed_needs_review`. Any skipped/failed bucket retains its error text and is **never counted as exported or delivered**. Completed processing does not necessarily mean all buckets were successfully delivered.

`splunkexport status --config /path/to/config.cfg` shows terminal failure-code counts (including zero counts) in the CLI and web stage breakdown. `splunkexport failuredetail --config /path/to/config.cfg` is read-only and prints counts, then a bucket-by-bucket report covering terminal failure codes and retrying errors, including index, bucket, source, attempts, number of no-event occurrences, and raw error detail. Existing SQLite inventories automatically gain the new `no_events_attempts` column; do not run with `--fresh` just to upgrade.


### Retry handling on resume

On **every** ordinary startup, non-no-events failures are always rechecked, regardless of `recheck_failures_on_resume`. Terminal `failed_needs_review` jobs are requeued at the appropriate failed stage with retry counters reset; pending jobs with other error messages have old retry/disk waits cleared so they can be reconsidered. Successful `done` jobs and their delivered files remain unchanged.

The `recheck_failures_on_resume` option controls **only no-events failures**. It defaults to `true`: `skipped_no_events_in_bucket` and `skipped_nonsearchable_replica` are requeued, and pending no-events retry waits are cleared. Set `recheck_failures_on_resume = false` to leave those terminal no-events skips alone and retain the retry schedule for still-pending no-events errors. The option never disables reconsideration of other failure types. Replica buckets remain subject to `include_replicas` independently, so a restart cannot silently enable replicas.

The prior error text remains available until the next successful stage transition. Resumed retries continue to obey the hard 60-second minimum since their last failed attempt. Do not use `--fresh` to resume.

### Retry-only queue drain

The normal claim query remains unchanged: eligible pending jobs are chosen by job ID and future-dated retries are excluded. **Only when a stage has no claimable eligible jobs and no never-attempted pending jobs** does the scheduler look at future-dated retry jobs. It bypasses the time gate and selects these in the existing persisted deadline order (`next_attempt_unix`, then job ID). The retry policy, per-bucket counters, disk admission, worker limits, and short SQLite claim transactions remain in effect. If fresh work appears, ordinary eligibility checks take precedence again. This is stage-local: an untried export does not prevent the transfer pool from draining its own retry-only queue.

### Hard 60-second minimum between retries

All failed jobs, including jobs selected from the retry-only fallback, must be at least **60 seconds past the last failure** before being claimed again. This minimum is independent of, and cannot be bypassed by, the exponential retry deadline. The normal claim order by job ID is retained; once no untried pending jobs remain, the retry-only fallback ignores longer future deadlines but still orders candidates by `next_attempt_unix` then job ID. A job's last failure time is persisted in `jobs.last_failure_unix` and survives exporter restart and retry-counter resets. SQLite schema upgrade conservatively starts a 60-second safety interval for existing jobs with previously recorded failures when the timestamp column is first introduced. Neither disk-admission waits nor worker idle time counts as a failed attempt. No concurrency changes.
