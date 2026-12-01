# SplunkExport

> **Implementation documentation:** See [DEVELOPER_GUIDE.md](DEVELOPER_GUIDE.md) for code architecture, file responsibilities, SQLite schema, stage transitions, recovery, operator configuration and test limitations. See [IMPLEMENTATION_STATUS.md](IMPLEMENTATION_STATUS.md) for current development readiness.

SplunkExport is a planned Go CLI utility for high-throughput, resumable export of Splunk Enterprise events to CSV using Splunk's local `exporttool`. It is intended for one-time migrations (including deployments at approximately 400 TB scale) and reusable for future export projects. This README describes **requirements and intended behavior**, not capabilities already implemented.

## Design principles

- Run **independently on each indexer**. Each instance discovers and processes **only local buckets**; no search-head dependency or central coordinator.
- Read buckets directly via Splunk's supported `exporttool` executable; do not perform event searches or stop Splunk.
- Never export from an actively written **hot** bucket. Any non-hot bucket safely readable by `exporttool` may be eligible, including closed warm or cold buckets. Recheck eligibility immediately before export. Do not modify source buckets.
- Optimize for throughput with bounded, separately tuned export, compression, and transfer worker pools and conservative staging-space safeguards.
- Persist progress in **SQLite using a pure-Go driver**, recover from interruption, and prevent unintended duplicate remote deliveries.
- Minimize runtime and build dependencies; support the **latest two major Splunk Enterprise versions** at the time of release, with an explicitly tested compatibility matrix.

## NFS destination (preferred for this migration)

The exporter now accepts `--protocol nfs --destination <mounted-path>` or `protocol = nfs` in the INI configuration. **Mount the NFS export through the operating system first**. On the mounted share, create a regular file named `.splunkexport-nfs-ready` before starting SplunkExport; the exporter will not create or mount the share itself. On Linux it additionally verifies the destination resides on an NFS/NFSv4 filesystem. NFS uses the existing filesystem-copy pipeline, destination disk-space admission, checksum-based resume reconciliation, and read-only dashboard metrics. SCP, SFTP and ordinary local delivery remain available. See [DEVELOPER_GUIDE.md](DEVELOPER_GUIDE.md#nfs-operator-setup-preferred-transfer-mode) for setup and failure precautions.

## Linux and Windows parity

SplunkExport must run **directly on each local Splunk indexer**, whether that indexer uses Linux or Windows, with **identical features and operational behavior**. There is no Windows-only remote-bucket-reader mode or reduced-feature edition.

- Build native binaries for Linux amd64 (`splunkexport`) and Windows amd64 (`splunkexport.exe`) from one Go codebase.
- Share CLI option names, INI keys/defaults and precedence; local bucket discovery and fallback rules; non-hot-bucket safety; CSV layout (hostname/index/bucket); export, compression and SCP/SFTP workers; admission formulas; smaller-job scheduling and periodic space retries; validation; SQLite persistence; fresh/resume semantics; cleanup/retention; sample mode; logging; and the read-only HTTP dashboard.
- Keep platform differences internal: executable discovery (`splunk` vs. `splunk.exe`), default Splunk installation and index paths, drive-letter/UNC path handling, free-disk-space APIs, process/signal handling and detached execution. Use Go OS-specific files/build tags only where necessary.
- Both platforms must run independently in the background after the initiating terminal/SSH session ends. Provide documented Linux launch methods and a supported Windows detached/Task Scheduler or service launch method, without changing application semantics.
- Use identical SQLite schemas and state transitions; any persisted paths must be represented safely for each OS. Avoid Unix-specific shell assumptions in command execution.
- Exercise equivalent unit/integration and crash/restart tests on both OSes. Verify `exporttool` availability and CSV export semantics on each supported Splunk/OS combination rather than assuming parity in the Splunk utility itself.

## Export approach

An example of the intended direct bucket export technique (actual command syntax and output shape must be verified against supported Splunk versions):

```bash
/opt/splunk/bin/splunk cmd exporttool \
  /opt/splunk/var/lib/splunk/your_index/db/db_1564739504_1564732800_2394 \
  /mnt/external_storage/export_bucket1.csv -csv
```

Discover local index storage roots automatically by default. **First try `splunk btool indexes list --debug`** to resolve configured index locations, including custom volumes. If btool fails, **fall back to the default Splunk index storage path** (`$SPLUNK_DB` if resolvable, otherwise the default path under the selected Splunk installation) and inspect it for usable local buckets. If both discovery methods fail, exit nonzero with a clear diagnostic. CLI or INI configuration may override discovery with explicitly selected indexes and/or paths. Report the chosen discovery method and any fallback warning.

Discovery and filtering must avoid duplicate processing when bucket directories are encountered through multiple paths or volumes. An indexer must not attempt to export replicas hosted elsewhere; only its own locally accessible eligible buckets are in scope.

## Output layout

Keep indexer hostname, index, and bucket identity in the relative output path, preserving the source bucket's name:

```text
<destination-root>/
  <indexer-os-hostname>/
    <index-name>/
      <bucket-directory-name>/
        <bucket-directory-name>.csv[.gz]
```

Use the indexer's operating-system hostname as the top-level directory. The naming convention must be stable across restarts and on destination hosts. If identical bucket names or special characters produce ambiguous paths, resolve collisions deterministically and document the rule. CSV is mandatory; gzip is optional and must finish **before** remote transfer.

## Pipeline and performance

A persistent bounded pipeline should support these stages:

1. Discover and record eligible local buckets and their original source sizes for per-pool disk-space admission checks.
2. Export each bucket to a staging CSV (without blocking independent completed-file transfers).
3. Perform fast validation; reject incomplete or unusable artifacts.
4. Optionally gzip the validated CSV as a separate worker stage; by default, delete the original CSV **only after** successful gzip creation and validation.
5. Enqueue finished CSV or CSV.gz files for remote delivery.
6. Transfer and verify remote finalization, persist successful completion, and by default delete the locally transferred artifact.

Provide **separate tuning parameters** for maximum concurrent:
- `exporttool` workers;
- gzip/compression workers;
- remote transfer workers.

Use thread-safe/worker-safe queues and database transactions. Bound outstanding work to avoid unbounded staging-disk growth. Concurrency should be configurable for large migrations as well as smaller environments.

### Per-worker job-start disk-space admission checks

At discovery, record each eligible bucket's original on-disk size. **Each worker pool independently checks space immediately before starting its next job**, using only the files **currently active in that pool plus the candidate job about to start**. Pending files that are not about to start must **not** influence the calculation. A larger bucket elsewhere in the queue must not delay smaller jobs.

For each pool define `L` as **the largest original Splunk bucket size among that pool's currently running jobs and the candidate job**; define `W` as **that pool's maximum configured worker count** (not its current active count). Each stage independently applies:

| Worker pool | Filesystem checked | Minimum available space before starting next job |
| --- | --- | --- |
| Export | Local CSV staging filesystem | **max(export_space_multiplier × L × configured export workers, configured minimum free space)** |
| Compression | Local compression/staging filesystem | **max(L × configured compression workers, configured minimum free space)** |
| SCP/SFTP transfer | Remote destination filesystem, if free space is queryable | **max(L × configured transfer workers, configured minimum free space)** |

All stages use the **original Splunk bucket size**, not intermediate CSV or gzip sizes, for the formula. The export stage uses a configurable **`export_space_multiplier`**, default **2.25**, as a practical sizing heuristic (not a guaranteed bound). It must accept a positive decimal value via INI (`[disk] export_space_multiplier = 2.25`) or the CLI option `--export-space-multiplier 2.25` (CLI wins). Reject zero, negative, NaN, or non-finite values. Track source bucket identity and size through the queues. The default configurable minimum free-space floor is **10 GiB**, configurable via INI and CLI. These checks intentionally approximate usage; they are not a precise disk-space reservation system.

**Example:** Export has a maximum of 3 workers, two active jobs from 10 GB and 12 GB buckets, and a candidate job from a 14 GB bucket. `L = 14 GB`; required local free space is **14 × 2.25 × 3 = 94.5 GB** (or the configured floor if larger). A queued 50 GB bucket does **not** affect this check until that bucket becomes the candidate or is actively running.

- **Only check before starting a job**; no work already running is paused or canceled because free space falls later.
- When a pool fails its admission check, **do not start that candidate and do not pause any running job**. Efficiently scan pending jobs in the **same pool** for a smaller job whose active-plus-candidate threshold fits the currently available free space; if one fits, claim it transactionally in SQLite and start it. The scheduler may skip oversized queued jobs temporarily without changing their original queued status or losing them. Avoid full repeated directory scans; use SQLite's indexed source sizes and queue state to inspect eligible candidates. Track deferred jobs so they are revisited and cannot be starved indefinitely.
- Jobs that do not fit, even when the pool is idle, remain pending rather than failing. Smaller eligible jobs may run first; oversized jobs can remain until the end of the queue. Keep periodically checking available space, including after other work completes. If only oversized jobs remain, wait for the administrator to free space; do not exit or mark those jobs failed. Never pause already running jobs.
- Log each job deferred for insufficient disk space, including its filename, stage, current free space and required threshold. Persist its waiting-for-space status in SQLite for dashboard visibility. Use rate-limited reminder logs during extended waits and log when the job resumes.
- The other worker pools operate independently and do **not** incorporate each other's active files or disk-space formula into their own calculations. This deliberately allows natural self-throttling as local staging fills and space is reclaimed.
- If a larger active job completes, subsequent checks use the updated active set. If a different candidate is selected, compute the threshold for that candidate. Do not use the globally largest discovered bucket as a fixed threshold.
- Remote transfer destination space is checked **if the remote server/protocol exposes reliable free-space data**. If it is not available, clearly log that remote space cannot be checked and continue without this admission check.
- Remote transfers may continue when **local** staging space is low, so they can clear staging space after successful completion and default cleanup. A local destination is not treated as a remote transfer for this exception.
- Persist errors and state for safe retry if any filesystem runs out of space during an already-running job. The application should self-throttle as successful transfers release local disk.

## Validation at migration scale

Validation must be fast enough for hundreds of terabytes. At minimum, check `exporttool` completion status, file existence and plausible nonzero size (subject to valid empty-bucket behavior), basic CSV readability/structure, and, if applicable, gzip integrity. Record actual sizes and useful row counts when inexpensive to obtain. Do not impose a full Splunk re-search for every bucket. Mark artifacts ready to transfer **only after validation succeeds**; failed or partial exports remain retryable, not completed. Clearly document the level of assurance provided by this fast validation versus source-level event-count verification.

## Delivery

Supported destinations for the first release:

- Local directory output.
- Remote **SCP** and **SFTP** servers.

**One destination per execution** (local, SCP, or SFTP). Do not assume FTP or SMB support in the first release. Transfer only finalized uncompressed CSV or finalized gzip output. Queue remote transfer concurrently with subsequent exports. Use safe temporary remote names plus atomic finalization where the protocol/server permits it; persist per-artifact delivery progress in SQLite, detect interrupted/failed transfers, and retry with bounded backoff. Guard against duplicate deliveries across restarts, particularly when a transfer succeeds remotely but the local process exits before the success record is committed. Remote reconciliation, overwrite behavior, and collision handling on **resume** must be documented before implementation; transport success alone is not an absolute exactly-once guarantee on all servers. **Fresh does not perform a special preflight scan to detect already-delivered remote files**; it behaves as if no prior tracking state existed.

Support **SSH password authentication** for SCP/SFTP. Credentials may be specified through INI settings or overriding CLI flags (with warnings about command-line password exposure); never log passwords or include them in HTTP dashboard output. Verify SSH server host keys by default. Other authentication methods are optional unless separately specified.

## Configuration and execution

All configurable options must be available in **both**:
1. A simple INI-style configuration file.
2. CLI flags which override the corresponding INI values.

Specify effective defaults, examples, and precedence. The initial CLI/INI option surface should cover discovery overrides/index selection, Splunk executable and paths, staging/output roots, one destination type and host/port/path, password authentication, optional gzip, three worker-pool sizes, export-space multiplier (default 2.25), free-space minimum, per-stage local-artifact retention, HTTP dashboard enable/port/bind address, logging verbosity, sample mode, fresh/resume mode, and transfer retry controls.

The utility should be CLI-first and suitable for **one-time project runs**. It must be able to continue after the initiating SSH session disconnects (e.g., via a documented `nohup`/systemd-run/systemd or equivalent detached execution mechanism). Produce verbose, actionable logs, including progress, errors, transfer retries, space pauses, and restart recovery; do not log credentials.

### Persistence, resume, and fresh

- Use a pure-Go SQLite driver to track discovered sources, processing status, artifact paths and metadata, validation, compression, transfer attempts, and successful completion.
- **Resume** is the normal mode: reconcile SQLite state with local artifacts and remote delivery status; retry only incomplete or failed work.
- **Fresh** discards/resets the SQLite tracking state and discovers everything anew **as though the program had never run**; it performs **no special existing-remote-file discovery or comparison**. **Fresh must not delete existing exported files** simply to reset state. Any remote name collisions during subsequent normal transfer operations must be handled safely and reported; the engineer running a fresh job is responsible for dealing with old artifacts.
- Support graceful signal handling, explicit cancellation, and crash-safe restart from intermediate stages. Ensure concurrent workers cannot claim the same unit of work at the same time.

## Stage artifact cleanup and retention

Default artifact lifecycle:
1. Successful export produces a CSV. Keep it through fast validation.
2. If gzip is enabled, write and validate the gzip file; **only on successful compression delete the source CSV**.
3. On successful, verified SCP/SFTP transfer, **delete the staged gzip** (if gzip was enabled) **or staged CSV** (if compression was disabled), after durable success tracking.
4. If the destination is local, retain the final CSV/gzip as the delivered result; do not delete the only copy.

Provide CLI and equivalent INI options to **keep local CSV artifacts after compression** and **keep local CSV/gzip artifacts after remote delivery**, overriding the cleanup defaults independently at their respective stages. Never delete incomplete artifacts needed for recoverability without reconciling recorded state.

## Optional read-only HTTP progress dashboard

- **Disabled by default**. Enable through CLI or INI. Default configurable listening **port: 5050**. Bind to **localhost by default**; expose beyond localhost only by an explicit operator setting.
- Serve a small, attractively styled **read-only** HTML dashboard backed by **SQLite**. No user input, forms, file uploads, POST/PUT/DELETE endpoints, control actions, or secrets; dashboard requests must not mutate job state.
- Keep metrics **simple and event-driven**. Update recorded totals when a file completes its stage, not continuously while its worker is running.
- Show three stage progress indicators:
  - **Export:** completed source-bucket bytes divided by total eligible source-bucket bytes recorded at discovery. Also show actual CSV bytes exported as a separate cumulative number. The progress percentage uses **source bucket sizes**, not estimated CSV output sizes.
  - **Compression:** number of successfully compressed files divided by the number of discovered eligible files requiring compression. Show N/A if gzip is disabled.
  - **Remote transfer:** show total **actual bytes delivered** and completed files. For a progress-bar percentage, use completed files divided by the number of discovered eligible files to deliver, **not an estimated output-byte total**; label the bar accordingly. Show N/A if destination is local-only.
- For each stage show **active** and **pending** job counts, with completed and failed counts; display overall status and staging free space. Counts and source-byte totals may change if discovery identifies additional eligible buckets.
- **Disk free and admission requirements, per stage:** Display separate panels for the filesystem where exported CSVs are written, the filesystem where gzip files are written (even if the same underlying filesystem), and the remote destination filesystem when a reliable free-space query is supported. Show the resolved path or destination label, actual currently available free bytes, the current **required free bytes to start the next queued job**, and whether the stage is Ready, Waiting for Space, Active (no pending candidate), or Not Applicable. If two stage paths share a filesystem, indicate that they share the same capacity rather than suggesting independent space pools. If remote free space is unavailable, display **Unknown / unsupported** rather than zero.
- Derive current disk admission requirements from SQLite's persisted per-file **original Splunk bucket sizes**, stage status and next pending candidate, plus the configured pool limits and minimum free-space floor. For each pool, let L be the largest original bucket among **its currently active jobs and next candidate**, then compute export `max(export_space_multiplier × L × export_workers, min_free)`, gzip `max(L × compression_workers, min_free)`, and remote `max(L × transfer_workers, min_free)`. A future queued large bucket that is not the next candidate must not affect the value. When there is no candidate, show **N/A — no start pending** rather than an artificial reservation. Label these as **job-start admission thresholds, not allocated/reserved space**. The exporter should persist enough information (including queue order, active assignments, bucket sizes and paused reasons) that the dashboard reproduces the same worker decisions; do not maintain an independent admission formula in the UI.
- Read current free space from the relevant local filesystem at dashboard refresh (or from a recent timestamped filesystem snapshot), **not** from SQLite job metadata alone. For SCP/SFTP free space, use only a supported remote capability and display the last checked time. Do not make expensive remote queries merely because a browser refreshes; reuse a cached/periodically collected result. If a free-space value is stale, visibly indicate it.
- **Sortable file-status table:** Display one row per discovered bucket/artifact with original bucket filename/ID, index, source bucket size, current pipeline stage, detailed state (**pending, running, waiting for disk, retrying, failed, completed**), resulting CSV/gzip filename where available, last update time, and a brief sanitized failure reason/retry count when applicable. Make column headings sortable ascending/descending (including numeric size, time and status), with deterministic secondary ordering. Default to most recently updated first. Provide server-side pagination for large migrations; never load hundreds of thousands of rows into the browser. Sort/page requests are read-only GET requests and must use fixed allowlisted columns and parameterized SQLite queries. Do not expose credentials, full sensitive paths, or arbitrary SQL.
- Table column sorting is **display-only interaction**, not a command that controls the migration. It does not violate the no-operational-input requirement. No edit, retry, deletion, pause, or resume controls are exposed.
- **Do not** include throughput metrics, throughput history, rate calculations, projected CSV output sizes, or ETAs. No metrics time-series snapshots are required.
- Persist stage completion and counts in SQLite so a refresh/restart retains progress. Refresh the display periodically using safe read-only requests.
- Use appropriate HTTP response security headers, avoid third-party scripts/assets, HTML-escape names/paths, and keep the dashboard separate from credentials and control operations.

## Sample mode

Offer a CLI/INI **sample mode** that quickly exports **up to 100 actual events** from the first eligible discovered local bucket (or an explicitly selected index/bucket when configured) to a representative CSV. The **100-event cap is fixed**, not tunable. This is a quick preview, not a full export; it must not advance or corrupt the normal migration completion state. Print the sample output path.

## Acceptance criteria

The first production release must:

- Discover local index buckets automatically or fail visibly, with explicit-path/index overrides.
- Exclude hot/unsafe buckets and never disrupt Splunk.
- Run per indexer and emit CSVs in the hostname/index/bucket layout.
- Optionally gzip before SCP/SFTP delivery.
- Use distinct configurable export, compression, and transfer concurrency controls.
- Enforce independent per-pool start checks using **L = largest original bucket among active jobs in that pool plus the candidate job**, not the largest discovered bucket: configurable export_space_multiplier×L×export-workers locally (default 2.25), L×compression-workers locally, and L×transfer-workers remotely when space querying is supported; apply the 10 GiB default floor, scan for smaller eligible queued jobs when a candidate fails, periodically recheck if none fit, and never pause running jobs.
- Validate cheaply, queue continuously, and retry failed work safely.
- Resume after crash, termination, and SSH disconnection without silently duplicating deliveries.
- Support both INI configuration and overriding CLI flags, including stage-retention and optional read-only HTTP dashboard settings.
- Provide actual-event sample CSV output and detailed operational logs.
- Target and test the latest two major Splunk Enterprise versions on both Linux and Windows indexers, with feature parity across both binaries.

## Remaining design details

- Verify the current two latest major Splunk Enterprise releases and the actual `exporttool` CLI semantics/CSV output with test fixtures.
- Define the default Splunk index path resolution and diagnostics when btool fails.
- Specify safe remote name-conflict and retry behavior without special remote prechecks in fresh mode.
- Finalize CLI/INI setting names, host-key policy, password handling, and dashboard binding defaults.
- Document behavior when staged output expands beyond the space allowance, a filesystem fills during a running job, or an existing remote file conflicts with the next transfer. Identify which SCP/SFTP servers provide a trustworthy remote free-space query.


## Terminal export failures and failure reporting

`max_exporter_retries = 20` is the default and accepts a nonnegative integer in `[main]` or `--max-exporter-retries` on the command line. The limit applies **only to failures returned by the Splunk exporttool command** (20 retries after the initial unsuccessful execution), using the existing exponential backoff (up to one hour). Disk-admission deferrals do not claim jobs and consume no attempts. Other stage errors (including staging filesystem, gzip, NFS, and transfer errors) follow the usual backoff and do not consume the exporttool retry budget. `exporttool_attempts` is persisted separately from total `attempts` and `no_events_attempts`. A successful stage transition follows the existing pipeline; terminal outcomes cannot be claimed by workers unless rechecked on a restart.

An `exporttool` failure is specifically classified as `no events` when its **combined output contains the literal phrase `no events`, case-insensitively**. Exit code 12 alone is not the classifier, and no `.tsidx` checks are performed. The first occurrence retries once under standard scheduling; the second occurrence for an `rb_*` bucket enters `skipped_nonsearchable_replica`, and the second for a `db_*` bucket enters `skipped_no_events_in_bucket`. All other errors exhaust the general retry limit and enter `failed_needs_review`. Any skipped/failed bucket retains its error text and is **never counted as exported or delivered**. Completed processing does not necessarily mean all buckets were successfully delivered.

`splunkexport status --config /path/to/config.cfg` shows terminal failure-code counts (including zero counts) in the CLI and web stage breakdown. `splunkexport failuredetail --config /path/to/config.cfg` is read-only and prints counts, then a bucket-by-bucket report covering terminal failure codes and retrying errors, including index, bucket, source, attempts, number of no-event occurrences, and raw error detail. Existing SQLite inventories automatically gain the new `no_events_attempts` column; do not run with `--fresh` just to upgrade.


### Retry failed buckets on resume (default)

`recheck_failures_on_resume = true` is the default; override it with `--recheck-failures-on-resume=false` or in `[main]`. During a normal startup, terminal `failed_needs_review`, `skipped_nonsearchable_replica`, and `skipped_no_events_in_bucket` jobs are requeued and their per-run retry counters reset. Their last error remains visible until a successful stage transition clears it. Jobs with pending error/retry schedules become immediately eligible on restart (the prior wait deadline is removed). Jobs already in `done` are NEVER reset; `--fresh` is not used. Existing staged CSV references are preserved for failures originating after export. Replica buckets are rechecked only when `include_replicas = true`, so resume cannot silently override the replica-safety setting. The normal discovery scan still runs after the recheck. If `recheck_failures_on_resume = false`, terminal jobs remain terminal and existing retry deadlines remain effective. An interrupted running-stage job is still reset by normal crash recovery.
