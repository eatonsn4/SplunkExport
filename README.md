# SplunkExport

SplunkExport is a planned Go CLI utility for high-throughput, resumable export of Splunk Enterprise events to CSV using Splunk's local `exporttool`. It is intended for one-time migrations (including deployments at approximately 400 TB scale) and reusable for future export projects. This README describes **requirements and intended behavior**, not capabilities already implemented.

## Design principles

- Run **independently on each indexer**. Each instance discovers and processes **only local buckets**; no search-head dependency or central coordinator.
- Read buckets directly via Splunk's supported `exporttool` executable; do not perform event searches or stop Splunk.
- Never export from an actively written **hot** bucket. Any non-hot bucket safely readable by `exporttool` may be eligible, including closed warm or cold buckets. Recheck eligibility immediately before export. Do not modify source buckets.
- Optimize for throughput with bounded, separately tuned export, compression, and transfer worker pools and conservative staging-space safeguards.
- Persist progress in **SQLite using a pure-Go driver**, recover from interruption, and prevent unintended duplicate remote deliveries.
- Minimize runtime and build dependencies; support the **latest two major Splunk Enterprise versions** at the time of release, with an explicitly tested compatibility matrix.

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

1. Discover and record eligible local buckets and their source sizes; retain the largest discovered bucket size for export disk-space admission checks.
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

During discovery, record the disk size of every eligible local Splunk bucket and determine **L = the largest discovered original Splunk bucket size**. Use that **same L for every new job** in all worker pools, irrespective of which bucket or CSV that individual worker handles. Use the *configured maximum worker count* for the relevant pool, not the current number of busy workers.

Before **each worker starts a new job**, apply the corresponding stage check:

| Pool | Required free space to admit the next job |
| --- | --- |
| Export (local staging filesystem) | **max(3 × L × configured export workers, minimum free space)** |
| Compression (local staging filesystem) | **max(L × configured compression workers, minimum free space)** |
| Remote SCP/SFTP transfer (remote destination filesystem, when obtainable) | **max(L × configured transfer workers, minimum free space)** |

- The minimum free-space floor defaults to **10 GiB**, configurable in INI or CLI, and applies to each check.
- The **compression check must not use the actual CSV size**; use original maximum Splunk bucket size **L**. Do not estimate CSV output sizes or gzip output sizes for these admission checks.
- The transfer-stage check concerns **free space at the remote destination** (not local staging space) and should be performed **when the transport/server makes that information available**. If reliable remote free-space information is unavailable, log this once / clearly and continue transfers without a remote-space admission check; do not pretend a successful check took place. Remote protocols may differ in whether remote free space can be queried.
- If a stage's free-space check fails, **do not start another job in that pool**. Periodically retry the check and resume automatically once adequate free space is available. Do not busy-wait.
- Admission checks only control **starting** new work. Do **not** interrupt an already-running export, gzip operation, or transfer when space subsequently decreases.
- Remote transfer workers may continue while **local staging** disk space is low if successful transfer frees space under the configured cleanup policy; they remain subject to a remote destination space check when obtainable. For local destinations, apply applicable local disk-space safeguards and do not assume remote-space exemptions.
- Record and report any filesystem-full errors from active jobs, preserving durable recovery state. These checks are conservative heuristics, not a guarantee against disk exhaustion, particularly with multiple simultaneous stages.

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

Specify effective defaults, examples, and precedence. The initial CLI/INI option surface should cover discovery overrides/index selection, Splunk executable and paths, staging/output roots, one destination type and host/port/path, password authentication, optional gzip, three worker-pool sizes, free-space minimum, per-stage local-artifact retention, HTTP dashboard enable/port/bind address, logging verbosity, sample mode, fresh/resume mode, and transfer retry controls.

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
- Enforce per-job-start checks based on the largest discovered original bucket: 3×L×export-workers locally, L×compression-workers locally, and L×transfer-workers at the remote destination when free-space querying is supported; apply the configurable 10 GiB default floor, retry failed admission checks periodically, and never pause running jobs.
- Validate cheaply, queue continuously, and retry failed work safely.
- Resume after crash, termination, and SSH disconnection without silently duplicating deliveries.
- Support both INI configuration and overriding CLI flags, including stage-retention and optional read-only HTTP dashboard settings.
- Provide actual-event sample CSV output and detailed operational logs.
- Target and test the latest two major Splunk Enterprise versions.

## Remaining design details

- Verify the current two latest major Splunk Enterprise releases and the actual `exporttool` CLI semantics/CSV output with test fixtures.
- Define the default Splunk index path resolution and diagnostics when btool fails.
- Specify safe remote name-conflict and retry behavior without special remote prechecks in fresh mode.
- Finalize CLI/INI setting names, host-key policy, password handling, and dashboard binding defaults.
- Document behavior when staged output expands beyond the space allowance, a filesystem fills during a running job, or an existing remote file conflicts with the next transfer. Identify which SCP/SFTP servers provide a trustworthy remote free-space query.
