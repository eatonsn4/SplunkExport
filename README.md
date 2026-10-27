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

Discover configured local index storage roots automatically by default, including applicable index-specific paths; **fail with a clear nonzero exit and diagnostic error if automatic discovery fails**. CLI or INI configuration may explicitly override discovery by supplying paths or selected indexes. Never silently switch to a guessed path after discovery failure.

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

1. Discover and record eligible local buckets.
2. Export each bucket to a staging CSV (without blocking independent completed-file transfers).
3. Perform fast validation; reject incomplete or unusable artifacts.
4. Optionally gzip the validated CSV as a separate worker stage.
5. Enqueue finished CSV or CSV.gz files for remote delivery.
6. Transfer, verify successful remote finalization, update durable state, and release staging space per retention policy.

Provide **separate tuning parameters** for maximum concurrent:
- `exporttool` workers;
- gzip/compression workers;
- remote transfer workers.

Use thread-safe/worker-safe queues and database transactions. Bound outstanding work to avoid unbounded staging-disk growth. Concurrency should be configurable for large migrations as well as smaller environments.

### Staging-disk safety

- Default minimum remaining free staging space: **10 GiB**, configurable via INI or CLI.
- Before any worker begins an operation that significantly consumes staging disk (especially export or compression), check available free space. Do not start when the predicted work would violate the configured floor.
- Account for the **size of the source data being handled multiplied by the relevant pool's configured worker count** when deciding whether that pool may start disk-consuming work; account for concurrent pools and already reserved/in-progress work to prevent overcommit. The precise conservative sizing formula and treatment of compression's temporary input/output copies must be finalized and documented.
- Pause creation/compression of new staged data when the space check fails; resume automatically once space is available. Do not abandon state or spin aggressively while paused.
- **Only remote-transfer workers may continue while below the staging-space safety threshold**, and only if the destination is genuinely remote and successful transfer/finalization **frees local staging space**. Transfers to local filesystems are not exempt.
- If space is already exhausted, report the condition clearly and preserve recoverable state; avoid partial artifact misidentification after restart.

## Validation at migration scale

Validation must be fast enough for hundreds of terabytes. At minimum, check `exporttool` completion status, file existence and plausible nonzero size (subject to valid empty-bucket behavior), basic CSV readability/structure, and, if applicable, gzip integrity. Record actual sizes and useful row counts when inexpensive to obtain. Do not impose a full Splunk re-search for every bucket. Mark artifacts ready to transfer **only after validation succeeds**; failed or partial exports remain retryable, not completed. Clearly document the level of assurance provided by this fast validation versus source-level event-count verification.

## Delivery

Supported destinations for the first release:

- Local directory output.
- Remote **SCP** and **SFTP** servers.

Do not assume FTP or SMB support in the first release. Transfer only finalized uncompressed CSV or finalized gzip output. Queue remote transfer concurrently with subsequent exports. Use safe temporary remote names plus atomic finalization where the protocol/server permits it; persist per-artifact delivery progress in SQLite, detect interrupted/failed transfers, and retry with bounded backoff. Guard against duplicate deliveries across restarts, particularly when a transfer succeeds remotely but the local process exits before the success record is committed. Remote reconciliation, overwrite behavior, and collision handling must be documented before implementation; transport success alone is not an absolute exactly-once guarantee on all servers.

Remote credentials and sensitive fields should be usable through configuration and CLI overrides without logging secrets. SSH-key-based authentication is preferred where available; supported credential sources and host-key verification behavior are open design questions.

## Configuration and execution

All configurable options must be available in **both**:
1. A simple INI-style configuration file.
2. CLI flags which override the corresponding INI values.

Specify effective defaults, examples, and precedence. The initial CLI/INI option surface should cover discovery overrides/index selection, Splunk executable and paths, staging/output roots, destination type and host/port/path, remote authentication, optional gzip, three worker-pool sizes, free-space minimum, logging verbosity, sample mode, fresh/resume mode, and transfer retry controls.

The utility should be CLI-first and suitable for **one-time project runs**. It must be able to continue after the initiating SSH session disconnects (e.g., via a documented `nohup`/systemd-run/systemd or equivalent detached execution mechanism). Produce verbose, actionable logs, including progress, errors, transfer retries, space pauses, and restart recovery; do not log credentials.

### Persistence, resume, and fresh

- Use a pure-Go SQLite driver to track discovered sources, processing status, artifact paths and metadata, validation, compression, transfer attempts, and successful completion.
- **Resume** is the normal mode: reconcile SQLite state with local artifacts and remote delivery status; retry only incomplete or failed work.
- **Fresh** discards/resets the SQLite tracking state and discovers everything anew. **It must not delete already-exported files**, whether local or remote. A fresh run may encounter existing outputs, so specify non-destructive collision/reuse behavior rather than assuming they can be overwritten.
- Support graceful signal handling, explicit cancellation, and crash-safe restart from intermediate stages. Ensure concurrent workers cannot claim the same unit of work at the same time.

## Sample mode

Offer a specific CLI/INI option that creates a **small sample from actual Splunk events**, producing representative CSV output to review with third parties. Sample mode should not be confused with full migration completion. The exact event limit, selection mechanism, output path, and whether sample records should persist in normal state remain to be finalized.

## Acceptance criteria

The first production release must:

- Discover local index buckets automatically or fail visibly, with explicit-path/index overrides.
- Exclude hot/unsafe buckets and never disrupt Splunk.
- Run per indexer and emit CSVs in the hostname/index/bucket layout.
- Optionally gzip before SCP/SFTP delivery.
- Use distinct configurable export, compression, and transfer concurrency controls.
- Enforce staging-disk thresholds and permit only space-releasing remote transfer while space-constrained.
- Validate cheaply, queue continuously, and retry failed work safely.
- Resume after crash, termination, and SSH disconnection without silently duplicating deliveries.
- Support both INI configuration and overriding CLI flags.
- Provide actual-event sample CSV output and detailed operational logs.
- Target and test the latest two major Splunk Enterprise versions.

## Open design decisions

1. **Discovery:** Which sources are authoritative: `indexes.conf`/btool, index storage layout, or both? How should nonstandard volume paths and multiple Splunk instances be handled?
2. **Staging capacity:** Define the conservative per-bucket size estimate/reservation formula, including overlapping export/compression pools and worst-case CSV expansion. Determine behavior for a bucket too large to stage even with all other workers idle.
3. **Output retention:** After confirmed successful remote transfer, delete local staging artifacts immediately, retain for a configurable period, or use another policy? Remote transfers below the free-space threshold require a space-releasing policy.
4. **Authentication:** Choose SSH private key, agent, password, and secure host-key verification options; choose how secrets are protected in INI files and CLI usage.
5. **Transfer reconciliation:** Determine remote overwrite, matching/checksum, atomic rename, and handling of existing identical or conflicting destination files, especially with `--fresh`.
6. **Sample semantics:** Define default record count, selection, location, and interaction with persistent state.
7. **Compatibility:** Pin the concrete two major Splunk versions for release testing and verify `exporttool` CLI/output behavior.
8. **CLI/config:** Agree on exact option names and whether INI can configure one destination or multiple destinations per run.
