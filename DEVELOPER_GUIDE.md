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
3. Discover closed bucket directories. **Only `colddb` is scanned by default**; `--include-warm` or `include_warm=true` additionally scans `db`. Active hot buckets are not selected.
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

`stage` holds intermediate CSV and gzip data. With a local destination, completed files remain in the destination tree. With a remote destination, staged final artifacts may be removed after a successful recorded transfer, depending on retention configuration. Gzip output is CRC-validated. File conflicts are not automatically overwritten; SHA-256 checks help reconcile matching prior deliveries. SCP reconciliation requires the remote host to provide `sha256sum` or `shasum`.

## Configuration quick reference

| Setting | Default | Notes |
| --- | --- | --- |
| `include_warm` / `--include-warm` | `false` | Cold-only by default; no active hot bucket exports |
| `discovery_seconds` | `60` | Periodic new-bucket discovery; zero is one-shot |
| `export_workers`, `gzip_workers`, `transfer_workers` | `2` each | Independent pools |
| `export_space_multiplier` | `2.25` | Staging capacity allowance |
| `min_free_gb` | `10` | Disk admission floor |
| `retry_seconds` | `30` | Scheduler sleep/check interval; failed jobs also have persisted exponential delay |
| `protocol` | `local` | `local`, `sftp`, or legacy `scp` |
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
