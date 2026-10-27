# Initial implementation status

This is **an incomplete development prototype**, not a production 400 TB migration program.

Present:
- INI and CLI configuration with an export-space multiplier defaulting to 2.25.
- Basic index discovery with btool-first fallback and bucket-size enumeration.
- Original-bucket size disk-admission helper and unit test.
- SQLite job state storage.
- A single-process proof-of-concept export runner.
- A basic read-only localhost dashboard.
- CSV gzip and local atomic-copy helpers (not wired to a full pipeline).

Not yet implemented / not verified:
- Full concurrent, independently sized worker pools and fit-aware scheduling.
- SCP and SFTP implementations and remote disk checks.
- Production crash recovery, validation, and reconciliation.
- Fully-featured sortable/paginated dashboard.
- Correct sample export semantics.
- Verified btool parsing and exporttool command compatibility on Linux/Windows Splunk versions.
- End-to-end tests or compilation in a dependency-capable Go environment.

**Do not deploy this branch to production.** This branch is intentionally proposed as a draft pull request for continued implementation and review.
