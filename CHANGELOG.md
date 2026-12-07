# Changelog

# 2.3.0 (Unreleased)

- Add dynamic event routing: `database`, `table` and `json_mapping` now accept Logstash field references (e.g. `%{[@metadata][table]}`) so a single output can route events to different Azure Data Explorer destinations. Resolved values may contain letters, digits, spaces, dots, dashes and underscores.
- Dynamic event routing requires explicit `dynamic_event_routing => true` and queued ingestion. With the flag omitted or false, destination field references fail startup before workers, file I/O or recovery; references only in `path` retain static behavior. Combining enabled dynamic routing with streaming ingestion is rejected at startup.
- Preserve static queued deterministic paths and cached ingestion properties, with released event-driven cleanup/close upload submission under the writer mutex and unlocked interval cleanup. Inherited mutable-path reuse, interval races and unbounded shutdown remain; this is not new static hardening or a performance guarantee.
- Allocate an exclusive physical file for each dynamic writer generation, preventing late events from modifying files already handed to upload. Preserve case-distinct destinations on case-insensitive filesystems.
- Preserve foreground queued open/write/flush error propagation. Background flush and shutdown failures are logged; this does not add asynchronous delivery or crash-durability guarantees. Static authentication and streaming ingestion behavior are unchanged.
- Detach closed dynamic writer generations under the writer mutex and submit uploads outside it, including caller-runs backpressure. Dynamic shutdown waits for pending handoffs before stopping the executor; failed handoffs leave files recoverable on disk.
- Remove the unreleased static retirement-directory, fallback-recovery and physical-file deduplication redesign. Static retirement adds no per-file directory creation, rename or removal. Do not automatically attribute the default fallback; use isolated spool/fallback paths for different static outputs and manually attribute retained fallback data before replay.
- Retain static recovery's anchored, regex-escaped `.database.table` suffix match, regular-file guard and scan-root fix. Recovery excludes and prunes all earlier unreleased `.kusto-retired-<16hex>-` directories from traversal, regardless of owner, with a manual-replay warning; their contents are neither deleted nor auto-uploaded. Drain with the writing build/configuration before upgrade where possible, or attribute and replay retained files manually.
- In dynamic mode, unroutable events (missing routing field or a value containing unsupported characters such as a path separator) are sent to Logstash's native Dead Letter Queue when it is enabled, and otherwise dropped with startup and per-batch warnings (rather than mis-ingested into an unintended table). Enable the dead letter queue to capture them.
- In dynamic mode, reject blank names and invalid UTF-8. Fail fast for invalid static literals alongside dynamic routing. The optional mapping may be absent, but malformed or unresolved composite mappings are rejected.
- Normalize equivalent absent optional mappings before writer grouping, cap accounting and filename-budget checks; preserve legacy recovery filenames. Re-arm high-cardinality warnings when cleanup takes the open-file count below the threshold, including when upload handoff fails.
- Reject unresolved references supplied as nonempty event mapping values instead of ingesting them without a mapping; retain no-mapping behavior for missing/null fields and legacy recovery files.
- Dynamic crash recovery is isolated per output: each dynamic temp file is stamped with a stable identifier derived from the output's `ingest_url`/`database`/`table`/`json_mapping`/`path`, and recovery only resends files carrying that identifier, so outputs with a *different* routing configuration sharing a `path` root never pick up each other's leftover files. Outputs identical in all of those settings (e.g. differing only by credentials or pipeline conditionals) share an identifier — give them distinct `recovery_owner_id` values or `path` roots if they must not recover each other's files.
- Enforce the ADX 1–1024 character name limit and a conservative 255-byte encoded basename budget, including the path prefix, owner tag, and 38-byte generation token. Reject dynamic configurations at startup when fully literal routing values and fixed filename overhead alone exceed the budget. Over-budget resolved routes are sent to the DLQ or dropped with a reason. Stricter filesystem limits still propagate storage errors.
- Add `dynamic_routing_open_files_warning_threshold` (default 100, set 0 to disable) to log a warning when dynamic routing holds many temporary files open at once, as an early signal of high routing cardinality.
- Add `dynamic_routing_max_open_files` (default 0 = no cap) as an optional hard limit on concurrently-open dynamic temp files: once reached, events whose route would open another file are sent to the dead letter queue (or dropped with a warning when it is disabled) while the event is still in hand, instead of risking file-descriptor exhaustion (`EMFILE`) deeper in the write path where the original event can no longer be dead-lettered.
- Add dynamic-only `recovery_owner_id` (optional) so two dynamic outputs with otherwise-identical routing configuration (e.g. differing only by credentials or pipeline conditionals) can be given distinct crash-recovery ownership without needing different `path` roots. It does not isolate static outputs; those require isolated spool/fallback paths. Logstash's auto-generated `id` is intentionally not used because it changes between runs and would break recovery.
- Require finite nonnegative integer dynamic open-file limits. Anchor dynamic recovery ownership to the decoded routing suffix; retain invalid files for manual recovery rather than deleting them.
- Validate persisted dynamic routing suffix structure and encoded syntax before recovery or deletion, including empty files; retain malformed and backup files while preserving supported legacy names.
- Add real-file concurrency/recovery and codec-to-SDK tests, plus stronger live E2E fan-out assertions. Unit tests are network-free.
- Check E2E readiness and input consumption before proving idle ingestion while Logstash remains running, followed by post-shutdown reconciliation. Default CI uses multiple tables in one database; cross-database qualification is opt-in.
- Known limitation: routing validates target format, not existence. Upload errors may be retried locally; failures after queued submission require ADX ingestion-failure monitoring. Existing queued durability/retry semantics remain unchanged.
- Upgrade caveat: switching an existing output from static to dynamic routing does not auto-recover legacy static temp files (`.database.table` suffix) still on disk, because dynamic recovery only resends files carrying the output's dynamic owner tag. Drain the pipeline before switching, briefly redeploy the previous static configuration to flush them, or resend them manually.

# 2.2.0

- Add opt-in streaming ingestion while preserving queued ingestion as the default.
- Bound streaming requests by encoded bytes without splitting events, and rely on the Kusto SDK for automatic queued fallback.
- Add atomic durable spooling, restart recovery, stable source identifiers, final-status quarantine, and streaming metrics.
- Add bounded worker backpressure, interruptible transient retry cycles, graceful shutdown draining, and proxy support.
- Secure spool ownership and permissions, reject unsafe paths and symlinks, and support Windows directory-fsync behavior.
- Preserve committed batches and safely handle missing spool files and completed batch-directory cleanup.

# 2.0.3

- Make JSON mapping optional


# 2.0.2

- Bugfix for the scenario where the plugin uses managed identity. Instead of providing the managed identity name as empty in the config,
it can completely be skipped


# 2.0.0

- Use (5.0.2) version of the java sdk, and retrieve it from maven with bundler. Supports logstash 8.6 versions and up
- Upgrade to latest Java SDK fixes [CVE](https://github.com/advisories/GHSA-599f-7c49-w659) and addresses Issue#48

# 1.0.5

- Use (3.1.3) version of the java sdk, and retrieve it from maven with bundler.
- Added support for `proxy_host` `proxy_port` `proxy_protocol` to support proxying ingestion to Kusto

# 1.0.0

- Use stable (2.1.2) version of the java sdk, and retrieve it from maven with bundler.
- Renamed `mapping` to `json_mapping` in order to clarify usage. `mapping` still remains as a deprecated parameter.  

## 0.4.0

- set 'client name for tracing' to identify usage of this plugin on Kusto logs

## 0.3.0

- move to version 1.0.0-BETA-04 of azure-kusto-java sdk
- better support multiple kusto outputs running in parallel

## 0.2.0

- move to version 1.0.0-BETA-01 of azure-kusto-java sdk

## 0.1.7

- fixed app_key (password) bug, include 0.1.7 of the kusto-java-sdk to allow working through a proxy

## 0.1.6

- plugin published to the public. supports ingestion json events into a specific table-database (without dynamic routing currently)


## 0.1.0

- Plugin created with the logstash plugin generator