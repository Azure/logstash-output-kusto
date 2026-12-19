# Logstash Output Plugin for Azure Data Explorer (Kusto)

![build](https://github.com/Azure/logstash-output-kusto/workflows/build/badge.svg)
![build](https://github.com/Azure/logstash-output-kusto/workflows/build/badge.svg?branch=master)
[![Gem](https://img.shields.io/gem/v/logstash-output-kusto.svg)](https://rubygems.org/gems/logstash-output-kusto)
[![Gem](https://img.shields.io/gem/dt/logstash-output-kusto.svg)](https://rubygems.org/gems/logstash-output-kusto)

This is a plugin for [Logstash](https://github.com/elastic/logstash).

It is fully free and open source. The license is Apache 2.0.

This Azure Data Explorer (ADX) Logstash plugin enables you to process events from Logstash into an **Azure Data Explorer** database for later analysis. 

This connector forwards data to
[Azure Data Explorer](https://docs.microsoft.com/en-us/azure/data-explorer),
[Azure Synapse Data Explorer](https://docs.microsoft.com/en-us/azure/synapse-analytics/data-explorer/data-explorer-overview) and
[Real time analytics in Fabric](https://learn.microsoft.com/en-us/fabric/real-time-analytics/overview)

## Requirements

- Logstash version 8.7+. [Installation instructions](https://www.elastic.co/guide/en/logstash/current/installing-logstash.html) 
- Azure Data Explorer cluster with a database. Read [Create a cluster and database](https://docs.microsoft.com/en-us/azure/data-explorer/create-cluster-database-portal) for more information.
- AAD Application credentials with permission to ingest data into Azure Data Explorer. Read [Creating an AAD Application](https://docs.microsoft.com/en-us/azure/kusto/management/access-control/how-to-provision-aad-app) for more information.

## Installation

To make the Azure Data Explorer plugin available in your Logstash environment, run the following command:
```sh
bin/logstash-plugin install logstash-output-kusto
```

## Configuration

Perform configuration before sending events from Logstash to Azure Data Explorer. The following example shows the minimum you need to provide. It should be enough for most use-cases:

```ruby
output {
	kusto {
            path => "/tmp/kusto/%{+YYYY-MM-dd-HH-mm}.txt"
            ingest_url => "https://ingest-<cluster-name>.kusto.windows.net/"
            app_id => "<application id>"
            app_key => "<application key/secret>"
            app_tenant => "<tenant id>"
            database => "<database name>"
            table => "<target table>"
            json_mapping => "<mapping name>"
            proxy_host => "<proxy host>"
            proxy_port => <proxy port>
            proxy_protocol => <"http"|"https">              
	}
}
```
More information about configuring Logstash can be found in the [logstash configuration guide](https://www.elastic.co/guide/en/logstash/current/configuration.html)

### Static queued compatibility (unreleased)

Dynamic routing selects instance-specific receive/file/lifecycle methods at
registration. Static outputs retain the released hot-path bodies without
per-event routing-mode checks; startup validation and recovery safeguards remain.
Static queued outputs retain deterministic paths, cached ingestion properties,
and the released locking behavior: event-driven cleanup and close submit uploads
under the writer mutex; interval cleanup remains outside that mutex. Static files
are not moved into retirement directories, and there is no per-retired-file
directory creation, rename or removal. Inherited mutable-path reuse, interval
races and potentially unbounded shutdown remain; this is a compatibility
contract, **not new hardening or a performance guarantee**. Shared streaming
behavior is unchanged.

Static startup recovery retains an anchored, regex-escaped `.database.table`
suffix match, a regular-file guard and correct scan-root handling. It does not
add physical-file deduplication or fallback ownership recovery. There is no
automatic attribution of the default fallback: establish its original
destination before manual replay. **`recovery_owner_id` is dynamic-only**; use
isolated spool and fallback paths for different static outputs.

**Unreleased-layout migration:** drain with the writing build/configuration before
upgrading or changing routing modes where possible. Recovery excludes and prunes
from traversal all directories whose names start with `.kusto-retired-<16hex>-`
from earlier unreleased builds, regardless of owner, and warns that manual replay
is required. These directories and their contents are not deleted or automatically
uploaded; attribute retained normal and fallback files before replay.

### Streaming ingestion

Queued ingestion remains the default and is recommended for high-throughput workloads. For lower ingestion latency, enable streaming mode:

```ruby
output {
  kusto {
    ingestion_mode => "streaming"
    streaming_max_request_bytes => 1048576
    streaming_temp_directory => "/var/lib/logstash/kusto-streaming"
    ingest_url => "https://ingest-<cluster-name>.kusto.windows.net/"
    app_id => "<application id>"
    app_key => "<application key/secret>"
    app_tenant => "<tenant id>"
    database => "<database name>"
    table => "<target table>"
    json_mapping => "<mapping name>"
  }
}
```

Streaming ingestion must be enabled on the target Kusto table. The connector groups encoded events into requests of at most 1 MiB by default, measured in bytes. It never splits one event: an event above the configured target is sent intact, and the Kusto client decides whether to stream it or fall back to queued ingestion.

Before acknowledging a Logstash batch, the connector writes all requests into an atomic local spool batch. Accepted requests are removed, transient failures apply backpressure and retry with interruptible exponential delays, and final non-success statuses are quarantined for investigation without replaying the entire request.

Streaming delivery is **at least once**. A process or host failure after Kusto accepts a request but before the local spool file is removed can cause that request to be recovered and ingested again. The stable source identifier is used for request tracking; it does not provide Kusto-side row deduplication.

The SDK's `Queued` result means the request was transferred to queued ingestion, not that ingestion into the table has completed. Continue monitoring Kusto ingestion failures for later mapping, schema, encoding-policy, or row-size failures.

The default spool is a destination-specific directory under Logstash `path.data`. Streaming mode defaults to private `0700` directories and `0600` files, rejects symlinked or untrusted recovery files, and allows only one active plugin instance per spool. When setting a custom directory, place it on persistent local storage with trusted parent directories. Group- or world-writable `dir_mode` and `file_mode` values are rejected.

### Available Configuration Keys

| Parameter Name | Description | Notes |
| --- | --- | --- |
| **path** | A new event-time bucket selects a writer. Flushing writes buffered bytes; eligible cleanup or shutdown closes the file for submission. | Required for queued ingestion |
| **ingest_url** | The Kusto endpoint for ingestion-related communication. See it on the Azure Portal.| Required|
| **app_id, app_key, app_tenant**| Credentials required to connect to the ADX service. Be sure to use an application with 'ingest' privileges. | Optional|
| **managed_identity**| Managed Identity to authenticate. For user-based managed ID, use the Client ID GUID. For system-based, use the value `system`. The ID needs to have 'ingest' privileges on the cluster. | Optional|
| **database**| Database name to place events. Supports Logstash field references (e.g. `%{[@metadata][database]}`) for dynamic routing. | Required |
| **table** | Target table name to place events. Supports Logstash field references (e.g. `%{[@metadata][table]}`) for dynamic routing. | Required |
| **json_mapping** | The **name** of a JSON ingestion mapping already defined on the target table (a mapping reference/name, not the mapping JSON itself). When omitted, columns are resolved by attribute names in the event JSON. Supports Logstash field references for dynamic routing. | Optional |
| **dynamic_event_routing** | Explicitly enables dynamic queued routing. Required when `database`, `table` or the effective mapping contains a `%{...}` field reference; otherwise startup fails. Can also be enabled with literal destinations. Defaults to false; references in `path` alone remain supported in static mode. | Required for dynamic routing |
| **dynamic_routing_open_files_warning_threshold** | In dynamic mode, logs a warning when this many temporary files are held open at once, as an early signal of high routing cardinality. Emitted once until the count drops back below the threshold. Defaults to 100; set to 0 to disable. | Optional |
| **dynamic_routing_max_open_files** | In dynamic mode, an optional hard cap on the number of temporary files held open at once. When the cap is reached, events whose route would open another file are sent to the dead letter queue (or dropped, with a warning, when it is disabled) instead of risking file-descriptor exhaustion (`EMFILE`). Defaults to 0 (no cap). **Recommended production hardening:** set this below the process descriptor limit (`ulimit -n`) and enable the dead letter queue so capped events are captured. | Optional |
| **recovery_owner_id** | Dynamic-only stable discriminator for recovery files. Dynamic outputs identical in `ingest_url`/`path`/`database`/`table`/`json_mapping` otherwise share that recovery owner. Use distinct values for independent dynamic outputs; owner tags are not locks. Keep the value stable across restarts. This does not isolate static outputs: use separate static spool and fallback paths. Logstash's auto-generated `id` is not used because it can change between runs. | Optional |
| **recovery** | If set to true (default), plugin will attempt to resend pre-existing temp files upon startup. With streaming, disabling recovery can leave committed spool files unprocessed after restart. | |
| **delete_temp_files** | Determines if temp files will be deleted after a successful upload (true is default; set false for debug purposes only)| |
| **flush_interval** | Queued-mode flush cadence in seconds. Default is 2; 0 flushes after each file's grouped writes within a received batch. Increasing it reduces flush frequency, but buffered writes may be lost on abrupt failure. Flushing does not initiate upload or guarantee power-loss durability. | |
| **upload_concurrent_count** | Maximum background upload workers per queued output. This does not include submitting threads that run uploads inline. | Defaults to 3 |
| **upload_queue_size** | Waiting uploads per output, not open files. When all workers and a positive-sized queue are full, the submitting thread runs the upload inline. On the JRuby executor, `0` selects an unbounded queue, so it does not provide queue-full backpressure. | Defaults to 30 |
| **dir_mode** | Directory permissions. Streaming defaults to `0700` and rejects group- or world-writable values. | |
| **file_mode** | Temporary-file permissions. Streaming defaults to `0600` and rejects group- or world-writable values. | |
| **proxy_host** | The proxy hostname for redirecting traffic to Kusto.| |
| **proxy_port** | The proxy port for the proxy. Defaults to 80.| |
| **proxy_protocol** | The proxy server protocol , is one of http or https.| |
| **ingestion_mode** | `queued` for throughput-oriented ingestion or `streaming` for low-latency ingestion with automatic queued fallback. | Defaults to `queued` |
| **streaming_max_request_bytes** | Target maximum encoded bytes per streaming request. A single event is never split. | Defaults to 1048576 |
| **streaming_max_retry_attempts** | Transient retries before an interruptible cooldown cycle. During an outage, workers remain bounded and backpressure the Logstash pipeline instead of creating an unbounded retry queue. | Defaults to 2 |
| **streaming_retry_backoff_seconds** | Initial delay for connector retries; later retries use exponential backoff. | Defaults to 1 |
| **streaming_concurrent_requests** | Maximum streaming upload worker count. | Defaults to 4 |
| **streaming_temp_directory** | Durable local spool for streaming requests and restart recovery. Only one active output may use a directory. | Defaults below Logstash `path.data/plugins/logstash-output-kusto` |

> Note : LS_JAVA_OPTS can be used to set proxy parameters as well (using export or SET options)

```bash
export  LS_JAVA_OPTS="-Dhttp.proxyHost=1.2.34 -Dhttp.proxyPort=8989 -Dhttps.proxyHost=1.2.3.4 -Dhttps.proxyPort=8989"
```

### Dynamic event routing

Dynamic routing requires `dynamic_event_routing => true` and is supported only
with `ingestion_mode => "queued"` (the default). Combining it with streaming
ingestion is rejected at startup; streaming destinations must be static.

You can route each event to a different database, table and/or JSON mapping by
using Logstash field references in the `database`, `table` or `json_mapping`
settings. This lets a single output block send events to multiple Azure Data
Explorer tables based on event content.

```ruby
filter {
	mutate { add_field => { "[@metadata][table]" => "%{[app]}_%{[event_type]}" } }
}

output {
	kusto {
            dynamic_event_routing => true
            path         => "/tmp/kusto/%{+YYYY-MM-dd-HH-mm}.txt"
            ingest_url   => "https://ingest-<cluster-name>.kusto.windows.net/"
            app_id       => "<application id>"
            app_key      => "<application key/secret>"
            app_tenant   => "<tenant id>"
            database     => "<database name>"
            table        => "%{[@metadata][table]}"   # dynamic routing
            json_mapping => "<mapping name>"
	}
}
```

Notes and caveats:

- Dynamic routing is opt-in only. If the flag is omitted or false, a `%{...}`
  reference in `database`, `table` or the effective mapping fails startup with
  a message requiring `dynamic_event_routing => true` or a literal value. This
  check happens before workers, spool files or recovery are started. References
  in `path` alone do not require the flag and retain static file rotation.
- The effective mapping is `json_mapping`, falling back to deprecated `mapping`
  when `json_mapping` is nil or empty. An unused `mapping` value does not affect
  the opt-in check.
- Resolved `database`, `table` and `json_mapping` values may contain letters,
  digits, spaces, dots, dashes and underscores — the common Azure Data Explorer
  entity-naming characters (e.g. `Security.Events`, `App Logs`). The value is
  reversibly encoded into the temp file name, preserving case, dots and spaces.
  Whitespace-only names and invalid UTF-8 are rejected. Uppercase ASCII letters
  are encoded too, so case-distinct tables remain distinct on Windows.
  Values containing other characters (for example a path separator `/`) are
  treated as unroutable. **By design, dynamic mode is stricter than legacy static
  mode:** in pure legacy static mode (no dynamic routing active) a
  `database`/`table`/`json_mapping` literal is passed through to Azure Data
  Explorer as-is, whereas once dynamic routing is active a per-event resolved
  value is validated against this character/length format *before* upload and
  treated as unroutable if it does not match. Note that a static literal used
  *alongside* dynamic routing (including when forced with
  `dynamic_event_routing => true`) is also validated against this format, but at
  startup — the plugin fails fast rather than treating it as unroutable.
- **Length / filename budget.** Azure Data Explorer entity names may be up to
  1024 characters, but in dynamic mode the resolved `database`, `table` and
  `json_mapping` are encoded together into a single temp **file name**. The
  plugin enforces a conservative 255-byte basename budget, including the path
  prefix, owner tag, separators, and a 38-byte generation token. Uppercase ASCII
  costs three encoded bytes; non-ASCII characters can cost more (`é` → 6 bytes).
  The remaining budget is shared by all three encoded values, not 255 bytes per
  field. Registration fails if fully literal routing values plus mandatory
  filename overhead already exceed this budget. This is only a lower-bound
  check: templates and the resolved path are still checked per event.
  Over-budget events go to the DLQ or are dropped with a specific reason.
  Filesystems with stricter component/full-path limits can still raise storage
  errors; those errors are propagated rather than silently dropping the batch.
- **Dynamic file lifetime.** Each active route/time-window writer uses an exclusively
  created, unique physical file. Once closed for upload, its path is never reused
  by a later writer. This prevents a late event from appending to a file already
  being uploaded, including during cap-driven cleanup or restart recovery.
  This guarantee is dynamic-only: static queued paths remain deterministic and
  may be reused while an earlier upload is in flight. Streaming spooling is
  unchanged.
- Events that cannot be routed — because the referenced field is missing or the
  resolved value is invalid — are **not** ingested into an unintended table.
  When Logstash's
  [Dead Letter Queue](https://www.elastic.co/guide/en/logstash/current/dead-letter-queues.html)
  is enabled in `logstash.yml`, such events are sent there (where they can be
  inspected and replayed via the `dead_letter_queue` input). When the DLQ is
  **disabled, unroutable events are dropped**, which avoids an unbounded local
  file. The drop is never silent: the plugin logs a warning at startup and a
  per-batch count of dropped events. **For production, enable the dead letter
  queue** so unroutable events are captured.
- A persistent per-batch "could not be routed" warning usually means an upstream
  filter is not setting the routing field — fix the pipeline producing the events.
- If a static `database`/`table` is combined with dynamic routing, it is
  validated at startup and the plugin fails fast on an empty or invalid value.
- The `json_mapping` reference is optional: an empty value or a missing field in
  an exact single reference (for example `%{[@metadata][mapping]}`) routes using
  `database`/`table` and maps columns by attribute name. An unresolved composite
  such as `prefix_%{missing}`, a blank name, or invalid encoding is unroutable.
  For an exact single-reference template, missing, null and empty mapping fields
  share the same writer, open-file cap slot and filename budget for the same
  resolved path, database and table. Nonempty event values containing unresolved
  references (including a value identical to the configured template) are
  unroutable, not treated as absent. Older spool files with an exact unresolved
  mapping suffix retain their legacy no-mapping interpretation during recovery.
  A missing mapping alone does not make an event unroutable; other routing checks
  still apply. If a mapping is required for a table, make sure the field is always
  set upstream.
- Crash recovery scans the temp-file root for leftover files to resend on
  startup. Each dynamic temp file is stamped with a stable identifier derived
  from this output's `ingest_url`, `database`, `table`, `json_mapping` and
  `path`, and recovery only resends files carrying **this** output's identifier.
  This keeps outputs with **different** routing configuration from picking up
  each other's leftover files even when they share the same `path` root. Two
  outputs that are identical in all of those settings (for example differing only
  by credentials, or selected by different upstream pipeline conditionals) share
  the same identifier; set a distinct `recovery_owner_id` on each (or give them
  distinct `path` roots) if they must not recover each other's files. (Changing
  any of those settings also changes the identifier, so temp files written under
  a previous configuration are not auto-recovered; reprocess them with the old
  configuration or resend manually.)
- Use only one active instance per recovery owner, and keep the spool root on
  trusted local storage. Owner tags isolate configuration; they are not process
  locks. Invalid owned files are logged and left untouched for manual recovery,
  not uploaded or deleted. Symlinked dynamic recovery files are not uploaded.
  Both older owner-stamped dynamic filenames and new generations can be recovered.
  Persisted routing suffixes must contain all three segments, including the final
  separator for an empty mapping. Literal ASCII letters/digits, `_`, `-` and
  complete `%HH` escapes are supported; legacy uppercase and exact unresolved
  mapping references remain compatible. Missing separators, raw dots (such as an
  appended `.bak`), extra segments and malformed escapes are retained for manual
  recovery, not submitted. Legitimate dots in destination names are encoded.
- **Upgrade caveat (static → dynamic).** Dynamic recovery only resends temp files
  carrying this output's dynamic owner tag; legacy static temp files use a
  `.database.table` suffix instead. If you switch an existing output from static
  to dynamic routing while static temp files are still on disk (for example a
  deploy during a backlog), those leftover static files are **not** auto-recovered
  by the now-dynamic output. Drain the pipeline before switching, or briefly
  redeploy the previous static configuration to flush them, or resend them
  manually.
- **Rollback (dynamic → static).** `dynamic_event_routing` is a Logstash output
  setting, not an ADX cluster switch. Stop input and drain the dynamic spool
  with the configuration that wrote it. Restore the known-good static outputs
  (literal database, table and effective mapping), then reload or restart the
  Logstash pipeline. Static recovery does not replay dynamic generations. If an
  outage prevents draining, preserve the isolated spool for later recovery with
  its original dynamic configuration; do not delete the backlog.
- **Routing only validates the *format* of the target, not its *existence*.** A
  syntactically valid but non-existent (e.g. mistyped) `database`/`table`/`json_mapping`
  passes local validation. Check that the destination exists and the output's
  identity has the required permissions. Successful queued submission is not
  confirmation of table ingestion; use the separate signals described in
  [Monitoring queued ingestion](#monitoring-queued-ingestion).
- Dynamic routing does not add exactly-once delivery or power-loss durability.
  Queued buffering/retry behavior is unchanged: partial batches can be duplicated
  after a failure, buffered writes can be lost on abrupt termination, and an
  outage can delay shutdown. Files retained with `delete_temp_files => false`
  remain eligible for recovery; use that setting only for debugging.
- **Dynamic retirement and backpressure.** Workers format and validate routes
  independently. Open-file limits, deletion checks and writes are still decided
  under one writer mutex. Closed generations are detached under that mutex, but
  upload submission and caller-runs execution happen outside it. A blocked dynamic
  interval upload therefore does not hold the writer mutex and block unrelated
  active writers or periodic flushing. Shutdown stops accepting new batches, waits
  for admitted batches before closing the remaining writers, and drains pending
  handoffs before stopping the executor. Queued retries can still delay submitting
  workers and shutdown indefinitely during an outage. Failed handoffs leave files
  on disk for recovery; foreground failures propagate, while interval and shutdown
  failures are logged. This does not change static cleanup locking or introduce
  static retirement directories.
- **Dynamic queued upload workers.** Each output shares one pool across destinations.
  Workers start on submission, not at pool construction. Startup recovery can submit
  files before registration returns. The pool starts up to `upload_concurrent_count`
  background workers before queueing additional work. Even serial submissions can
  leave that many workers idle until the output closes.
- **High-cardinality routing has an operational cost.** Dynamic mode keeps one
  open temporary file per distinct *(time window × database × table × mapping)*
  combination, so routing to many destinations means many concurrent file
  descriptors (watch the OS `ulimit -n`) and many small ingestion calls. ADX
  prefers batched ingestion, so rely on the server-side
  [IngestionBatching policy](https://learn.microsoft.com/azure/data-explorer/kusto/management/batchingpolicy)
  and tune `stale_cleanup_interval` rather than routing to an unbounded number of
  tables per pipeline. `flush_interval` only flushes buffers; it does not close
  files or initiate upload. For idle/finite inputs, use
  `stale_cleanup_type => "interval"` with a positive `stale_cleanup_interval`,
  since the default `"events"` cleanup runs only when events arrive.
  As an early signal, the plugin logs a
  warning when the number of open temporary files crosses
  `dynamic_routing_open_files_warning_threshold` (default 100). For a hard limit,
  set `dynamic_routing_max_open_files` (default 0 = no cap): once that many temp
  files are open, events whose route would open another are sent to the dead
  letter queue (or dropped, with a warning, when it is disabled) instead of
  risking file-descriptor exhaustion. The cap is **off by default** (warning
  only), because a default cap combined with the default-disabled dead letter
  queue would drop events for a legitimately high-cardinality pipeline, even
  though each rejected batch logs a warning.
  **For production, setting `dynamic_routing_max_open_files` together with an
  enabled dead letter queue is recommended hardening:** keep the cap below the
  process descriptor limit (`ulimit -n`, leaving headroom for other
  inputs/outputs) so capped events are captured in the DLQ rather than risking
  file-descriptor exhaustion. The cap and warning threshold must be finite,
  nonnegative integers (0 disables them).

See [Static queued compatibility](#static-queued-compatibility-unreleased) for
the static contract and manual replay of earlier unreleased retirement layouts.

### Monitoring queued ingestion

Routing, submission and final ingestion have different failure signals:

| Stage | What to monitor |
| --- | --- |
| Local routing rejection | Per-batch rejection reasons and native Logstash DLQ entries. Enable and size the DLQ, monitor its storage/retention, and verify replay. With DLQ disabled, rejected events are dropped with warnings. |
| SDK upload/submission failure | Plugin upload/retry/enqueue errors, spool growth and pipeline backpressure. Queued retries are unbounded and can delay shutdown. These errors are not automatically written to the routing DLQ. |
| Later ADX ingestion failure | Azure Monitor ingestion metrics and diagnostic logs for the target cluster. A successful SDK return, empty spool, or absence of local errors does not establish final ingestion. |
| Final data verification | Reconcile source event IDs, expected destinations and payloads with table rows over an agreed observation window. Report missing, duplicate, wrong-route and deliberately rejected events separately; aggregate counts alone are insufficient. |

The [`.show ingestion failures` command](https://learn.microsoft.com/en-us/kusto/management/ingestion-failures?view=azure-data-explorer)
only covers failures associated with ingestion management commands, not every
ingestion stage. **An empty result is not proof of successful delivery.** With
`delete_temp_files => true`, the local file can already be deleted when a later
service-side failure occurs; retain source data for investigation and replay.

Before onboarding customer traffic:

1. Configure and alert on the relevant [ADX ingestion metrics](https://learn.microsoft.com/en-us/azure/data-explorer/monitor-data-explorer-reference#category-ingestion-health-and-performance),
   and enable [ingestion diagnostic logs](https://learn.microsoft.com/en-us/azure/data-explorer/monitor-data-explorer#monitor-azure-data-explorer-ingestion-commands-queries-and-tables-using-diagnostic-logs)
   in an approved destination with appropriate access and retention. Diagnostic
   logs are disabled by default. `FailedIngestion` reports final failed outcomes;
   the **Ingestion result** metric can also include transient failures retried by
   the service. Correlate metrics, logs and local errors rather than treating
   every retry as data loss.
2. On an approved test destination, verify that a successful canary and a
   controlled service-side rejection produce the expected metrics/logs and alerts.
   Exercise local rejection/DLQ capture separately. This environment-specific
   monitoring check must be completed before preview traffic begins.
3. Keep a source ledger with unique event IDs and expected destinations, reconcile
   actual rows, and define investigation/replay steps for missing or duplicate data.

Ingestion diagnostic logs support queued ingestion through the data-ingestion URI;
they do not cover direct streaming ingestion. Validate streaming monitoring separately.

### Release Notes and versions

| Version | Release Date | Notes |
| --- | --- | --- |
| 2.3.0 | Unreleased | Dynamic database/table/mapping routing for queued ingestion, with dynamic-only unique per-writer files, case-safe filenames, per-output recovery, invalid-route DLQ handling, and optional open-file limits. Static queued behavior retains its compatibility contract. Addresses [#92](https://github.com/Azure/logstash-output-kusto/issues/92) and [#3](https://github.com/Azure/logstash-output-kusto/issues/3). See the routing and static compatibility sections for limits and recovery caveats. |
| 2.2.0 | 2026-07-16 | - Add opt-in Kusto streaming ingestion with byte-bounded requests, automatic queued fallback, durable restart recovery, bounded backpressure, secure local spooling, streaming metrics, and production stress coverage. Queued ingestion remains the default. |
| 2.0.8 | 2024-10-23 | - Fix library deprecations, fix issues in the Azure Identity library  |
| 2.0.7 | 2024-01-01 | - Update Kusto JAVA SDK  |
| 2.0.3 | 2023-12-12 | - Make JSON mapping field optional. If not provided logstash output JSON attribute names will be used for column resolution  |
| 2.0.2 | 2023-11-28 | - Bugfix for the scenario where the plugin uses managed identity. Instead of providing the managed identity name as empty in the config,it can completely be skipped  |
| 2.0.0 | 2023-09-19 | - Upgrade to the latest Java SDK version [5.0.2](https://github.com/Azure/azure-kusto-java/releases/tag/v5.0.2). Tests have been performed on **__Logstash 8.5__**  and up (Does not work with 6.x or 7.x versions of Logstash - For these versions use 1.x.x versions of logstash-output-kusto gem) - Fixes CVE's in common-text & outdated Jackson libraries  |
| 1.0.6 | 2022-11-29 | - Upgrade to the latest Java SDK [3.2.1](https://github.com/Azure/azure-kusto-java/releases/tag/v3.2.1) version. Tests have been performed on Logstash 6.x and up.|


## Development Requirements

- Logstash 8.7+ and its compatible JRuby runtime (MRI Ruby is not supported).
- A 64-bit JDK supported by Logstash; the Gradle wrapper requires Java 17+.
- For a local Logstash installation, set `LOGSTASH_SOURCE=1` and `LOGSTASH_PATH`
  to its root, and put its JRuby/JDK on `PATH` with `JAVA_HOME` set appropriately.

Build and run the offline unit/integration suite:

```shell
jruby -S bundle install
./gradlew vendor
jruby -S bundle exec rspec spec
jruby -S gem build logstash-output-kusto.gemspec
```

On Windows, use `gradlew.bat vendor`. The suite is network-free. Dedicated
queued-ingestion integration-style tests replace only the SDK network client
while exercising the real Logstash codec, filesystem, ingestor, executor, and
SDK property objects. Other unit tests also stub writers or ingestors to isolate
specific behaviors and failure paths.

The live harness in [e2e/e2e.rb](e2e/e2e.rb) is separate: it creates and drops test
tables and requires explicit test-cluster credentials (`ENGINE_URL`, `INGEST_URL`,
`TEST_DATABASE`, Azure CLI auth). It checks static ingestion and dynamic table/
mapping fan-out. By default, including in CI, the two dynamic tables and two
static controls use the existing `TEST_DATABASE`; no second database is required.
This run prints an explicit coverage warning and does not qualify cross-database
routing. For an optional cross-database run, supply `TEST_SECOND_DATABASE` in the
test process environment and grant the test identity table/mapping creation,
query, ingestion and cleanup permissions in both databases. Set
`E2E_REQUIRE_SECOND_DATABASE=true` for that run to reject a missing or non-distinct
second database before any resources are created. Both settings are opt-in; the
default pipeline does not map these optional variables. If using secret pipeline
variables for an opt-in run, explicitly map them into that task's environment.
Do not run it against production resources. Each run uses independent table names
and local paths; local artifacts remain for inspection.
This is a finite smoke test, not a throughput, soak, or fault-recovery qualification.
It waits up to 300 seconds for pipeline readiness in the captured process log, then
up to 120 seconds for the file output to contain every expected row identity.
It validates all four ADX destinations **while Logstash is still running and input
is idle**, then confirms shutdown and reconciles the rows again. A shutdown upload
cannot substitute for the pre-shutdown check. Each validation phase shares a
600-second polling deadline across destinations, with SDK query timeouts bounded
by the remaining allowance (at most 60 seconds per query). Authentication and SDK
transport behavior still require live qualification. Failures report progress and
the process-log tail; local logs remain for inspection.
Forced termination fails the run. Shutdown checks cover the owned process group
on POSIX and only the spawned PID on Windows. Unique table names are tracked before
creation so cleanup can handle a lost create response. If process termination is
unconfirmed, table deletion is deferred and the retained identities are reported
for follow-up. After
termination is confirmed (or no process was started), cleanup attempts all run-owned
tables and reports failures without replacing an earlier validation error.

## Contributing

All contributions are welcome: ideas, patches, documentation, bug reports, and complaints.
Programming is not a required skill. It is more important to the community that you are able to contribute.
For more information about contributing, see the [CONTRIBUTING](https://github.com/elastic/logstash/blob/master/CONTRIBUTING.md) file.
