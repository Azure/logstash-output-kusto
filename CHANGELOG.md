# Changelog

# Unreleased

- Queued ingestion now requires a trusted spool directory: the static part of `path` and all of its parents must be owned by the Logstash user or root and not writable by group or other users (root-owned sticky directories such as `/tmp` are allowed as parents). Otherwise the output now fails to start with a configuration error naming the offending directory and how to fix it.
- Queued ingestion rejects a spool root that resolves to the filesystem root, creates missing spool directories one at a time only inside verified parents, resolves the spool root once, checking every symbolic link and the directory containing it on the way, verifies the resulting canonical path, uses only that root for queued files, rejects symbolic links in its path that are not owned by root or the Logstash user, and applies the same rules to every subdirectory below it: untrusted subdirectories are not written to (events go to the `filename_failure` file, or are dropped with an error if that file is also in an untrusted subdirectory), uploaded from or recovered. Subdirectories are re-checked whenever an output file is opened, missing ones (including a removed spool root) are recreated one at a time only inside verified parents, and cached output files are re-checked before each append.
- Queued ingestion creates directories with `0750` and files with `0644` (minus the umask) by default and drops group and world write bits from `dir_mode` and `file_mode`.
- Queued output files are opened for appending without following symlinks or blocking, and must be regular, singly linked files owned by the Logstash user and not writable by group or other users; otherwise events go to the `filename_failure` file (or are dropped with an error if that file is also unsafe). Writing to a named pipe at the output path is no longer supported.
- Queued uploads and recovery only send regular, singly linked files inside the configured path that are owned by the Logstash user and not writable by group or other users; symlinks, named pipes and other unsafe files are skipped without blocking or retrying. Skipped files, such as group-writable files left by earlier versions, stay on disk; fixing their permissions (for example `chmod go-w`) does not requeue them. For queued spool files (names ending in `.<database>.<table>`), restart Logstash with `recovery` enabled to upload them. Recovery after a restart does not pick up the `filename_failure` file (`_filepath_failures` by default), so a skipped or left-over failure file must be handled manually; while Logstash runs, the failure file is still uploaded and removed when it is closed, as before. If a submitted file cannot be deleted afterwards, a warning is logged instead of retrying the upload; remove that file manually so recovery does not ingest it again.
- **Breaking (Windows, queued ingestion):** spool ownership and permission checks cannot be performed on Windows, so queued ingestion now refuses to start there with a configuration error unless the new `allow_unverified_spool` setting (default `false`) is `true`. Restrict the spool directory ACLs to the Logstash user and administrators before enabling it; a warning is still logged at startup. Symbolic-link and path checks below the spool root still apply on Windows. Other platforms are unaffected.
- Queued uploads no longer retry forever when a file cannot be opened because of permission denied; the error is logged and the file is left on disk.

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