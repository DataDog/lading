# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased
### Added
- `trace_agent` generates the other tracer intake formats: `v0.1` (JSON
  `[]Span` to `/v0.1/spans`), `v0.4_json` (JSON `[][]Span` to
  `/v0.4/traces`), `v0.5` (dictionary-encoded MessagePack to `/v0.5/traces`),
  and `v0.7` (a MessagePack `TracerPayload` to `/v0.7/traces`). `v0.1`,
  `v0.4_json` and `v0.5` take the `v0.4` settings; `v0.7` nests them under
  `traces`. `v0.7` adds tracer identities, chunk origin, tags and
  `dropped_trace`, and span `meta_struct`, links and events.
- `trace_agent` `v0.4` settings accept `tag_key_cardinality`,
  `tag_value_cardinality` and `metric_key_cardinality`, which draw keys and
  values from fixed sets so that they repeat across spans. Unset, payloads
  are unchanged.
- `templated_json` payload accepts a `key_order` setting (`sorted`, `template`
  or `shuffled`) controlling the order of `!object` keys. Defaults to
  `sorted`, the previous behavior.

### Changed
- Upgraded `opentelemetry-proto` from 0.31 to 0.33, which moves
  `opentelemetry_sdk` past the unbounded W3C Baggage parsing advisory
  (GHSA-w9wp-h8wv-79jx / CVE-2026-48504). Generated OpenTelemetry payloads
  are unchanged.
- `file_gen` `flush_every` durations are now parsed by `jiff` instead of the
  unmaintained `humantime` (RUSTSEC-2026-0542). ISO 8601 durations such as
  `"PT1S"` are now accepted. Day, week, month and year units such as `"1d"`
  are no longer accepted; write them in hours instead (e.g., `"24h"`).
  Compound durations must list units from largest to smallest without
  repeating a unit (for example, `"500ms 1s"` and `"1s 1s"` are rejected;
  write `"1s 500ms"` or `"2s"` instead).
- **Breaking Change**: Upgraded the Kubernetes generator from `kube` 2.0 / `k8s-openapi` 0.26 (Kubernetes 1.34) to `kube` 4.2.1 / `k8s-openapi` 0.28 (Kubernetes 1.36). Public Rust callers inspecting `lading::generator::kubernetes::Error` now receive `kube` 4.x errors (`kube::Error::Api` wraps `Box<kube::core::Status>` instead of `kube::core::ErrorResponse`). The Kubernetes client also enables default server-error retries, parses kubeconfigs with `serde-saphyr`, and reports malformed client certificates or keys as errors instead of ignoring them; lading retains the previous 295-second default read timeout.

### Fixed
- Updated `kube`/`kube-core` to 4.2.1, `arrow`/`parquet` to 60.2.0, `serde_json` to 1.0.157, `url` to 2.5.9, and `pin-project-lite` to 0.2.19 to resolve RUSTSEC-2026-0592, RUSTSEC-2026-0595, RUSTSEC-2026-0600, RUSTSEC-2026-0649, RUSTSEC-2026-0650, RUSTSEC-2026-0659, and replace yanked `pin-project-lite` 0.2.17.
- `trace_agent` v0.4 spans now last at most ten seconds, as v1.0 spans do.
  Durations up to `i64::MAX` overflowed the span duration sums in the
  trace-agent's APM stats.
- Fixed `accumulating_sums_only_increase` in `lading_payload` to assert
  monotonicity only on cumulative monotonic OpenTelemetry sums per metric
  series (covering both `AsDouble` and `AsInt` data points) and persisted the
  proptest regression witness.
- Multiple `http` or `splunk_hec` generators can now run in one lading process.
  Each generator owns its connection semaphore; previously the second
  generator panicked at startup.
- `http` and `splunk_hec` generators no longer dispatch post-shutdown requests
  when a shutting-down request releases its connection permit.

### Removed

## [0.34.0]
### Changed
- OpenTelemetry metric weights may now be zero, which disables that metric type.
  Only an all-zero set is rejected.
- **Breaking Change**: Capture Parquet files now declare `capture.version = "2.0"` and use `Dictionary(Int32, Utf8)` for label keys and values instead of `Utf8`. Arrow consumers must read these columns as dictionary arrays.
- **Breaking Change**: `captool` reads one capture schema major version. Select it with `--schema-major-version`. The default is the current major, `2`. `captool` rejects files that declare a different major. Use `--schema-major-version 1` for `1.x` captures and for captures without `capture.version`. `validate_parquet` takes the major as its `schema_major_version` argument.
- **Breaking Change**: TCP RR `flows` moved from the `tcp_rr` generator to the
  `tcp_rr` blackhole, which tells the generator how many flows to open. A
  generator config that sets `flows` now fails to load. Move `flows` to the
  blackhole config. The default is 1.

### Fixed
- Container build no longer fails on stale apt version pins for `libssl-dev` and
  `protobuf-compiler`.
- Updated `zstd` to 0.14 and `arrow`/`parquet` to 60 to resolve RUSTSEC-2026-0391,
  RUSTSEC-2026-0398, RUSTSEC-2026-0403, and RUSTSEC-2026-0410.
- cgroup v2 observer: `cgroup.v2.cgroup.procs` and `cgroup.v2.cgroup.threads`
  are now the number of processes and threads in the cgroup. They were parsed
  as a single number, so the metric held a PID while the cgroup had one
  process and disappeared once it had more.
- Block-cache construction now fails with an actionable error after 1024
  consecutive rejected blocks instead of retrying indefinitely.
- Update `rustls-webpki` to 0.103.16 to reject certificate chains containing
  distrusted intermediate CA public keys.

### Added
- Trace-agent `agent_payload` generation for the agent-to-intake
  `/api/v0.2/traces` protobuf endpoint, reusing v0.4 trace-shape settings, with
  configurable host and tracer identity cardinality (`hosts`, `tracers`).
- Capture Parquet files now include a `capture.version` footer entry.
- Trace-agent payload generation for `/v1.0/traces` (idx/ETP), with a service
  graph, streaming string interning, error injection, span links and events,
  and an exact `chunks_per_payload` batch size.
- Trace-agent `/v0.4/traces` payloads accept an optional `priority_weights` mapping,
  sampled into the `_sampling_priority_v1` metric on the root span of every trace.

## [0.33.0]
### Changed
- **Breaking Change**: Datadog blackhole now records received series under the
  `target/` prefix, matching the prometheus and expvar target metrics
  collectors. The `record` policy still matches on the unprefixed series name.
- **Breaking Change**: Datadog blackhole does not record any target metrics by
  default.

### Added
- Datadog blackhole now accepts a `record` policy (`all` / `disabled` /
  `series_to_keep: [...]`) controlling which received series are recorded as
  capture metrics.
- OpenTelemetry metric payloads now prefix generated metric names with their
  metric kind to simplify intake debugging.
- OpenTelemetry cumulative metric generation now updates cumulative sums using
  aggregation temporality, preserves cumulative histogram min/max bounds, and
  supports configurable histogram count limits. Cumulative explicit histograms
  now retain their state across payload generations.
- HTTP blackhole now supports an `openmetrics` body variant for generated
  Prometheus/OpenMetrics scrape responses.
- Updated to rand 0.10.x
- `dogstatsd` generator now supports configurable pools for the `|c:` (container
  ID), `|e:` (external data), and `|card:` (cardinality) origin detection
  extension fields via the new `container_ids`, `external_data`, and
  `cardinality` config options. Each field randomly selects from its pool per
  metric, or omits the field entirely if the pool is empty.
- `dogstatsd` generator now supports DogStatsD protocol v1.3 `|T` timestamps
  for count and gauge metrics via `timestamp.range` and `timestamp.probability`.

### Fixed
- `dogstatsd` tag generation would silently fail with a misleading
  `StringGenerate` error for any `tag_length` whose range collapses after
  reserving one byte for the `:` separator -- every constant or single-value
  range (e.g. `Constant(3)`, `Constant(4)`, `Inclusive { min: 100, max: 100 }`)
  as well as any `end` at or below the minimum tag length. The wrapper now
  validates `tag_length` upfront and, through the public `DogStatsD::new` path,
  returns a `Validation` error naming the offending range instead of the opaque
  `StringGenerate`.

### Removed
- Removed no longer used `smaps.private_hugetlb.by_pathname` procfs observer
  metric.
- Removed no longer used `smaps.swap_pss.by_pathname` procfs observer metric.
- Removed no longer used `smaps.swap.by_pathname` procfs observer metric.
- Removed no longer used `smaps.shared_hugetlb.by_pathname` procfs observer
  metric.

## [0.32.0]
## Changed
- Updated dependencies

## Added
- Added new `!concat` generator to the `templated_json` payload generator.
- Use `mise` for tooling management
- Added new `StaticTimestamped` payload generator that parses timestamps from a
  static log file and groups each second's worth of lines into a single block.
  In conjunction with block-based throttling, this enables realistic load
  patterns that replay the original log file's timing.
- `metric_names`, `tag_names`, and `tag_values` in the `dogstatsd` generator now
  support `{{X-Y}}` range patterns. Character ranges (`{{a-z}}`, `{{A-Z}}`) and
  numeric ranges (`{{0-9}}`, `{{0-100}}`) can be embedded in strings. Numeric values
  are left padded with `0` to ensure patterns are always the same length. Patterns are
  expanded lazily in breadth-first order across all configured templates, capped
  at 15,000 entries. This avoids enumerating large value sets in config while
  preventing memory exhaustion from combinatorial explosions.
- Added new generator/blackhole pair for tcp request-response workload.

## [0.31.2]
## Changed
- Work around tight error loop when a generated block exceeds the throttle's
  maximum capacity. Oversized blocks are now skipped instead of retried
  indefinitely, and the log is downgraded from ERROR to DEBUG.
## Removed
- Reverted HTTP blackhole histogram distribution tracking (`bytes_received_distr`,
  `decoded_bytes_received_distr`) that was reapplied after 0.31.1.

## [0.31.1]
## Removed
- Reverted HTTP blackhole histogram distribution tracking (`bytes_received_distr`,
  `decoded_bytes_received_distr`) added in 0.31.0 due to back-compat issues.

## [0.31.0]
## Changed
- **Breaking Change**: Rename `lost_bytes` to `missed_bytes` in `logrotate_fs`.
  This reflects preexisting terminology.
- **Breaking Change**: Replace `opentelemetry_traces` payload with a brand-new
  service topology-based configuration scheme. This allows for defining an
  imaginary distributed system -- service type, operations, attributes, etc --
  which is then simulated to generate realistic-looking traces and spans.
## Added
- Observer config now supports `enable_smaps` and `enable_smaps_rollup` options
  to toggle `/proc/{pid}/smaps` and `/proc/{pid}/smaps_rollup` collection.
- Lading now supports histogram approximations in its capture files.
- New "Static Chunks" generator that divides static files by lines into blocks
  (as opposed to static which turns each file into a block).
- Fingerprint mechanism now calculates Shannon entropy.
- Lading now supports a '--json-logs' flag to output logs in structured JSON
  format.
- Resize blocks after payload generation so that when a significant portion of
  the buffer is unused it frees that memory.
- Add support for throttling based on block rate instead of bytes. This can be useful
  for generators (like "Static Chunks") that output variably sized blocks intentionally.
- UDP generator now accepts a `bind_addr` configuration value, maintaining the
  previous hard-coded value as a default.
- dogstatsd generator can be configured to use metric names, tag names and tag
  values from a configured list. Configured with `metric_names`, `tag_names` and
  `tag_values`.
- All blackholes now emit a `total_bytes_received` metric (no labels),
  providing an aggregated byte count across all blackhole types and IDs.
- Added new payload generator `templated_json` that uses a user-specificied
  payload template to produce JSON lines. See
  `lading_payload/README.templated_json.md` for more details.
- `payloadtool` now supports a `--dump=FILENAME` option which saves the generated data
  blocks to the named file.
## Fixed
- Fixed a race condition in `lading_signal` that caused lading to hang on shutdown.
- Fixed a tag parsing bug that resulted in tags with hyphenated keys being merged with proceeding tag values.

## [0.30.0]
## Added
- Lading now supports configuration directories. If the config path is
  discovered to be a directory lading will merge all .yaml files in that
  directory. Configuration files must be disjoint, else parsing will fail and
  lading will not start up.

## Changed
- Updated OpenTelemetry trace generator to generate more realistic traces: resource,
  scope, and attributes are populated, along with nested child spans.
- Updated Trace Agent generator to nest child spans in a more realistic manner.

## [0.29.2]
## Added
- Introduced multi-format writing for capture files. When format is 'multi' data
  will be written in both jsonl and parquet formats.
- Added a 'Datadog Stateful Logs' blackhole for a new protocol we are testing
  with the agent.

## [0.29.1]
## Fixed
- Adjust capture manager time syncrhonization to _after_ target is running,
  maintaining consistency with 0.28 and earlier behavior.

## [0.29.0]
## Changed
- Kubernetes generator maximum lifetime seconds now expressed in `u32`, not
  `u64`.
- Containers generator internals reworked to match the kubernetes generator's
  approach: explicit state machine driven by a `lading_throttle`.
- Revamp trace_agent payload. We support only version 0.4 at this time. This is
  a backwards incompatible change to any lading configuration using
  `trace_agent` payload.
## Added
- Introduce a trace-agent generator for Datadog Agent traces.
- Stable throttle now has a 'timeout' configuration parameter to model IO done
  with timeout.
- `logrotate_fs` now randomizes its read offset from the block cache in order to
  return unique contents per log file
- Added a 'Datadog Intake' blackhole, supporting only the v2 metrics protobuf
  protocol for now. This captures metrics submitted into capture files.
- Added the ability for lading to write capture files in parquet format.

## [0.28.0]
## Added
- Added configuration surface area to the OTel logs payload generator, in a
  manner similar to OTel metrics.
- Added a way to configure which aggregation temporality is used when using
  Opentelemetry `Sum` metric.
- Introduce a `kubernetes` generator able to generate an arbitrary number
  of Kubernetes resources.
## Changed
- Lading toolchain is now 1.89.0
- Generators now use a handle based mechanism to address their block cache,
  reducing memory consumption for generators with parallel connection support.
## Fixed
- Fixed a bug in OTel payload generation where templates would not be used if
  context cap number of templates were not pre-generated. This had a knock-on
  effect of requiring a potentially infinite loop in one of the payload
  generators.
- OTel metrics generation now skews data points, no longer using a normal
  distribution derived number of points.
## Removed
- Removed `prefix_metric_names` configuration from DogStatsD generator.
- Removed JSON support from trace-agent payload

## [0.27.0]
## Added
- Introduced a linear throttle into the project, allowing users to specify
  stable, linear and all-out throttles. Configuration is updated so that
  'capacity' exists in the throttle struct itself, without breaking use-cases
  where bytes-per-second are specified directly. bytes-per-second implies a
  stable throttle.
- `unix_stream` generator now supports `parallel_connections` in a manner similar to
  `unix_datagram`.
- Added a `/proc/vmstat` observer.
## Changed
- 'lading process-tree-gen' command is removed as it is currently unused
- 'lading run' sub-command added as alias for current top-level CLI usage.
- 'lading config-check' sub-command added to easily validate whether or
  not a given lading config is structurally valid.

## [0.26.0]
## Added
- Compute the Working Set Size of the target thanks to the Linux Idle Page Tracking API.
  And expose it in the new `total_wss_bytes` metric.
- Add a `max_lifetime` parameter to the `container` generator to make it generate
  a continuous stream of docker containers deletion and re-creation.
- Block cache generation now logs its number of rejected, success blocks once
  the cache is created.
- Added configurable metric kind weights in OpenTelemetry metrics payload generator.
- Added new telemetry to OpenTelemetry metrics generation: data points per
  second. This opens the door for doing the same for other payloads.
- Otlp specific blackhole with HTTP and gRPC support.

## [0.25.9]
## Added
- Introduce a `container` generator able to generate an arbitrary number
  of docker containers.
## Changed
- Lading's byte-unit crate is now updated to 5.x. This version of the crate is
  very strict about the difference between MiB, Mb etc.
## Fixed
- Fixed throttle capacity validation to prevent requests larger than maximum
  capacity from being emitted.

## [0.25.8]
## Fixed
- Lading will now ignore child processes when polling /proc if the children are
  forked but not exec'd.
- Lading uses virtual CPUs when calculating both procfs and cgroup CPU data.

## [0.25.7]
## Changed
- Lading now built with edition 2024
- Removed use of compromised `tj-actions/changed-files` action from project's GitHub CI configuration
- Fixed devcontainer configuration to ensure the `rust-analyzer` can run successfully within IDEs
- Added a new gauge `processes_found` and a new warning log for processes we skipped

## [0.25.6]
## Fixed
- `smaps` parsing logic correctly collects memory region pathnames that contain whitespace
- Fixes issue when parsing `NaN` values from a prometheus endpoint
- Linux cgroup v2 observer now correctly sets known-counter values as counters in telemetry.
## Changed
- smaps data is scraped every tenth sample to reduce capture size.
- Bumped `opentelemetry-proto` to `0.28.0`.
- Bumped `prost` to `0.13.0`.

## [0.25.5]
## Added
- Introduced the ability for users to configure lading's sample rate,
  configuration option `sample_period_milliseconds` in `lading.yaml`.
- Users can now configure expvar scraping on https endpoints, skipping certificate validation.

## [0.25.4]
## Changed
- The `splunk_hec` generator now only requires responses to have an `ackId` when
  `acknowledgements` are enabled.
- cgroup.v2 PSI metrics are now parsed. These metrics may change in future
  versions of lading as we get more experience with them.

## [0.25.3]
## Changed
- Various dependencies updated, notably `hyper` is now 1.x.
- Error handling in observer made more forgiving of PID death.

## [0.25.2]
## Changed
- The `bytes_received` metric in the HTTP and splunk_heck blackholes now tracks
  wire bytes, the former metric is preserved with `decoded_bytes_received`.
- Base image is now bookworm, updated from bullseye.

## [0.25.1]
## Removed
- Revert PR #1148

## [0.25.0]
## Added
- Parse nearly the complete field list of smaps/smaps_rollup in the Linux observer.
- Metrics storage is now generational, expiring unwritten metrics by configuration parameter `expiration`.
- Requests sent to the 'http' blackhole will now record the `path` of the HTTP
  request as a tag of the `bytes_received` and `requests_received` metrics.
## Removed
- Removed the unused target-rss-byte-limit from the command line, internal stub of.
## Changed
- logrotate_fs is now behind a feature flag and not enabled in the default
  build. It remains enabled in the release artifact.
- The build now includes http1 and http2 support. Actual usage and availability may vary.
- CPU data now sourced from cgroup v2 on Linux, memory data expanded significantly.
- CPU data now also includes kubernetes style 'millicore' calculations.

## [0.24.0]
## Added
- Introduced load profile configuration for logrotate FS. This is a breaking
  configuration change.

## [0.23.5]
### Fixed
- Target pid watcher will not report 0 for containers.
### Removed
- Container is now the only supported release artifact, removing crates.io
  publish and binaries.

## [0.23.4]
### Added
- Introduced logrotate_fs, a sub-generator of `file_gen` that exposes a FUSE
  filesystem to mimic log rotation. Accurately records bytes lost by readers via
  rotation.
### Fixed
- The target metrics prometheus parser now handles labels that have spaces in
  them rather than incorrectly identifying the metric value.
- Prometheus target metrics scraper will no longer panic if a metric has an
  invalid value (instead it will be logged)
- HTTP traffic sent by the HTTP generator and Splunk generator now always includes
  a Host header to comply with HTTP 1.1 requirements

## [0.23.3]
### Changed
- Linux observer is more resilient to scenarios where lading lacks ptrace permission.
### Removed
- lading_capture no longer exports a protobuf version of the capture.
### Added
- HTTP blackhole now has a `response_delay_millis` setting, allowing for
  simulation of latent network connections. The default value is 0.
### Fixed
- Logrotate file generator will no longer panic when rotating files beyond one depth.

## [0.23.2]
### Changed
- Now built using rust 1.81.0.

### Fixed
- Warmup period is now respected when container targeting is in use.
- Capture manager waits for the target to start running before recording data.

## [0.23.1]
### Fixed
- Fixes a panic in the signal mechanism that appeared when using the file
  generator most prominately.

## [0.23.0]
### Added
- Added ability to create tags for both expvar and prometheus target metrics specific to a single target_metrics configuration (example below shows prometheus metrics collected from the core agent and two additional tags created)
  ```yaml
  target_metrics:
    - prometheus: #core agent telemetry
        uri: "http://127.0.0.1:5000/telemetry"
        tags:
          sub_agent: "core"
          any_label: "any-string-value"
  ```

## [0.22.0]
### Fixed
- Fixes bugs in `smaps` parsing code that can result in under-counting RSS in
  the smaps view of the data.
- Target observer was not exposed through CLI.
### Changed
- Now built using rust 1.79.0
### Added
- Target observer now allows a docker target, identified by name.
- Lading experiment duration may be set to (effectively) infinite via `--experiment-duration-infinite`.
- Allow lading to export prometheus over UDS socket.

## [0.21.1]
### Changed
- Added lading version to initial welcome print msg.
### Fixed
- Prometheus metric exporter did not include some internal metrics (generator
  metrics)
- Range values in the dogstatsd payload will now generate the full inclusive
  range. Previously, values were generated up to but not including the `max`
  value.
- HTTP Blackhole now supports ZSTD encoded requests

## [0.21.0]
### Changed
- Improved the block cache construction to better fill the pre-defined space.
- Removed streaming cache method. Fixed is now the only option.
- Users now configure a maximum block size in generators, not individual blocks.
- Maximum datagram size in bytes for unix datagram generator is 8,192.
- Altered default cache construction from 'fixed' to 'streaming'
- Increased maximum DogStatsD context limit from 100k to 1M
- Procfs generator now generates process names as long as 254 characters, up from 253.
### Fixed
- The capture manager will no longer panic if recording a capture and checking for a shutdown combined takes longer than one second.
- A shutdown race was partially fixed in the capture manager which could result in truncated (invalid) json capture files.
- Unix datagram generator will not longer 'shear' blocks across datagrams.
- Procfs generator now generates `pid/stat` files with `comm` in parens, matching Linux behavior.

## [0.20.10]
### Added
- Optional new feature for DogStatsD generation -- metric name prefixing.
- Musl builds are now available for aarch64 and x86-64
### Changed
### Fixed

## [0.20.9]
### Added
- Enforces changelog entries via CI check
- `payloadtool` binary useful for developers writing new experiments.
- Respects the env var `RUST_LOG` to control logging.
### Fixed
- During payload generation, blocks will reliably be filled to the requested amount.
- During payload generation, block chunks now give more feedback when the
  requested amount cannot be hit.
- Does not crash on empty line in prometheus exports
### Changed
- Increases the amount of blocks available during payload generation.
- DogStatsD tag generation updated to better reflect real DSD traffic.
- Users should avoid setting custom `block_sizes` and rely on the default
  blocks. `payloadtool` is available to help evaluate block size options.

## [0.20.8]
### Added
- Parse working set memory from cgroups on Linux, opens the door to future
  cgroups inspection.

## [0.20.7]
### Fixed
- Fix panic in memory map reading code

## [0.20.6]
### Added
- Adds `/proc/<pid>/smap` parsing to add very detailed memory usage.

### Fixed
- Fixed a bug in CLI key/value parsing where values might be incorrectly parsed
  as key/value pairs if they held lading's delimiter character.

## [0.20.5]
### Added
- Adds a new config option to `lading_payload::dogstatsd::Config`,
  `length_prefix_framed`. If this option is on, each "block" emitted by the
  dogstatsd generator will have a little-endian u32 prefix (4 bytes) containing
  the length of the following block.

### Fixed
- Total CPU calculation routine no longer panics in some scenarios
- Fixes bug with retry logic in both `unix-stream` and `tcp` generators that could
  result in unexpected, extra connections.

## [0.20.4]
### Added
- `lading.running` gauge metric that submits a value of 1 as long as the main
  `select!` of lading is executing.
- `target.running` gauge metric that submits a value of 1 as long as the target
  is running.

### Changed
- Dogstatsd payload structs now have public fields.
- Capture file descriptor is flushed as soon as current lines are written.
- Renamed `Shutdown` data type to `Phase` so that this data type can be used as
  a signal to control `lading` behavior over distinct stages of load generation
  (e.g., warmup, shutdown).
- Prometheus telemetry and Go expvar target metrics are no longer emitted during
  `lading`'s warmup ("experimental") phase.

### Fixed
- Refactors the main `select!` in `lading/src/bin/lading.rs` to loop over the
  select to address a potential early-termination bug when the set of generators
  are empty.

## [0.20.3]
### Added
- ProcFs generator is now suitable for use.

## [0.20.2]
### Fixed
- Process gauges will now be zeroed before iteration. This prevents values from
  exited processes from being reported.

### Changed
- Lading now aborts on panic.
- The shutdown mechanism has been adjusted to improve its reliability.
- The capture manager now runs on a background OS thread.

### Added
- Added metrics that report CPU and memory usage of the whole target process tree.

## [0.20.1]
### Changed
- Internal shutdown sequence is now changed to an advisory signal. There is no
  user-facing change.
- Disabled ANSI codes in logging.
### Fixed
- Removed generational storage in capture management, resolving a runtime hang.

## [0.20.0]
### Added
- Sampling and sampling probability configuration parameters added for
  dogstatsd payloads.
- A new 'logrotate' file generator is introduced.
### Fixed
- Memory consumption stability issues in Dogstatsd payload generator
### Changed
- Existing file generator is renamed 'traditional', requiring a configuration
  change.
- Unknown/old configuration keys are now rejected

## [0.19.1]
### Fixed
- Report scraped Prometheus counters correctly
- Correct metrics emitted by http blackhole

## [0.19.0]
### Changed
- HTTP blackhole can respond with arbitrary data.
- Dogstatsd payload generation now takes range configuration, allows constant settings.

## [0.18.1]
### Added
- `lading-payload` crate is now split out from the `lading` crate
- It is now possible for users to configure the range of DogStatsD payloads
  values. Previously the range was 64-bits wide. The range is inclusive or
  constant. Additionally, users may configure a probability for values being a
  floating point or not.
### Changed
- The block mechanism is reworked to provide a 'fixed' and 'streaming' model,
  running in a separate OS thread from the tokio runtime.

## [0.18.0]
### Changed
- The predictive throttle no longer exists. The only options are stable and
  all-out.

## [0.17.4]
### Added
- `lading` and `lading-capture` releases are now published on crates.io.

## [0.17.3]
### Fixed
- We no longer incorrectly send multiple values on a SET metric in DogStatsD.
### Changed
- Rust compiler updated to 1.71.0
- We now allow users to configure the number of multi-values in a DogStatsD metric.

## [0.17.2]
### Removed
- Observer no longer emits tick data for kernel and user-space time.
### Changed
- We now avoid scaling utilization and clamp it directly to the appropriate
  range.
- We now elide sampling threads that are not also processes in the observer.
- Observer now distinguishes between parent and children processes.
- Config can now be specified using an env var `LADING_CONFIG`. If set, the env var takes precedence over the on-disk config file.
- We now expose two crates from this project, one for capture payloads and the
  other the main lading project.

## [0.17.1]
### Fixed
- Removed a leftover debug print in the Json payload implementation.

## [0.17.0]
### Changed
- Adjusted the default throttle to stable from predictive
- On Linux calculate CPU utilization in terms of logical, not physical, cores when possible.
- CPU percentage calculated in the same manner as Agent's
- Throttle metrics are now labeled with the respective generator's labels.
- Observer now calculates CPU utilization with respect to target cgroup hard, soft limits.

## [0.16.1]
### Changed
- Unix datagram connect errors are now logged at the `error` level.

### Fixed
- No-target mode no longer hangs at startup
- The `unix_datagram` generator doesn't start generating data until the target is running.
- Panic fixed in `unix_datagram` generator

## [0.16.0]
### Added
- `Generators` and `Blackholes` now support an `id` configuration field. This
  will be added to all metrics produced by a component instance.

## [0.15.3]
### Changed
- Reduced the CPU time that `file_gen` consumes at the expense of slightly
  longer flush-to-disk times.
- `file_gen` now shares its pre-computed block between write children, reducing
  memory consumption.

## [0.15.2]
### Fixed
- Disallow the creation of DogStatsD metrics with no values

## [0.15.1]
### Added
- Add 'stable' throttle
- Add 'all-out' throttle
- Allow users to configure generators to use the various throttles
- Added the ability for users to configure DogStatsD payload kind ratios
- Added the ability for users to configure DogStatsd metric kind ratios

## [0.15.0]
### Added
- Added target metrics support for Go expvars
- Added target metrics support for Prometheus

### Fixed
- Fixed throttle behavior for generators that run very quickly

## [0.14.0]
### Added
- Added the ability to configure details about DogStatsD payload
### Changed
- Datadog logs generation now much faster, relying on an experimentally
  determined 'encoded size' rather than searching at runtime for the same.
  (PR #564).
- Adjust generators to consume less CPU by registering metrics where
  possible. (PR #544)
- Adjusted trace-agent msgpack payload generation to be much faster at the cost
  of some memory during the generation process. (PR #547)

## [0.13.1]
### Added
- Introduced Proportional Set Size (PSS) memory measurement under the
  `pss_bytes` metric.
- Convert `Block` to use `Bytes` type instead of `Vec<u8>`.
- Introduce Datadog trace-agent payload support in JSON and MsgPack serialization.

## [0.13.0]
### Added
- Introduced automatic throttling into generators to search for stable target load.
### Fixed
- Use saturating addition in observer stats gathering routine

## [0.12.0]
### Added
- Added the ability for lading to back-off load generation based on RSS limits.
- Process tree generator contributed by @safchain
- Fixed: OpenTelemetry message length calculation corrected for some messages.
- **Breaking change:** Split UDS support between explict datagram and stream modules.
- Fixed: Corrected mistakes in the DogStatsD payload implementation.
### Changed
- Adjusted the cardinality of DogStatsD keys, values and names downward.
- **Breaking change:** Added support for DogStatsD payload.
- **Breaking change:** Support for Kafka generator is removed.
### Fixed
- Lading's UDS will now re-attempt to connect to a UDS socket, rather than
  erroring.

## [0.11.3] - 2022-12-12
### Fixed
- gRPC calls that respond with data are now handled correctly. This previously
emitted an error and dropped the response.

## [0.11.2] - 2022-12-01
### Added
- Targets can inherit lading's environment variables using the
`--target-inherit-environment` flag

### Changed
- glibc based releases are now built on ubuntu-20.04 rather than ubuntu-latest

## [0.11.1] - 2022-11-22
### Added
- Releases now include x86-64 musl binaries
- The musl build does not support kafka

### Changed
- The Protobuf compiler is no longer required to build lading

## [0.11.0] - 2022-11-16
### Added
- Observer now measures child processes of the target

## [0.10.4] - 2022-11-16
### Added
- HTTP blackhole can be configured with arbitrary response body, headers and
status code
- gRPC HTTP2 client concurrency can now be configured

## [0.10.3] - 2022-11-02
### Fixed
- Works around an issue where the UDP generator would cause lading to never
exit.

## [0.10.2] - 2022-10-21
### Fixed
- No notable code changes. Addresses issues with the release workflow.

## [0.10.1] - 2022-10-20
### Fixed
- No code changes. Addresses issues with the release workflow.

## [0.10.0] - 2022-10-20
### Added
- New payload: Apache Common
- New payload: OpenTelemetry protobufs for metrics, traces, and logs
- New generator: gRPC over HTTP/2
- Collect CPU, memory, and scheduling information about the target process
- Target processes may now be launched externally and watched by PID

### Changed
- **Breaking change:** Support multiple generators and blackholes. These config
sections are now lists.
- **Breaking change:** Share the same payload configuration across all
generators. In alignment with other generators, the file generator now requires
snake-cased payload names.
- HTTP and Splunk HEC blackholes support gzip decoding based on incoming headers
- TCP blackhole counts bytes recieved and publishes a `bytes_received` metric
- Ignore empty strings in CLI key-value arguments. This was previously an error.
- The static payload can accept a directory of files
- The file generator's file rotation behavior can be configured

### Fixed
- Improve startup sequencing
- Fix TCP generator shutdown for long lived connections
