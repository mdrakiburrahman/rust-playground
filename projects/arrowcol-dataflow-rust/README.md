# Arrowcol Dataflow Rust collector

This binary links the DFE-native Arrowcol components and runs the engine through [dfe-host](../../crates/dfe-host/README.md), which owns the CLI, startup validation and the signal-driven drain. It ships two declarative pipelines:

```text
config.yaml         Arrow Flight -> bounded DFE channel -> generic Delta exporter
config.quiver.yaml  Arrow Flight -> processor:durable_buffer (Quiver) -> generic Delta exporter
```

`config.yaml` completes Flight streams with best-effort admission.
`config.quiver.yaml` sets `native_quiver: true` and completes a stream only
after the durable buffer persisted every batch (see
[Delivery guarantee](#delivery-guarantee)).

The checked-in defaults use one DFE core. `--num-cores 2` overrides the
top-level core policy and starts two integrated receiver/exporter workers; do
not add group/pipeline resource overrides that shadow this CLI setting. On
Linux, each worker binds its own Flight and admin listeners with SO_REUSEPORT.
On Windows, which has no SO_REUSEPORT, an engine acceptor hands each new
connection to the worker with the fewest open connections; [Windows
runtime](../../docs/architecture/arrowcol-platform/windows-runtime.md#caller-collector-config)
explains how its .NET supervisor sets the core count. Registration, pressure and
Delta ownership are process-shared. Concurrent HTTP/2 streams on one connection
stay on one worker; use independent client and upstream proxy connections to
exercise multiple workers. The isolated [OAT
runtime](../../docs/experiments/arrowcol-oat/RUNTIME.md) holds CPU limits
constant and varies replicas and `--num-cores`, not an unused side deployment.

## Build and validate

| Reference | Contents |
| --- | --- |
| [Performance controls](../../docs/arrowcol-dataflow/PERFORMANCE.md) | Parquet, runtime, bounded batching and rebuild-only allocator/CPU settings |
| [Entra Auth](../../docs/arrowcol-dataflow/AUTHENTICATION.md) | Sidecar validation, declarative claim rules, sender credentials and fail-closed admission |

```bash
npx --no-install nx run arrowcol-dataflow-rust:build
npx --no-install nx run arrowcol-dataflow-rust:config-check
npx --no-install nx run arrowcol-dataflow-rust:smoke
npx --no-install nx run arrowcol-dataflow-rust:image-smoke
npx --no-install nx run arrowcol-dataflow-rust:verify
```

`config-check` validates the Docker-ready remote-catalog/routing-SQL configurations
(`config.yaml`, `config.quiver.yaml`), both memory-backed smoke
configurations and the generic auth configuration, and proves that a STANDARD-only processor
(`processor:batch` in `config.incompatible-otap.yaml`) is rejected by DFE
wiring contracts when it would receive Arrowcol pluggable Arrow pdata.
`smoke` starts the memory-backed best-effort (`config.smoke.yaml`) and
durable (`config.smoke-quiver.yaml`) topologies, verifies every admin endpoint
and capability claim, sends `SIGTERM`, and requires bounded graceful shutdown.
Both scripts use `$CARGO_TARGET_DIR` when it is set.
After ingress enters `draining`, the main-thread shutdown hook waits for the
controller's final publication and shared publisher close before writing the
terminal routing state. The hook also attempts the guarded publisher close after
startup or controller failure, releasing only owned registrations with definite
mutation outcomes; in-flight, uncertain, or revoked sessions remain registered.
Only a clean drain and close with no unpublished identity or retired worker
becomes `stopped`; otherwise it becomes `failed`. A refused close or failed
terminal write is logged and exits nonzero. A startup or validation error
(for example `IncompatiblePdataWiring`) still records `failed` but is returned
unchanged as the process error instead of being replaced by the hook. The receiver never declares the
process stopped while its exporters are still draining.

The first SIGTERM or SIGINT drains every pipeline within `engine.custom.dfe_host.shutdown_drain_timeout_seconds`, which the checked-in profiles read from `ARROWCOL_COLLECTOR_SHUTDOWN_DRAIN_TIMEOUT_SECONDS` (whole seconds, `1..=1500`, default `60`); a second signal exits immediately. Startup reports the accepted budget as `df_engine_effective_config {"engine":{"shutdown_drain_timeout_seconds":60}}`. The Arrowcol startup observer writes a second `df_engine_effective_config` line with the same budget and, for a single fixed pipeline, its resolved channel capacity.

## Local infrastructure

Start SQL Server for router routing/fencing, then the remote Schema Catalog
(`arrowcol-catalog-rust`) separately:

```bash
npx --no-install nx run arrowcol-infra:bootstrap
npx --no-install nx run arrowcol-infra:up
ARROWCOL_CATALOG_STATE_DIR="$PWD/onelake/catalog-state" \
ARROWCOL_CATALOG_WAREHOUSE_ROOT="$PWD/onelake/arrowcol-dataflow" \
npx --no-install nx run arrowcol-catalog-rust:run -- --ingestion-layout
```

Keep the catalog process running in a separate terminal with writable catalog
state. Compose uses `http://arrowcol-catalog:8817`; host runs use
`http://127.0.0.1:8817`. Catalog cache age is bounded to `10s`.

Then run the collector with host-facing settings:

```bash
ARROWCOL_SQL_HOST=127.0.0.1 \
ARROWCOL_SQL_PORT=14333 \
ARROWCOL_SQL_PASSWORD_FILE=projects/arrowcol-infra/secrets/arrowcol-app-password.txt \
ARROWCOL_CATALOG_ENDPOINT=http://127.0.0.1:8817 \
ARROWCOL_DELTA_ROOT="$PWD/onelake/arrowcol-dataflow" \
ARROWCOL_PARTITION_GRANULARITY=hour \
npx --no-install nx run arrowcol-dataflow-rust:run
```

For the durable topology, add a writable Quiver directory and use `run-quiver`:

```bash
ARROWCOL_WAL_PATH="$PWD/onelake/arrowcol-dataflow-quiver" \
ARROWCOL_SQL_HOST=127.0.0.1 \
ARROWCOL_SQL_PORT=14333 \
ARROWCOL_SQL_PASSWORD_FILE=projects/arrowcol-infra/secrets/arrowcol-app-password.txt \
ARROWCOL_CATALOG_ENDPOINT=http://127.0.0.1:8817 \
ARROWCOL_DELTA_ROOT="$PWD/onelake/arrowcol-dataflow" \
ARROWCOL_PARTITION_GRANULARITY=hour \
npx --no-install nx run arrowcol-dataflow-rust:run-quiver
```

The existing `live-e2e` helper still references the retired SQL/Hive fixture
and is not qualification evidence for the remote-catalog topology. Use the
loadtest workflow for DFE/catalog integration; live qualification must be
rerun against the migrated services before claiming a pass.

For the native bundle and service lifecycle, see the
[Windows runtime guide](../../docs/architecture/arrowcol-platform/windows-runtime.md).

## Endpoints

| Endpoint | Purpose |
| --- | --- |
| `0.0.0.0:32010` | Arrow Flight `DoPut` and strict Flight SQL DDL |
| `/healthz` | Process health |
| `/readyz` | Registration/catalog/admission readiness and delivery guarantee |
| `/v1/capabilities` | Honest delivery and feature metadata |
| `/v1/pressure` | Rich router pressure plus occupancy provenance |
| `/metrics` | Prometheus text metrics |

Admin HTTP listens on port `32011` by default.

## Delivery guarantee

| | `config.yaml` (`native_quiver: false`) | `config.quiver.yaml` (`native_quiver: true`) |
| --- | --- | --- |
| `delivery_guarantee` | `best_effort` | `durable_admission` |
| `completion_mode` | `best_effort_admission` | `durable_admission` |
| Successful `PutResult` means | every batch entered the bounded DFE route | the durable buffer appended and fsynced every batch |
| `at_least_once` | `false` | `true` (duplicates are possible) |
| SQL receipts / receipt polling | none | none |
| `native_quiver` capability | `{"supported": true, "enabled": false}` | `{"supported": true, "enabled": true}` |

Best-effort completion confirms bounded DFE admission, not Delta publication.
Delta failures after admission are surfaced through DFE Nacks, pressure,
and metrics. Clients receive no durable receipt IDs and have no receipt polling
or purge APIs. Reset, stop, and provider custody receipts are separate
operational evidence, not client delivery acknowledgements.

Durable completion confirms buffer persistence only, **not Delta publication**.
Durable admission waits, bounded by `limits.admission_timeout`, until the
durable buffer acknowledged every batch of the stream. Its acknowledgement
follows the write-ahead-log append, and `wal_flush_interval: 0s` makes it
follow an fsync, so an acknowledged stream survives a crash. A rejected batch
or the timeout fails the stream with a retryable `UNAVAILABLE` error; the
client must resend it, and batches persisted before the failure are still
delivered. A restart replays every unpublished batch, so delivery is
at-least-once rather than exactly-once.

## Delta and schema behavior

The DFE receiver uses `RemoteCatalogClient` against the remote Schema Catalog
for exact schema lookup before the first batch. SQL Server supplies only routing
and fencing state, not catalog schemas. Current
schemas pass through unchanged; historical nullable-append schemas reuse
source arrays and add only null arrays. The pdata envelope
(`arrowcol.flight@1.1`) preserves logical table, source/target catalog schema
versions, lease lineage, owner, fencing epoch, and the admitting collector's
`registration.instance_key`. The exporter writes the original arbitrary Arrow
batch through `arrow-deltalake`, which performs only its generic lossless
Delta physical mapping.

One bounded `BatchedTable` owner exists per logical table in the process.
Every commit rechecks the authoritative routing lease through the dedicated
fence worker. A failed commit retires that owner, so the next batch reopens
the table under the current lease. Shutdown stops Flight admission, drains
active streams while still processing DFE acknowledgements, forces pending
Delta batches, publishes final pressure, and then relinquishes registration.

## Native durable buffer

`config.quiver.yaml` places `processor:durable_buffer` between the receiver
and the exporter. The buffer persists `arrowcol.flight@1.1` record sets
unchanged and replays unacknowledged ones after a restart. Its settings:

| Setting | Environment variable | Profile default | Runtime effect |
| --- | --- | --- | --- |
| `path` | `ARROWCOL_WAL_PATH` | `/var/lib/arrowcol/quiver` | Startup-only; per-core persistent WAL and segment directory |
| `wal_flush_interval` | `ARROWCOL_WAL_FLUSH_INTERVAL` | `0s` | Startup-only; fsync cadence before acknowledging data |
| `retention_size_cap` | `ARROWCOL_WAL_RETENTION_SIZE_CAP` | `4 GiB` | Startup-only; total disk budget, divided evenly across cores |
| `max_age` | `ARROWCOL_WAL_MAX_AGE` | unset | Startup-only; expiry can delete unconsumed segments |
| `size_cap_policy` | `ARROWCOL_WAL_SIZE_CAP_POLICY` | `backpressure` | Startup-only; `backpressure` or lossy `drop_oldest` |
| `max_segment_open_duration` | `ARROWCOL_WAL_MAX_SEGMENT_OPEN_DURATION` | `1s` | Startup-only; delay before replay-visible segments |
| `poll_interval` | `ARROWCOL_WAL_POLL_INTERVAL` | `100ms` | Startup-only; downstream forwarding cadence |
| `initial_retry_interval` | `ARROWCOL_WAL_INITIAL_RETRY_INTERVAL` | `250ms` | Startup-only; retry backoff base |
| `max_retry_interval` | `ARROWCOL_WAL_MAX_RETRY_INTERVAL` | `2s` | Startup-only; retry backoff ceiling |
| `retry_multiplier` | `ARROWCOL_WAL_RETRY_MULTIPLIER` | `2.0` | Startup-only; exponential retry multiplier |
| `max_in_flight` | `ARROWCOL_WAL_MAX_IN_FLIGHT` | `1000` | Startup-only; maximum downstream bundles in flight |
| `otlp_handling` | `ARROWCOL_WAL_OTLP_HANDLING` | `pass_through` | Startup-only; `pass_through` or `convert_to_arrow` |

Before the controller starts, the collector writes the effective settings to stderr as compact `arrowcol_wal_effective_config <JSON>` lines: an `instance` record for each durable buffer on each core it will run on, identified as `<group>:<pipeline>:<node>:<core>`, followed by the `aggregate` of every instance so far. A repeated identity fails startup, and no record includes the storage path. `durability_class` is derived as `lossy_eviction` when `max_age` is set or `size_cap_policy=drop_oldest`; otherwise a nonzero flush interval is `fsync_batched`, and zero is `durable`. The aggregate reports the weakest instance class. The defaults above retain the durable behavior. A nonzero flush interval can lose acknowledged data not yet fsynced; expiry and `drop_oldest` can discard unconsumed data.

The processor does not expose Quiver engine settings for WAL max size, rotated-file count, rotation target, segment target size, or segment stream count. Validation rejects them, and any other unknown field, rather than parsing and ignoring them. It also rejects out-of-range runtime controls, for example a zero interval, a `retry_multiplier` outside `1.0..=10.0`, or a `poll_interval` that is not shorter than the 5 s ownership heartbeat. The processor's supported `max_segment_open_duration` controls time-based finalization, not segment size.

Restart recovery depends on a stable identity: run the restarted process with
the same `registration.instance_key` (`ARROWCOL_INSTANCE_KEY`) and the same
Quiver volume. Routing hands a dead predecessor's leases to its
same-instance-key successor. Until then, replayed batches are refused
transiently and retried; afterwards the exporter rebinds them to the
successor's lease and publishes them. A batch the exporter refuses
permanently (for example a malformed envelope) is dropped by the buffer.

`/v1/pressure` adds the durable backlog (batches the buffer acknowledged to
this process that are not yet published or permanently refused) to the
global and per-table buffered counters and reports it as `quiver_state` and
`quiver_pressure_bps` against the `registration.buffered_*_limit` values.
`native_quiver_buffered_{bytes,rows,batches}` expose the backlog alone, and
the `arrowcol_dataflow_*` Prometheus metrics count durable admissions,
releases, admission failures, predecessor replays, rebinds, and deferrals.
Predecessor replays are not part of the restarted process's backlog.

## Container

`Dockerfile` is ready for local/CI builds and expects:

- `/run/secrets/arrowcol-app-password`;
- SQL Server DNS `sqlserver:1433`;
- remote Schema Catalog endpoint `http://arrowcol-catalog:8817`;
- writable `/onelake`; and
- for `config.quiver.yaml`, a writable `/var/lib/arrowcol/quiver` that is a
  persistent volume reattached to the restarted container.

The pinned `linux/amd64` runtime runs as UID/GID `10001`, keeps all five
embedded configs read-only, creates `/var/lib/arrowcol/quiver` writable by
UID `10001`, and exposes production readiness on port `32011`. Select the
durable topology with
`--config /etc/arrowcol-dataflow-rust/config.quiver.yaml`.
`image-smoke` validates every embedded YAML/capability graph, including
`config.auth-smoke.yaml` without contacting a validator, starts the
best-effort and durable memory topologies without credentials, and checks
readiness, the honest capability documents, and the Quiver WAL in the
default path. `publish` is clean-worktree guarded and writes its exact tag
manifest under `target/images/`.
