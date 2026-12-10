# loadtest

| Runtime contract | Current behavior |
| --- | --- |
| Collector | DFE Dataflow only; the Direct collector and Java Hive sidecar are retired |
| Schemas | Remote Schema Catalog (`http://arrowcol-catalog:8817`, maximum cache age `10s`) |
| SQL Server | Router routing/fencing only; no SQL catalog or delivery ledger |
| Flight completion | Best-effort admission by default; with `durable_buffer`, buffer persistence only—not Delta publication |
| Client delivery receipts | No durable receipt IDs, polling, or receipt purge APIs |
| Operational receipts | Reset, stop, provider custody, publisher-release and validation evidence remain distinct and required |

| Schema contract | Representation |
| --- | --- |
| DDL | Spark SQL `CREATE TABLE ... USING DELTA` |
| Timestamps | `TIMESTAMP`: Arrow microseconds with UTC timezone |
| SQL Server unsigned byte values | Spark `SMALLINT`, preserving the full 0–255 value range |

Every synthetic table has a required `customer_id STRING` first column. The
deterministic input interleaves 16 customers (`customer-0000` through
`customer-0015`) rather than pre-sorting the input. Dataflow receives
immutable encoded batches, including retries. The independent reader
returns complete row multisets with multiplicities for Kusto validation, without
sampling or truncation. Native validation packs disjoint whole ingestion
partitions into chunks of at most 256 distinct complete rows. It fails on a
changed snapshot, a single partition over 256 distinct rows, or more than 65,536
distinct rows across a table.

[![DFE-only platform architecture](../../docs/architecture/arrowcol-platform/diagrams/platform.png)](../../docs/architecture/arrowcol-platform/diagrams/platform.drawio)

The independent delta-rs oracle reconstructs partition columns from committed
`Add.partitionValues`, not directory names, and excludes uncommitted Parquet
files. `delta-inspect evidence <root> --table catalog.schema.table` returns a
captured snapshot plus its bounded row multiset. Local roots and explicit-table
`abfss://` roots are supported; cloud reads use the existing Azure CLI identity
and fail visibly without credentials. Deletion vectors are explicitly rejected.

`delta-inspect evidence-chunks <root> --table catalog.schema.table` instead
returns `{snapshot, corpus}`, with each table's corpus containing
`partition_column`, exact `expected_rows`, `partition_rows`, and
`chunks: [{partition_values, rows: [[complete_row, multiplicity]]}]`. Partition
strings are the exact committed values; chunks never overlap, and their union
equals the keys of `partition_rows`. Unpartitioned tables use one unfiltered
chunk. The legacy `evidence` command keeps its original 256-distinct-row limit.
Native cached and fallback validation checks every chunk and exact partition
counts under the unchanged fixed five-minute cached deadline; timeout is failure.

Failed admissions in `sent-batches.jsonl` retain sanitized client error
evidence, not durable delivery receipt IDs. Credentials, private identifiers
and control characters must not cross the client export boundary. Independent
committed-Delta observations, not successful Flight completion, establish
publication and row correctness.

## Standalone client tuning

`arrowcol-loadgen run` retains its existing `LOADTEST_*` settings. New flags use
`ARROWCOL_CLIENT_<UPPER_SNAKE>` (for example,
`--precompute-batches-per-table` / `ARROWCOL_CLIENT_PRECOMPUTE_BATCHES_PER_TABLE`).
All are startup settings; CLI values override environment values.

`--partition-by-ingestion-date` is opt-in and local-only: it initializes explicitly
selected `--table` paths under the existing writable `--dataflow-root` before
schema registration. Use a fresh run-owned root with no existing selected table
directories; existing tables are refused, never rewritten. Without the flag,
initialization remains unchanged.

For OAT's local preparation without starting a load, use the setup-only command
after building the binary:

```bash
cargo build -p arrowcol-loadgen --bin arrowcol-loadgen
target/debug/arrowcol-loadgen initialize-local \
  --partition-by-ingestion-date \
  --table telemetry.sqlserver.sqlserver_availability_replica_states \
  --dataflow-root /absolute/run-owned/state/dataflow
```

The command requires the opt-in flag and an existing absolute local root, creates
only the selected fresh table, then exits without Flight/catalog connections or
row sends. In the Compose OAT lifecycle the root must be the same run-owned
directory mounted read-write by `dataflow-1` at `/delta/dataflow`; this command
does not support ADLS or AKS.

| Controls | Behavior |
| --- | --- |
| `--lanes 0`, `--runtime-threads 0` | Use all available cores; lanes otherwise retain default `4`. Independent lanes continuously replenish one logical batch each, without a round barrier. |
| `--precompute-batches-per-table 0..16` | Default `0` generates on demand. `16` caches the complete existing seed cycle, removing generation, proof hashing and IPC encoding from steady-state sends. Partial caches generate misses with the original seed. |
| `--max-memory-bytes`, `--data-mode shared\|independent` | Default 512 MiB conservative corpus-plus-active-generation budget, not process RSS or transport memory. Shared immutable Arrow/IPC/proof data uses `Arc`; independent mode allocates identical proof-compatible copies per lane. Rejects an oversized reservation before generating the corpus. |
| `--batch-rows`, `--seed`, `--string-width`, `--entropy` | Existing row/seed controls; width `0` preserves existing values, otherwise up to 65,536 ASCII bytes for non-GUID/non-customer strings. Entropy `0..1` controls seed-varying positions, not measured Shannon entropy. |
| `--interval-us`, `--connections-per-worker` | Zero-default per-lane cooldown after logical completion; persistent channel pool per lane. Connections are round-robin, not extra concurrent streams; increase lanes for in-flight concurrency. |
| `--ipc-compression`, `--max-flight-data-bytes`, `--max-message-bytes` | `none` (default), `lz4_frame`, `zstd`; preserves the existing 31 MiB split target and the standalone stack's 32 MiB message bound. Receiver must support the codec/cap; no downgrade. |
| `--stream-window-bytes`, `--connection-window-bytes`, `--adaptive-window` | HTTP/2 defaults 1 MiB / 16 MiB / false. |
| `--connect-timeout-ms`, `--keepalive-interval-ms`, `--keepalive-timeout-ms`, `--keepalive-while-idle`, `--tcp-nodelay` | Connect timeout `0` inherits existing request timeout; keepalive defaults 10s / 20s / true; TCP_NODELAY true. Zero keepalive interval disables probes. Boolean flags take explicit true/false. |
| `--endpoint-concurrency-limit`, `--endpoint-buffer-size` | Per-connection bounds, defaults 256 / 1024. |
| `--max-attempts`, `--retry-window`, `--retry-initial-backoff-ms`, `--retry-max-backoff-ms` | Existing attempt floor/window and immutable retry identity remain unchanged. Backoff defaults 100ms exponential capped at 2000ms. Every physical attempt retains the original manifest evidence. |

`LOADGEN_CLIENT_EFFECTIVE_CONFIG` excludes identities, endpoints, secrets and
paths. `LOADGEN_CLIENT_PREPARATION` and `client-preparation.json` retain actual
decoded/encoded sizes, conservative memory reservation and preparation wall/CPU
time (caller-thread Linux CPU; null elsewhere).
`LOADGEN_CLIENT_METRICS` and `<scenario>-<phase>-client-metrics.json` separate
physical attempted/completed/error/cancelled-uncertain rows and encoded protobuf
payload bytes (not measured network traffic)
per lane, completed rate, cache hits/misses, generation/proof/encoding wall time,
and logarithmic send-latency percentiles. Phase totals include in-flight drain,
not exact shared measurement-window completions. Completion means validated
admission, never Delta commit or proof of generator saturation.

Arbitrary null fractions, cardinality/skew changes and dictionary-bearing
representations are unsupported for this proof workload. It deliberately keeps
16 customer rows times 16 seed variants within the independent reader's
256-distinct-row guard; GUID and timestamp normalization remain unchanged.

## Test fixture isolation

Tests that need repository ancestry allocate unique trees through
`test/fixture-directory.ts` under the already ignored `.temp/test-fixtures/`.
Each test removes only its own tree. Tests without ancestry requirements may
use OS temporary directories; Unix socket fixtures keep their short OS paths.
Do not create transient files under the test source directory: image tasks
check the entire worktree, including untracked files, while tests run.

From a clean checkout, run the loadtest tests with the regression monitor:

```bash
npx --no-install tsx projects/loadtest/test/check-fixture-isolation.ts -- npx nx run loadtest:test
```

The monitor checks `git status --porcelain=v1 --untracked-files=all` before,
throughout, and after the command, and fails on any observed change or test
failure. The fixture allocator regression also verifies that live fixture
files are ignored and both repository lockfiles remain reachable.

## Fixed-window local functional rehearsal

`--validate --stress-plan <file>` runs real OPTIMIZE, checkpoint, and VACUUM LITE
jobs against `sqlserver_cpu_utilization` in the Dataflow pool while input runs.
The other twelve Dataflow tables are append-only controls. It retains the
ordinary all-thirteen-table final source/native checks and Explorer assertions.
This is a **local functional rehearsal**, not Azure stress/performance evidence.
Azure rejects this option before occupancy or workspace reset until a complete
ADLS physical-inventory adapter is available.

The version-one plan requires every field below. The source batch must also
match `--batch-rows`; layout overrides apply to the actual DFE source collector.
The current deterministic generator repeats sixteen complete payload rows,
so 8,192 physical rows do not imply 8,192 distinct oracle rows. The live reader
still enforces the unchanged per-partition and whole-corpus guards.

```json
{
  "version": 1,
  "durationSeconds": 180,
  "waveIntervalSeconds": 60,
  "operationTimeoutSeconds": 40,
  "startupTimeoutSeconds": 300,
  "sampleTimeoutSeconds": 10,
  "fixture": {"batchRows": 8192, "rowGroupRows": 512, "pageRows": 128},
  "limits": {
    "minimumCycles": 3,
    "minimumSamples": 4,
    "minimumDriverRowsPerSecond": 100,
    "maximumBacklog": 1000,
    "maximumRssBytes": 4294967296,
    "maximumPhysicalBytes": 10737418240,
    "maximumRelativeTrend": 0.1,
    "maximumRelativeVariation": 0.2
  }
}
```

These are example limits, not demonstrated capacity or a successful run.
The immutable window starts only after the actual Dataflow CPU table has committed
nonempty source files, a physically measured multi-rowgroup file, and at least
two small files in the newest eligible closed partition. Readiness mirrors the
service's minute-granularity OPTIMIZE rules: the newest partition is protected
even when closed, `latest-partitions=1`, and the target/small-file sizes are
128/64 MiB. A declared warmup such as `--warmup 120s` can form this fixture;
warmup and readiness must fit the original absolute startup deadline.
`stress-readiness.json` records actual readiness time, snapshots, layout hashes,
and the generator lifetime. Before starting, the remaining measured input must
cover the entire immutable window plus the final sample budget; insufficient
input fails before a window is created. Neither deadline is extended.
`driver-progress.json` is atomically replaced every
second with run identity, phase start/duration/monotonic remaining milliseconds,
actual scheduled logical rows, send-policy failures,
and admission failures. Scheduled input is a pace counter, **not ACK
accounting or a correctness oracle**. Per-wave source snapshots, structured
operation reports, complete measured-root inventories, raw numeric resource
evidence, samples, and the one verdict are retained in `results/stress-*`.
Source Parquet footer captures must prove multiple row groups before the first
wave. The first Dataflow OPTIMIZE must actually reduce file count through
replacement; a no-op cannot qualify that fixture. Complete-row oracle limits
remain 256 distinct rows per partition and 65,536 per table, with no truncation.

Samples retain their real acquisition timestamps. The predeclared sample budget
is also the maximum endpoint lateness; an early final sample cannot shorten the
window. Input cessation, unavailable counters, operation/sample timeout,
unexpected restart, OOM, exhausted source delivery, or unstable measured
resources cannot pass. The controller never extends the window or retries until
green. Docker CLI termination is not container termination: owned maintenance
containers require the current runtime's ownership token and Compose identity
before cleanup by immutable container ID. Stopped failures remain available for
private Docker-log diagnosis; unverified containers are never stopped.
Raw independent-reader stderr is retained only in an owned mode-0700 gitignored
scratch directory outside `results`, with mode-0600 files. The public result
tree retains fixed failure classes, not raw stderr or private diagnostic paths;
a `.private.log` filename alone is not an artifact-publication boundary.
Only the latest capture's final 64 KiB of stderr is retained, independently of
the complete, untruncated JSON row oracle. This private custody lasts until the
next ownership-checked load-generator scratch reset; preserve a needed failure
privately before starting another run. Its bytes remain in staging accounting,
without exporting its path.

New stress plans may bind a complete `generator` declaration containing
`warmupSeconds`, `measureSeconds`, and `captureSettleSeconds`. CLI warmup and
capture-settle values must match; an omitted CLI measure uses the declared
measure, while an explicit mismatch fails before reset. This declaration is
part of the immutable plan, not a revision of an earlier run's evidence.
`stress-input-budget.json` records the full warmup-plus-measure lifetime and
separate startup, window, and final-sample budgets. A long declared lifetime
never substitutes for the actual remaining-input checks before window start.

Provenance records sizes and SHA-256 identities for the selected host loadgen,
SDK generator and reader, plus the mounted helper copies. Mounted copies
must match the selected host artifacts; the identities are checked again after
stack startup. Helper filesystem paths are not exported. These hashes bind
actual artifacts, not a claim that a build was fresh or source-correct; cold
source-specific build and source pre/post receipts remain required.

Physical accounting includes all files under the declared source, tenant,
checkpoint, WAL, router-state, and generator-staging roots: JSON history,
checkpoints, uncommitted/orphan Parquet, and staging are not omitted. Logical
file bytes and allocated blocks are separate; hard links are deduplicated.
SQL/Kusto volumes and Docker layers are **not** included, and collector RSS
covers only the Dataflow source process. There is no whole-system physical plateau
claim: checkpoint appId growth and retained JSON can legitimately fail the
declared stability limits. Seven-day VACUUM may be a measured no-op on fresh
data, not reclamation evidence. PURGE, short-retention/prune-log, tenant replay,
and their post-maintenance exact oracle gates remain separate pending scenarios.

```bash
npx nx run loadtest:run -- --warmup 2m --concurrency 8 --batch-rows 1024
```

This starts a fresh routing SQL Server, remote Schema Catalog, router, DFE
Dataflow collector, Kusto emulator, [kusto-explorer](../kusto-explorer/README.md) query
UI, and monitoring stack, then sends Arrow batches to Dataflow
across all 32 tables. Kusto provides live functional inspection of committed
output. Native Delta external-table/QAP validation is the default target.

**A start replaces only a previously sealed, validated local attempt.** Its
corpus and evidence must be verified in the private per-attempt archive before
SQL and Kusto volumes or ephemeral tables/results can be deleted.
Failed, interrupted, nonvalidated, Azure or unmarked legacy attempts block
reset and retain their original data. Other Docker projects and workspace
files are left alone.

The test runs until **Ctrl+C**. Stopping the generator leaves the stack running
so you can inspect the charts and output; that unsealed attempt blocks the next
start rather than allowing its evidence to be silently reset.

To start again after such an attempt (including every Azure run), acknowledge
the discard explicitly:

```bash
npx --no-install tsx projects/loadtest/src/main.ts --discard-unsealed
```

It stops this workspace's stack, then moves each unsealed attempt root intact
to `.temp/loadtest-discarded/<timestamp>/` (nothing is deleted; sealed attempts
stay in place). The next start then resets the Docker volumes as usual. It does
not touch Azure: if an Azure attempt left occupancy or publisher registrations,
use `npx --no-install tsx infra/azure/bootstrap.ts recover` as described in `infra/azure/README.md`.

## Fenced Azure schema bootstrap

Infrastructure provisioning invokes:

```bash
cargo run --locked --quiet --package arrowcol-loadgen -- initialize-azure \
  --manifest "$ARROWCOL_AZURE_TABLE_MANIFEST"
```

Private environment inputs are `ARROWCOL_AZURE_TABLE_ROOT`,
`AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_CONTAINER`,
`AZURE_STORAGE_CHECKPOINT_CONTAINER`, and the captured
`ARROWCOL_EXPECTED_RESET_GENERATION`. The root must be a credential-free
`abfss://` URL inside that account/container. The storage authority must remain
owned and **fenced** during initialization; this command cannot acquire a data
writer or bypass the reset fence.

The canonical registry initializes the Dataflow pool/all 32 schemas with required
`__arrowcol_ingestion STRING` partitions. Core normalization runs exactly once,
including timestamp companions. Existing compatible roots are preserved.
Only after all 32 roots succeed is the `{name, relative_path}` JSON manifest
written; paths such as `dataflow/telemetry/sqlserver/sqlserver_active_sessions`
are relative to `ARROWCOL_AZURE_TABLE_ROOT`, including any private isolated-run
prefix. Initialization does not insert data or prove Azure/QAP readiness.

### Held single owned-run setup

`arrowcol-loadgen initialize-owned-run-table --plan <private-plan.json>` validates
the allocation, then **HOLDs before authentication or publisher admission** unless
both `--storage-bridge-input <private-bridge.json>` and `--storage-bridge-stdio`
are supplied. There is no direct-network fallback or bypass flag. This is not a
replacement for `initialize-azure` and changes no defaults.

| Plan binding | Required value |
| --- | --- |
| `account`, `container` | Exact selected ADLS account/data container; credential-free `abfss` roots |
| `campaign_id`, `run_id`, `generation`, `owner_id` | Canonical lowercase UUIDs, retaining the captured generation and original publication owner |
| `campaign_root`, `run_root` | Canonical URLs ending `/campaigns/<campaign_id>/` and `/campaigns/<campaign_id>/runs/<run_id>/` |
| `table`, `partition_by_ingestion_date`, `fencing_token` | `telemetry.sqlserver.sqlserver_availability_replica_states`, `true`, original positive token |

Explicit bridge mode requires owner-private regular JSON files. The strict bridge
input contains `authority` (the existing `StorageBridgeAuthority`) and
`original_deadline_unix_ms`; authority must match the plan and retain the original
deadline. `table_root_url` is the exact canonical selected table URL with trailing
slash, **not the run root**. Dedicated stdin/stdout carry unchanged StorageBridge
response/request frames; no tokens, auth headers or SAS belong in these files or
frames. Stdin/stdout must be Unix pipes or local Unix sockets (including Node child
stdio); nonblocking I/O and terminal-frame writing retain the original deadline
even with an open, silent parent.
A versioned `kind: "owned_run_table_receipt"` frame is emitted only after
Kernel readback **and completed normal publisher drain**. It preserves the same
authority/deadline and contains the existing setup receipt.

The explicit-transport library body uses normal `ready-v1` publisher admission,
not bootstrap/reset. It creates only `dataflow/telemetry/sqlserver/` plus the
selected table beneath the run root. Kernel creates version0 with no data files;
the original publication fence runs at the actual schema commit. Nonempty roots,
collisions, stale authority and uncertain outcomes cannot succeed. Its creation
readback is provisional until clean publisher drain. This is source/offline
delivery, not live qualification: offline fixture receipts are not live evidence;
shared registry/lease/drain effects require reviewed per-operation parent
coverage and separate execution clearance.

## Options

| Option | Meaning | Default |
| --- | --- | --- |
| `--mode` | Select `local` disk/emulator or `azure` ADLS/Azure Kusto together | `ARROWCOL_MODE`, otherwise `local` |
| `--warmup` | Warmup before measurement | `30s` |
| `--concurrency` | Concurrent sending lanes | `4` |
| `--batch-rows` | Rows per Arrow batch | `8192` |
| `--measure` | Stop after a finite measurement, such as `5m` | Until Ctrl+C |
| `--validate` | Check Delta snapshots and native Kusto data after the generator finishes | Off |
| `--final-compaction` / `--no-final-compaction` | Enable or explicitly opt out of post-release local compaction; explicit Azure enablement fails before startup | On for validated local runs; unchanged/off for Azure |
| `--quiver` | The DFE collector persists every batch to [Quiver](#disk-persistence-with-quiver) on local disk before acknowledging it, then publish to Delta from disk | Off |
| `--crash-after` | With `--quiver`, wait at least this long after persistence starts, then require an outstanding batch before `kill -9`; restart and require replay from disk | Off |

Azure mode reads private `.env`, then `.env.azure`, with explicit inherited
environment taking precedence. It requires the configured owned ADLS root,
account, data/checkpoint containers, Kusto URI and database; it never falls back
to another subscription or to the emulator. Each run uses isolated roots below
the configured private prefix. The runner acquires occupancy before cloud work
and stops its owned writers before releasing it. Missing authorization is a
failure, not successful skipped qualification. Real Azure QAP qualification is
separate from local emulator functionality and remains unverified until a live
authorized run produces the required observations.

For `--mode azure --validate`, pass a bounded window such as `--measure 2m`.
Each run rebinds the 13 Dataflow Azure external tables to its isolated root after the
collector starts (about 40s), so measurement must outlast that rebind for every
table to be observed live; and validation (frozen snapshots plus native QAP
table oracles) shares one fixed 10-minute phase budget, so a long continuous run
produces more data than Azure Kusto can verify in time. Ctrl+C still stops a
continuous Azure run cleanly; the read-only QAP helper finishes its own bounded
probe rather than being interrupted.

Azure collector images must include the shared pinned CLI installer from
`infra/docker/install-azure-cli.sh`. At runtime the runner makes a separate
writable Azure CLI config copy for each collector, loadgen, infra helper, tenant
stream and maintenance service, below the ignored
`onelake/benchmark/latest/azure-cli/` directory. Directories are mode `0700`,
files `0600`; collectors use the invoking UID/GID. The host cache is never
mounted into a collector, and config/credentials never enter an image or its
build context. Copying config is not proof of valid cloud authorization:
token refresh and owned storage access must still succeed.

To stop only this workspace's loadtest without deleting its data:

```bash
npx --no-install tsx projects/loadtest/src/main.ts --stop
```

Successful stop emits one JSON receipt with `stopped:true`,
`scope:"workspace-owned-loadtest"` and `dataPreserved:true`. This local stop is
not a distributed fencing guarantee: Azure reset must also enforce the owned
checkpoint-container metadata fence and occupancy CAS.

### Qualification evidence

Correct query counts alone do not prove an accelerated index is ready.
Qualification must record native QAP cache state/statistics and compare both
cached and one-second `MaxAge`-overridden queries with the complete independent
Delta row multiset. Historical `fallback` report fields identify the overridden
query, not proof of a physical-source read: Kusto may still use an index refreshed
within that age. Positive counts during generation and final native acceleration,
hydration, version and row-correctness assertions remain separate required gates.
Generation-active `live_tables`/`live_observed` mean positive rows were returned
by the one-second override query during measurement, not that those rows were read
from physical Delta files at query time.
Query logs report `read_path: remote-reads-observed` only when native
`external_data.iterated_artifacts` or `downloaded_items` is positive. Missing or
zero counters report `unproven`: they prove neither remote reads nor acceleration.
The final `fallback.read_path` explicitly records `not-established-by-max-age`.
`MaxAge` limits acceptable index staleness; it is not a refresh-cadence guarantee.
OPTIMIZE rewrites require reacceleration, which is not
by itself proof of a whole-table reset.
See the public [query acceleration policy](https://learn.microsoft.com/en-us/kusto/management/query-acceleration-policy)
and [troubleshooting guide](https://learn.microsoft.com/en-us/kusto/management/query-acceleration-troubleshooting-guide)
for supported table features, cache limits and unhealthy-catalog behavior.

For isolated Azure runs, the runner writes the same canonical 32-table Dataflow manifest
without mutating storage (`arrowcol-loadgen azure-manifest --manifest PATH`),
then reconciles external-table bindings while generation is active. The
infrastructure helper has a fixed 120-second absent-log wait and distinguishes
not-ready logs from authentication, ownership or malformed-log failures; there
is no general retry-until-green loop. Occupancy exports the actual ready
`ARROWCOL_RESET_GENERATION`, and the runner reloads that private environment
before starting the DFE collector. A run UUID is not a storage generation.
Cloud cleanup stops all owned services, permits a bounded five-minute drain,
and refuses occupancy release after a forced, OOM or unverifiable mutator exit.
This exit check is not proof of registry closure: the infrastructure release
must independently require an empty same-generation publisher registry. Unknown
drains retain occupancy and registrations; no force-clear is attempted.
The same captured post-occupancy environment is used for both benchmark and
release, even if a private env file changes later. Reconciliation owns a Linux
process group, so its bounded deadline/interrupt also drains Azure CLI wrapper
descendants. Any failed reconciliation retains occupancy for authoritative
reconciliation; process exit alone is not proof of mutation completion.

The optional `tenant` and `maintenance` Compose profiles use the real
`arrow-tenant-stream` and `delta-maintenance` images, both included in
`loadtest:build` (and therefore the E2E image closure). The DFE collector and both
services use `init: true` to reap CLI descendants. Tenant sources are read-only;
its writable sink and checkpoint use separate directories. Azure replaces
source, sink, checkpoint and maintenance roots and mounts a separate private
CLI config for each service. Profiles are not started by ordinary baseline runs.

Local maintenance sees disposable loadtest roots under `/tmp/arrowcol-stress`.
This mount alone does **not** authorize short-retention VACUUM: the table must
also have the core's explicit disposable-test marker and the invocation must
opt in. The profile defaults to real OPTIMIZE only. Normal and Azure VACUUM keep
the seven-day retention floor; a fresh cloud run without aged tombstones cannot
claim physical-cleanup or steady-state evidence. Source layout qualification
sets `ARROWCOL_LAYOUT_ROW_GROUP_ROWS=512` and `ARROWCOL_LAYOUT_PAGE_ROWS=128`
on the actual DFE collector; ordinary defaults remain 16384/2048.

The fixed-window stress evaluator requires both operation cycles and export
samples at the same declared maintenance-wave phase. It rejects missing
telemetry, counter resets/jumps, driver stalls, unexpected restarts/OOM,
exhausted retries, resource ceilings and unstable trend/variation. Independent
operation evidence must show net file reduction with unchanged row multisets
for OPTIMIZE, and actual physical reclamation without removing active files for
VACUUM. These evaluators do not turn an unexecuted or timed-out scenario into a
pass; local component tests do not establish Azure QAP behavior.

The DFE collector defaults to a two-CPU quota (`LOADTEST_CPUS`) and bounded buffer limits: 128 MiB overall,
32 MiB per table, and 32 MiB per flush. SQL Server defaults to a 16 GiB memory
budget. The Kusto container has a separate 6 GiB memory limit. Keep host memory
available for the other services.

OAT local mode preserves the worker-count/quota coupling when
`platform.local.collector_cpu_quota` is unset. Set it to a positive decimal CPU
count or `"unlimited"` to vary quota independently of `dfe_worker_concurrency`;
`collector_cpus` controls CPU affinity only. Effective quota and measurement
throttling counters are recorded in each result's `cpu_quota` evidence.

The 6 GiB default is a container ceiling, not a measured safe working set.
Serial heavy-query admission does not reclaim the emulator's retained engine
memory or bound other clients. Most other Compose services have **no container
memory limit**; SQL Server's 16 GiB setting is an internal engine budget, not a
container limit. There is therefore no finite aggregate Compose memory ceiling.
The public-repository E2E job uses `ubuntu-24.04`, whose standard runner has
[16 GB RAM](https://docs.github.com/en/actions/reference/runners/github-hosted-runners).
Do not size it as though each unbounded service consumes zero. A historical, pre-retirement
functional development run reached 3.855 GiB of idle Kusto cgroup usage and
nearly 4 GiB during serial validation. Its recorded simultaneous benchmark-project
working-set peak was 7.811 GiB; adding 2 GiB for the 6 GiB Kusto ceiling gives
9.811 GiB. CI has no development workspace container, so its 7.178 GiB residency
is excluded from this workload sizing. This leaves approximately 6 GiB of the
documented 16 GB runner RAM (5.09 GiB if interpreted as decimal GB) for the OS,
Docker and host runner/validator. This historical sizing motivated the 6 GiB
default; it is not a measurement of the current DFE/catalog-only topology and does not bound future growth in the other services or claim a
qualification pass at the increased limit. `KUSTO_MEMORY_LIMIT` remains the
explicit override.

To change the SQL budget (in MiB):

```bash
SQLSERVER_MEMORY_LIMIT_MB=8192 npx nx run loadtest:run -- --warmup 2m --concurrency 8 --batch-rows 1024
```

## Disk persistence with Quiver

```bash
npx nx run loadtest:run -- --quiver --measure 2m --crash-after 30s --validate
```

| Mode | Flight completion means | Publication evidence |
| --- | --- | --- |
| Default | Best-effort bounded DFE admission | Independent committed Delta snapshot/row observations |
| --quiver | durable_buffer appended and fsynced every batch | Still requires independent committed Delta observations |

Quiver sits before the Delta exporter under dataflow-state-1/quiver/core_N/.
Its acknowledgement confirms **buffer persistence, not Delta publication**.
Clients receive no durable receipt IDs and cannot poll or purge delivery receipts.
An fsync per acknowledgement costs throughput. Watch Grafana's Quiver panels
for disk usage, backlog, persistence and drain rates.

--crash-after waits at least the requested delay after persistence starts,
then waits for a positive Quiver backlog while load is still running (up to
10 minutes). It fails without killing if there is no outstanding work to replay.
The final backlog scrape runs after process-identity capture, immediately before
the kill command with no intervening logging or Docker inspection. This narrows
but does not eliminate the scrape-to-SIGKILL race; a drained-before-kill run still
fails unless actual replay is observed.
It sends SIGKILL to the DFE collector without a drain, then restarts
it with the same WAL and instance key. Replayed batches rebind to the successor's
table leases. The generator retries through the outage; failed generation is
retained in run-error.json and fails the run, not a receipt-drain loop.
results/quiver-recovery.json records the outage, persisted backlog and replay
counts. Recovery must be observed; acknowledged rows still require independent
Delta validation. Default best-effort admission is not an all-rows guarantee.
At-least-once submissions can duplicate; stable publication identities and exact
committed row multisets, not ACK counts, are correctness evidence.

## Per-attempt evidence custody

`reader-build` waits for the existing loadtest lint and test targets before
installing the static helpers. This also applies to standalone reader/build
requests and the shared Rust build target: Cargo tests must finish writing
their normal binaries before static installation and E2E helper staging.
It also waits for the existing SDK generator lint, build, test, compatibility
and package-artifact targets. Their generation/check/package chain invokes
`cargo run` against the same host generator binary, so standalone reader/build
requests now include that SDK generation and generated-package validation cost.

A successful **validated local** attempt now stops its owned router only after
the actual Grafana, native validation and Explorer gates have finished, all
generator/helpers have returned, observer/sampler shutdown and diagnostics have
completed, and the original source/maintenance/tenant mutators are reverified
as cleanly stopped. The catalog and router are not kept live after qualified success.
Other live writable mounts into the corpus are refused; read-only Kusto
source mounts are permitted. No measurement window, query or evidence threshold
changes.

Before that attempt can be reset, its corpus (including tenant/checkpoint/WAL
state), results/validation/Grafana evidence, source/lockfile provenance, selected
source-bound image identities and three selected helper executables are copied
and content-verified under the workspace's private
`.temp/loadtest-attempt-evidence/<attempt-uuid>/`. This path is outside **all**
benchmark reset directories. Only the exact run's reader stderr diagnostic
files are included from loadgen scratch; secret scratch, environment and
credential files are never archived. The archive is private (0700 directories,
0600 files), contains potentially sensitive diagnostics and must **not** be
committed or uploaded wholesale as a public artifact.

The selected local image targets pass `VCS_REF={gitSha}` and require a clean
Git worktree, matching the existing publication metadata policy. Tags, Dockerfile
contents, build contexts and runtime behavior are unchanged. Archived OCI
revision labels and inspected image/container IDs identify those builds, not a
cryptographic Docker-context attestation. Git cleanliness does not cover ignored
files that Docker includes or prove absence of source mutation during a build.
The existing `target/images/*-load.txt` files are tag lists, not full build
receipts or context digests.

The bounded copy uses 1 MiB stream buffers, at most 100,000 inventory entries,
16 GiB of files, a 256 MiB manifest and 300 seconds of post-attempt work. Files
and directories are synchronized before an exclusive atomic seal is published.
At seal time every selected original and helper identity is checked before and
after copying. Before reset, all private archived bytes and permissions are
reverified, and the original corpus must still be unchanged. Rebuilding an
external helper or changing an external lockfile/diagnostic does not invalidate
its already sealed copy; those archived bytes remain immutable.
Symlinks and special files are refused, except for metadata about the one
configured, stopped router upgrade socket: it is neither opened, copied nor
deleted and is **not restorable**. Kusto's named volume/native cache is **not**
exported or claimed to be a consistent database image; the preserved native
evidence consists of the original validation/export receipts and source corpus.

Failures, interrupted starts, nonvalidated or Azure attempts remain **unsealed**:
their original roots are retained and the next reset refuses before any process
signal, Docker mutation or deletion. There is no automatic failure archive or
unsafe retry. A missing, partial, altered or stale seal likewise blocks reset;
the original attempt and any private partial archive remain for diagnosis.
Existing legacy roots without an attempt marker are never adopted or silently
deleted. Consecutive required Nx E2Es therefore preserve the first qualified
attempt synchronously before the second can reset its ephemeral runtime.

## Watch and inspect

- **Grafana:** <http://localhost:3000/d/arrowcol> (`admin` / `admin`).
- **SQL Server:** `localhost,14333`, username `sa`. Startup prints the location, not the contents, of the private
  password file: `projects/arrowcol-infra/secrets/sqlserver-sa-password.txt`.
- **Portainer:** <https://localhost:9444>, username `admin`, authenticated with the SQL Server
  password in that file. Startup prints the credential file location without revealing
  its contents. The local certificate is self-signed.
- **Kusto:** <http://localhost:8080>, database `loadtest`, no authentication.
  This is an HTTP query endpoint, not a browser UI.
- **kusto-explorer:** <http://localhost:8090>, a browser KQL workbench with the
  `loadtest` database preselected. Its server reaches Kusto at
  `http://kusto:8080` over the Compose network.
- **Logs:** `docker logs -f rust-playground-loadtest-latest-dataflow-1-1`

Use `SQLSERVER_PORT`, `GRAFANA_PORT`, `PORTAINER_PORT`, `KUSTO_PORT`,
`KUSTO_EXPLORER_PORT`, `LOADTEST_ROUTER_PORT`, or `LOADTEST_CATALOG_PORT` to
override host ports. Published ports bind to host loopback only. A host-run
load generator uses the router and catalog loopback ports; inside the devcontainer,
the runner uses the emulator's allocated `10.89.x.50:8080` address instead of
`localhost`; the host connection remains `http://localhost:${KUSTO_PORT:-8080}`.
Do not copy the password from its private file into shared logs.

Output is always under `onelake/benchmark/latest/`:

```text
dataflow/                 DFE Dataflow Delta tables
catalog-state/            Remote Schema Catalog state
results/                  Metrics, manifests, diagnostics, and validation output
dataflow-state-1/quiver/  Dataflow Quiver WAL and segments (--quiver)
```

The runner prints the absolute Delta paths at startup. It samples memory,
threads, readiness, and row counters while the generator is running.

## Live Kusto inspection

The emulator requires Linux/amd64 Docker, a CPU supporting SSE4.2/AVX2, and
sufficient host memory. Its first image download is over 1 GB compressed. The
Compose service pins an immutable digest of Microsoft's documented
`mcr.microsoft.com/azuredataexplorer/kustainer-linux:latest` image and leaves its
startup command unchanged. It configures `ACCEPT_EULA=Y`; running this target
therefore accepts the [Microsoft emulator license terms][emulator-install].
The emulator supports HTTP only, without Microsoft Entra authentication.

The database is `loadtest`. Each of the 13 fixture table names appears as
`dataflow_<sqlserver_table>`, for 13 native Delta external tables. For example:

```kusto
external_table('dataflow_sqlserver_wait_stats')
| take 5
```

Committed Parquet files become queryable incrementally while generation runs.
Local external tables are first bound after their first committed data files,
not the catalog's empty CREATE commit; readiness of the cluster
does not establish cache eligibility. Native QAP uses `MaxAge=00:01:00`;
validation waits within its declared timeout for actual eligible cache statistics
and checks both the cached query and the one-second `MaxAge` override against the oracle.
The native cached gate keeps a fixed five-minute deadline, shortened to the
remaining absolute validation budget. The runner retains its 600-second hard
backstop and gives validation 570 seconds, reserving 30 seconds for a failed
report. The existing eight-minute Kusto-command limit also remains in force.
The separate clean-mutator stop budget remains five minutes and is not extended
by cache convergence.

Snapshot capture for Dataflow and table-oracle preparation run across tables.
Blocking decode/hash jobs share one process-wide CPU cap sized from available
CPUs; file-level decoders do not create nested workers inside those jobs.
Kusto data queries have a separate two-request admission cap shared by client
clones, independent of CPU decoding. Full-multiset, partition and row-count
scans additionally share a one-request heavy-query cap: two concurrent scans
already exhausted the local emulator's memory during development. Schema
queries may still use both data-query permits; management observations do not
consume query permits. The caller's absolute deadline includes both admission
queues; query errors still fail immediately without retry. Query evidence
records both admission caps, the heavy-query classification, total queue and
request durations, and query text bytes. These are client-family bounds, not
cluster-wide guarantees against memory pressure from other processes.
The independent reader still reads each captured file twice: the first pass
builds the snapshot hashes, and the second constructs the exact bounded corpus
and verifies those hashes. Snapshot hashes alone cannot replace decoded rows
needed for Kusto's exact multiset predicates. Frozen inventory checks, all 32 Dataflow
fallback and accelerated checks, and deadline rejection remain mandatory.
`validation.json` and `kusto-validation.json` include `timings` with Unix start
times, elapsed milliseconds and outcomes for phases, snapshot tables and Kusto
schema/corpus/fallback/policy preparation. Cancelled work is not reported as
passed. Validation only inspects an existing local Kusto database; it never
creates or attaches one.
The emulator sizes its query-acceleration workers from visible cores
(cores x 0.5: 2 on a 4-CPU CI runner, 16 on a 32-CPU devbox). Final compaction
rewrites every table shortly before the fixed cache deadline, so local
bootstrap pins the pool with `.alter-merge cluster policy capacity` to 16
workers (`ClusterMaximumConcurrentOperations=16`,
`CoreUtilizationCoefficient=16`) regardless of host cores. Validation reads
`.show capacity` and fails with the named `local_qap_capacity` guard unless
`QueryAcceleration` reports exactly 16; it never alters the policy itself.
Azure capacity is never altered.
Timestamp `__unix_nanos` companion columns retain the original
integer nanoseconds; Kusto `datetime` alone is not nanosecond-exact.

To inspect an external table from the Docker host:

```bash
curl --fail-with-body --silent --show-error \
  "http://localhost:${KUSTO_PORT:-8080}/v2/rest/query" \
  -H 'Content-Type: application/json' \
  -d '{"db":"loadtest","csl":"external_table(\"dataflow_sqlserver_wait_stats\") | count"}'
```

For an interactive view, open kusto-explorer at <http://localhost:8090>. It lists
every table in its connections tree; run the same query there with **F5** and
chart it with `| render columnchart`. The browser talks only to kusto-explorer,
whose server queries Kusto through the Compose service name. No Azure
subscription or cloud credentials are required.

### Failures, validation, and retained data

Kusto starts and is probed separately from the mandatory routing-SQL/remote-catalog/DFE collector
startup. The readiness probe is `POST /v1/rest/mgmt` with
`{"csl":".show cluster"}`, without requiring the database to exist yet.
An image, startup, readiness, or synchronization failure does **not** stop
ordinary collector load generation. The runner prints an explicit
`Kusto DEGRADED` outcome rather than claiming the full integration succeeded;
an ordinary run may still exit successfully.

`--validate` and `loadtest:e2e` require real post-run KQL correctness assertions
for all 32 Dataflow tables and an in-run live-query observation. They fail if Kusto is
unavailable, incomplete, inconsistent, or unverifiable. Counts are compared with
each pool's captured Delta snapshot, not with acknowledgements or an assumption
that the two pools have equal physical row multiplicities.

They also require the kusto-explorer UI gate. After the KQL assertions pass, the
runner starts a Playwright browser container (Compose profile `ui-gate`) on the
stack's network and drives `http://kusto-explorer:8080` like a user. The gate
explicitly expands the External tables folder when collapsed, then
checks the configured cluster is `http://kusto:8080`, the connections tree lists
all 32 Dataflow tables, and the per-table row counts exported from the UI match
`kusto-validation.json`. It also runs a management command and a column chart,
and fails on any browser console error. In ordinary runs, a kusto-explorer
startup failure is only a warning.

Validation first drains publication and collects live Grafana health/plot
evidence while mutators remain running. It then cleanly stops **all** source,
maintenance and tenant mutators and records run-bound drain receipts. Validated
local runs then execute `publisher-release`, followed by `final-compaction`,
before capturing the final immutable Delta versions and running the unchanged
cached/fallback correctness gate. `--no-final-compaction` passes the explicit
`--skip-final-compaction` request to the helper; skipped evidence is not a
successful compaction. The helper owns the compaction plan, bounded full-row
before/after comparison, final inventory and cooperative 300-second phase budget.
The runner's existing 600-second hard process backstop is unchanged; neither
deadline promises preemption of synchronous work or a guaranteed diagnostics reserve.

`publisher-release.json` is actual post-exit SQL evidence, not a local publisher
registry or reader-lease claim. The run's `routing.json` now includes its run ID.
Release requires exactly one same-run Dataflow publisher ID/key, each
durably stopped in `routing_collectors`, with no other ready/draining generation,
even if its heartbeat expired. Historical stopped/failed rows are allowed.
For the controlled Quiver crash only, `quiver-process-exits.json` supplies
positive historical process-death evidence: each UUID is read from the owned
collector's pressure endpoint, bound to its unchanged Docker process start,
and observed stopped with SIGKILL exit 137 before restart. A distinct successor
UUID and later process start must match the same-run publisher and the container
subsequently proved cleanly stopped. Missing, partial, cross-run or mismatched
proof fails closed; expired heartbeats alone remain insufficient. This does not
permit unrelated historical lease holders or an unclean current publisher.
Routing leases have only active/draining states and no clean-stop release path:
they may remain unexpired, but every holder must be a same-run stopped publisher.
Expiry is recorded as evidence, not used as release proof. The Dataflow proof
is routing stopped plus owned clean exit zero. There is no delivery-receipt
owner or receipt-state gate. Missing required routing rows fail closed.

`publisher-admission.json` binds that SQL report to the stack-start SQL container
ID/start time/image, same-run root, SDK binary digest and exact cleanly stopped
writer containers. Ownership and generations are re-inspected around the SQL
read. SQL release is never attempted before clean writer exit, and a release
failure prevents final compaction and validation. Azure does not enter these
local-only phases by default; `--mode azure --final-compaction` is explicitly
unsupported and fails before effects.
The read-only validator, Kusto and Explorer remain available; their lifetime
does not authorize occupancy release. Ordinary non-validation runs retain the
live stack. Stopped-mutator receipts are not distributed registry-close proof.

### Released-writer final compaction

The standalone `arrowcol-loadgen final-compaction` subcommand is intended between
the positive publisher-release gate and final validation. Lifecycle invocation
is runner-owned. It honors `LOADTEST_RESULTS` and `LOADTEST_DATAFLOW_ROOT`
(or `--results`, `--dataflow-root`).
Local compaction is on by default; `--skip-final-compaction` records an explicit
opt-out (`skipped=true`, **not** `passed=true`). Azure roots retain the existing
skip default; explicitly requesting `--final-compaction` on Azure fails visibly.
Only `abfss`, `abfs`, `az` and `https` roots select Azure behavior; Windows
drive paths and other non-Azure roots are treated as filesystem paths.

Before opening tables it requires `publisher-release.json` with `passed=true`
and the same nonnull `run_id` as `run-metadata.json`. It then uses Kernel active
snapshots and the core's `sealed_final` OPTIMIZE policy on exactly 32 canonical
`telemetry/sqlserver/<table>` directories in the Dataflow pool. This flag only changes
OPTIMIZE's newest/open-partition churn protection, not retention or authority.
No VACUUM, PURGE, checkpoint, log pruning, cache-policy reset or delta-rs mutation
is performed.

One cooperative **300-second** deadline covers preconditions, snapshots, exact
row comparisons, planning and applying. Operations are joined; a timeout never
abandons a mutator. Only the outer runner's process kill is a hard bound.
Every progress pass starts with fresh dry-run plans for all 32 Dataflow tables. At most
three progress passes are allowed, with no external retry on an operation error.
Success requires a final independent all-table plan with no unproven work,
zero backlog and zero skipped/protected partitions. A nonreducing/no-op commit
fails. A table may instead be proven layout-saturated: OPTIMIZE must return
no-op at the exact planned version, with every bin reported nonbeneficial,
zero mutations, outputs, attempts, collisions, retries, skips or interruption.
Each pass records these table/version/input proofs in `layout_saturated`.
The fresh final plan must match each saturated proof's version and plan ID or
exact input-file set; changes fail closed. Saturated tables are not reapplied.
Mixed passes still require strictly reducing commits from reducible work.

Complete logical rows, including committed partition values, are canonically
encoded using Arrow's row encoding and compared as exact multiplicity maps
before and after (not sampled, and not only hash equality). Guards fail with
their names: 4,096 active files and 8 MiB manifest strings per table, 256 MiB per
input file, 128 MiB decoded row groups, 16 MiB batches, 10 million rows and
65,536 distinct rows per table, 64 MiB retained canonical bytes per table and
256 MiB per complete snapshot. The before/after maps can coexist; these are
retained-data guards, not a process-RSS guarantee. Existing OPTIMIZE byte, row,
action, layout and decode limits also remain in force. Nothing is truncated or
replaced with a sample when a guard trips.

The phase atomically publishes a new, fsynced `results/final-compaction.json`;
it never overwrites existing evidence. The receipt includes `run_id`, `passed`,
`skipped`, errors, actual per-pass plans/reports, before/after versions and a
canonical-multiset digest/count per table. Invalid or unavailable run metadata
produces `passed=false`, `run_id=null` and an explicit error. If the budget
expires while preparing publication, failure evidence is published without
reapplying that expired deadline; completed commit reports are retained.
The receipt file is synchronized on every platform; parent-directory fsync is
Unix-only and skipped on non-Unix platforms. Each receipt has a unique
`publication_id`. Post-link cleanup or directory-sync errors atomically replace
that invocation's receipt with `passed=false`, after verifying its publication
identity, without retrying maintenance or rechecking the deadline. Replacement
failure reports both errors and does not overwrite another invocation's receipt.
Its per-pool
`pools.<pool>.validation_inventory` is exactly the validation inventory shape:
`{tables: {<dotted identity>: {schema, version, files}}}` with decoded sorted
relative paths. The validation owner must bind that inventory to its captured
snapshot; the subcommand does not modify the validator. Failed operations
retain prior commit reports and fail the command. This is row-preserving
physical compaction, not a promise of QAP convergence time.

The baseline Grafana gate is explicitly scoped to `source-sdk`: every one of
the seven Kernel/publication families must have actual samples from **each**
collector's OTLP resource, plus healthy live scrapes and individual source
counter/byte/duration/value/version panel screenshots paired with their exact datasource
queries. A baseline pass is not full service telemetry qualification.
All fourteen Delta operations time-series panels set Grafana's panel query
minimum interval to `2s`, matching the OTLP metric export cadence and the gate's
direct range queries. Without this override the LGTM datasource's `60s` default
can undersample short-lived maintenance series in the actual rendered plot.
The instant inventory table is unchanged; every returned time-series frame must
still contain at least three actual numeric samples in the same 300-second window.
The duration-distribution panel (`histogram_quantile`, panel 6) is the only
query that opts in to Prometheus `NaN` steps, which it returns whenever every
bucket rate in the window is zero, such as an idle drain tail. Its exact `NaN`
range values and Grafana's matching `null` plus `entities[].NaN` frame values are
counted (`nan_samples`/`nanSamples`, `sparse_series`/`sparseFrames`) and skipped,
but at least one series and one rendered frame must still carry three finite
non-negative samples. Infinities, negatives, malformed values and timestamp
disorder still fail, and required metrics never accept `NaN`.
`service-qualification` additionally requires real maintenance removals and
physical deletion, tenant skipping/checkpoint metrics and native QAP per pool.
Measured zero backlog/retries are
valid, but missing metrics never become manufactured zeroes.

Validation runs a read-only native QAP observer every ten seconds, with one
30-second authentication/query deadline and a separate 40-second owned-process
budget. At most two tables are observed concurrently; policy, statistics and
details remain serial within each table, and capacity is requested once after
all tables. Both lanes are polled by one parent task so response-artifact appends
cannot interleave; expiration drops all local request futures, but does not
prove immediate server-side query cancellation. This is a concurrency bound,
not a requests-per-second guarantee. Sanitized all-13-table observations and export receipts are retained in
`results/qap-observations/` and `results/qap-observer.jsonl`. It sends per-pool
completion, pending files, cached bytes, unhealthy catalogs and last-update age
to LGTM through OTLP. Missing measurements suppress their aggregate, not become
zeroes; qualification filters incomplete observations and observations older
than 45 seconds. These are state/lag observations, **not correctness or reset
proof**. Azure observation uses a seventh isolated writable private CLI cache.
The observer finishes before cleanup/release; observation/export failure fails
qualification and conservatively retains Azure occupancy for inspection.
Each helper attempt also writes `observation-diagnostic.json` with a fixed
`completed`, `deadline_exceeded` or `helper_failed` code, elapsed milliseconds
and completed-response count (including HTTP failures, excluding unfinished
requests). Failed observer receipts identify the phase and sequence and include
checked numeric child exit/signal and timeout outcomes when available; missing
or invalid diagnostics remain explicit unknowns. These diagnostic fields never
copy stderr, endpoints, queries or table labels. A supervisor backstop timeout
is separate from a reported child timeout. No diagnostic receipt retroactively
classifies failures from older helpers that discarded their error output.

The optional maintenance profile also requests checkpoints every 100 commits
(`LOADTEST_CHECKPOINT_EVERY_COMMITS` overrides this). Checkpoints bound replay
work, **not physical history**: they do not delete commit JSON or old
checkpoints. Until a separately verified retention/pruning implementation and
real fixed-window whole-tree measurements exist, no physical-size plateau or
production steady-state qualification is claimed.

`--stop` binds its stdout receipt's `resetGeneration` to the canonical lowercase
`ARROWCOL_RESET_GENERATION` supplied by its caller, without rereading private
environment files. Without a generation, ordinary local stop retains its
original receipt and cannot satisfy an infra reset request. A stop receipt is
not distributed registry-drain proof and does not enable reset.

Run the focused verification suite with:

```bash
npx nx run loadtest:verify
```

Its functional E2E uses 1,024-row batches while retaining all 32 schemas and all
32 Dataflow external-table assertions. It runs twice in sequence: the baseline, then
`--quiver --crash-after 15s`. The second run resets the first only after its
validated corpus and evidence are privately sealed. The ephemeral `latest`
results are from the Quiver crash run; both successful attempts have separate
private archives. Ordinary `loadtest:run` workload defaults are unchanged.

Inspect these files under `onelake/benchmark/latest/results/`:

| Artifact | Meaning |
| --- | --- |
| `kusto-startup.json` | Independent, sanitized emulator start/probe outcome |
| `kusto-status.json` | Rust synchronization state, live visibility, file count, and any error |
| `kusto-queries.jsonl` | Executed KQL and query results, including live observations |
| `kusto-validation.json` | Final cached/fallback external-table correctness and QAP observations |
| `kusto-explorer-validation.json` | UI gate checks, screenshots, and any browser console errors |
| `kusto-explorer-export.json` | Per-table row counts exported through the UI |
| `kusto-explorer-*.png` | UI screenshots in the dark and light themes, or `kusto-explorer-failure.png` |
| `provenance.json` | Image identities, observed startup running/health state (null when no healthcheck), timestamps, and sanitized effective resource configuration |
| `quiver-recovery.json` | `--crash-after` outage, on-disk backlog at the kill, and replay counts per collector |

Startup diagnostics remain separate if synchronization subsequently recovers.
Missing or malformed final synchronization status is degraded, never assumed
healthy. Save evidence outside `onelake/benchmark/` before another run resets it.

The running emulator and native data remain available after finite runs and
Ctrl+C. Its owned `kusto-data` volume is mounted at `/kustodata`; the persistent
database uses `/kustodata/dbs/loadtest/{md,data}`. Only the Dataflow
output root is exposed at `/delta/dataflow`, read-only.
The next loadtest start removes the owned volume only after checking its project,
name, workspace identity and the previous attempt's verified artifact seal;
it does not clean up other Docker projects. The seal is not a native volume backup.

Override the emulator memory limit and published port when needed:

```bash
KUSTO_MEMORY_LIMIT=4g KUSTO_PORT=18080 npx nx run loadtest:run -- --measure 5m --validate
```

### Functional inspection only

[Microsoft's emulator license prohibits benchmark tests][emulator-overview].
Do not measure or publish Kusto emulator throughput or latency; it is not a
production Azure Data Explorer performance proxy. This integration exercises
native local-file Delta/QAP query functionality only, not cloud performance.
Cache work consumes shared host resources, so collector
measurements with this stack must not be described as unaffected by Kusto.
Its configured resource limits are retained in provenance.

[emulator-install]: https://learn.microsoft.com/en-us/azure/data-explorer/kusto-emulator-install
[emulator-overview]: https://learn.microsoft.com/en-us/azure/data-explorer/kusto-emulator-overview
