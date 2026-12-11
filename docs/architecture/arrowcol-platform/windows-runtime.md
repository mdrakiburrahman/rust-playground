# Native ArrowCol runtime on Windows

The [Windows release](https://github.com/mdrakiburrahman/rust-playground/releases/tag/arrowcol-windows-latest)
contains one current Windows x64 ZIP with `arrowcol-catalog-rust.exe`,
`arrowcol-dataflow-rust.exe` the canonical `config.windows.yaml` and `manifest.json`. The executables use the static
MSVC CRT. From `0.1.0-alpha.4` the `Rust.Playground` .NET package also carries
both executables, verified against this manifest when packed, so .NET consumers
need not repackage them.

| Operation | Contract |
| --- | --- |
| Discover | Look up release tag `arrowcol-windows-latest` (not the repository-wide latest release). Its `Current asset:` line names `arrowcol-windows-x64-<full-source-sha>.zip`. During replacement two assets can briefly coexist. |
| Verify | Match the ZIP's SHA-256 to the GitHub release asset `digest`. Inside the ZIP, require `manifestVersion: 1`, `target: x86_64-pc-windows-msvc`, and `sourceSha` matching the filename; compare each payload file's SHA-256 to its entry in `files`. The rolling tag itself is not a version identifier. |
| Prepare | Provision service-owned state and warehouse directories on local NTFS. Use the same warehouse directory for both processes: a `file:///C:/...` URI with percent-escaped spaces for the catalog, and an absolute path with forward slashes for DFE. Create one ACL-protected key file readable only by the service account and administrators: generate 32 random bytes with a CSPRNG and write their hex encoding as ASCII without a BOM or line terminator. The programs use the literal bytes, trim trailing CR/LF, and reject interior CR/LF or fewer than 32 bytes. |
| Start catalog | `arrowcol-catalog-rust.exe --listen 127.0.0.1:8817 --warehouse-root <warehouse-file-uri> --state-dir <state-directory> --ddl-dir <sdk-publish-directory>/arrow-ddl --ddl-auth-mode signed_identity --ingestion-layout --shutdown-on-stdin-eof`. Set `ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE` to the key's path. Redirect stdin and hold it open. |
| Check catalog | Run `arrowcol-catalog-rust.exe --listen 127.0.0.1:8817 --ddl-auth-mode signed_identity --healthcheck` with the same key path. Exit 0 confirms a signed catalog RPC succeeded. |
| Start DFE | Run `arrowcol-dataflow-rust.exe --config <absolute-config-path>` with the included configuration (see the [Windows topology](../../../projects/arrowcol-dataflow-rust/config.windows.yaml)). Inherit the same key path; set `ARROWCOL_DELTA_ROOT` to the absolute path (e.g. `C:/ProgramData/ArrowCol/warehouse`) and `ARROWCOL_PARTITION_GRANULARITY=hour` for the catalog's ingestion layout. The sample provides best-effort admission, not durable delivery. |
| Check DFE | Wait for `GET http://127.0.0.1:32311/readyz` to return 200 (`ready` and `accepting_deliveries`); 503 means not ready. Verify `GET http://127.0.0.1:32312/api/v1/status` before relying on shutdown. Point the SDK at `http://127.0.0.1:32310`. |
| Drain | Stop producers and finish their streams. POST `http://127.0.0.1:32312/api/v1/groups/shutdown?wait=false&timeout_secs=60`; HTTP 202 acknowledges the request, not completion. Wait for the owned DFE process to exit 0, then close the owned catalog process's stdin and wait for exit 0. Bound both waits; a timeout, failed exit or forced kill is not a successful drain. |
| Build/publish | `gh workflow run publish-images.yml --ref <branch> -f windows_only=true` dispatches just this runtime. Relevant pushes to `main` run the same workflow. Publication follows a smoke test of the extracted ZIP, signed catalog readiness and DDL, Flight ingestion, and drain to Delta. |

Use these defaults only in a **trusted Windows guest**. Loopback is not caller
authentication. Ordinary receiver Flight ingestion accepts local callers
subject to ArrowCol protocol and schema validation. Readiness and the DFE admin
API do not authenticate local callers; a local peer able to reach the admin
listener can request shutdown. Catalog request signing does not secure those
endpoints. Never bind any of the four ports to a non-loopback interface or
include the key value in arguments, logs or release assets.

## Packaged .NET supervisor

RID-less and `win-*` builds copy the runtime to `<output>/arrowcol-runtime/`:
the two executables, `config.sdk.yaml` (`config.windows.yaml` with admission
limits widened for one collector serving every DMV table) and `runtime.json`
(the `sourceSha` and each file's SHA-256). `WindowsLocalRuntime.StartAsync`
applies the contract above under one service-owned `Root`:

| Step | Behaviour |
| --- | --- |
| Own | Takes an exclusive `Root/owner.lock`, rejects reparse points and refuses to start while any of the four ports is in use |
| Verify | Hashes and holds open each runtime file against `runtime.json`; a mismatch throws `InvalidDataException` |
| Prepare | Creates `state/`, `ddl/`, `contracts/`, `logs/` and `delta/`, an ACL-protected `identity.key`, and one DDL file per catalog table. Compiles missing contracts into `contracts/`. With `CollectorConfigPath`, copies that config to `collector.yaml` (see below). |
| Start | Starts the catalog and then the collector in a kill-on-close job object, each after the previous one is ready. A crash of the owning process takes both down. |
| Run | `Endpoint` is the Flight URI and `DeltaRoot` the catalog warehouse, where the packaged collector also writes. `Completion` faults if either process exits unexpectedly. |
| Stop | `StopAsync` drains as above, bounded by `DrainTimeout`, and throws `ArrowcolException` unless both exit 0 |

### Caller collector config

`new WindowsLocalRuntimeOptions(root) { CollectorConfigPath = @"C:\...\collector.yaml" }`
runs a caller-owned collector topology instead of `config.sdk.yaml`, for
example buffer-and-forward through `processor:durable_buffer` and
`exporter:arrow_flight` ([chaining](../../../crates/arrowcol-dataflow-components/README.md#collector-chaining),
[durable admission](../../../crates/arrowcol-dataflow-components/README.md#delivery-semantics)).
Unset, nothing changes. Ownership, ports, packaged-file verification, the catalog,
readiness and drain stay the same.

| Concern | Contract |
| --- | --- |
| File | Absolute path. Copied to `Root/collector.yaml`, held open without write sharing, and logged with its SHA-256. It is caller-owned and not in `runtime.json`. |
| Checked before launch | Block-style YAML with literal values and exactly one of each listener: `listening_addr: 127.0.0.1:32310`, `admin_listening_addr: 127.0.0.1:32311`, `bind_address: 127.0.0.1:32312` (`engine.http_admin`), plus a catalog `endpoint: http://127.0.0.1:8817`. Anything else throws `InvalidDataException`. |
| Checked by the collector | Node schemas and wiring. A rejected config fails `StartAsync` with the `logs/dataflow.log` tail. |
| Environment | Inherited `ARROWCOL_*` variables are removed, so the collector receives only the key file. `ARROWCOL_DELTA_ROOT` and `ARROWCOL_PARTITION_GRANULARITY` are set only for the packaged config; write literal paths such as the WAL `path` (for example under `Root`). |
| Cores | The supervisor passes only `--config`, so `policies.resources.core_allocation` in this file sets the number of receiver/exporter cores; the packaged config runs one. Raise `count` to run more. An engine acceptor hands each new Flight or admin connection to the core with the fewest open connections, and a connection stays on that core, so use independent client connections to spread load across them. |
| Drain | Keep `engine.custom.dfe_host.shutdown_drain_timeout_seconds` below `DrainTimeout`. `StopAsync` still requires exit 0; a non-zero exit, such as one with undelivered backlog, throws after cleanup and leaves the WAL for replay. |
| Standalone leases | With `routing: { type: standalone }` the collector claims a 24h lease per table, renews it while streams continue, and reclaims an expired lease on the next stream. A claim needs the collector to be accepting deliveries, so the durable backlog (batches acknowledged but not yet delivered or permanently refused by the exporter) must stay within `registration.buffered_*_limit`. Otherwise `DoPut` fails with `Unavailable: routing lease could not be verified`, logged at `warn` as `routing lease could not be verified` with `error_kind=PoolUnavailable`. Size the limits for the largest backlog you expect while the downstream is unavailable. |
| HTTPS forwarding | `endpoint: 'https://host:443'` negotiates HTTP/2 and verifies the chain and host name against the OS trust store only (Windows: the current user's logical `ROOT` store, which includes `LocalMachine\Root`); a process that sets `SSL_CERT_FILE` or `SSL_CERT_DIR` fails startup because those variables would replace that store. There is no insecure mode; install a private CA, or a self-signed `CA:FALSE` leaf with the host name in its SAN, in `LocalMachine\Root`. Without `durable_buffer` (default `native_quiver: false`, `flight` → `forward`), the local ACK is best-effort admission: a failed forward NACKs and that batch is not retried. Failures are logged at the default `warn` level as `arrow_flight forwarding failed` with the `host:port`, a `transport`/`rpc`/`local` class and the gRPC code, immediately and then at most once per minute **per exporter instance** (one per core); `arrow_flight forwarding recovered` follows the first success of that instance. The interval and the recovery notice are therefore not process-wide: with several cores one can report recovery while another still fails. |

```yaml
version: otel_dataflow/v1
engine:
  custom:
    dfe_host:
      shutdown_drain_timeout_seconds: 60
  http_admin:
    bind_address: '127.0.0.1:32312'
policies:
  resources:
    core_allocation:
      type: core_count
      count: 1
groups:
  arrowcol:
    pipelines:
      ingest:
        nodes:
          flight:
            type: receiver:arrow_flight
            config:
              listening_addr: '127.0.0.1:32310'
              admin_listening_addr: '127.0.0.1:32311'
              native_quiver: true
              catalog:
                type: remote
                endpoint: 'http://127.0.0.1:8817'
              routing:
                type: standalone
              registration:
                instance_key: shared-collector
                flight_endpoint: '127.0.0.1:32310'
                max_concurrent_streams: 128
                registration_ttl: 30s
                buffered_bytes_limit: 134217728
                buffered_rows_limit: 1000000
                buffered_batches_limit: 256
              limits:
                admission_timeout: 30s
                max_stream_duration: 5m
          durable:
            type: processor:durable_buffer
            config:
              path: 'C:/ProgramData/MyAgent/arrowcol/quiver'
              wal_flush_interval: 0s
              retention_size_cap: 4 GiB
              size_cap_policy: backpressure
          forward:
            type: exporter:arrow_flight
            config:
              endpoint: 'http://gateway.example:32010'
              timeout: 5s
        connections:
          - from: flight
            to: durable
          - from: durable
            to: forward
```

### Authenticated forwarding

Set `ForwardingTokenProvider` when the downstream requires an Entra (or other)
bearer token. The caller keeps the identity; the SDK asks it for a token whenever
the collector needs one. No token is written to disk, logged or passed on a
command line.

```csharp
await using var runtime = await WindowsLocalRuntime.StartAsync(new(root)
{
    CollectorConfigPath = @"C:\...\collector.yaml",
    ForwardingTokenProvider = async (request, cancellationToken) =>
    {
        var result = await msal.AcquireTokenForClient([$"{resource}/.default"])
            .WithForceRefresh(request.ForceRefresh)
            .ExecuteAsync(cancellationToken);
        return new ForwardingToken(result.AccessToken, result.ExpiresOn);
    },
});
```

```yaml
          forward:
            type: exporter:arrow_flight
            config:
              endpoint: 'https://router.example:443'
              auth:
                type: bearer
                source: sdk_pipe
```

| Concern | Contract |
| --- | --- |
| Options | `ForwardingTokenProvider` (`Func<ForwardingTokenRequest, CancellationToken, ValueTask<ForwardingToken>>`, where `ForwardingTokenRequest(bool ForceRefresh)` and `ForwardingToken(string Token, DateTimeOffset ExpiresOn)`, which never prints its token) and `ForwardingTokenTimeout` (default 20s, cancels each call; keep it below the collector's 30s wait). |
| Start checks | The provider requires `CollectorConfigPath` (`ArgumentException`). `StartAsync` throws `InvalidDataException` if the config has an uncommented `source: sdk_pipe` without a provider, or a provider without one. |
| Exporter `auth` | Only `{ type: bearer, source: sdk_pipe }`; unknown keys are rejected. Requires `https`, or `http` to a loopback IP literal for local tests. `sdk_pipe` is Windows-only. Without `auth` nothing changes and no `authorization` header is sent. |
| Header | `authorization: Bearer <token>` on every forwarding RPC, DDL replay and each DoPut, through a client interceptor. |
| Refresh | Each exporter instance (one per core) caches its token until 5 minutes before `ExpiresOn`, or half the remaining lifetime when that is shorter. A failed refresh in that window keeps the unexpired token. On `UNAUTHENTICATED` (a gRPC status or an HTTP 401 from a front end) it forces one refresh and retries that RPC once; `PERMISSION_DENIED` forces no refresh. |
| Failures | No token (provider threw or timed out, pipe unavailable), a second `UNAUTHENTICATED`, or `PERMISSION_DENIED` (a gRPC status or an HTTP 403, such as a missing role assignment) is a **transient** NACK: `durable_buffer` keeps the batch and retries it with its backoff; nothing is sent without a token. Without `auth` both codes stay permanent. Warnings use class `token_provider_failed`, `token_provider_timeout`, `token_unavailable`, `token_timeout`, `token_invalid`, `token_request_rejected`, `token_source_stopping` or `token_invalid_response`, or `rpc` with `grpc_code=Unauthenticated` or `PermissionDenied`. |
| Provider calls | Once per collector request: first use and refresh ahead of expiry with `ForceRefresh: false`, and after a rejection with `ForceRefresh: true` (also logged as `requested a new forwarding token`), when the provider must bypass its cache, for example with MSAL's `WithForceRefresh(true)`. Provider exceptions are logged by type only. |
| Lifetime | The pipe exists from just before the collector starts until `StopAsync` (after the collector drains, so drain can still authenticate) or `DisposeAsync`; a failed start closes it. Pending calls are cancelled. |

| Security property | Mechanism |
| --- | --- |
| Only the launched collector gets tokens | Each connection's `GetNamedPipeClientProcessId` must equal the collector's process ID while it runs; the SDK holds the process handle, so the ID cannot be reused. A connection that arrives before the ID is known waits up to 10s. Other processes are disconnected without a response. |
| No other user or host can connect | Per-run name `\\.\pipe\arrowcol-token-<64 hex>` from a CSPRNG, passed only in the collector's `ARROWCOL_FORWARD_TOKEN_PIPE`. Protected DACL `O:<user>D:P(D;;GA;;;NU)(A;;GA;;;<user>)` and `PIPE_REJECT_REMOTE_CLIENTS`. The collector accepts only a local `\\.\pipe\arrowcol-token-` name. |
| No squatting | `FILE_FLAG_FIRST_PIPE_INSTANCE` fails start if the name exists, and a listening instance is created before a connected one closes, so the name stays owned. The collector requests identification-level impersonation only. |
| Tokens are not exposed | Tokens are never logged, persisted or included in exceptions or errors. Response buffers are zeroed after writing. The collector marks the header sensitive, redacts `Bearer` values and JWTs from NACK reasons, and token errors carry only a fixed kind. Same-user processes are inside this boundary; they can already read the service's memory. |

Pipe protocol (one request per connection, little-endian, length-prefixed):

| Frame | Fields |
| --- | --- |
| Request | `u32 3`, `u8 version 1`, `u8 kind 1` (get token), `u8 flags` (bit 0: force refresh) |
| Response | `u32 length`, `u8 version 1`, `u8 status`: `0` OK, then `i64 expires-unix-ms`, `u32 token-length` and the ASCII token; `1` provider failed, `2` provider timeout, `3` invalid or expired token, `4` bad request, `5` shutting down |

[`forwarding-token-smoke`](../../../examples/arrowcol-stream/csharp/forwarding-token-smoke/Program.cs)
proves this with the packaged runtime: a token gate in front of a downstream
collector rejects missing and wrong tokens and can refuse the identity (403).
Batches stay buffered until the provider returns the right token or the
identity is authorized. Rotation works after a rejection, including a 401 that
only a cache-bypassing `ForceRefresh` token resolves, and ahead of expiry.
