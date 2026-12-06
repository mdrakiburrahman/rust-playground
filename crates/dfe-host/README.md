# dfe-host

A small library that runs the OTel Arrow dataflow engine (DFE) as a process. Collector binaries such as [otelcol-rust](../../projects/otelcol-rust/README.md) and [arrowcol-dataflow-rust](../../projects/arrowcol-dataflow-rust/README.md) link their own components and call one of its `run` functions. It replaces the root library the earlier engine fork exported, and builds on the engine's `controller::startup` helpers in the same way as the fork's `examples/custom_collector.rs`.

| Function | Use |
| --- | --- |
| `run()` | Run the engine with the linked components. |
| `run_with_shutdown_status(callback)` | Also call `callback(clean)` once, after the controller stops or when startup fails (`false`). |
| `run_with_config_observer_and_shutdown_status(observe, callback)` | Also call `observe(&spec)` once on the validated configuration, after CLI overrides and before the controller starts. An observer error stops startup; `--validate-and-exit` skips it. |
| `initialize_crypto_provider()` | Install the rustls provider early; later startup reuses it. |
| `shutdown_drain_timeout_seconds(&spec)` | Read the drain budget described below. |

The `run` functions only return on startup errors. Otherwise they exit the process: `0` after `--validate-and-exit` or a clean drain, `1` when the controller fails.

## Command line

| Flag | Meaning |
| --- | --- |
| `-c`, `--config <URI>` | `file:/path`, `env:VAR` or a bare path. Defaults to `config.yaml` in the working directory. |
| `--num-cores <N>` | Core count override (`0` means all cores). |
| `--core-id-range <RANGES>` | Core set override, for example `0-3`, `0..3,5` or `0..=3,6-7`. |
| `--http-admin-bind <ADDR>` | Admin server bind address. |
| `--validate-and-exit` | Validate the configuration, print `Configuration '<source>' is valid.` and exit. |

Startup prints the engine's system information to stderr, then, unless validating, the accepted drain budget:

```text
df_engine_effective_config {"engine":{"shutdown_drain_timeout_seconds":60}}
```

## Shutdown drain

The controller runs with its own signal handling off. The host registers a controller extension, `dfe_host_signal_drain`, to get the control plane, and listens for SIGTERM and SIGINT (Ctrl-C, Ctrl-Break, console close and system shutdown on Windows). The first signal calls `shutdown_all` with the drain budget; a second signal exits immediately with status `1`.

The budget is a whole number of seconds per pipeline shutdown phase, `1..=1500`, default `60`. Invalid values fail startup, including `--validate-and-exit`:

```yaml
engine:
  custom:
    dfe_host:
      shutdown_drain_timeout_seconds: 240
```

Note that the injected extension appears under `engine.controller.extensions` in the admin configuration snapshot. The budget is read once at startup, so changing it needs a restart.

## Features

`otlp`, `otap`, `parquet` and `durable-buffer` enable the matching core nodes; `crypto-ring` selects the rustls provider. The host links no allocator. A binary that installs mimalloc enables `mimalloc` so system information reports it; otherwise it reports `system`.
