//! Process host for collectors that embed the OTel Arrow dataflow engine.
//!
//! A collector binary links its own components and calls one of the `run`
//! functions, which parse the engine CLI, load and validate the configuration,
//! start the controller and exit the process when it stops. The host builds on
//! the engine's `controller::startup` helpers and owns OS signal handling, so
//! the first termination signal drains pipelines within
//! `engine.custom.dfe_host.shutdown_drain_timeout_seconds`.

mod cli;
mod drain;

use std::error::Error;
use std::io::Write;
use std::num::NonZeroU32;

use clap::Parser as _;
use otel_arrow_dfe_config::config_provider::{ConfigFormat, resolve_config};
use otel_arrow_dfe_config::engine::OtelDataflowSpec;
// Linked for their `linkme` registrations in `OTAP_PIPELINE_FACTORY`.
use otel_arrow_dfe_contrib_extensions as _;
use otel_arrow_dfe_contrib_nodes as _;
use otel_arrow_dfe_controller::startup;
use otel_arrow_dfe_controller::{BuildInfo, Controller, ControllerRunOptions};
use otel_arrow_dfe_core_nodes::exporters::console_exporter::claim_structured_stdout;
use otel_arrow_dfe_otap::OTAP_PIPELINE_FACTORY;

use cli::{Args, MEMORY_ALLOCATOR};
pub use drain::{
    DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_SECONDS, MAX_SHUTDOWN_DRAIN_TIMEOUT_SECONDS, SETTINGS_KEY, SettingsError,
    shutdown_drain_timeout_seconds,
};

/// Installs the selected crypto provider before embedding startup performs TLS I/O.
///
/// Subsequent engine startup reuses the same initialization result.
///
/// # Errors
/// Returns a failure if the selected provider conflicts with an installed provider.
pub fn initialize_crypto_provider() -> Result<(), Box<dyn Error>> {
    static INITIALIZED: std::sync::OnceLock<Result<(), String>> = std::sync::OnceLock::new();
    INITIALIZED
        .get_or_init(otel_arrow_dfe_otap::crypto::install_crypto_provider)
        .clone()
        .map_err(|error| format!("Failed to install rustls crypto provider: {error}").into())
}

/// Runs the collector with all component registrations linked by the caller.
///
/// # Errors
/// Returns configuration, crypto-provider, and controller startup failures.
pub fn run() -> Result<(), Box<dyn Error>> {
    run_with_shutdown_status(|_| {})
}

/// Runs the engine and reports whether shutdown completed cleanly to the callback.
///
/// The callback runs once after the controller is dropped, or with `false` when
/// startup returns an error. Validation-only exits report `true`.
///
/// # Errors
/// Returns configuration, crypto-provider, and controller startup failures.
pub fn run_with_shutdown_status<F: FnOnce(bool)>(shutdown: F) -> Result<(), Box<dyn Error>> {
    run_internal(None::<fn(&OtelDataflowSpec) -> Result<(), Box<dyn Error>>>, shutdown)
}

/// Runs the engine with a read-only observer of the accepted startup configuration.
///
/// The observer runs once after configuration validation and CLI overrides, before
/// the controller starts. Validation-only exits skip the observer. The shutdown
/// callback has the same semantics as [`run_with_shutdown_status`].
///
/// # Errors
/// Returns configuration, crypto-provider, observer, and controller startup failures.
/// An observer error prevents startup; an observer panic is not caught.
pub fn run_with_config_observer_and_shutdown_status(
    observe: impl FnOnce(&OtelDataflowSpec) -> Result<(), Box<dyn Error>>,
    shutdown: impl FnOnce(bool),
) -> Result<(), Box<dyn Error>> {
    run_internal(Some(observe), shutdown)
}

/// Runs the shutdown callback exactly once, when dropped.
struct ShutdownGuard<F: FnOnce(bool)> {
    callback: Option<F>,
    clean: bool,
}

impl<F: FnOnce(bool)> ShutdownGuard<F> {
    const fn new(callback: F) -> Self {
        Self {
            callback: Some(callback),
            clean: false,
        }
    }

    fn finish(mut self, clean: bool) {
        self.clean = clean;
    }
}

impl<F: FnOnce(bool)> Drop for ShutdownGuard<F> {
    fn drop(&mut self) {
        if let Some(shutdown) = self.callback.take() {
            shutdown(self.clean);
        }
    }
}

/// A configuration that passed validation and the observer.
struct Accepted {
    source: String,
    spec: OtelDataflowSpec,
    run_options: ControllerRunOptions,
    drain_timeout: NonZeroU32,
}

fn run_internal(
    observe: Option<impl FnOnce(&OtelDataflowSpec) -> Result<(), Box<dyn Error>>>,
    shutdown: impl FnOnce(bool),
) -> Result<(), Box<dyn Error>> {
    let shutdown = ShutdownGuard::new(shutdown);

    // Must happen before any TLS connection (reqwest, tonic, etc.).
    initialize_crypto_provider()?;

    let args = Args::parse();

    // Written before the stdout claim is known, so it cannot use stdout: a
    // record_json run must not find prose ahead of its first record.
    write_line(
        std::io::stderr().lock(),
        &startup::system_info(&OTAP_PIPELINE_FACTORY, MEMORY_ALLOCATOR),
    )?;

    let validate_and_exit = args.validate_and_exit;
    let Accepted {
        source,
        mut spec,
        mut run_options,
        drain_timeout,
    } = accept_config(args, observe)?;

    if validate_and_exit {
        write_line(std::io::stdout().lock(), &format!("Configuration '{source}' is valid."))?;
        shutdown.finish(true);
        std::process::exit(0);
    }

    write_line(std::io::stderr().lock(), &drain::effective_config_line(drain_timeout))?;

    // Applied to the accepted configuration before any pipeline starts, so a
    // `pretty` console exporter never reaches a stdout that carries records.
    claim_structured_stdout(&spec);

    drain::install_signal_drain(&mut spec, &mut run_options, drain_timeout)?;
    let result = {
        let controller = Controller::new(&OTAP_PIPELINE_FACTORY);
        controller.run_forever_with_options(spec, run_options)
    };

    // This process owns the console writers, so it stops them before reporting the
    // final status: the controller only drains, because another run may follow it.
    shutdown.finish(result.is_ok());
    startup::shutdown_console_and_exit(&result)
}

/// Loads, overrides and validates the configuration, then shows it to the observer.
///
/// `--validate-and-exit` skips the observer.
fn accept_config(
    args: Args,
    observe: Option<impl FnOnce(&OtelDataflowSpec) -> Result<(), Box<dyn Error>>>,
) -> Result<Accepted, Box<dyn Error>> {
    let resolved = resolve_config(args.config.as_deref())?;
    let mut spec = match resolved.format {
        ConfigFormat::Json => OtelDataflowSpec::from_json(&resolved.content)?,
        ConfigFormat::Yaml => OtelDataflowSpec::from_yaml(&resolved.content)?,
    };
    let drain_timeout = shutdown_drain_timeout_seconds(&spec)?;
    startup::apply_cli_overrides(&mut spec, args.num_cores, args.core_id_range, args.http_admin_bind);

    let run_options = ControllerRunOptions {
        build_info: BuildInfo {
            service_name: Some("df_engine".to_owned()),
            service_version: Some(env!("CARGO_PKG_VERSION").to_owned()),
        },
        handle_os_signals: false,
        ..Default::default()
    };
    startup::validate_engine_components(&spec, &OTAP_PIPELINE_FACTORY)?;
    startup::validate_controller_extensions(&spec, &run_options.extensions)?;
    _ = OTAP_PIPELINE_FACTORY.compile_initial_context(&spec.resolve())?;

    if !args.validate_and_exit
        && let Some(observe) = observe
    {
        // The CLI can override policies after the config was parsed.
        spec.validate()?;
        observe(&spec)?;
    }
    Ok(Accepted {
        source: resolved.source,
        spec,
        run_options,
        drain_timeout,
    })
}

fn write_line(mut output: impl Write, line: &str) -> std::io::Result<()> {
    output.write_all(format!("{line}\n").as_bytes())?;
    output.flush()
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};

    use otel_arrow_dfe_config::policy::CoreAllocation;

    use super::*;

    const CONFIG: &str = r#"
version: otel_dataflow/v1
engine:
  custom:
    dfe_host:
      shutdown_drain_timeout_seconds: 240
groups:
  default:
    pipelines:
      main:
        nodes:
          receiver:
            type: receiver:otlp
            config:
              protocols:
                grpc:
                  listening_addr: "127.0.0.1:4317"
          noop:
            type: exporter:noop
        connections:
          - from: receiver
            to: noop
"#;

    fn args(config: &std::path::Path, extra: &[&str]) -> Result<Args, Box<dyn Error>> {
        initialize_crypto_provider()?;
        let path = config.display().to_string();
        let mut argv = vec!["collector", "--config", path.as_str()];
        argv.extend_from_slice(extra);
        Ok(Args::try_parse_from(argv)?)
    }

    fn config_file(content: &str) -> std::io::Result<tempfile::NamedTempFile> {
        let mut file = tempfile::Builder::new().suffix(".yaml").tempfile()?;
        file.write_all(content.as_bytes())?;
        Ok(file)
    }

    // Scenario: a valid configuration starts with a CLI core override.
    // Guarantees: the observer runs once on the validated spec after the override, and the drain budget is read.
    #[test]
    fn observer_sees_the_validated_config_after_cli_overrides() -> Result<(), Box<dyn Error>> {
        let file = config_file(CONFIG)?;
        let calls = Cell::new(0);
        let observed = RefCell::new(None);
        let accepted = accept_config(
            args(file.path(), &["--num-cores", "3"])?,
            Some(|spec: &OtelDataflowSpec| {
                calls.set(calls.get() + 1);
                *observed.borrow_mut() = spec
                    .policies
                    .resources()
                    .and_then(|resources| resources.core_allocation.clone());
                Ok(())
            }),
        )?;
        assert_eq!(calls.get(), 1);
        assert_eq!(*observed.borrow(), Some(CoreAllocation::core_count(3)));
        assert_eq!(accepted.drain_timeout.get(), 240);
        assert!(!accepted.run_options.handle_os_signals);
        Ok(())
    }

    // Scenario: the configuration is only validated.
    // Guarantees: the observer is skipped and validation still succeeds.
    #[test]
    fn validate_and_exit_skips_the_observer() -> Result<(), Box<dyn Error>> {
        let file = config_file(CONFIG)?;
        let called = Cell::new(false);
        accept_config(
            args(file.path(), &["--validate-and-exit"])?,
            Some(|_: &OtelDataflowSpec| {
                called.set(true);
                Ok(())
            }),
        )?;
        assert!(!called.get());
        Ok(())
    }

    // Scenario: the observer rejects the configuration, or validation fails before it runs.
    // Guarantees: startup fails with the observer's error, and an invalid config never reaches the observer.
    #[test]
    fn observer_error_or_invalid_config_prevents_startup() -> Result<(), Box<dyn Error>> {
        let file = config_file(CONFIG)?;
        let error = accept_config(
            args(file.path(), &[])?,
            Some(|_: &OtelDataflowSpec| Err("observer refused".into())),
        )
        .err()
        .ok_or("observer error was ignored")?;
        assert_eq!(error.to_string(), "observer refused");

        for invalid in [
            CONFIG.replace("exporter:noop", "exporter:missing"),
            CONFIG.replace(
                "shutdown_drain_timeout_seconds: 240",
                "shutdown_drain_timeout_seconds: 0",
            ),
        ] {
            let file = config_file(&invalid)?;
            let called = Cell::new(false);
            let result = accept_config(
                args(file.path(), &[])?,
                Some(|_: &OtelDataflowSpec| {
                    called.set(true);
                    Ok(())
                }),
            );
            assert!(result.is_err());
            assert!(!called.get());
        }
        Ok(())
    }

    // Scenario: the signal drain is installed into an accepted configuration.
    // Guarantees: the controller gets the host's extension and a user extension cannot take its ID.
    #[test]
    fn signal_drain_extension_is_added_once() -> Result<(), Box<dyn Error>> {
        let file = config_file(CONFIG)?;
        let Accepted {
            mut spec,
            mut run_options,
            drain_timeout,
            ..
        } = accept_config(
            args(file.path(), &[])?,
            None::<fn(&OtelDataflowSpec) -> Result<(), Box<dyn Error>>>,
        )?;
        drain::install_signal_drain(&mut spec, &mut run_options, drain_timeout)?;
        startup::validate_controller_extensions(&spec, &run_options.extensions)?;
        assert_eq!(spec.engine.controller.extensions.len(), 1);
        assert!(drain::install_signal_drain(&mut spec, &mut run_options, drain_timeout).is_err());
        Ok(())
    }

    // Scenario: startup fails, or the controller completes cleanly.
    // Guarantees: the shutdown callback runs once and never labels failed startup as clean.
    #[test]
    fn shutdown_callback_reports_completion_once() {
        for clean in [None, Some(false), Some(true)] {
            let calls = Cell::new(0);
            let observed = Cell::new(None);
            let guard = ShutdownGuard::new(|completed| {
                calls.set(calls.get() + 1);
                observed.set(Some(completed));
            });
            match clean {
                Some(clean) => guard.finish(clean),
                None => drop(guard),
            }
            assert_eq!(calls.get(), 1);
            assert_eq!(observed.get(), Some(clean == Some(true)));
        }
    }

    // Scenario: an embedding collector initializes TLS before engine startup.
    // Guarantees: subsequent engine initialization reuses the selected provider.
    #[test]
    fn crypto_initialization_can_precede_embedding_startup() -> Result<(), Box<dyn Error>> {
        initialize_crypto_provider()?;
        initialize_crypto_provider()?;
        Ok(())
    }
}
