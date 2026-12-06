//! Host-owned OS signal handling with a configurable drain deadline.
//!
//! The controller runs without its own signal handler. A controller extension
//! hands this host the control plane, and the first termination signal calls
//! `shutdown_all` with the configured budget; a second one exits immediately.
//! If the shutdown request cannot be delivered, the process exits instead of
//! waiting for another signal.

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::num::NonZeroU32;
use std::time::Duration;

use otel_arrow_dfe_admin::ControlPlaneError;
use otel_arrow_dfe_config::engine::OtelDataflowSpec;
use otel_arrow_dfe_config::extension::ExtensionUserConfig;
use otel_arrow_dfe_config::extension_urn::ExtensionUrn;
use otel_arrow_dfe_controller::{
    ControllerExtensionContext, ControllerExtensionError, ControllerExtensionTask, ControllerExtensionTaskFactory,
    ControllerRunOptions,
};
use otel_arrow_dfe_telemetry::{otel_error, otel_info, raw_error};
use serde::{Deserialize, Deserializer};
use tokio_util::sync::CancellationToken;

/// Key under `engine.custom` that holds this host's settings.
pub const SETTINGS_KEY: &str = "dfe_host";

/// Drain budget used when `engine.custom.dfe_host.shutdown_drain_timeout_seconds` is absent.
pub const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_SECONDS: u32 = 60;

/// Longest accepted drain budget: 25 minutes per pipeline shutdown phase.
pub const MAX_SHUTDOWN_DRAIN_TIMEOUT_SECONDS: u32 = 1_500;

const DEFAULT_TIMEOUT: NonZeroU32 = match NonZeroU32::new(DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_SECONDS) {
    Some(seconds) => seconds,
    None => NonZeroU32::MIN,
};

const SIGNAL_DRAIN_EXTENSION_ID: &str = "dfe_host_signal_drain";
const SIGNAL_DRAIN_EXTENSION_URN: &str = "urn:dfe_host:extension:signal_drain";

/// Shutdown requests can meet a full control channel, so the dispatch is retried briefly.
const DISPATCH_ATTEMPTS: u32 = 3;
const DISPATCH_RETRY_INTERVAL: Duration = Duration::from_millis(500);

/// Invalid host settings under `engine.custom.dfe_host`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsError(String);

impl fmt::Display for SettingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for SettingsError {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HostSettings {
    #[serde(default = "default_timeout", deserialize_with = "deserialize_timeout")]
    shutdown_drain_timeout_seconds: NonZeroU32,
}

const fn default_timeout() -> NonZeroU32 {
    DEFAULT_TIMEOUT
}

fn deserialize_timeout<'de, D: Deserializer<'de>>(deserializer: D) -> Result<NonZeroU32, D::Error> {
    u64::deserialize(deserializer)
        .ok()
        .and_then(|seconds| u32::try_from(seconds).ok())
        .and_then(NonZeroU32::new)
        .filter(|seconds| seconds.get() <= MAX_SHUTDOWN_DRAIN_TIMEOUT_SECONDS)
        .ok_or_else(|| {
            serde::de::Error::custom(format_args!(
                "shutdown_drain_timeout_seconds must be a whole number of seconds in 1..={MAX_SHUTDOWN_DRAIN_TIMEOUT_SECONDS}"
            ))
        })
}

/// Reads the graceful drain budget for the first OS termination signal.
///
/// The value lives at `engine.custom.dfe_host.shutdown_drain_timeout_seconds` and
/// defaults to [`DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_SECONDS`] when absent. It is read
/// once at startup; later changes to `engine.custom` need a restart.
///
/// # Errors
/// Returns an error unless the value is a whole number of seconds in
/// `1..=`[`MAX_SHUTDOWN_DRAIN_TIMEOUT_SECONDS`], or when `engine.custom.dfe_host`
/// is not a map or holds other keys.
pub fn shutdown_drain_timeout_seconds(spec: &OtelDataflowSpec) -> Result<NonZeroU32, SettingsError> {
    let Some(settings) = spec.engine.custom.get(SETTINGS_KEY) else {
        return Ok(DEFAULT_TIMEOUT);
    };
    HostSettings::deserialize(settings)
        .map(|settings| settings.shutdown_drain_timeout_seconds)
        .map_err(|error| SettingsError(format!("invalid engine.custom.{SETTINGS_KEY}: {error}")))
}

/// The startup readback of the accepted drain budget, without a line terminator.
pub(crate) fn effective_config_line(timeout: NonZeroU32) -> String {
    format!("df_engine_effective_config {{\"engine\":{{\"shutdown_drain_timeout_seconds\":{timeout}}}}}")
}

/// Adds the signal drain extension to the configuration and its factory to the run options.
///
/// The extension's task owns the OS termination signals for as long as the controller runs.
pub(crate) fn install_signal_drain(
    spec: &mut OtelDataflowSpec,
    options: &mut ControllerRunOptions,
    timeout: NonZeroU32,
) -> Result<(), Box<dyn Error>> {
    if spec
        .engine
        .controller
        .extensions
        .contains_key(SIGNAL_DRAIN_EXTENSION_ID)
    {
        return Err(format!(
            "engine.controller.extensions.{SIGNAL_DRAIN_EXTENSION_ID} is reserved for the dfe-host signal drain"
        )
        .into());
    }
    let urn = ExtensionUrn::parse(SIGNAL_DRAIN_EXTENSION_URN)?;
    spec.engine.controller.extensions.insert(
        SIGNAL_DRAIN_EXTENSION_ID.into(),
        ExtensionUserConfig::new(urn.clone(), serde_json::Value::Null),
    );
    let timeout_secs = u64::from(timeout.get());
    options.extensions.register(
        urn,
        move |context: ControllerExtensionContext| -> Result<ControllerExtensionTaskFactory, ControllerExtensionError> {
            let control_plane = context.control_plane;
            Ok(Box::new(move |cancel: CancellationToken| -> ControllerExtensionTask {
                Box::pin(async move {
                    let signals = TerminationSignals::register()?;
                    drain_on_termination(
                        signals,
                        cancel,
                        timeout_secs,
                        |seconds| control_plane.shutdown_all(seconds),
                        force_exit,
                    )
                    .await;
                    Ok(())
                })
            }))
        },
        |_| Ok(()),
    );
    Ok(())
}

fn force_exit(reason: ForcedExit) {
    match reason {
        ForcedExit::SecondSignal(signal) => raw_error!(
            "shutdown.force_exit",
            signal = signal,
            message = "Second termination signal received, forcing immediate exit"
        ),
        ForcedExit::DispatchFailed => raw_error!(
            "shutdown.dispatch_failed_exit",
            message = "Shutdown could not be requested after retries, exiting instead of waiting for another signal"
        ),
    }
    std::process::exit(1);
}

/// Why the host ends the process without a graceful drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForcedExit {
    /// A second termination signal arrived.
    SecondSignal(&'static str),
    /// Every attempt to request shutdown through the control plane failed.
    DispatchFailed,
}

/// A stream of OS termination signals, named for the log.
pub(crate) trait TerminationSource {
    fn recv(&mut self) -> impl Future<Output = &'static str>;
}

/// Drains every pipeline on the first termination signal and calls `force_exit` on the second.
///
/// If every attempt to request shutdown fails, `force_exit` is called right away,
/// because no drain will start and waiting would leave the collector running.
/// Returns early once `cancel` fires, which the controller does after the drain completes.
pub(crate) async fn drain_on_termination<S, F>(
    mut signals: S,
    cancel: CancellationToken,
    timeout_secs: u64,
    shutdown_all: F,
    force_exit: impl FnOnce(ForcedExit),
) where
    S: TerminationSource,
    F: Fn(u64) -> Result<(), ControlPlaneError>,
{
    let signal = tokio::select! {
        () = cancel.cancelled() => return,
        signal = signals.recv() => signal,
    };
    otel_info!(
        "shutdown.signal_received",
        signal = signal,
        drain_timeout_secs = timeout_secs,
        message = "OS termination signal received, initiating graceful shutdown. Send the signal again to force immediate exit."
    );

    let mut last_error = None;
    for attempt in 0..DISPATCH_ATTEMPTS {
        match shutdown_all(timeout_secs) {
            Ok(()) => {
                otel_info!(
                    "shutdown.signal_dispatched",
                    message = "Shutdown requested for all pipelines"
                );
                last_error = None;
                break;
            }
            Err(error) => {
                last_error = Some(error);
                if attempt + 1 < DISPATCH_ATTEMPTS {
                    tokio::select! {
                        () = cancel.cancelled() => return,
                        () = tokio::time::sleep(DISPATCH_RETRY_INTERVAL) => {}
                    }
                }
            }
        }
    }
    if let Some(error) = last_error {
        otel_error!(
            "shutdown.signal_dispatch_failed",
            error = ?error,
            message = "Failed to request shutdown via control plane after retries"
        );
        force_exit(ForcedExit::DispatchFailed);
        return;
    }

    let signal = tokio::select! {
        () = cancel.cancelled() => return,
        signal = signals.recv() => signal,
    };
    force_exit(ForcedExit::SecondSignal(signal));
}

/// The termination signals the engine's own controller handles on each platform.
///
/// The streams are registered once and reused, so a second signal that arrives
/// while the first one is being dispatched is not lost.
struct TerminationSignals {
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
    #[cfg(windows)]
    ctrl_c: tokio::signal::windows::CtrlC,
    #[cfg(windows)]
    ctrl_break: tokio::signal::windows::CtrlBreak,
    #[cfg(windows)]
    ctrl_close: tokio::signal::windows::CtrlClose,
    #[cfg(windows)]
    ctrl_shutdown: tokio::signal::windows::CtrlShutdown,
}

impl TerminationSignals {
    /// Registers the signal streams; it must run inside a Tokio runtime with I/O enabled.
    fn register() -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};

            Ok(Self {
                sigterm: signal(SignalKind::terminate())?,
                sigint: signal(SignalKind::interrupt())?,
            })
        }

        #[cfg(windows)]
        {
            use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close, ctrl_shutdown};

            Ok(Self {
                ctrl_c: ctrl_c()?,
                ctrl_break: ctrl_break()?,
                ctrl_close: ctrl_close()?,
                ctrl_shutdown: ctrl_shutdown()?,
            })
        }

        #[cfg(not(any(unix, windows)))]
        {
            Ok(Self {})
        }
    }
}

impl TerminationSource for TerminationSignals {
    async fn recv(&mut self) -> &'static str {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.sigterm.recv() => "SIGTERM",
                _ = self.sigint.recv() => "SIGINT",
            }
        }

        #[cfg(windows)]
        {
            tokio::select! {
                _ = self.ctrl_break.recv() => "CTRL_BREAK",
                _ = self.ctrl_c.recv() => "CTRL_C",
                _ = self.ctrl_close.recv() => "CTRL_CLOSE",
                _ = self.ctrl_shutdown.recv() => "CTRL_SHUTDOWN",
            }
        }

        #[cfg(not(any(unix, windows)))]
        {
            if tokio::signal::ctrl_c().await.is_err() {
                std::future::pending::<()>().await;
            }
            "Ctrl-C"
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::*;

    struct ChannelSignals(tokio::sync::mpsc::UnboundedReceiver<&'static str>);

    impl TerminationSource for ChannelSignals {
        async fn recv(&mut self) -> &'static str {
            match self.0.recv().await {
                Some(signal) => signal,
                None => std::future::pending().await,
            }
        }
    }

    fn spec_with_custom(custom: &str) -> Result<OtelDataflowSpec, Box<dyn Error>> {
        Ok(OtelDataflowSpec::from_yaml(&format!(
            "version: otel_dataflow/v1\nengine:\n  custom:\n{custom}\ngroups: {{}}\n"
        ))?)
    }

    // Scenario: the drain budget is absent, valid, at the bound, or malformed in engine.custom.dfe_host.
    // Guarantees: startup gets 60 by default, accepts 1..=1500 whole seconds, and rejects everything else.
    #[test]
    fn drain_timeout_accepts_only_positive_bounded_whole_seconds() -> Result<(), Box<dyn Error>> {
        let default = OtelDataflowSpec::from_yaml("version: otel_dataflow/v1\nengine: {}\ngroups: {}\n")?;
        assert_eq!(shutdown_drain_timeout_seconds(&default)?.get(), 60);
        let empty = spec_with_custom("    dfe_host: {}")?;
        assert_eq!(shutdown_drain_timeout_seconds(&empty)?.get(), 60);
        for seconds in [1, 240, MAX_SHUTDOWN_DRAIN_TIMEOUT_SECONDS] {
            let spec = spec_with_custom(&format!(
                "    dfe_host:\n      shutdown_drain_timeout_seconds: {seconds}"
            ))?;
            assert_eq!(shutdown_drain_timeout_seconds(&spec)?.get(), seconds);
        }
        for invalid in ["0", "-1", "1.5", "\"240\"", "null", "1501", "4294967295", "4294967296"] {
            let spec = spec_with_custom(&format!(
                "    dfe_host:\n      shutdown_drain_timeout_seconds: {invalid}"
            ))?;
            let error = shutdown_drain_timeout_seconds(&spec)
                .err()
                .ok_or_else(|| format!("{invalid} was accepted"))?;
            assert!(error.to_string().contains("shutdown_drain_timeout_seconds"), "{error}");
        }
        for invalid in ["    dfe_host: 60", "    dfe_host:\n      shutdown_drain_timeout: 60"] {
            assert!(
                shutdown_drain_timeout_seconds(&spec_with_custom(invalid)?).is_err(),
                "{invalid}"
            );
        }
        Ok(())
    }

    // Scenario: the accepted drain budget is reported at startup.
    // Guarantees: the readback line is byte-for-byte the one the prototype engine printed.
    #[test]
    fn readback_line_matches_the_prototype_format() -> Result<(), Box<dyn Error>> {
        let timeout = NonZeroU32::new(240).ok_or("zero")?;
        assert_eq!(
            effective_config_line(timeout),
            r#"df_engine_effective_config {"engine":{"shutdown_drain_timeout_seconds":240}}"#
        );
        Ok(())
    }

    // Scenario: a termination signal arrives, the control channel is briefly full, then a second signal arrives.
    // Guarantees: shutdown_all is retried with the configured budget and the second signal forces exit.
    #[tokio::test(start_paused = true)]
    async fn first_signal_drains_with_the_configured_timeout_and_second_forces_exit() {
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        let calls = Rc::new(RefCell::new(Vec::new()));
        let forced = Rc::new(RefCell::new(None));
        let recorded = Rc::clone(&calls);
        let exited = Rc::clone(&forced);
        assert!(send.send("SIGTERM").is_ok());
        assert!(send.send("SIGINT").is_ok());
        drain_on_termination(
            ChannelSignals(receive),
            CancellationToken::new(),
            240,
            move |seconds| {
                recorded.borrow_mut().push(seconds);
                if recorded.borrow().len() < 2 {
                    Err(ControlPlaneError::Internal {
                        message: "control channel full".to_owned(),
                    })
                } else {
                    Ok(())
                }
            },
            move |reason| *exited.borrow_mut() = Some(reason),
        )
        .await;
        assert_eq!(*calls.borrow(), [240, 240]);
        assert_eq!(*forced.borrow(), Some(ForcedExit::SecondSignal("SIGINT")));
    }

    // Scenario: a termination signal arrives and every shutdown request fails, with no second signal coming.
    // Guarantees: the host exits after the last failed attempt instead of waiting for another signal.
    #[tokio::test(start_paused = true)]
    async fn failed_dispatch_exits_without_waiting_for_a_second_signal() {
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        let calls = Rc::new(RefCell::new(0_u32));
        let forced = Rc::new(RefCell::new(None));
        let recorded = Rc::clone(&calls);
        let exited = Rc::clone(&forced);
        assert!(send.send("SIGTERM").is_ok());
        let drained = tokio::time::timeout(
            Duration::from_secs(60),
            drain_on_termination(
                ChannelSignals(receive),
                CancellationToken::new(),
                240,
                move |_| {
                    *recorded.borrow_mut() += 1;
                    Err(ControlPlaneError::Internal {
                        message: "control channel full".to_owned(),
                    })
                },
                move |reason| *exited.borrow_mut() = Some(reason),
            ),
        )
        .await;
        drop(send);
        assert!(drained.is_ok(), "the host waited for another signal");
        assert_eq!(*calls.borrow(), DISPATCH_ATTEMPTS);
        assert_eq!(*forced.borrow(), Some(ForcedExit::DispatchFailed));
    }

    // Scenario: the controller stops before any signal arrives.
    // Guarantees: the listener returns without requesting a shutdown or exiting.
    #[tokio::test]
    async fn cancellation_before_a_signal_does_nothing() {
        let (_send, receive) = tokio::sync::mpsc::unbounded_channel();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let called = Rc::new(RefCell::new(false));
        let shutdown_called = Rc::clone(&called);
        let exit_called = Rc::clone(&called);
        drain_on_termination(
            ChannelSignals(receive),
            cancel,
            60,
            move |_| {
                *shutdown_called.borrow_mut() = true;
                Ok(())
            },
            move |_| *exit_called.borrow_mut() = true,
        )
        .await;
        assert!(!*called.borrow());
    }

    // Scenario: a real SIGTERM reaches a child process whose listener uses the registered OS signal streams.
    // Guarantees: the OS signal triggers shutdown_all with the configured timeout instead of killing the process.
    #[cfg(unix)]
    #[test]
    fn sigterm_dispatches_the_configured_drain_timeout() -> Result<(), Box<dyn Error>> {
        const CHILD_ENV: &str = "DFE_HOST_SIGTERM_DRAIN_TEST_CHILD";
        if std::env::var_os(CHILD_ENV).is_none() {
            let output = std::process::Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "drain::tests::sigterm_dispatches_the_configured_drain_timeout",
                    "--nocapture",
                ])
                .env(CHILD_ENV, "1")
                .output()?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "SIGTERM child failed:\n{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return Ok(());
        }

        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        let dispatched = runtime.block_on(async {
            let signals = TerminationSignals::register()?;
            let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
            let cancel = CancellationToken::new();
            let listener = drain_on_termination(
                signals,
                cancel.clone(),
                240,
                move |seconds| {
                    let _ = sent.send(seconds);
                    Ok(())
                },
                |_| {},
            );
            let status = std::process::Command::new("kill")
                .args(["-TERM", &std::process::id().to_string()])
                .status()?;
            assert!(status.success());
            let wait = async {
                let seconds = tokio::time::timeout(Duration::from_secs(5), received.recv()).await;
                cancel.cancel();
                seconds
            };
            let ((), seconds) = tokio::join!(listener, wait);
            Ok::<_, Box<dyn Error>>(seconds?)
        })?;
        assert_eq!(dispatched, Some(240));
        Ok(())
    }
}
