//! Command line accepted by every collector that runs through this host.

use clap::Parser;
use otel_arrow_dfe_config::policy::{CoreAllocation, CoreRange};
use otel_arrow_dfe_controller::startup;
use otel_arrow_dfe_otap::OTAP_PIPELINE_FACTORY;

/// The allocator the embedding binary installs, as reported in system information.
/// A binary that installs mimalloc enables this crate's `mimalloc` feature.
pub(crate) const MEMORY_ALLOCATOR: &str = if cfg!(feature = "mimalloc") {
    "mimalloc"
} else {
    "system"
};

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about,
    long_about = None,
    after_help = startup::system_info(&OTAP_PIPELINE_FACTORY, MEMORY_ALLOCATOR),
    after_long_help = concat!(
        "EXAMPLES:\n",
        "  df_engine --config file:/etc/config.yaml\n",
        "  df_engine --config env:MY_CONFIG_VAR\n",
        "  df_engine --config /path/to/config.yaml\n",
    )
)]
pub(crate) struct Args {
    /// Configuration URI (file:/path, env:VAR, or bare path). If omitted, config.yaml in the current directory is tried.
    #[arg(short = 'c', long, value_name = "URI")]
    pub(crate) config: Option<String>,

    /// Number of cores to use (0 for all available cores)
    #[arg(long, conflicts_with = "core_id_range")]
    pub(crate) num_cores: Option<usize>,

    /// Inclusive range of CPU core IDs to pin threads to (e.g. "0-3", "0..3,5", "0..=3,6-7")
    #[arg(long, value_name = "START..END", value_parser = parse_core_id_allocation, conflicts_with = "num_cores")]
    pub(crate) core_id_range: Option<CoreAllocation>,

    /// Address to bind the HTTP admin server to (e.g., "127.0.0.1:8080", "0.0.0.0:8080")
    #[arg(long)]
    pub(crate) http_admin_bind: Option<String>,

    /// Validate the provided configuration and exit without starting the engine.
    ///
    /// Checks performed:
    /// - Configuration file parsing (YAML/JSON schema)
    /// - Structural validation (version, policies, connections, node references)
    /// - Component existence (every node URN maps to a registered component in this binary)
    /// - Component-specific config validation (when supported by the component)
    /// - Controller extension existence and extension-specific config validation
    /// - Host settings under `engine.custom.dfe_host`
    #[arg(long)]
    pub(crate) validate_and_exit: bool,
}

/// Accepts `S -> digit | CoreRange | S "," S`, where a range is `a..b`, `a..=b` or `a-b`.
fn parse_core_id_allocation(s: &str) -> Result<CoreAllocation, String> {
    Ok(CoreAllocation::core_set(
        s.split(',')
            .map(|part| {
                part.trim()
                    .parse::<usize>()
                    .map(|n| CoreRange { start: n, end: n })
                    .or_else(|_| parse_core_id_range(part))
            })
            .collect::<Result<Vec<CoreRange>, String>>()?,
    ))
}

fn parse_core_id_range(s: &str) -> Result<CoreRange, String> {
    let normalized = s.replace("..=", "-").replace("..", "-");
    let mut parts = normalized.split('-');
    let start = parts
        .next()
        .ok_or_else(|| "missing start of core id range".to_owned())?
        .trim()
        .parse::<usize>()
        .map_err(|_| "invalid start (expected unsigned integer)".to_owned())?;
    let end = parts
        .next()
        .ok_or_else(|| "missing end of core id range".to_owned())?
        .trim()
        .parse::<usize>()
        .map_err(|_| "invalid end (expected unsigned integer)".to_owned())?;
    if parts.next().is_some() {
        return Err("unexpected extra data after end of range".to_owned());
    }
    Ok(CoreRange { start, end })
}

#[cfg(test)]
mod tests {
    use super::*;

    // Scenario: the playground passes every supported flag, including each core range spelling.
    // Guarantees: the host accepts the prototype engine's CLI and rejects malformed core ranges.
    #[test]
    fn parses_the_collector_cli() -> Result<(), clap::Error> {
        let args = Args::try_parse_from([
            "collector",
            "-c",
            "file:/etc/config.yaml",
            "--core-id-range",
            "0..=1,3,5-6",
            "--http-admin-bind",
            "127.0.0.1:8080",
            "--validate-and-exit",
        ])?;
        assert_eq!(args.config.as_deref(), Some("file:/etc/config.yaml"));
        assert_eq!(
            args.core_id_range,
            Some(CoreAllocation::core_set(vec![
                CoreRange { start: 0, end: 1 },
                CoreRange { start: 3, end: 3 },
                CoreRange { start: 5, end: 6 },
            ]))
        );
        assert_eq!(args.http_admin_bind.as_deref(), Some("127.0.0.1:8080"));
        assert!(args.validate_and_exit);

        let args = Args::try_parse_from(["collector", "--num-cores", "2"])?;
        assert_eq!(args.num_cores, Some(2));
        assert!(Args::try_parse_from(["collector", "--num-cores", "2", "--core-id-range", "0-1"]).is_err());
        for invalid in ["", "a..4", "-1..4", "1..", "1..2a", "1-2-3"] {
            assert!(parse_core_id_allocation(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }
}
