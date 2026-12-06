use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use arrowcol_router_rust::{
    AllowAllAuthenticator, Authenticator, AuthenticatorMode, Cli, EdgeVerificationMode, EdgeVerifier,
    InternalIdentitySigner, ProductionRouter, RouterConfig, RouterControlLoop, RouterMetrics, build_server,
    read_secret_file,
};
use arrowcol_routing::{RoutingEngine, RoutingStore, SqlServerRoutingConfig, SqlServerRoutingStore};
use clap::Parser;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

fn main() -> Result<()> {
    let cli = Cli::parse();
    let config = RouterConfig::load_with_cli(&cli.config, &cli.router)?;
    let log_filter_source = if cli.router.log_level.is_some() {
        "cli"
    } else if std::env::var_os("RUST_LOG").is_some() {
        "env"
    } else {
        "config"
    };
    emit_effective_config(&config, log_filter_source);
    initialize_tracing(&config)?;
    if !cli.validate_and_exit && config.sql_server.trust_server_certificate {
        warn!("SQL Server routing trusts the server certificate without validation");
    }
    if cli.validate_and_exit {
        info!(config = %cli.config.display(), "router configuration is valid");
        return Ok(());
    }

    let _metrics_guard = arrowcol_buffer::MetricsGuard::install("arrowcol-router-rust")?;
    let edge_verifier = match (config.auth.edge_verification, &config.auth.edge_secret_file) {
        (EdgeVerificationMode::HmacSha256, Some(edge_secret_file)) => EdgeVerifier::with_replay_capacity(
            read_secret_file(edge_secret_file)?,
            config.auth.edge_signature_max_age_ms,
            config.auth.edge_replay_max_nonces,
        )?,
        (EdgeVerificationMode::DevOnlyUnsigned, None) => {
            warn!(
                "dev_only_unsigned accepts Flight requests without a trusted-edge HMAC assertion; not production authentication"
            );
            EdgeVerifier::dev_only_unsigned()
        }
        _ => anyhow::bail!("auth.edge_secret_file does not match auth.edge_verification"),
    };
    let edge_verifier = Arc::new(edge_verifier);
    let internal_secret = read_secret_file(&config.auth.internal_signing_secret_file)?;
    let routing_sql = SqlServerRoutingConfig::with_password_file(
        &config.sql_server.host,
        config.sql_server.port,
        &config.sql_server.database,
        &config.sql_server.username,
        &config.sql_server.password_file,
    )?
    .trust_server_certificate(config.sql_server.trust_server_certificate)
    .with_timeouts(
        Duration::from_millis(config.sql_server.connect_timeout_ms),
        Duration::from_millis(config.sql_server.command_timeout_ms),
    );
    let sql_pool = if config.sql_server.sql_pool_max_size == 0 {
        None
    } else {
        Some(routing_sql.create_pool(
            config.sql_server.sql_pool_max_size,
            Duration::from_millis(config.sql_server.sql_pool_acquire_timeout_ms),
        )?)
    };
    let mut routing_store = SqlServerRoutingStore::new(routing_sql);
    if let Some(pool) = sql_pool.as_ref() {
        routing_store = routing_store.with_pool(pool.clone())?;
    }
    let metrics = RouterMetrics::new()?;
    let metrics = if let Some(pool) = sql_pool {
        metrics.with_sql_pool(pool)
    } else {
        metrics
    };
    let routing_store = routing_store.with_operation_observer(Arc::new(metrics.clone()));
    let routing_store: Arc<dyn RoutingStore> = Arc::new(routing_store);
    let routing = Arc::new(RoutingEngine::new(routing_store, config.routing.policy()?)?);
    metrics.set_distinct_table_owners(config.routing.distinct_table_owners);
    let authenticator: Arc<dyn Authenticator> = match config.auth.authenticator {
        AuthenticatorMode::DevOnlyAllowAll => {
            warn!(
                "dev_only_allow_all grants a shared principal after edge verification; not production authentication"
            );
            Arc::new(AllowAllAuthenticator)
        }
    };
    let internal_signer = Arc::new(InternalIdentitySigner::new(
        internal_secret,
        config.auth.internal_identity_ttl_ms,
    )?);
    let router = ProductionRouter::new(
        Arc::clone(&routing),
        authenticator,
        edge_verifier,
        internal_signer,
        config.upstream.clone(),
        metrics.clone(),
    );
    let control_loop = RouterControlLoop::new(
        routing,
        metrics,
        Duration::from_millis(config.routing.refresh_interval_ms),
    );
    let server = build_server(&config, router, control_loop)?;
    info!(listen = %config.server.listen, "starting Arrowcol production router behind external TLS termination");
    server.run_forever();
}

fn emit_effective_config(config: &RouterConfig, log_filter_source: &str) {
    let effective = serde_json::json!({
        "workers": config.server.threads,
        "listener_tasks_per_fd": config.server.listener_tasks_per_fd,
        "keepalive_pool_size": config.server.upstream_keepalive_pool_size,
        "downstream_h2": {
            "max_concurrent_streams": config.server.h2.max_concurrent_streams,
            "stream_window_bytes": config.server.h2.stream_window_bytes,
            "connection_window_bytes": config.server.h2.connection_window_bytes,
            "idle_timeout_seconds": config.server.h2.idle_timeout_seconds,
        },
        "sql_timeouts": {
            "connect_timeout_ms": config.sql_server.connect_timeout_ms,
            "command_timeout_ms": config.sql_server.command_timeout_ms,
        },
        "sql_pool": {
            "max_size": config.sql_server.sql_pool_max_size,
            "acquire_timeout_ms": config.sql_server.sql_pool_acquire_timeout_ms,
        },
        "log_filter": config.telemetry.log_filter,
        "log_filter_source": log_filter_source,
        "routing": {
            "refresh_interval_ms": config.routing.refresh_interval_ms,
            "max_snapshot_age_ms": config.routing.max_snapshot_age_ms,
            "max_future_skew_ms": config.routing.max_future_skew_ms,
            "max_table_entries": config.routing.max_table_entries,
            "max_oldest_buffer_age_ms": config.routing.max_oldest_buffer_age_ms,
            "hard_pressure_bps": config.routing.hard_pressure_bps,
            "excluded_admission_gauges": config.routing.excluded_admission_gauges,
            "warmup_ms": config.routing.warmup_ms,
            "minimum_warmup_bps": config.routing.minimum_warmup_bps,
            "lease_ttl_ms": config.routing.lease_ttl_ms,
            "oat_run_pin_ttl_ms": config.routing.oat_run_pin_ttl_ms,
            "readiness_max_staleness_ms": config.routing.readiness_max_staleness_ms,
            "distinct_table_owners": config.routing.distinct_table_owners,
        },
        "edge_verification": config.auth.edge_verification,
        "edge_replay_max_nonces": config.auth.edge_replay_max_nonces,
        "upstream": {
            "max_h2_streams": config.upstream.max_h2_streams,
            "stream_window_bytes": config.upstream.stream_window_bytes,
            "connection_window_bytes": config.upstream.connection_window_bytes,
            "connection_timeout_ms": config.upstream.connection_timeout_ms,
            "total_connection_timeout_ms": config.upstream.total_connection_timeout_ms,
            "idle_timeout_seconds": config.upstream.idle_timeout_seconds,
            "ping_interval_seconds": config.upstream.ping_interval_seconds,
        },
    });
    eprintln!("arrowcol_router_effective_config {effective}");
}

fn initialize_tracing(config: &RouterConfig) -> Result<()> {
    let filter = EnvFilter::try_new(&config.telemetry.log_filter)
        .with_context(|| format!("parse telemetry.log_filter {:?}", config.telemetry.log_filter))?;
    if config.telemetry.json_logs {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .try_init()
            .map_err(|error| anyhow::anyhow!("initialize JSON tracing: {error}"))?;
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .try_init()
            .map_err(|error| anyhow::anyhow!("initialize tracing: {error}"))?;
    }
    Ok(())
}
