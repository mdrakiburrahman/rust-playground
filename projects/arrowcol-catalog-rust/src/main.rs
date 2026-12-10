use std::{io, net::SocketAddr, path::PathBuf};

use anyhow::{Context, Result};
use arrow_flight::flight_service_server::FlightServiceServer;
use arrowcol_catalog_client::rpc::schema_catalog_client::SchemaCatalogClient;
use arrowcol_catalog_client::{InternalRequestSigner, rpc};
use arrowcol_catalog_rust::{CatalogCesService, CatalogConfig, CatalogService, DdlIdentityPolicy, DdlIdentityVerifier};
use clap::{Parser, ValueEnum};

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
#[value(rename_all = "snake_case")]
enum DdlAuthMode {
    SignedIdentity,
    DevOnlyAllowUnsigned,
}

#[derive(Parser)]
struct Args {
    #[arg(long, env = "ARROWCOL_CATALOG_LISTEN", default_value = "0.0.0.0:8817")]
    listen: SocketAddr,
    #[arg(long, env = "ARROWCOL_CATALOG_WAREHOUSE_ROOT", default_value = "/data/warehouse")]
    warehouse_root: String,
    #[arg(long, env = "ARROWCOL_CATALOG_STATE_DIR", default_value = "/data/catalog")]
    state_dir: PathBuf,
    #[arg(long, env = "ARROWCOL_CATALOG_DDL_DIR")]
    ddl_dir: Option<PathBuf>,
    #[arg(long, env = "ARROWCOL_CATALOG_NATIVE_CONFIG")]
    native_config: Option<PathBuf>,
    #[arg(long, requires = "native_config")]
    inspect_native_table: Option<String>,
    #[arg(
        long,
        env = "ARROWCOL_CATALOG_DDL_AUTH_MODE",
        value_enum,
        default_value = "signed_identity"
    )]
    ddl_auth_mode: DdlAuthMode,
    #[arg(long, env = "ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE")]
    ddl_identity_secret_file: Option<PathBuf>,
    #[arg(long)]
    ingestion_layout: bool,
    /// Concurrent per-table Delta reads/creates during startup; serving waits for all of them.
    #[arg(long, env = "ARROWCOL_CATALOG_BOOTSTRAP_CONCURRENCY", default_value = "16")]
    bootstrap_concurrency: std::num::NonZeroUsize,
    #[arg(long)]
    healthcheck: bool,
    /// Drain and exit when the owner closes redirected stdin.
    #[arg(long)]
    shutdown_on_stdin_eof: bool,
}

fn stdin_shutdown() -> io::Result<tokio::sync::oneshot::Receiver<io::Result<()>>> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    // Do not block runtime shutdown if a signal wins while stdin is open.
    std::thread::Builder::new()
        .name("catalog-stdin".into())
        .spawn(move || {
            let result = io::copy(&mut io::stdin().lock(), &mut io::sink()).map(|_| ());
            let _ = sender.send(result);
        })?;
    Ok(receiver)
}

async fn wait_for_stdin(stdin: Option<tokio::sync::oneshot::Receiver<io::Result<()>>>) -> io::Result<()> {
    match stdin {
        Some(receiver) => receiver.await.map_err(io::Error::other)?,
        None => std::future::pending().await,
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(table) = &args.inspect_native_table {
        let config: arrowcol_catalog_rust::NativeConfig = serde_json::from_slice(&std::fs::read(
            args.native_config.as_ref().context("missing native config")?,
        )?)?;
        anyhow::ensure!(
            config.provider == arrowcol_catalog_rust::NativeProvider::Hive,
            "structured native inspection currently uses Hive Thrift; Unity has a JSON REST inspector"
        );
        println!(
            "{}",
            arrowcol_catalog_rust::inspect_hive_table(config.endpoint, table).await?
        );
        return Ok(());
    }
    if args.healthcheck {
        let endpoint = format!("http://127.0.0.1:{}", args.listen.port());
        let check = async {
            let mut client = SchemaCatalogClient::connect(endpoint).await?;
            let mut request = tonic::Request::new(rpc::Empty {});
            if args.ddl_auth_mode == DdlAuthMode::SignedIdentity {
                let path = args
                    .ddl_identity_secret_file
                    .as_deref()
                    .context("ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE or --ddl-identity-secret-file is required")?;
                InternalRequestSigner::from_file(path)?
                    .sign_message(&mut request, "/arrowcol.catalog.v1.SchemaCatalog/GetCurrentEventId")?;
            }
            client.get_current_event_id(request).await?;
            Ok::<_, anyhow::Error>(())
        };
        return tokio::time::timeout(std::time::Duration::from_secs(3), check).await?;
    }
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let _metrics_guard = arrowcol_buffer::MetricsGuard::install("arrowcol-catalog-rust")?;
    let ddl_identity_policy = match args.ddl_auth_mode {
        DdlAuthMode::SignedIdentity => {
            let path = args
                .ddl_identity_secret_file
                .as_deref()
                .context("ARROWCOL_CATALOG_DDL_IDENTITY_SECRET_FILE or --ddl-identity-secret-file is required")?;
            DdlIdentityPolicy::require_signed(DdlIdentityVerifier::from_file(path)?)
        }
        DdlAuthMode::DevOnlyAllowUnsigned => {
            tracing::warn!("dev_only_allow_unsigned bypasses catalog DDL identity verification; not for production");
            DdlIdentityPolicy::dev_only_allow_unsigned()
        }
    };
    let config = CatalogConfig {
        warehouse_root: args.warehouse_root,
        state_dir: args.state_dir,
        ddl_dir: args.ddl_dir,
        retained_events: 4096,
        ingestion_layout: args.ingestion_layout,
        bootstrap_concurrency: args.bootstrap_concurrency.get(),
    };
    let service = if let Some(path) = args.native_config {
        CatalogService::open_native(config, serde_json::from_slice(&std::fs::read(path)?)?).await?
    } else {
        CatalogService::open(config).await?
    };
    tracing::info!(listen = %args.listen, "catalog Flight SQL and CES ready");
    let shutdown_service = service.clone();
    let (signal_sender, signal_receiver) = tokio::sync::oneshot::channel();
    let stdin = args.shutdown_on_stdin_eof.then(stdin_shutdown).transpose()?;
    tonic::transport::Server::builder()
        .add_service(
            FlightServiceServer::new(service.flight_service_with_ddl_identity(ddl_identity_policy.clone()))
                .max_decoding_message_size(8 * 1024 * 1024)
                .max_encoding_message_size(8 * 1024 * 1024),
        )
        .add_service(arrowcol_catalog_rust::schema_catalog_server(CatalogCesService::new(
            service,
            ddl_identity_policy,
        )))
        .serve_with_shutdown(args.listen, async move {
            #[cfg(unix)]
            let signal = tokio::select! {
                result = tokio::signal::ctrl_c() => result,
                _ = terminate.recv() => Ok(()),
                result = wait_for_stdin(stdin) => result,
            };
            #[cfg(not(unix))]
            let signal = tokio::select! {
                result = tokio::signal::ctrl_c() => result,
                result = wait_for_stdin(stdin) => result,
            };
            tracing::info!("catalog draining Flight SQL and CES");
            shutdown_service.shutdown_watch_streams();
            let _ = signal_sender.send(signal);
        })
        .await?;
    signal_receiver.await??;
    arrow_deltalake::publisher::PublisherSession::close_shared_async().await?;
    tracing::info!("catalog publisher sessions drained and closed");
    Ok(())
}
