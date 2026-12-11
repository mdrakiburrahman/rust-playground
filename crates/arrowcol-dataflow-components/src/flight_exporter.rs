use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use arrow_array::RecordBatch;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};
use arrow_flight::{FlightData, FlightDescriptor};
use arrowcol_catalog::SchemaVersion;
use arrowcol_flight::{DdlCompletionMetadata, PutResultMetadata, decode_ddl_completion_metadata};
use arrowcol_protocol::{
    ClaimedSchemaFingerprint, ImplementationPool, IngestMetadata, ProtocolVersion, SchemaFingerprint, TableIdentity,
    fingerprint_schema,
};
use async_trait::async_trait;
use futures::{TryStreamExt, stream};
use linkme::distributed_slice;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_engine::ExporterFactory;
use otel_arrow_dfe_engine::config::ExporterConfig;
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::NodeControlMsg;
use otel_arrow_dfe_engine::error::Error;
use otel_arrow_dfe_engine::exporter::ExporterWrapper;
use otel_arrow_dfe_engine::local::exporter;
use otel_arrow_dfe_engine::message::{ExporterInbox, Message};
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::terminal_state::TerminalState;
use otel_arrow_dfe_otap::OTAP_EXPORTER_FACTORIES;
use otel_arrow_dfe_otap::pdata::OtapPdata;
use prost::Message as _;
use serde::Deserialize;
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};

use crate::config::{config_error, parse_config};
use crate::envelope::{ArrowcolBatchEnvelope, decode_record_set};
use crate::exporter::{BacklogRelease, ExportFailure, complete_publication};
use crate::forward_auth::{BearerAuth, BearerHeader, ForwardAuthConfig, TokenError, TokenSource};
use crate::metrics::RuntimeMetrics;

/// Forwarding client; its interceptor adds the bearer header when `auth` is configured.
type ForwardClient = FlightServiceClient<InterceptedService<Channel, BearerHeader>>;

/// DFE URN for forwarding Arrowcol batches to a downstream Arrow Flight collector.
pub const ARROW_FLIGHT_EXPORTER_URN: &str = "urn:otel:exporter:arrow_flight";

const fn default_forward_timeout() -> Duration {
    Duration::from_secs(30)
}

/// Downstream Arrowcol Flight endpoint for collector-to-collector chaining.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FlightExporterConfig {
    /// Downstream `http://host:port` or `https://host[:port]` Arrow Flight endpoint.
    ///
    /// HTTPS negotiates HTTP/2 and verifies the certificate chain and host name against the operating system trust
    /// store only; a process that sets `SSL_CERT_FILE` or `SSL_CERT_DIR` is rejected at startup.
    pub endpoint: String,
    /// Per-RPC deadline for DDL replay and batch forwarding.
    #[serde(default = "default_forward_timeout", with = "humantime_serde")]
    pub timeout: Duration,
    /// Replay local DDL (legacy default), or only admit already-registered contracts from a shared authority.
    #[serde(default)]
    pub registration: ForwardRegistration,
    /// Present a bearer token on every forwarding RPC. Requires `https`, or `http` to a loopback IP for local tests.
    /// Unset forwards without credentials.
    #[serde(default)]
    pub auth: Option<ForwardAuthConfig>,
}

/// How the downstream collector obtains its contract.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForwardRegistration {
    /// Preserve existing independent-catalogue chaining.
    #[default]
    ReplayDdl,
    /// Both collectors must resolve the same authority; never send CREATE/ALTER on the data path.
    SharedCatalog,
}

impl FlightExporterConfig {
    fn endpoint(&self) -> Result<Endpoint, String> {
        self.build_endpoint(|| {
            reject_trust_store_overrides(|name| std::env::var_os(name))?;
            Ok(ClientTlsConfig::new().with_native_roots())
        })
    }

    fn build_endpoint(&self, https: impl FnOnce() -> Result<ClientTlsConfig, String>) -> Result<Endpoint, String> {
        if self.timeout.is_zero() {
            return Err("arrow_flight exporter timeout must be positive".to_owned());
        }
        let endpoint = Endpoint::from_shared(self.endpoint.clone())
            .map_err(|error| format!("invalid arrow_flight exporter endpoint: {error}"))?
            .connect_timeout(self.timeout)
            .timeout(self.timeout);
        if self.auth.is_some() {
            crate::forward_auth::require_protected_endpoint(endpoint.uri())?;
        }
        match endpoint.uri().scheme_str() {
            Some("http") => Ok(endpoint),
            Some("https") => endpoint
                .tls_config(https()?)
                .map_err(|error| format!("invalid arrow_flight exporter TLS configuration: {error}")),
            _ => Err("arrow_flight exporter endpoint must use http or https".to_owned()),
        }
    }
}

/// Process variables that make the native-roots loader replace the operating system trust store.
const TRUST_STORE_OVERRIDES: [&str; 2] = ["SSL_CERT_FILE", "SSL_CERT_DIR"];

/// Keeps the HTTPS contract of trusting the operating system store only: the loader honours these variables on every
/// platform, so a process that sets one is rejected instead of silently trusting different roots.
fn reject_trust_store_overrides(var: impl Fn(&str) -> Option<OsString>) -> Result<(), String> {
    match TRUST_STORE_OVERRIDES.into_iter().find(|name| var(name).is_some()) {
        Some(name) => Err(format!(
            "arrow_flight exporter https endpoints trust the operating system certificate store only; unset {name}"
        )),
        None => Ok(()),
    }
}

/// Minimum spacing between failure warnings while forwarding keeps failing.
const FAILURE_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Where a failed forward originated. Only this classification and the gRPC status code are logged, never the
/// failure text, which can carry downstream-controlled content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FailureOrigin {
    /// The client could not complete the exchange: DNS, connect, TLS, deadline or stream reset.
    Transport,
    /// A gRPC status without an underlying error. It may come from the downstream or from the local client stack, so
    /// it is not attributed to either.
    Rpc,
    /// Decided locally, such as a missing local catalog or an inconsistent acknowledgement.
    Local,
    /// No bearer token was available for an exporter with `auth`; nothing was sent.
    Token(TokenError),
}

impl FailureOrigin {
    const fn label(self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::Rpc => "rpc",
            Self::Local => "local",
            Self::Token(error) => error.label(),
        }
    }
}

/// A forwarding failure with the safe detail needed to report it.
#[derive(Debug)]
struct ForwardFailure {
    failure: ExportFailure,
    origin: FailureOrigin,
    code: Option<Code>,
}

impl From<ExportFailure> for ForwardFailure {
    fn from(failure: ExportFailure) -> Self {
        Self {
            failure,
            origin: FailureOrigin::Local,
            code: None,
        }
    }
}

/// No token means nothing was sent; durable_buffer keeps the batch and retries it.
fn token_failure(error: TokenError) -> ForwardFailure {
    ForwardFailure {
        failure: ExportFailure::Transient(error.to_string()),
        origin: FailureOrigin::Token(error),
        code: None,
    }
}

impl fmt::Display for ForwardFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.failure.fmt(f)
    }
}

/// Reports a persistent forwarding outage at `warn` without flooding: the first failure of a streak immediately,
/// then at most one summary per interval, and one notice when forwarding recovers.
struct FailureWarnings {
    endpoint: String,
    interval: Duration,
    consecutive: u64,
    suppressed: u64,
    last_warned: Option<Instant>,
}

impl FailureWarnings {
    fn new(endpoint: &Endpoint) -> Self {
        let uri = endpoint.uri();
        let default_port = if uri.scheme_str() == Some("https") { 443 } else { 80 };
        Self {
            endpoint: format!(
                "{}:{}",
                uri.host().unwrap_or("unknown"),
                uri.port_u16().unwrap_or(default_port)
            ),
            interval: FAILURE_WARN_INTERVAL,
            consecutive: 0,
            suppressed: 0,
            last_warned: None,
        }
    }

    fn failed(&mut self, failure: &ForwardFailure, now: Instant) {
        self.consecutive = self.consecutive.saturating_add(1);
        let due = self
            .last_warned
            .is_none_or(|last| now.saturating_duration_since(last) >= self.interval);
        if !due {
            self.suppressed = self.suppressed.saturating_add(1);
            return;
        }
        tracing::warn!(
            endpoint = %self.endpoint,
            class = failure.origin.label(),
            grpc_code = %failure.code.map_or_else(|| "none".to_owned(), |code| format!("{code:?}")),
            consecutive_failures = self.consecutive,
            suppressed_failures = self.suppressed,
            "arrow_flight forwarding failed; delivery was not confirmed"
        );
        self.suppressed = 0;
        self.last_warned = Some(now);
    }

    fn succeeded(&mut self) {
        if self.consecutive == 0 {
            return;
        }
        tracing::warn!(
            endpoint = %self.endpoint,
            failed_batches = self.consecutive,
            "arrow_flight forwarding recovered"
        );
        self.consecutive = 0;
        self.suppressed = 0;
        self.last_warned = None;
    }
}

/// Forwards each admitted Arrowcol batch, with its catalog DDL, to the next collector.
pub struct ArrowFlightExporter {
    endpoint: Endpoint,
    timeout: Duration,
    registration: ForwardRegistration,
    downstream_versions: HashMap<(TableIdentity, SchemaVersion), SchemaVersion>,
    warnings: FailureWarnings,
    auth: Option<BearerAuth>,
    header: BearerHeader,
    metrics: Arc<RuntimeMetrics>,
    /// Durable-backlog releases for the batches of the pdata being forwarded, settled once its outcome is final.
    releases: Vec<BacklogRelease>,
}

impl ArrowFlightExporter {
    fn new(config: &FlightExporterConfig) -> Result<Self, String> {
        let endpoint = config.endpoint()?;
        let source = config
            .auth
            .map(|auth| crate::forward_auth::token_source(auth.source))
            .transpose()?;
        Ok(Self::with_endpoint(config, endpoint, source))
    }

    fn with_endpoint(config: &FlightExporterConfig, endpoint: Endpoint, source: Option<Arc<dyn TokenSource>>) -> Self {
        let auth = source.map(BearerAuth::new);
        Self {
            warnings: FailureWarnings::new(&endpoint),
            endpoint,
            timeout: config.timeout,
            registration: config.registration,
            downstream_versions: HashMap::new(),
            header: auth.as_ref().map(BearerAuth::header).unwrap_or_default(),
            auth,
            metrics: crate::metrics::global_metrics(),
            releases: Vec::new(),
        }
    }

    #[cfg(test)]
    fn with_metrics(mut self, metrics: Arc<RuntimeMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    /// A lazily connecting client whose every RPC carries the current bearer token, if `auth` is configured.
    fn client(&self) -> ForwardClient {
        FlightServiceClient::with_interceptor(self.endpoint.connect_lazy(), self.header.clone())
    }

    /// Reports the outcome of one forwarded batch and hands the feedback layer the unchanged failure.
    fn observe(&mut self, result: Result<(), ForwardFailure>, now: Instant) -> Result<(), ExportFailure> {
        match result {
            Ok(()) => {
                self.warnings.succeeded();
                Ok(())
            }
            Err(failure) => {
                self.warnings.failed(&failure, now);
                Err(failure.failure)
            }
        }
    }

    /// Forwards one pdata, reports it, and settles its durable backlog: released when delivered or permanently
    /// refused, kept when the failure is transient because the durable buffer retries it.
    async fn export(
        &mut self,
        client: &mut ForwardClient,
        pdata: &OtapPdata,
        now: Instant,
    ) -> Result<(), ExportFailure> {
        let result = self.forward(client, pdata).await;
        let result = self.observe(result, now);
        for release in self.releases.drain(..) {
            release.settle(result.as_ref().map(|_| ()));
        }
        result
    }

    async fn forward(&mut self, client: &mut ForwardClient, pdata: &OtapPdata) -> Result<(), ForwardFailure> {
        let result = self.forward_records(client, pdata).await;
        match result {
            // With `auth`, a token still rejected after one forced refresh, or an identity not yet authorized, may be
            // accepted once the provider or the downstream's role assignment recovers, so the batch stays buffered.
            Err(mut failure) if self.auth.is_some() && failure.code.is_some_and(is_auth_rejection) => {
                failure.failure = ExportFailure::Transient(failure.failure.to_string());
                Err(failure)
            }
            result => result,
        }
    }

    async fn forward_records(&mut self, client: &mut ForwardClient, pdata: &OtapPdata) -> Result<(), ForwardFailure> {
        self.releases.clear();
        let (_, payload) = pdata.clone().into_parts();
        let Ok(records) = payload.into_pdata_arrow() else {
            return Err(ExportFailure::Permanent("arrow_flight exporter requires Arrowcol pdata".to_owned()).into());
        };
        let decoded = decode_record_set(*records).map_err(ExportFailure::Envelope)?;
        self.releases = decoded
            .iter()
            .filter_map(|batch| {
                let rows = u64::try_from(batch.batch.num_rows()).unwrap_or(u64::MAX);
                let bytes = arrow_deltalake::record_batch_logical_bytes(&batch.batch).unwrap_or(0);
                BacklogRelease::for_admitted(&self.metrics, &batch.envelope, rows, bytes)
            })
            .collect();
        if let Some(auth) = self.auth.as_mut() {
            auth.ensure(SystemTime::now()).await.map_err(token_failure)?;
        }
        for decoded in decoded {
            let key = (decoded.envelope.table.clone(), decoded.envelope.target_schema_version);
            let version = match (self.registration, self.downstream_versions.get(&key)) {
                (ForwardRegistration::SharedCatalog, _) => decoded.envelope.target_schema_version,
                (_, Some(version)) => *version,
                (_, None) => {
                    let version = self.replay_ddl(client, &decoded.envelope).await?;
                    self.downstream_versions.insert(key.clone(), version);
                    version
                }
            };
            if let Err(error) = self.put_authorized(client, &key.0, version, decoded.batch).await {
                self.downstream_versions.remove(&key);
                return Err(error);
            }
        }
        Ok(())
    }

    /// After the downstream rejected the token, replaces it once; true when the RPC should be retried.
    async fn reauthorize(&mut self, failure: &ForwardFailure) -> Result<bool, ForwardFailure> {
        match self.auth.as_mut() {
            Some(auth) if failure.code == Some(Code::Unauthenticated) => {
                auth.force_refresh(SystemTime::now()).await.map_err(token_failure)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn put_authorized(
        &mut self,
        client: &mut ForwardClient,
        table: &TableIdentity,
        version: SchemaVersion,
        batch: RecordBatch,
    ) -> Result<(), ForwardFailure> {
        match self.put(client, table, version, batch.clone()).await {
            Err(failure) if self.reauthorize(&failure).await? => self.put(client, table, version, batch).await,
            result => result,
        }
    }

    async fn register_authorized(
        &mut self,
        client: &mut ForwardClient,
        table: &TableIdentity,
        ddl: &str,
        fingerprint: SchemaFingerprint,
    ) -> Result<DdlCompletionMetadata, ForwardFailure> {
        match self.register(client, table, ddl, fingerprint).await {
            Err(failure) if self.reauthorize(&failure).await? => self.register(client, table, ddl, fingerprint).await,
            result => result,
        }
    }

    async fn replay_ddl(
        &mut self,
        client: &mut ForwardClient,
        envelope: &ArrowcolBatchEnvelope,
    ) -> Result<SchemaVersion, ForwardFailure> {
        let table = &envelope.table;
        let history = crate::catalogs::history_through(table, envelope.target_schema_version)
            .await
            .map_err(ExportFailure::Transient)?
            .ok_or_else(|| {
                ExportFailure::Permanent(format!(
                    "no local catalog holds {}.{}.{} v{}",
                    table.catalog(),
                    table.schema(),
                    table.table(),
                    envelope.target_schema_version
                ))
            })?;
        let mut downstream = None;
        for version in &history {
            let completion = self
                .register_authorized(client, table, version.canonical_ddl(), version.fingerprint())
                .await?;
            if completion.schema_fingerprint() != version.fingerprint() {
                return Err(ExportFailure::Permanent(
                    "downstream catalog schema diverged from the local catalog".to_owned(),
                )
                .into());
            }
            downstream = Some(completion.schema_version());
        }
        Ok(downstream.ok_or_else(|| ExportFailure::Permanent("local catalog history is empty".to_owned()))?)
    }

    async fn register(
        &self,
        client: &mut ForwardClient,
        table: &TableIdentity,
        ddl: &str,
        fingerprint: SchemaFingerprint,
    ) -> Result<DdlCompletionMetadata, ForwardFailure> {
        let command = CommandStatementUpdate {
            query: ddl.to_owned(),
            transaction_id: None,
        };
        let descriptor = FlightDescriptor {
            r#type: DescriptorType::Cmd as i32,
            cmd: command.as_any().encode_to_vec().into(),
            path: Vec::new(),
        };
        let mut request = Request::new(stream::iter(vec![FlightData {
            flight_descriptor: Some(descriptor),
            ..FlightData::default()
        }]));
        insert_ingest_metadata(&mut request, table, fingerprint)?;
        request.set_timeout(self.timeout);
        let response = client.do_put(request).await.map_err(status_failure)?;
        let completion = match decode_ddl_completion_metadata(response.metadata()) {
            Ok(completion) => completion,
            Err(error) => {
                // An authenticating proxy answers HTTP 401 or 403 without gRPC headers; its status surfaces only from
                // the body, and a 401 must reach the forced token refresh.
                if self.auth.is_some()
                    && let Err(status) = response.into_inner().message().await
                    && is_auth_rejection(status.code())
                {
                    return Err(status_failure(status));
                }
                return Err(ExportFailure::Transient(error.to_string()).into());
            }
        };
        let mut results = response.into_inner();
        while results.message().await.map_err(status_failure)?.is_some() {}
        Ok(completion)
    }

    async fn put(
        &self,
        client: &mut ForwardClient,
        table: &TableIdentity,
        version: SchemaVersion,
        batch: RecordBatch,
    ) -> Result<(), ForwardFailure> {
        let schema = batch.schema();
        let expected_rows = batch.num_rows() as u64;
        let expected_fingerprint = fingerprint_schema(schema.as_ref());
        let descriptor = FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Default::default(),
            path: vec![
                table.catalog().to_string(),
                table.schema().to_string(),
                table.table().to_string(),
                format!("v{version}"),
            ],
        };
        let encoded = FlightDataEncoderBuilder::new()
            .with_schema(Arc::clone(&schema))
            .with_flight_descriptor(Some(descriptor))
            .build(stream::iter([Ok::<RecordBatch, FlightError>(batch)]))
            .try_collect::<Vec<_>>()
            .await
            .map_err(|error| ExportFailure::Permanent(error.to_string()))?;
        let mut request = Request::new(stream::iter(encoded));
        insert_ingest_metadata(&mut request, table, expected_fingerprint)?;
        request.set_timeout(self.timeout);
        let mut results = client.do_put(request).await.map_err(status_failure)?.into_inner();
        let mut admitted = false;
        while let Some(result) = results.message().await.map_err(status_failure)? {
            if admitted {
                return Err(
                    ExportFailure::Transient("downstream sent a result after final admission".to_owned()).into(),
                );
            }
            match PutResultMetadata::from_put_result(&result)
                .map_err(|error| ExportFailure::Transient(error.to_string()))?
            {
                PutResultMetadata::Progress { .. } => {}
                PutResultMetadata::BestEffortAdmission {
                    source_schema_version,
                    target_schema_version,
                    schema_fingerprint,
                    summary,
                    ..
                }
                | PutResultMetadata::DurableAdmission {
                    source_schema_version,
                    target_schema_version,
                    schema_fingerprint,
                    summary,
                    ..
                } if source_schema_version == version
                    && target_schema_version >= version
                    && schema_fingerprint == expected_fingerprint
                    && summary.rows() == expected_rows =>
                {
                    admitted = true;
                }
                _ => {
                    return Err(ExportFailure::Transient(
                        "downstream Flight acknowledgement contract was inconsistent".to_owned(),
                    )
                    .into());
                }
            }
        }
        if admitted {
            Ok(())
        } else {
            Err(ExportFailure::Transient("downstream Flight DoPut completed without an admission".to_owned()).into())
        }
    }
}

fn insert_ingest_metadata<T>(
    request: &mut Request<T>,
    table: &TableIdentity,
    fingerprint: SchemaFingerprint,
) -> Result<(), ExportFailure> {
    let metadata = IngestMetadata::new(
        ProtocolVersion::CURRENT,
        ImplementationPool::Dataflow,
        table.clone(),
        ClaimedSchemaFingerprint::new(fingerprint),
    );
    for (key, value) in metadata.to_ascii_pairs() {
        let value =
            MetadataValue::try_from(value.as_str()).map_err(|error| ExportFailure::Permanent(error.to_string()))?;
        request.metadata_mut().insert(key, value);
    }
    Ok(())
}

/// A downstream refusal of the credential (401) or of its identity (403), which `auth` keeps transient.
const fn is_auth_rejection(code: Code) -> bool {
    matches!(code, Code::Unauthenticated | Code::PermissionDenied)
}

fn status_failure(status: Status) -> ForwardFailure {
    let code = status.code();
    let origin = if std::error::Error::source(&status).is_some() {
        FailureOrigin::Transport
    } else {
        FailureOrigin::Rpc
    };
    let message = format!("downstream Flight {:?}: {}", code, status.message());
    let failure = match code {
        Code::InvalidArgument | Code::PermissionDenied | Code::Unauthenticated | Code::Unimplemented => {
            ExportFailure::Permanent(message)
        }
        _ => ExportFailure::Transient(message),
    };
    ForwardFailure {
        failure,
        origin,
        code: Some(code),
    }
}

#[async_trait(?Send)]
impl exporter::Exporter<OtapPdata> for ArrowFlightExporter {
    async fn start(
        mut self: Box<Self>,
        mut inbox: ExporterInbox<OtapPdata>,
        effect_handler: exporter::EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        let mut client = self.client();
        loop {
            match inbox.recv().await? {
                Message::PData(pdata) => {
                    let result = self.export(&mut client, &pdata, Instant::now()).await;
                    complete_publication(&effect_handler, pdata, result).await?;
                }
                Message::Control(NodeControlMsg::Shutdown { .. }) => break,
                Message::Control(_) => {}
            }
        }
        Ok(TerminalState::default())
    }
}

fn validate_exporter_config(value: &serde_json::Value) -> Result<(), otel_arrow_dfe_config::error::Error> {
    let config: FlightExporterConfig = parse_config(value)?;
    config.endpoint().map_err(config_error)?;
    config
        .auth
        .map_or(Ok(()), |auth| crate::forward_auth::check_supported(auth.source))
        .map_err(config_error)
}

fn create_exporter(
    _pipeline: PipelineContext,
    node: NodeId,
    node_config: Arc<NodeUserConfig>,
    exporter_config: &ExporterConfig,
    _capabilities: &otel_arrow_dfe_engine::capability::registry::Capabilities,
) -> Result<ExporterWrapper<OtapPdata>, otel_arrow_dfe_config::error::Error> {
    let config: FlightExporterConfig = parse_config(&node_config.config)?;
    let exporter = ArrowFlightExporter::new(&config).map_err(config_error)?;
    Ok(ExporterWrapper::local(exporter, node, node_config, exporter_config))
}

/// External DFE exporter registration.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Exporter)]
#[distributed_slice(OTAP_EXPORTER_FACTORIES)]
pub static ARROW_FLIGHT_EXPORTER: ExporterFactory<OtapPdata> = ExporterFactory {
    name: ARROW_FLIGHT_EXPORTER_URN,
    create: create_exporter,
    context_declarations: None,
    wiring_contract: otel_arrow_dfe_engine::wiring_contract::WiringContract::UNRESTRICTED
        .with_pdata(otel_arrow_dfe_engine::wiring_contract::PdataWiringContract::PLUGGABLE_ARROW_SINK),
    validate_config: validate_exporter_config,
};

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use std::sync::Mutex;

    use anyhow::Result;
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrowcol_catalog::{
        CatalogControlPlane, CatalogStore, DdlParser, FlightSqlDdlHandler, FlightSqlDdlRequest, MemoryCatalogStore,
    };
    use arrowcol_flight::{ArrowColFlightService, BatchAdmission};
    use arrowcol_protocol::{
        CATALOG_METADATA_KEY, CLAIMED_SCHEMA_FINGERPRINT_METADATA_KEY, CollectorInstanceId, FencingToken,
        IMPLEMENTATION_POOL_METADATA_KEY, LeaseId, PROTOCOL_VERSION_METADATA_KEY, PublicationId, RawGrpcMetadata,
        SCHEMA_METADATA_KEY, TABLE_METADATA_KEY,
    };
    use arrowcol_routing::{LeaseKey, MemoryRoutingStore, RoutingStore};
    use otel_arrow_dfe_pdata_codec::OtapPayload;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::service::InterceptorLayer;
    use tonic::transport::{Identity, ServerTlsConfig};

    use super::*;
    use crate::envelope::encode_record_batch;
    use crate::forward_auth::tests::{ScriptedSource, in_one_hour};
    use crate::forward_auth::{FORWARD_TOKEN_PIPE_ENV, ForwardAuthKind, TokenSourceKind};
    use crate::metrics::RuntimeMetrics;
    use crate::receiver::tests::{CaptureSender, ready_collector};
    use crate::receiver::{DfeAdmission, PdataSender, allow_all_authenticator};
    use crate::routing::{LeaseResolver, StoreLeaseResolver};

    struct Downstream {
        endpoint: String,
        catalog: Arc<MemoryCatalogStore>,
        routing: Arc<MemoryRoutingStore>,
        instance_id: CollectorInstanceId,
        sender: Arc<CaptureSender>,
    }

    /// Stands in for an authenticating front end such as MISE: admits only `Bearer <expected>` (anything when
    /// `expected` is unset), refuses every caller's identity while `deny` is set, and records every presented
    /// `authorization` value.
    #[derive(Clone, Default)]
    struct TokenGate {
        expected: Arc<Mutex<Option<String>>>,
        deny: Arc<std::sync::atomic::AtomicBool>,
        seen: Arc<Mutex<Vec<Option<String>>>>,
        /// Reject as an HTTP proxy does (401 or 403 without gRPC headers) instead of with a gRPC status.
        http_401: bool,
    }

    impl TokenGate {
        fn expecting(token: &str, http_401: bool) -> Self {
            let gate = Self {
                http_401,
                ..Self::default()
            };
            gate.expect(token);
            gate
        }

        fn expect(&self, token: &str) {
            *self.expected.lock().expect("gate lock") = Some(format!("Bearer {token}"));
        }

        fn deny(&self, deny: bool) {
            self.deny.store(deny, std::sync::atomic::Ordering::SeqCst);
        }

        fn seen(&self) -> Vec<Option<String>> {
            self.seen.lock().expect("gate lock").clone()
        }
    }

    #[derive(Clone)]
    struct Gated<S> {
        inner: S,
        gate: TokenGate,
    }

    impl<S: tonic::server::NamedService> tonic::server::NamedService for Gated<S> {
        const NAME: &'static str = S::NAME;
    }

    impl<S, B, RB> tonic::codegen::Service<tonic::codegen::http::Request<B>> for Gated<S>
    where
        S: tonic::codegen::Service<tonic::codegen::http::Request<B>, Response = tonic::codegen::http::Response<RB>>,
        S::Future: Send + 'static,
        S::Error: Send + 'static,
        RB: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
        RB::Error: Into<tonic::codegen::StdError>,
    {
        type Response = tonic::codegen::http::Response<tonic::body::Body>;
        type Error = S::Error;
        type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }

        fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
            let presented = request
                .headers()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let expected = self.gate.expected.lock().expect("gate lock").clone();
            let denied = self.gate.deny.load(std::sync::atomic::Ordering::SeqCst);
            let admitted = !denied && (expected.is_none() || presented == expected);
            self.gate.seen.lock().expect("gate lock").push(presented);
            if admitted {
                let response = self.inner.call(request);
                return Box::pin(async move { response.await.map(|response| response.map(tonic::body::Body::new)) });
            }
            let response = match (self.gate.http_401, denied) {
                (true, denied) => {
                    let mut response = tonic::codegen::http::Response::new(tonic::body::Body::empty());
                    *response.status_mut() = if denied {
                        tonic::codegen::http::StatusCode::FORBIDDEN
                    } else {
                        tonic::codegen::http::StatusCode::UNAUTHORIZED
                    };
                    response
                }
                (false, true) => Status::permission_denied("identity not authorized").into_http(),
                (false, false) => Status::unauthenticated("bearer token rejected").into_http(),
            };
            Box::pin(async move { Ok(response) })
        }
    }

    /// Mirrors the router, which cannot route any `DoPut`, DDL included, without collector routing metadata.
    fn require_routing_metadata(request: Request<()>) -> Result<Request<()>, Status> {
        let value = |key: &str| request.metadata().get(key).and_then(|value| value.to_str().ok());
        IngestMetadata::parse(RawGrpcMetadata {
            protocol_version: value(PROTOCOL_VERSION_METADATA_KEY),
            implementation_pool: value(IMPLEMENTATION_POOL_METADATA_KEY),
            catalog: value(CATALOG_METADATA_KEY),
            schema: value(SCHEMA_METADATA_KEY),
            table: value(TABLE_METADATA_KEY),
            claimed_schema_fingerprint: value(CLAIMED_SCHEMA_FINGERPRINT_METADATA_KEY),
        })
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        Ok(request)
    }

    async fn downstream(allow_ddl: bool) -> Result<Downstream> {
        serve_downstream(allow_ddl, None, TokenGate::default()).await
    }

    async fn serve_downstream(allow_ddl: bool, tls: Option<Identity>, gate: TokenGate) -> Result<Downstream> {
        let catalog = Arc::new(MemoryCatalogStore::new());
        let control = Arc::new(CatalogControlPlane::new(
            DdlParser::default(),
            Arc::clone(&catalog) as Arc<dyn CatalogStore>,
        ));
        let routing = Arc::new(MemoryRoutingStore::default());
        let instance_id = CollectorInstanceId::new();
        ready_collector(&routing, instance_id).await?;
        let sender = Arc::new(CaptureSender {
            sent: Mutex::new(Vec::new()),
            gate: None,
        });
        let metrics = Arc::new(RuntimeMetrics::new(instance_id));
        metrics.configure_receiver(2, 1_000_000_000, 1_000_000, 10_000, 16, 2);
        metrics.set_catalog_ready(true);
        metrics.set_registered(true);
        let resolver = StoreLeaseResolver::new(Arc::clone(&routing) as Arc<dyn RoutingStore>, instance_id)
            .claiming(Duration::from_secs(60));
        let admission = Arc::new(DfeAdmission::new(
            Arc::clone(&sender) as Arc<dyn PdataSender>,
            Arc::new(resolver),
            instance_id,
            "dfe-flight-downstream",
            2,
            metrics,
        ));
        let mut service = ArrowColFlightService::new(
            ImplementationPool::Dataflow,
            Arc::clone(&catalog) as Arc<dyn CatalogStore>,
            Arc::new(allow_all_authenticator().map_err(anyhow::Error::msg)?),
            admission as Arc<dyn BatchAdmission>,
            arrowcol_flight::RuntimeLimits::default(),
        )?;
        if allow_ddl {
            service = service.with_ddl_handler(control as Arc<dyn FlightSqlDdlHandler>);
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let mut server = tonic::transport::Server::builder();
        let endpoint = match tls {
            Some(identity) => {
                server = server.tls_config(ServerTlsConfig::new().identity(identity))?;
                format!("https://localhost:{port}")
            }
            None => format!("http://127.0.0.1:{port}"),
        };
        drop(tokio::spawn(
            server
                .layer(InterceptorLayer::new(require_routing_metadata))
                .add_service(Gated {
                    inner: service.into_tonic_service(),
                    gate,
                })
                // Like a receiver with `tcp_nodelay: true`; Nagle plus delayed ACKs stall each Linux loopback DoPut.
                .serve_with_incoming(tokio_stream::StreamExt::map(
                    TcpListenerStream::new(listener),
                    |stream| {
                        let stream = stream?;
                        stream.set_nodelay(true)?;
                        Ok::<_, std::io::Error>(stream)
                    },
                )),
        ));
        Ok(Downstream {
            endpoint,
            catalog,
            routing,
            instance_id,
            sender,
        })
    }

    async fn upstream_table(ddl: &str) -> Result<(TableIdentity, Arc<arrow_schema::Schema>)> {
        let catalog = Arc::new(MemoryCatalogStore::new());
        let control = CatalogControlPlane::new(DdlParser::default(), Arc::clone(&catalog) as Arc<dyn CatalogStore>);
        let completion = control.execute_ddl(FlightSqlDdlRequest::new(ddl)).await?;
        let current = catalog
            .current_schema(completion.identity())
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing schema"))?;
        crate::catalogs::register(catalog as Arc<dyn CatalogStore>).map_err(anyhow::Error::msg)?;
        Ok((completion.identity().clone(), Arc::new(current.arrow_schema()?)))
    }

    fn pdata(table: &TableIdentity, schema: &Arc<arrow_schema::Schema>, ids: Vec<i64>) -> Result<OtapPdata> {
        pdata_held_by(table, schema, ids, CollectorInstanceId::new())
    }

    /// Like [`pdata`], attributed to `holder`, the process whose receiver admitted the batch.
    fn pdata_held_by(
        table: &TableIdentity,
        schema: &Arc<arrow_schema::Schema>,
        ids: Vec<i64>,
        holder: CollectorInstanceId,
    ) -> Result<OtapPdata> {
        let bodies = ids.iter().map(|id| Some(format!("row-{id}"))).collect::<Vec<_>>();
        let batch = RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(Int64Array::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(bodies)) as ArrayRef,
            ],
        )?;
        let envelope = ArrowcolBatchEnvelope {
            publication_id: Some(PublicationId::new()),
            ingested_at_ms: None,
            table: table.clone(),
            source_schema_version: SchemaVersion::FIRST,
            target_schema_version: SchemaVersion::FIRST,
            lease_id: LeaseId::new(),
            holder_instance_id: holder,
            fencing_token: FencingToken::new(1)?,
            instance_key: "dfe-flight-upstream".to_owned(),
        };
        Ok(OtapPdata::new_todo_context(OtapPayload::from_pdata_arrow(
            encode_record_batch(envelope, batch)?,
        )))
    }

    fn exporter(endpoint: &str) -> Result<(ArrowFlightExporter, ForwardClient)> {
        let config = FlightExporterConfig {
            endpoint: endpoint.to_owned(),
            timeout: Duration::from_secs(10),
            registration: ForwardRegistration::ReplayDdl,
            auth: None,
        };
        let exporter = ArrowFlightExporter::new(&config).map_err(anyhow::Error::msg)?;
        let client = exporter.client();
        Ok((exporter, client))
    }

    const BEARER_SDK_PIPE: ForwardAuthConfig = ForwardAuthConfig {
        kind: ForwardAuthKind::Bearer,
        source: TokenSourceKind::SdkPipe,
    };

    /// An authenticated exporter whose tokens come from `source` instead of the SDK pipe.
    fn authenticated_exporter(
        endpoint: &str,
        source: &Arc<ScriptedSource>,
    ) -> Result<(ArrowFlightExporter, ForwardClient)> {
        let config = FlightExporterConfig {
            endpoint: endpoint.to_owned(),
            timeout: Duration::from_secs(10),
            registration: ForwardRegistration::ReplayDdl,
            auth: Some(BEARER_SDK_PIPE),
        };
        let endpoint = config
            .build_endpoint(|| Err("test downstreams are plaintext".to_owned()))
            .map_err(anyhow::Error::msg)?;
        let exporter =
            ArrowFlightExporter::with_endpoint(&config, endpoint, Some(Arc::clone(source) as Arc<dyn TokenSource>));
        let client = exporter.client();
        Ok((exporter, client))
    }

    fn delivered_rows(downstream: &Downstream) -> usize {
        downstream
            .sender
            .sent
            .lock()
            .expect("capture lock")
            .iter()
            .map(|(_, pdata)| pdata.clone().num_items())
            .sum()
    }

    #[derive(Clone, Default)]
    struct LogCapture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogCapture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("log lock").extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogCapture {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    impl LogCapture {
        fn lines(&self) -> Vec<String> {
            String::from_utf8_lossy(&self.0.lock().expect("log lock"))
                .lines()
                .map(str::to_owned)
                .collect()
        }
    }

    fn capture_warnings() -> (LogCapture, tracing::subscriber::DefaultGuard) {
        let logs = LogCapture::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        (logs, tracing::subscriber::set_default(subscriber))
    }

    /// Scenario: the downstream never answers, then answers with a rejection whose free text must not leak.
    /// Guarantees: the first failure warns at once, the outage then warns once per interval with the suppressed
    /// count, only bounded fields are logged, and the failure reaches the feedback layer unchanged.
    #[tokio::test]
    async fn persistent_forward_failures_warn_once_per_interval_with_bounded_fields() -> Result<()> {
        let (table, schema) =
            upstream_table("CREATE TABLE chain.warn.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;
        let unreachable = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
            format!("http://127.0.0.1:{}", listener.local_addr()?.port())
        };
        let (mut exporter, mut client) = exporter(&unreachable)?;
        let (logs, _guard) = capture_warnings();
        let start = Instant::now();

        let refused = exporter.forward(&mut client, &pdata(&table, &schema, vec![1])?).await;
        let was_permanent = refused.as_ref().err().map(|failure| failure.failure.permanent());
        let nack = exporter
            .observe(refused, start)
            .expect_err("a refused connection must be a failure");
        assert_eq!(
            Some(nack.permanent()),
            was_permanent,
            "the feedback layer must see the original failure"
        );
        let first = logs.lines();
        assert_eq!(first.len(), 1, "{first:?}");
        for expected in [
            "WARN",
            "arrow_flight forwarding failed",
            "endpoint=127.0.0.1:",
            "class=\"transport\"",
            "consecutive_failures=1",
            "suppressed_failures=0",
        ] {
            assert!(first[0].contains(expected), "missing {expected}: {}", first[0]);
        }

        let rejected = || status_failure(Status::permission_denied("secret=do-not-log"));
        exporter
            .observe(Err(rejected()), start + Duration::from_secs(1))
            .expect_err("rejection");
        assert_eq!(logs.lines().len(), 1, "a failure inside the interval must not warn");

        let nack = exporter
            .observe(Err(rejected()), start + FAILURE_WARN_INTERVAL)
            .expect_err("rejection");
        assert!(nack.permanent());
        let lines = logs.lines();
        assert_eq!(lines.len(), 2, "{lines:?}");
        for expected in [
            "class=\"rpc\"",
            "grpc_code=PermissionDenied",
            "consecutive_failures=3",
            "suppressed_failures=1",
        ] {
            assert!(lines[1].contains(expected), "missing {expected}: {}", lines[1]);
        }
        assert!(
            lines.iter().all(|line| !line.contains("do-not-log")),
            "downstream text must never be logged: {lines:?}"
        );
        Ok(())
    }

    /// Scenario: forwarding fails, then the downstream becomes reachable, then it fails again.
    /// Guarantees: recovery is reported once with the failed count, and the next outage warns immediately.
    #[tokio::test]
    async fn recovered_forwarding_is_reported_once_and_rearms_the_warning() -> Result<()> {
        let (table, schema) =
            upstream_table("CREATE TABLE chain.recover.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;
        let downstream = downstream(true).await?;
        let (mut exporter, mut client) = exporter(&downstream.endpoint)?;
        let (logs, _guard) = capture_warnings();
        let now = Instant::now();

        exporter
            .observe(Err(status_failure(Status::unavailable("down"))), now)
            .expect_err("failure");
        exporter
            .observe(
                Err(status_failure(Status::unavailable("down"))),
                now + Duration::from_secs(1),
            )
            .expect_err("failure");
        let delivered = exporter.forward(&mut client, &pdata(&table, &schema, vec![1])?).await;
        exporter.observe(delivered, now + Duration::from_secs(2))?;
        let delivered = exporter.forward(&mut client, &pdata(&table, &schema, vec![2])?).await;
        exporter.observe(delivered, now + Duration::from_secs(3))?;
        assert_eq!(downstream.sender.sent.lock().expect("capture lock").len(), 2);
        let lines = logs.lines();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[1].contains("arrow_flight forwarding recovered"), "{}", lines[1]);
        assert!(lines[1].contains("failed_batches=2"), "{}", lines[1]);

        exporter
            .observe(
                Err(status_failure(Status::unavailable("down"))),
                now + Duration::from_secs(4),
            )
            .expect_err("failure");
        let lines = logs.lines();
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert!(lines[2].contains("consecutive_failures=1"), "{}", lines[2]);
        Ok(())
    }

    /// Scenario: a middle collector forwards batches of a table only its local catalog knows.
    /// Guarantees: the exact DDL is replayed once, the downstream claims its own lease, and every batch is admitted.
    #[tokio::test]
    async fn forwards_batches_with_replayed_ddl_to_downstream_collector() -> Result<()> {
        let (table, schema) =
            upstream_table("CREATE TABLE chain.forward.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;
        let downstream = downstream(true).await?;
        let (mut exporter, mut client) = exporter(&downstream.endpoint)?;

        for ids in [vec![1, 2], vec![3]] {
            exporter
                .forward(&mut client, &pdata(&table, &schema, ids)?)
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        }

        let replicated = downstream
            .catalog
            .current_schema(&table)
            .await?
            .ok_or_else(|| anyhow::anyhow!("downstream catalog missing table"))?;
        assert_eq!(replicated.version(), SchemaVersion::FIRST);
        assert_eq!(
            fingerprint_schema(&replicated.arrow_schema()?),
            fingerprint_schema(&schema)
        );
        assert_eq!(exporter.downstream_versions.len(), 1);
        let view = downstream
            .routing
            .load_view(crate::config::now_unix_millis().map_err(anyhow::Error::msg)?)
            .await?;
        let lease = view
            .leases
            .get(&LeaseKey::new(ImplementationPool::Dataflow, table.clone()))
            .ok_or_else(|| anyhow::anyhow!("downstream claimed no lease"))?;
        assert_eq!(lease.holder_instance_id, downstream.instance_id);
        let rows = downstream
            .sender
            .sent
            .lock()
            .expect("capture lock")
            .iter()
            .map(|(_, pdata)| pdata.clone().num_items())
            .sum::<usize>();
        assert_eq!(rows, 3);
        Ok(())
    }

    /// Scenario: a batch references a table no local receiver catalog registered.
    /// Guarantees: forwarding fails permanently instead of retrying forever.
    #[tokio::test]
    async fn unknown_local_table_is_a_permanent_failure() -> Result<()> {
        let (_, schema) =
            upstream_table("CREATE TABLE chain.known.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;
        let unknown = TableIdentity::new(
            arrowcol_protocol::CatalogName::new("chain")?,
            arrowcol_protocol::SchemaName::new("unknown")?,
            arrowcol_protocol::TableName::new("events")?,
        );
        let downstream = downstream(true).await?;
        let (mut exporter, mut client) = exporter(&downstream.endpoint)?;
        let error = exporter
            .forward(&mut client, &pdata(&unknown, &schema, vec![1])?)
            .await
            .expect_err("unknown table must fail");
        assert!(error.failure.permanent());
        assert!(downstream.sender.sent.lock().expect("capture lock").is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn shared_authority_forwards_without_any_downstream_ddl_api() -> Result<()> {
        let downstream = downstream(false).await?;
        let control = CatalogControlPlane::new(
            DdlParser::default(),
            Arc::clone(&downstream.catalog) as Arc<dyn CatalogStore>,
        );
        let registered = control
            .execute_ddl(FlightSqlDdlRequest::new(
                "CREATE TABLE shared.forward.events (id BIGINT NOT NULL, body STRING) USING DELTA",
            ))
            .await?;
        let table = registered.identity();
        let schema = Arc::new(
            downstream
                .catalog
                .current_schema(table)
                .await?
                .expect("registered schema")
                .arrow_schema()?,
        );
        let (mut exporter, mut client) = exporter(&downstream.endpoint)?;
        exporter.registration = ForwardRegistration::SharedCatalog;
        exporter
            .forward(&mut client, &pdata(table, &schema, vec![1, 2])?)
            .await
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        assert!(
            exporter.downstream_versions.is_empty(),
            "shared mode must not replay or remap versions"
        );
        assert_eq!(
            downstream
                .sender
                .sent
                .lock()
                .expect("capture")
                .iter()
                .map(|(_, pdata)| pdata.clone().num_items())
                .sum::<usize>(),
            2
        );

        let unknown = TableIdentity::new(
            arrowcol_protocol::CatalogName::new("not_registered")?,
            table.schema().clone(),
            table.table().clone(),
        );
        assert!(
            exporter
                .forward(&mut client, &pdata(&unknown, &schema, vec![3])?)
                .await
                .is_err()
        );
        assert!(
            downstream.catalog.current_schema(&unknown).await?.is_none(),
            "must not create a missing contract"
        );
        Ok(())
    }

    /// Scenario: the downstream presents a self-signed, non-CA leaf for `localhost`, as the public ingress does.
    /// Guarantees: HTTPS forwarding succeeds only when that leaf is a trust anchor; an unrelated one is rejected.
    #[tokio::test]
    async fn https_forwarding_verifies_the_downstream_certificate() -> Result<()> {
        let _ = otel_arrow_dfe_otap::crypto::install_crypto_provider();
        let leaf_key = rcgen::KeyPair::generate()?;
        let mut leaf = rcgen::CertificateParams::new(vec!["localhost".to_owned()])?;
        leaf.is_ca = rcgen::IsCa::ExplicitNoCa;
        leaf.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let leaf_pem = leaf.self_signed(&leaf_key)?.pem();
        let unrelated_key = rcgen::KeyPair::generate()?;
        let unrelated_pem = rcgen::CertificateParams::new(vec!["localhost".to_owned()])?
            .self_signed(&unrelated_key)?
            .pem();
        let (table, schema) =
            upstream_table("CREATE TABLE chain.tls.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;

        for (trusted_pem, expect_delivery) in [(&leaf_pem, true), (&unrelated_pem, false)] {
            let downstream = serve_downstream(
                true,
                Some(Identity::from_pem(leaf_pem.clone(), leaf_key.serialize_pem())),
                TokenGate::default(),
            )
            .await?;
            let config = FlightExporterConfig {
                endpoint: downstream.endpoint.clone(),
                timeout: Duration::from_secs(10),
                registration: ForwardRegistration::ReplayDdl,
                auth: None,
            };
            let endpoint = config
                .build_endpoint(|| {
                    Ok(ClientTlsConfig::new().ca_certificate(tonic::transport::Certificate::from_pem(trusted_pem)))
                })
                .map_err(anyhow::Error::msg)?;
            let mut exporter = ArrowFlightExporter::with_endpoint(&config, endpoint, None);
            let mut client = exporter.client();
            let result = exporter
                .forward(&mut client, &pdata(&table, &schema, vec![1, 2])?)
                .await;
            let delivered = downstream.sender.sent.lock().expect("capture lock").len();
            if expect_delivery {
                result.map_err(|error| anyhow::anyhow!(error.to_string()))?;
                assert_eq!(delivered, 1);
            } else {
                result.expect_err("an untrusted downstream certificate must be rejected");
                assert_eq!(delivered, 0);
            }
        }
        Ok(())
    }

    /// Scenario: the process environment redirects the native-roots loader to a different trust source.
    /// Guarantees: HTTPS startup is refused for either variable without echoing its value.
    #[test]
    fn https_endpoint_rejects_trust_store_overrides() {
        reject_trust_store_overrides(|_| None).expect("an unmodified environment is accepted");
        for name in TRUST_STORE_OVERRIDES {
            let error = reject_trust_store_overrides(|var| (var == name).then(|| OsString::from("/private/trust")))
                .expect_err("an override must be rejected");
            assert!(error.contains(name), "{error}");
            assert!(!error.contains("/private/trust"), "{error}");
        }
    }

    /// Scenario: legacy configs, an authenticated config, and authenticated configs over unsafe transports.
    /// Guarantees: configs without `auth` validate as before; `auth` is strict, requires https (or loopback http)
    /// and, at exporter construction, the SDK pipe variable.
    #[test]
    fn exporter_auth_config_is_strict_and_optional() {
        let _ = otel_arrow_dfe_otap::crypto::install_crypto_provider();
        let legacy = serde_json::json!({"endpoint": "http://gateway.example:32010", "timeout": "5s"});
        let parsed: FlightExporterConfig = serde_json::from_value(legacy.clone()).expect("legacy");
        assert_eq!(parsed.auth, None);
        validate_exporter_config(&legacy).expect("legacy configs are unchanged");

        let auth = serde_json::json!({"type": "bearer", "source": "sdk_pipe"});
        let secured: FlightExporterConfig =
            serde_json::from_value(serde_json::json!({"endpoint": "https://gateway.example", "auth": auth}))
                .expect("auth");
        assert_eq!(secured.auth, Some(BEARER_SDK_PIPE));
        // A stub TLS config keeps the https check independent of the trust-store variables a host may set.
        secured
            .build_endpoint(|| Ok(ClientTlsConfig::new()))
            .expect("https carries a token");

        let loopback = serde_json::json!({"endpoint": "http://127.0.0.1:42400", "auth": auth});
        assert_eq!(validate_exporter_config(&loopback).is_ok(), cfg!(windows));
        let parsed: FlightExporterConfig = serde_json::from_value(loopback).expect("loopback");
        let error = ArrowFlightExporter::new(&parsed)
            .err()
            .expect("no SDK pipe in a unit test");
        let expected = if cfg!(windows) {
            FORWARD_TOKEN_PIPE_ENV
        } else {
            "requires Windows"
        };
        assert!(error.contains(expected), "{error}");

        for invalid in [
            serde_json::json!({"endpoint": "http://gateway.example:32010", "auth": auth}),
            serde_json::json!({"endpoint": "http://localhost:32010", "auth": auth}),
            serde_json::json!({"endpoint": "https://gateway.example", "auth": {"type": "bearer", "source": "sdk_pipe", "token": "inline"}}),
            serde_json::json!({"endpoint": "https://gateway.example", "auth": auth, "token": "inline"}),
        ] {
            assert!(validate_exporter_config(&invalid).is_err(), "{invalid}");
        }
    }

    /// Scenario: forwarding with and without `auth` through a downstream that records `authorization` headers.
    /// Guarantees: every RPC, DDL replay and each DoPut, carries the cached bearer token; without `auth` none does.
    #[tokio::test]
    async fn bearer_token_reaches_ddl_replay_and_every_do_put() -> Result<()> {
        let (table, schema) =
            upstream_table("CREATE TABLE chain.bearer.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;
        let gate = TokenGate::expecting("tok-valid-41f2", false);
        let downstream = serve_downstream(true, None, gate.clone()).await?;
        let source = Arc::new(ScriptedSource::new([Ok(("tok-valid-41f2", in_one_hour()))]));
        let (mut exporter, mut client) = authenticated_exporter(&downstream.endpoint, &source)?;
        for ids in [vec![1, 2], vec![3]] {
            exporter
                .forward(&mut client, &pdata(&table, &schema, ids)?)
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        }
        assert_eq!(delivered_rows(&downstream), 3);
        assert_eq!(source.requests(), [false], "the token is cached between batches");
        assert_eq!(gate.seen(), vec![Some("Bearer tok-valid-41f2".to_owned()); 3]);

        let open = TokenGate::default();
        let unauthenticated = serve_downstream(true, None, open.clone()).await?;
        let (mut exporter, mut client) = self::exporter(&unauthenticated.endpoint)?;
        exporter
            .forward(&mut client, &pdata(&table, &schema, vec![4])?)
            .await
            .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        assert_eq!(
            open.seen(),
            [None, None],
            "an exporter without auth sends no credentials"
        );
        Ok(())
    }

    /// Scenario: the downstream rejects the cached token, as a gRPC status and as an HTTP 401 from a proxy, first on
    /// DDL replay and later on a DoPut after rotation.
    /// Guarantees: one forced refresh replaces the token, the rejected RPC is retried once, and the batch is
    /// delivered.
    #[tokio::test]
    async fn rejected_token_is_force_refreshed_and_the_rpc_retried_once() -> Result<()> {
        for http_401 in [false, true] {
            let (table, schema) = upstream_table(&format!(
                "CREATE TABLE chain.refresh{}.events (id BIGINT NOT NULL, body STRING) USING DELTA",
                u8::from(http_401)
            ))
            .await?;
            let gate = TokenGate::expecting("tok-fresh-9c1e", http_401);
            let downstream = serve_downstream(true, None, gate.clone()).await?;
            let source = Arc::new(ScriptedSource::new([
                Ok(("tok-stale-5b7d", in_one_hour())),
                Ok(("tok-fresh-9c1e", in_one_hour())),
                Ok(("tok-rotated-d04a", in_one_hour())),
            ]));
            let (mut exporter, mut client) = authenticated_exporter(&downstream.endpoint, &source)?;
            exporter
                .forward(&mut client, &pdata(&table, &schema, vec![1])?)
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
            assert_eq!(source.requests(), [false, true]);
            assert_eq!(
                gate.seen(),
                ["tok-stale-5b7d", "tok-fresh-9c1e", "tok-fresh-9c1e"].map(|token| Some(format!("Bearer {token}")))
            );

            gate.expect("tok-rotated-d04a");
            exporter
                .forward(&mut client, &pdata(&table, &schema, vec![2, 3])?)
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
            assert_eq!(source.requests(), [false, true, true], "http_401={http_401}");
            assert_eq!(
                gate.seen().len(),
                5,
                "DoPut rejected once, then retried: http_401={http_401}"
            );
            assert_eq!(delivered_rows(&downstream), 3);
        }
        Ok(())
    }

    /// Scenario: the downstream keeps rejecting a refreshed token, the token source is down, and a forced refresh
    /// fails.
    /// Guarantees: each failure is transient, so durable_buffer keeps and retries the batch; nothing is sent
    /// without a token; logs and NACK text never contain a token.
    #[tokio::test]
    async fn authentication_failures_are_transient_and_redacted() -> Result<()> {
        let (table, schema) =
            upstream_table("CREATE TABLE chain.denied.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;
        let gate = TokenGate::expecting("tok-accepted-0e88", true);
        let downstream = serve_downstream(true, None, gate.clone()).await?;
        let (logs, _guard) = capture_warnings();

        let rejected = Arc::new(ScriptedSource::new([Ok(("tok-wrong-77aa", in_one_hour()))]));
        let (mut exporter, mut client) = authenticated_exporter(&downstream.endpoint, &rejected)?;
        let failure = exporter
            .forward(&mut client, &pdata(&table, &schema, vec![1])?)
            .await
            .expect_err("a rejected token must fail");
        assert_eq!(failure.code, Some(Code::Unauthenticated));
        assert!(!failure.failure.permanent(), "{failure}");
        assert_eq!(
            rejected.requests(),
            [false, true],
            "exactly one forced refresh per batch"
        );
        assert_eq!(gate.seen().len(), 2);
        let nack = exporter.observe(Err(failure), Instant::now()).expect_err("nack");
        assert!(!nack.permanent());

        let gate_calls = gate.seen().len();
        for (replies, expected) in [
            (vec![Err(TokenError::Unavailable)], TokenError::Unavailable),
            (
                vec![Ok(("tok-wrong-77aa", in_one_hour())), Err(TokenError::ProviderFailed)],
                TokenError::ProviderFailed,
            ),
        ] {
            let source = Arc::new(ScriptedSource::new(replies));
            let (mut exporter, mut client) = authenticated_exporter(&downstream.endpoint, &source)?;
            let failure = exporter
                .forward(&mut client, &pdata(&table, &schema, vec![2])?)
                .await
                .expect_err("no usable token");
            assert_eq!(failure.origin, FailureOrigin::Token(expected));
            assert!(!failure.failure.permanent(), "{failure}");
        }
        assert_eq!(
            gate.seen().len(),
            gate_calls + 1,
            "only the token that existed was ever sent"
        );
        assert_eq!(delivered_rows(&downstream), 0);

        // A downstream that echoes the credential has it removed before the NACK reason leaves the exporter.
        let echoed = status_failure(Status::unauthenticated("rejected authorization: Bearer tok-wrong-77aa"));
        assert!(!arrowcol_buffer::safe_error_message(&echoed.to_string()).contains("tok-wrong-77aa"));
        let lines = logs.lines();
        assert!(
            lines.iter().any(|line| line.contains("grpc_code=Unauthenticated")),
            "{lines:?}"
        );
        assert!(
            lines.iter().all(|line| !line.contains("tok-")),
            "tokens must never be logged: {lines:?}"
        );
        Ok(())
    }

    /// Scenario: the downstream refuses the caller's identity (PERMISSION_DENIED, or HTTP 403 from a front end) on DDL
    /// replay and on DoPut, then admits it, for exporters with and without `auth`.
    /// Guarantees: with `auth` the refusal is transient and forces no token refresh, so durable_buffer retries the
    /// batch until it is delivered; without `auth` it stays permanent as before.
    #[tokio::test]
    async fn permission_denied_is_transient_only_with_auth() -> Result<()> {
        for http in [false, true] {
            let (table, schema) = upstream_table(&format!(
                "CREATE TABLE chain.forbidden{}.events (id BIGINT NOT NULL, body STRING) USING DELTA",
                u8::from(http)
            ))
            .await?;
            let gate = TokenGate::expecting("tok-allowed-3a5c", http);
            gate.deny(true);
            let downstream = serve_downstream(true, None, gate.clone()).await?;
            let source = Arc::new(ScriptedSource::new([Ok(("tok-allowed-3a5c", in_one_hour()))]));
            let (mut exporter, mut client) = authenticated_exporter(&downstream.endpoint, &source)?;
            for ids in [vec![1], vec![2, 3]] {
                // The first batch is refused on DDL replay, the second on DoPut once replay is cached.
                let failure = exporter
                    .forward(&mut client, &pdata(&table, &schema, ids.clone())?)
                    .await
                    .expect_err("an unauthorized identity is refused");
                assert_eq!(failure.code, Some(Code::PermissionDenied), "http={http}");
                assert!(!failure.failure.permanent(), "{failure}");
                gate.deny(false);
                exporter
                    .forward(&mut client, &pdata(&table, &schema, ids)?)
                    .await
                    .map_err(|error| anyhow::anyhow!(error.to_string()))?;
                gate.deny(true);
            }
            assert_eq!(delivered_rows(&downstream), 3);
            assert_eq!(
                source.requests(),
                [false],
                "a refused identity does not force a token refresh"
            );

            let open = TokenGate {
                http_401: http,
                ..TokenGate::default()
            };
            let plain_downstream = serve_downstream(true, None, open.clone()).await?;
            let (mut plain, mut plain_client) = self::exporter(&plain_downstream.endpoint)?;
            plain
                .forward(&mut plain_client, &pdata(&table, &schema, vec![4])?)
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
            open.deny(true);
            let failure = plain
                .forward(&mut plain_client, &pdata(&table, &schema, vec![5])?)
                .await
                .expect_err("refused");
            assert_eq!(failure.code, Some(Code::PermissionDenied), "http={http}");
            assert!(
                failure.failure.permanent(),
                "without auth a refusal stays permanent: {failure}"
            );
        }
        Ok(())
    }

    /// Scenario: forwarding fails because no token is available.
    /// Guarantees: the warning names the token failure kind as its class and carries no gRPC code.
    #[test]
    fn token_failures_are_logged_with_a_bounded_class() {
        let (logs, _guard) = capture_warnings();
        let mut warnings = FailureWarnings::new(&Endpoint::from_static("https://gateway.example"));
        warnings.failed(&token_failure(TokenError::ProviderTimeout), Instant::now());
        let lines = logs.lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        for expected in [
            "class=\"token_provider_timeout\"",
            "grpc_code=none",
            "endpoint=gateway.example:443",
        ] {
            assert!(lines[0].contains(expected), "missing {expected}: {}", lines[0]);
        }
    }

    /// Logical bytes the receiver records when the durable buffer acknowledges `pdata`.
    fn admitted_bytes(pdata: &OtapPdata) -> Result<u64> {
        let (_, payload) = pdata.clone().into_parts();
        let records = payload
            .into_pdata_arrow()
            .map_err(|_| anyhow::anyhow!("not Arrowcol pdata"))?;
        decode_record_set(*records)?
            .iter()
            .map(|decoded| arrow_deltalake::record_batch_logical_bytes(&decoded.batch))
            .sum()
    }

    /// Scenario: a standalone collector with native Quiver admits more batches than the default
    /// `registration.buffered_batches_limit` (4,096) and forwards them through arrow_flight, as a long-running
    /// collector does over days.
    /// Guarantees: over the limit the collector stops accepting deliveries, so a standalone claim fails before
    /// admission as `Unavailable: routing lease could not be verified` and the routing error kind is logged. Each
    /// delivered or permanently refused batch then releases its backlog while a transient failure keeps it, so the
    /// backlog returns to zero, deliveries are accepted again, and both a new-table claim and an expired-lease
    /// reclaim succeed.
    #[tokio::test]
    async fn forwarded_batches_release_the_durable_backlog() -> Result<()> {
        const BATCHES_LIMIT: u64 = 4_096;
        const EXTRA: u64 = 104;
        let (table, schema) =
            upstream_table("CREATE TABLE chain.backlog.events (id BIGINT NOT NULL, body STRING) USING DELTA").await?;
        let downstream = downstream(true).await?;
        let routing = Arc::new(MemoryRoutingStore::default());
        let instance_id = CollectorInstanceId::new();
        ready_collector(&routing, instance_id).await?;
        let metrics = Arc::new(RuntimeMetrics::new(instance_id));
        metrics
            .configure_admission("standalone-backlog", true)
            .map_err(anyhow::Error::msg)?;
        metrics.configure_receiver(10, 1 << 36, 512 * 1_024 * 1_024, 10_000_000, BATCHES_LIMIT, 2);
        let backlog = |metrics: &RuntimeMetrics| -> Result<(u64, bool)> {
            let pressure = metrics.pressure().map_err(anyhow::Error::msg)?;
            let batches = serde_json::to_value(&pressure)?["native_quiver_buffered_batches"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("native Quiver backlog is not reported"))?;
            Ok((batches, pressure.rich.accepting_deliveries))
        };
        let batches = (0..i64::try_from(BATCHES_LIMIT + EXTRA)?)
            .map(|id| pdata_held_by(&table, &schema, vec![id], instance_id))
            .collect::<Result<Vec<_>>>()?;
        for batch in &batches {
            metrics.durable_backlog_admitted(&table, 1, admitted_bytes(batch)?);
        }
        assert_eq!(backlog(&metrics)?, (BATCHES_LIMIT + EXTRA, false));

        let ttl = Duration::from_millis(400);
        let resolver =
            StoreLeaseResolver::new(Arc::clone(&routing) as Arc<dyn RoutingStore>, instance_id).claiming(ttl);
        let fresh = TableIdentity::new(
            arrowcol_protocol::CatalogName::new("chain")?,
            arrowcol_protocol::SchemaName::new("backlog")?,
            arrowcol_protocol::TableName::new("fresh")?,
        );
        metrics
            .publish_pressure(routing.as_ref())
            .await
            .map_err(anyhow::Error::msg)?;
        let (logs, guard) = capture_warnings();
        for _ in 0..2 {
            let error = resolver
                .resolve(&fresh)
                .await
                .expect_err("collector is not accepting deliveries");
            assert_eq!(
                (error.code(), error.grpc_code(), error.public_message()),
                (
                    arrowcol_protocol::ErrorCode::PoolUnavailable,
                    tonic::Code::Unavailable,
                    "routing lease could not be verified"
                )
            );
        }
        drop(guard);
        let lines = logs.lines();
        assert_eq!(lines.len(), 1, "repeated failures are rate-limited: {lines:?}");
        for expected in [
            "operation=\"claim_lease\"",
            "error_kind=PoolUnavailable",
            "table=chain.backlog.fresh",
        ] {
            assert!(lines[0].contains(expected), "missing {expected}: {}", lines[0]);
        }

        let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let (unreachable, mut unreachable_client) = exporter(&format!("http://127.0.0.1:{port}"))?;
        let failure = unreachable
            .with_metrics(Arc::clone(&metrics))
            .export(&mut unreachable_client, &batches[0], Instant::now())
            .await
            .expect_err("downstream is unreachable");
        assert!(!failure.permanent(), "{failure}");
        assert_eq!(
            backlog(&metrics)?.0,
            BATCHES_LIMIT + EXTRA,
            "a transient failure keeps the batch in the backlog"
        );

        let (exporter, mut client) = exporter(&downstream.endpoint)?;
        let mut exporter = exporter.with_metrics(Arc::clone(&metrics));
        let unknown = TableIdentity::new(
            arrowcol_protocol::CatalogName::new("chain")?,
            arrowcol_protocol::SchemaName::new("unknown")?,
            arrowcol_protocol::TableName::new("events")?,
        );
        let refused = pdata_held_by(&unknown, &schema, vec![0], instance_id)?;
        metrics.durable_backlog_admitted(&unknown, 1, admitted_bytes(&refused)?);
        let failure = exporter
            .export(&mut client, &refused, Instant::now())
            .await
            .expect_err("unknown table");
        assert!(failure.permanent(), "{failure}");
        assert_eq!(
            backlog(&metrics)?.0,
            BATCHES_LIMIT + EXTRA,
            "a permanent refusal releases the batch"
        );
        for batch in &batches {
            exporter
                .export(&mut client, batch, Instant::now())
                .await
                .map_err(|error| anyhow::anyhow!(error.to_string()))?;
        }
        assert_eq!(delivered_rows(&downstream), batches.len());
        assert_eq!(backlog(&metrics)?, (0, true));

        metrics
            .publish_pressure(routing.as_ref())
            .await
            .map_err(anyhow::Error::msg)?;
        let resolve = |table: TableIdentity| {
            let resolver = &resolver;
            async move {
                resolver
                    .resolve(&table)
                    .await
                    .map_err(|error| anyhow::anyhow!(error.public_message().to_owned()))
            }
        };
        let claimed = resolve(fresh.clone()).await?;
        assert_eq!(claimed.holder_instance_id, instance_id);
        resolve(table.clone()).await?;
        tokio::time::sleep(ttl + Duration::from_millis(100)).await;
        let reclaimed = resolve(fresh).await?;
        assert_ne!(reclaimed.lease_id, claimed.lease_id, "the expired lease is reclaimed");
        assert!(reclaimed.fencing_epoch.get() > claimed.fencing_epoch.get());
        Ok(())
    }
}
