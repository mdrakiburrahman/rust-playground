use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrowcol_catalog::FlightSqlDdlHandler;
use arrowcol_flight::{
    AllowAllAuthenticator, ArrowColFlightService, Authenticator, BatchAdmission, DrainController, DrainOutcome,
    PutResultEmitter, RuntimeError, RuntimeResult, StreamAbortReason, StreamCompletion, StreamContext, StreamLifecycle,
    StreamSummary,
};
use arrowcol_protocol::{
    AuthContext, AuthMethod, AuthenticatedPrincipal, CollectorInstanceId, ErrorCode, ImplementationPool,
    PositiveMeasurement, PrincipalId, PrincipalIssuer,
};
use arrowcol_routing::{CollectorRegistration, RoutingStore};
use async_trait::async_trait;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use linkme::distributed_slice;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_engine::config::ReceiverConfig;
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::{CallData, NodeControlMsg};
use otel_arrow_dfe_engine::error::{Error, ReceiverErrorKind, TypedError};
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::receiver::ReceiverWrapper;
use otel_arrow_dfe_engine::shared::receiver;
use otel_arrow_dfe_engine::tcp_acceptor::{AcceptedTcpStream, TcpAcceptor};
use otel_arrow_dfe_engine::terminal_state::TerminalState;
use otel_arrow_dfe_engine::{
    Interests, MessageSourceSharedEffectHandlerExtension, ProducerEffectHandlerExtension, ReceiverFactory,
};
use otel_arrow_dfe_otap::OTAP_RECEIVER_FACTORIES;
use otel_arrow_dfe_otap::pdata::OtapPdata;
use otel_arrow_dfe_pdata_codec::OtapPayload;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::transport::server::{Connected, TcpConnectInfo};

use crate::FlightReceiverConfig;
use crate::config::{checked_add_millis, config_error, now_unix_millis, parse_config};
use crate::envelope::ArrowcolBatchEnvelope;
use crate::metrics::{
    DurableStream, PendingTracker, PressureDiagnosticSample, RuntimeMetrics, global_metrics, process_instance_id,
};
use crate::routing::{LeaseResolver, StoreLeaseResolver};

/// DFE URN for arbitrary Arrow Flight ingress.
pub const ARROW_FLIGHT_RECEIVER_URN: &str = "urn:otel:receiver:arrow_flight";

/// Abstracts DFE message admission for focused zero-copy and backpressure tests.
#[async_trait]
pub trait PdataSender: Send + Sync {
    /// Sends one owned pdata message through a bounded downstream route.
    async fn send(&self, correlation_id: u64, pdata: OtapPdata) -> Result<(), PdataSendError>;
}

/// DFE send failure category.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PdataSendError {
    /// The selected route is closed.
    #[error("DFE downstream route is closed")]
    Closed,
    /// The selected route remained unavailable.
    #[error("DFE downstream route is unavailable")]
    Unavailable,
}

struct EnginePdataSender {
    effect_handler: receiver::EffectHandler<OtapPdata>,
}

#[async_trait]
impl PdataSender for EnginePdataSender {
    async fn send(&self, correlation_id: u64, mut pdata: OtapPdata) -> Result<(), PdataSendError> {
        let mut call_data = CallData::new();
        call_data.push(correlation_id.into());
        self.effect_handler
            .subscribe_to(Interests::ACKS | Interests::NACKS, call_data, &mut pdata);
        self.effect_handler
            .send_message_with_source_node(pdata)
            .await
            .map_err(map_send_error)
    }
}

fn map_send_error(error: TypedError<OtapPdata>) -> PdataSendError {
    match error {
        TypedError::ChannelSendError(otel_arrow_dfe_channel::error::SendError::Closed(_))
        | TypedError::RuntimeMsgError(otel_arrow_dfe_channel::error::SendError::Closed(_))
        | TypedError::NodeControlMsgSendError {
            error: otel_arrow_dfe_channel::error::SendError::Closed(_),
            ..
        } => PdataSendError::Closed,
        TypedError::ChannelSendError(otel_arrow_dfe_channel::error::SendError::Full(_))
        | TypedError::RuntimeMsgError(otel_arrow_dfe_channel::error::SendError::Full(_))
        | TypedError::NodeControlMsgSendError {
            error: otel_arrow_dfe_channel::error::SendError::Full(_),
            ..
        }
        | TypedError::Error(_) => PdataSendError::Unavailable,
    }
}

/// Arrow Flight admission into DFE channels.
///
/// By default a stream completes with `best_effort_admission` once every batch
/// entered its bounded DFE route. With [`DfeAdmission::with_durable_admission`]
/// the stream completes with `durable_admission` only after the downstream
/// durable buffer acknowledged every batch.
pub struct DfeAdmission {
    sender: Arc<dyn PdataSender>,
    leases: Arc<dyn LeaseResolver>,
    instance_id: CollectorInstanceId,
    instance_key: String,
    permits: Arc<Semaphore>,
    pending: Arc<PendingTracker>,
    metrics: Arc<RuntimeMetrics>,
    durable_timeout: Option<Duration>,
}

impl DfeAdmission {
    /// Creates best-effort admission with a hard concurrent-stream bound.
    ///
    /// `instance_key` is the collector's stable `registration.instance_key`;
    /// it is stamped into every pdata envelope so a restarted collector can
    /// recognize durable-buffer replays from its predecessor.
    #[must_use]
    pub fn new(
        sender: Arc<dyn PdataSender>,
        leases: Arc<dyn LeaseResolver>,
        instance_id: CollectorInstanceId,
        instance_key: impl Into<String>,
        max_concurrent_streams: usize,
        metrics: Arc<RuntimeMetrics>,
    ) -> Self {
        Self::with_permits(
            sender,
            leases,
            instance_id,
            instance_key.into(),
            Arc::new(Semaphore::new(max_concurrent_streams)),
            metrics,
        )
    }

    /// Completes streams only after the downstream durable buffer acknowledged
    /// every batch, waiting at most `timeout` once the stream ends.
    ///
    /// The topology must route this admission into `processor:durable_buffer`:
    /// its acknowledgement follows the write-ahead-log append. A rejected
    /// batch, a failed send, or the timeout fails the stream with a retryable
    /// error, so the client resends; batches persisted before the failure are
    /// still delivered, which can produce duplicates.
    #[must_use]
    pub fn with_durable_admission(mut self, timeout: Duration) -> Self {
        self.durable_timeout = Some(timeout);
        self
    }

    fn with_permits(
        sender: Arc<dyn PdataSender>,
        leases: Arc<dyn LeaseResolver>,
        instance_id: CollectorInstanceId,
        instance_key: String,
        permits: Arc<Semaphore>,
        metrics: Arc<RuntimeMetrics>,
    ) -> Self {
        Self {
            sender,
            leases,
            instance_id,
            instance_key,
            permits,
            pending: Arc::new(PendingTracker::new(Arc::clone(&metrics))),
            metrics,
            durable_timeout: None,
        }
    }

    fn resolve_feedback(&self, correlation_id: u64, ack: bool) {
        self.pending.resolve(correlation_id, ack);
    }
}

#[async_trait]
impl BatchAdmission for DfeAdmission {
    async fn begin(
        &self,
        context: StreamContext,
        _emitter: Arc<dyn PutResultEmitter>,
    ) -> RuntimeResult<Box<dyn StreamLifecycle>> {
        if !self.metrics.ready() {
            return Err(RuntimeError::draining());
        }
        let lease = self.leases.resolve(context.metadata().table()).await?;
        if lease.holder_instance_id != self.instance_id {
            return Err(RuntimeError::new(
                ErrorCode::LeaseFenced,
                tonic::Code::FailedPrecondition,
                "collector does not own the table lease",
            ));
        }
        if !self.metrics.ready() {
            return Err(RuntimeError::draining());
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| RuntimeError::draining())?;
        let client_send_observation = context
            .trusted_client_send_observation()
            .map(|(id, timestamp)| (id.to_owned(), timestamp));
        let envelope = ArrowcolBatchEnvelope {
            publication_id: None,
            ingested_at_ms: None,
            table: context.metadata().table().clone(),
            source_schema_version: context.registered_schema().version(),
            target_schema_version: context.current_schema().version(),
            lease_id: lease.lease_id,
            holder_instance_id: lease.holder_instance_id,
            fencing_token: lease.fencing_epoch,
            instance_key: self.instance_key.clone(),
        };
        self.metrics.stream_started(&envelope.table);
        Ok(Box::new(DfeStreamLifecycle {
            sender: Arc::clone(&self.sender),
            pending: Arc::clone(&self.pending),
            metrics: Arc::clone(&self.metrics),
            envelope,
            client_send_observation,
            permit: Some(permit),
            finished: false,
            durable: self.durable_timeout.map(DurableAdmission::new),
        }))
    }
}

/// Durable-admission state of one stream.
struct DurableAdmission {
    stream: Arc<DurableStream>,
    timeout: Duration,
}

impl DurableAdmission {
    fn new(timeout: Duration) -> Self {
        Self {
            stream: Arc::new(DurableStream::new()),
            timeout,
        }
    }

    /// Ends slightly before the Flight service's identical admission deadline so
    /// the client receives the explicit durable-admission failure rather than a
    /// generic deadline error.
    fn wait_budget(&self) -> Duration {
        self.timeout
            .saturating_sub((self.timeout / 10).min(DURABLE_DEADLINE_MARGIN))
    }

    fn ensure_not_rejected(&self) -> RuntimeResult<()> {
        if self.stream.progress().rejected > 0 {
            return Err(durable_rejection_error());
        }
        Ok(())
    }

    async fn wait(&self) -> RuntimeResult<()> {
        match self.stream.settled(self.wait_budget()).await {
            Some(progress) if progress.rejected == 0 => Ok(()),
            Some(_) => Err(durable_rejection_error()),
            None => Err(RuntimeError::new(
                ErrorCode::BackpressureTimeout,
                tonic::Code::Unavailable,
                "durable buffer did not acknowledge every batch before the admission timeout; \
                 the stream was not durably admitted and must be retried",
            )),
        }
    }
}

const DURABLE_DEADLINE_MARGIN: Duration = Duration::from_millis(100);
/// Expired standalone leases are re-claimed with a new fencing epoch on the next admission.
const STANDALONE_LEASE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

fn durable_rejection_error() -> RuntimeError {
    RuntimeError::new(
        ErrorCode::CapacityExhausted,
        tonic::Code::Unavailable,
        "durable buffer rejected a batch before persisting it; the stream was not durably admitted and must be retried",
    )
}

struct DfeStreamLifecycle {
    sender: Arc<dyn PdataSender>,
    pending: Arc<PendingTracker>,
    metrics: Arc<RuntimeMetrics>,
    envelope: ArrowcolBatchEnvelope,
    client_send_observation: Option<(String, u64)>,
    permit: Option<OwnedSemaphorePermit>,
    finished: bool,
    durable: Option<DurableAdmission>,
}

struct PendingSendGuard {
    pending: Arc<PendingTracker>,
    correlation_id: u64,
    armed: bool,
}

impl PendingSendGuard {
    fn new(pending: Arc<PendingTracker>, correlation_id: u64) -> Self {
        Self {
            pending,
            correlation_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingSendGuard {
    fn drop(&mut self) {
        if self.armed {
            self.pending.resolve(self.correlation_id, false);
        }
    }
}

impl DfeStreamLifecycle {
    fn finish(&mut self, completed: bool) {
        if self.finished {
            return;
        }
        self.finished = true;
        if completed {
            self.metrics.stream_completed(&self.envelope.table);
        } else {
            self.metrics.stream_aborted(&self.envelope.table);
        }
        let _ = self.permit.take();
    }
}

impl Drop for DfeStreamLifecycle {
    fn drop(&mut self) {
        self.finish(false);
    }
}

#[async_trait]
impl StreamLifecycle for DfeStreamLifecycle {
    async fn push_batch(&mut self, batch: RecordBatch) -> RuntimeResult<()> {
        let ingested_at_ms = now_unix_millis().map_err(|_| RuntimeError::internal())?;
        if let Some(durable) = &self.durable {
            // A rejected batch already fails the stream; stop accepting more of it.
            durable.ensure_not_rejected()?;
        }
        let rows = u64::try_from(batch.num_rows()).unwrap_or(u64::MAX);
        let bytes = arrow_deltalake::record_batch_logical_bytes(&batch).map_err(|_| RuntimeError::internal())?;
        self.metrics.batch_received(rows, bytes);
        let mut envelope = self.envelope.clone();
        let publication_id = arrowcol_protocol::PublicationId::new();
        envelope.publication_id = Some(publication_id);
        envelope.ingested_at_ms = Some(ingested_at_ms);
        let records = crate::envelope::encode_record_batch_with_trusted_client_observation(
            envelope,
            batch,
            self.client_send_observation.clone(),
        )
        .map_err(|_| RuntimeError::internal())?;
        let correlation_id = self
            .pending
            .insert_for_stream(
                self.envelope.table.clone(),
                rows,
                bytes,
                self.envelope.source_schema_version,
                self.envelope.target_schema_version,
                self.durable.as_ref().map(|durable| Arc::clone(&durable.stream)),
            )
            .map_err(|_| RuntimeError::internal())?;
        let mut pending_send = PendingSendGuard::new(Arc::clone(&self.pending), correlation_id);
        let pdata = OtapPdata::new_todo_context(OtapPayload::from_pdata_arrow(records));
        crate::shutdown::PROCESS_ROUTING_SHUTDOWN
            .admit_publication(publication_id, async {
                let sent = self.sender.send(correlation_id, pdata).await;
                if sent.is_ok() {
                    pending_send.disarm();
                }
                sent
            })
            .await
            .map_err(|_| RuntimeError::internal())?
            .map_err(|error| {
                self.metrics.enqueue_failed();
                match error {
                    PdataSendError::Closed => RuntimeError::new(
                        ErrorCode::PoolUnavailable,
                        tonic::Code::Unavailable,
                        "DFE downstream route closed after admission",
                    ),
                    PdataSendError::Unavailable => RuntimeError::new(
                        ErrorCode::CapacityExhausted,
                        tonic::Code::Unavailable,
                        "DFE downstream admission is unavailable",
                    ),
                }
            })
    }

    async fn complete(&mut self, _summary: StreamSummary) -> RuntimeResult<StreamCompletion> {
        let Some(durable) = &self.durable else {
            self.finish(true);
            return Ok(StreamCompletion::best_effort());
        };
        if let Err(error) = durable.wait().await {
            // The service aborts the lifecycle next, which releases the stream as aborted.
            self.metrics.durable_admission_failed();
            return Err(error);
        }
        self.finish(true);
        Ok(StreamCompletion::durable_admission())
    }

    async fn abort(mut self: Box<Self>, _reason: StreamAbortReason) {
        self.finish(false);
    }
}

struct ArrowFlightReceiver {
    authenticator: Arc<dyn Authenticator>,
    config: FlightReceiverConfig,
    routing: Arc<dyn RoutingStore>,
    metrics: Arc<RuntimeMetrics>,
    permits: Arc<Semaphore>,
    direct_topology: bool,
}

#[async_trait]
impl arrowcol_flight::DiagnosticBatchSink for crate::isolation::IsolationSink {
    async fn accept(&self, batch: RecordBatch) -> RuntimeResult<()> {
        self.accept(batch).await.map_err(|error| {
            tracing::error!(error = %error, "collector diagnostic stage failed");
            RuntimeError::internal()
        })
    }
}

fn validate_receiver_config(value: &serde_json::Value) -> Result<(), otel_arrow_dfe_config::error::Error> {
    let mut config: FlightReceiverConfig = parse_config(value)?;
    config.apply_environment().map_err(config_error)?;
    config.validate().map_err(config_error)
}

fn create_receiver(
    pipeline: PipelineContext,
    node: NodeId,
    node_config: Arc<NodeUserConfig>,
    receiver_config: &ReceiverConfig,
    capabilities: &otel_arrow_dfe_engine::capability::registry::Capabilities,
) -> Result<ReceiverWrapper<OtapPdata>, otel_arrow_dfe_config::error::Error> {
    let authorizer = capabilities
        .optional_shared::<otel_arrow_dfe_engine::capability::auth::bearer_token_authorizer::BearerTokenAuthorizer>()
        .map_err(|error| config_error(error.to_string()))?;
    let authenticator: Arc<dyn Authenticator> = match authorizer {
        Some(authorizer) => Arc::new(crate::entra_auth::CapabilityAuthenticator {
            authorizer: Arc::from(authorizer),
        }),
        None => Arc::new(allow_all_authenticator().map_err(config_error)?),
    };
    let mut config: FlightReceiverConfig = parse_config(&node_config.config)?;
    config.apply_environment().map_err(config_error)?;
    if let Some(generation) = crate::config::process_cloud_generation() {
        config.registration.instance_key = format!("{}|cloud={generation}", config.registration.instance_key);
    }
    config.validate().map_err(config_error)?;
    let metrics = global_metrics();
    metrics
        .configure_cpu_pressure(config.cpu_pressure)
        .map_err(config_error)?;
    let mut effective_config = config.effective_config_json();
    effective_config["dfe_worker_concurrency"] = serde_json::json!(pipeline.num_cores());
    eprintln!(
        "arrowcol_effective_config {}",
        serde_json::json!({
            "component": "receiver",
            "config": effective_config
        })
    );
    tracing::info!(
        component = "receiver",
        effective_config = %config.effective_config_json(),
        "arrowcol_effective_config"
    );
    let routing = config.routing.build().map_err(config_error)?;
    metrics
        .configure_admission(&config.registration.instance_key, config.native_quiver)
        .map_err(config_error)?;
    let permits = metrics
        .stream_permits(config.registration.max_concurrent_streams)
        .map_err(config_error)?;
    metrics.configure_receiver(
        config.registration.max_concurrent_streams,
        config.registration.rss_limit_bytes,
        config.registration.buffered_bytes_limit,
        config.registration.buffered_rows_limit,
        config.registration.buffered_batches_limit,
        receiver_config.output_pdata_channel.capacity,
    );
    Ok(ReceiverWrapper::shared(
        ArrowFlightReceiver {
            authenticator,
            direct_topology: crate::topology::is_direct_collector(&pipeline, &pipeline.node_id())
                && !config.native_quiver,
            config,
            routing,
            metrics,
            permits,
        },
        node,
        node_config,
        receiver_config,
    ))
}

/// External DFE receiver registration.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Receiver)]
#[distributed_slice(OTAP_RECEIVER_FACTORIES)]
pub static ARROW_FLIGHT_RECEIVER: ReceiverFactory<OtapPdata> = ReceiverFactory {
    name: ARROW_FLIGHT_RECEIVER_URN,
    create: create_receiver,
    context_declarations: None,
    wiring_contract: otel_arrow_dfe_engine::wiring_contract::WiringContract::UNRESTRICTED
        .with_pdata(otel_arrow_dfe_engine::wiring_contract::PdataWiringContract::PLUGGABLE_ARROW_SOURCE),
    validate_config: validate_receiver_config,
};

#[async_trait]
impl receiver::Receiver<OtapPdata> for ArrowFlightReceiver {
    async fn start(
        self: Box<Self>,
        mut control: receiver::ControlChannel<OtapPdata>,
        effect_handler: receiver::EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        let instance_id = process_instance_id();
        let limits =
            self.config.limits.build().map_err(|error| {
                receiver_error(&effect_handler, ReceiverErrorKind::Configuration, error.to_string())
            })?;
        let (catalog, ddl) = self
            .config
            .catalog
            .start()
            .await
            .map_err(|error| receiver_error(&effect_handler, ReceiverErrorKind::Connect, error.to_string()))?;
        crate::catalogs::register(Arc::clone(&catalog))
            .map_err(|error| receiver_error(&effect_handler, ReceiverErrorKind::Configuration, error))?;
        self.metrics.set_catalog_ready(true);
        let mut resolver = StoreLeaseResolver::new(Arc::clone(&self.routing), instance_id);
        if self.config.routing.claims_leases() {
            resolver = resolver.claiming(STANDALONE_LEASE_TTL);
        }
        let leases: Arc<dyn LeaseResolver> = Arc::new(resolver);
        let mut admission = DfeAdmission::with_permits(
            Arc::new(EnginePdataSender {
                effect_handler: effect_handler.clone(),
            }),
            leases,
            instance_id,
            self.config.registration.instance_key.clone(),
            Arc::clone(&self.permits),
            Arc::clone(&self.metrics),
        );
        if self.config.native_quiver {
            admission = admission.with_durable_admission(limits.admission_timeout);
        }
        let admission = Arc::new(admission);
        let admission_trait: Arc<dyn BatchAdmission> = Arc::clone(&admission) as Arc<dyn BatchAdmission>;
        let drain = DrainController::new();
        let ddl_handler: Arc<dyn FlightSqlDdlHandler> = ddl;
        let level = self.config.isolation_level;
        let sink: Option<Arc<dyn arrowcol_flight::DiagnosticBatchSink>> = match level {
            arrowcol_protocol::IsolationLevel::L2
            | arrowcol_protocol::IsolationLevel::L3
            | arrowcol_protocol::IsolationLevel::L4 => {
                Some(Arc::new(crate::isolation::IsolationSink::new(level).map_err(
                    |error| receiver_error(&effect_handler, ReceiverErrorKind::Configuration, error.to_string()),
                )?))
            }
            _ => None,
        };
        let service = ArrowColFlightService::new(
            ImplementationPool::Dataflow,
            catalog,
            Arc::clone(&self.authenticator),
            admission_trait,
            limits.clone(),
        )
        .and_then(|service| service.with_isolation(level, sink))
        .map_err(|error| receiver_error(&effect_handler, ReceiverErrorKind::Configuration, error.to_string()))?
        .with_ddl_handler(ddl_handler)
        .with_drain_controller(drain.clone());

        register_collector(&self.routing, &self.config, instance_id, &self.metrics)
            .await
            .map_err(|error| receiver_error(&effect_handler, ReceiverErrorKind::Connect, error))?;

        let flight_listener = FlightListener::bind(&effect_handler, &self.config)?;
        let admin_listener = AdminListener(effect_handler.tcp_acceptor(self.config.admin_listening_addr)?);
        let shutdown = CancellationToken::new();
        let registration_shutdown = shutdown.child_token();
        let registration = tokio::spawn(registration_loop(
            Arc::clone(&self.routing),
            self.config.clone(),
            instance_id,
            Arc::clone(&self.metrics),
            registration_shutdown,
        ));
        let mut flight =
            tokio::spawn(flight_listener.serve(service, self.config.socket.clone(), shutdown.child_token()));
        let admin_state = AdminState {
            metrics: Arc::clone(&self.metrics),
            max_request_bytes: u64::try_from(limits.max_message_bytes).unwrap_or(u64::MAX),
            direct_topology: self.direct_topology,
        };
        let mut admin = tokio::spawn(admin_listener.serve(admin_state, shutdown.child_token()));

        loop {
            tokio::select! {
                control_message = control.recv() => {
                    match control_message {
                        Ok(NodeControlMsg::Ack(ack)) => {
                            if let Some(id) = correlation_id(&ack.unwind.route.calldata) {
                                admission.resolve_feedback(id, true);
                            }
                        }
                        Ok(NodeControlMsg::Nack(nack)) => {
                            if let Some(id) = correlation_id(&nack.unwind.route.calldata) {
                                admission.resolve_feedback(id, false);
                            }
                        }
                        Ok(NodeControlMsg::DrainIngress { deadline, .. }) => {
                            self.metrics.set_accepting(false);
                            shutdown.cancel();
                            begin_registration_drain(&self.routing, instance_id, &self.config).await;
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            drain_streams(&drain, remaining, &mut control, &admission).await;
                            if self.metrics.publish_pressure(self.routing.as_ref()).await.is_err() {
                                self.metrics.set_registered(false);
                            }
                            let _ = effect_handler.notify_receiver_drained().await;
                            await_tasks(flight, admin, registration, remaining).await;
                            return Ok(TerminalState::default());
                        }
                        Ok(NodeControlMsg::Shutdown { deadline, .. }) => {
                            self.metrics.set_accepting(false);
                            shutdown.cancel();
                            begin_registration_drain(&self.routing, instance_id, &self.config).await;
                            let remaining = deadline.saturating_duration_since(Instant::now());
                            drain_streams(&drain, remaining, &mut control, &admission).await;
                            if self.metrics.publish_pressure(self.routing.as_ref()).await.is_err() {
                                self.metrics.set_registered(false);
                            }
                            await_tasks(flight, admin, registration, remaining).await;
                            return Ok(TerminalState::default());
                        }
                        Ok(_) => {}
                        Err(error) => {
                            shutdown.cancel();
                            self.metrics.set_healthy(false);
                            return Err(Error::ChannelRecvError(error));
                        }
                    }
                }
                result = &mut flight => {
                    shutdown.cancel();
                    self.metrics.set_healthy(false);
                    return Err(receiver_error(
                        &effect_handler,
                        ReceiverErrorKind::Transport,
                        task_result_message("Flight server", result),
                    ));
                }
                result = &mut admin => {
                    shutdown.cancel();
                    self.metrics.set_healthy(false);
                    return Err(receiver_error(
                        &effect_handler,
                        ReceiverErrorKind::Transport,
                        task_result_message("admin server", result),
                    ));
                }
            }
        }
    }
}

/// This core's Flight endpoint.
enum FlightListener {
    /// A per-core `SO_REUSEPORT` listener. Linux socket buffer settings go on the listening
    /// socket, so accepted sockets inherit them before the HTTP/2 handshake.
    Listener(tokio::net::TcpListener),
    /// The engine acceptor, which spreads connections across cores where `SO_REUSEPORT` is not
    /// available (Windows).
    Acceptor(TcpAcceptor),
}

impl FlightListener {
    fn bind(effect_handler: &receiver::EffectHandler<OtapPdata>, config: &FlightReceiverConfig) -> Result<Self, Error> {
        if cfg!(windows) {
            return Ok(Self::Acceptor(effect_handler.tcp_acceptor(config.listening_addr)?));
        }
        let listener = effect_handler.tcp_listener(config.listening_addr)?;
        if let Some(actual) = configure_flight_listener(&listener, &config.socket)
            .map_err(|error| receiver_error(effect_handler, ReceiverErrorKind::Configuration, error))?
        {
            eprintln!(
                "arrowcol_effective_config {}",
                serde_json::json!({"socket_buffer_effective":actual})
            );
        }
        Ok(Self::Listener(listener))
    }

    async fn serve(
        self,
        service: ArrowColFlightService,
        socket: arrowcol_tunables::CollectorSocketTunables,
        shutdown: CancellationToken,
    ) -> Result<(), tonic::transport::Error> {
        let mut reported = false;
        let mut configure = move |stream: &tokio::net::TcpStream| -> std::io::Result<()> {
            if let Some(actual) = configure_flight_socket(stream, socket.tcp_nodelay)?
                && !reported
            {
                eprintln!(
                    "arrowcol_effective_config {}",
                    serde_json::json!({"socket_effective":{"tcp_nodelay":actual,"scope":"accepted_flight_socket"}})
                );
                reported = true;
            }
            Ok(())
        };
        let server = Server::builder()
            .initial_stream_window_size(socket.h2_stream_window_bytes)
            .initial_connection_window_size(socket.h2_connection_window_bytes)
            .max_frame_size(socket.h2_max_frame_bytes)
            .add_service(service.into_tonic_service());
        let shutdown = shutdown.cancelled_owned();
        match self {
            Self::Listener(listener) => {
                let incoming = TcpListenerStream::new(listener)
                    .map(move |result| result.and_then(|stream| configure(&stream).map(|()| stream)));
                server.serve_with_incoming_shutdown(incoming, shutdown).await
            }
            Self::Acceptor(acceptor) => {
                let incoming = acceptor.map(move |result| {
                    result.and_then(|stream| configure(stream.get_ref()).map(|()| AcceptedFlightStream(stream)))
                });
                server.serve_with_incoming_shutdown(incoming, shutdown).await
            }
        }
    }
}

/// A Flight connection from the engine acceptor, with the connection info tonic gives a plain
/// `TcpStream`.
struct AcceptedFlightStream(AcceptedTcpStream);

impl Connected for AcceptedFlightStream {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.0.get_ref().connect_info()
    }
}

impl AsyncRead for AcceptedFlightStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl AsyncWrite for AcceptedFlightStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

fn configure_flight_listener(
    listener: &tokio::net::TcpListener,
    config: &arrowcol_tunables::CollectorSocketTunables,
) -> Result<Option<serde_json::Value>, String> {
    if config.recv_buffer_bytes.is_none() && config.send_buffer_bytes.is_none() {
        return Ok(None);
    }
    if !cfg!(target_os = "linux") {
        return Err("collector.socket buffer settings are only supported on Linux".to_owned());
    }
    config.validate()?;
    let socket = socket2::SockRef::from(listener);
    let mut actual = serde_json::json!({"scope":"linux_flight_listener"});
    for (name, requested) in [
        ("recv_buffer_bytes", config.recv_buffer_bytes),
        ("send_buffer_bytes", config.send_buffer_bytes),
    ] {
        let Some(requested) = requested else { continue };
        let field = format!("collector.socket.{name}");
        let observed = if name == "recv_buffer_bytes" {
            socket
                .set_recv_buffer_size(requested)
                .map_err(|error| format!("{field}: {error}"))?;
            socket.recv_buffer_size().map_err(|error| format!("{field}: {error}"))?
        } else {
            socket
                .set_send_buffer_size(requested)
                .map_err(|error| format!("{field}: {error}"))?;
            socket.send_buffer_size().map_err(|error| format!("{field}: {error}"))?
        };
        verify_linux_buffer_size(&field, requested, observed)?;
        actual[name] = serde_json::json!(observed);
    }
    Ok(Some(actual))
}

fn verify_linux_buffer_size(field: &str, requested: usize, observed: usize) -> Result<(), String> {
    let expected = requested.checked_mul(2).ok_or_else(|| {
        format!("{field}: requested {requested} bytes overflows Linux reporting; observed {observed} bytes")
    })?;
    if observed != expected {
        return Err(format!(
            "{field}: requested {requested} bytes, observed {observed} bytes; expected exactly {expected} bytes"
        ));
    }
    Ok(())
}

fn configure_flight_socket(stream: &tokio::net::TcpStream, tcp_nodelay: Option<bool>) -> std::io::Result<Option<bool>> {
    let Some(requested) = tcp_nodelay else {
        return Ok(None);
    };
    stream.set_nodelay(requested)?;
    let actual = stream.nodelay()?;
    if actual != requested {
        return Err(std::io::Error::other(
            "accepted Flight socket TCP_NODELAY differs from requested value",
        ));
    }
    Ok(Some(actual))
}

fn correlation_id(call_data: &CallData) -> Option<u64> {
    call_data.first().copied().map(u64::from)
}

/// Waits for admitted Flight streams to finish while still resolving DFE feedback.
///
/// Durable-admission streams complete only after their acknowledgements arrive
/// on this control channel, so draining keeps consuming Ack/Nack messages
/// instead of blocking the control loop until the drain deadline.
async fn drain_streams(
    drain: &DrainController,
    timeout: Duration,
    control: &mut receiver::ControlChannel<OtapPdata>,
    admission: &DfeAdmission,
) {
    let stop = drain.graceful_stop(timeout);
    tokio::pin!(stop);
    loop {
        tokio::select! {
            outcome = &mut stop => {
                record_drain_outcome(outcome);
                return;
            },
            message = control.recv() => match message {
                Ok(NodeControlMsg::Ack(ack)) => {
                    if let Some(id) = correlation_id(&ack.unwind.route.calldata) {
                        admission.resolve_feedback(id, true);
                    }
                }
                Ok(NodeControlMsg::Nack(nack)) => {
                    if let Some(id) = correlation_id(&nack.unwind.route.calldata) {
                        admission.resolve_feedback(id, false);
                    }
                }
                Ok(_) => {}
                Err(_) => {
                    record_drain_outcome((&mut stop).await);
                    return;
                }
            },
        }
    }
}

fn record_drain_outcome(outcome: DrainOutcome) {
    if !matches!(outcome, DrainOutcome::Drained) {
        crate::shutdown::PROCESS_ROUTING_SHUTDOWN.record_failure();
        tracing::error!(?outcome, "dataflow ingress did not drain cleanly");
    }
}

pub(crate) fn allow_all_authenticator() -> Result<AllowAllAuthenticator, String> {
    let principal = AuthenticatedPrincipal::new(
        PrincipalId::new("local-development").map_err(|error| error.to_string())?,
        PrincipalIssuer::new("arrowcol-dataflow").map_err(|error| error.to_string())?,
        BTreeSet::new(),
    )
    .map_err(|error| error.to_string())?;
    let authenticated_at = now_unix_millis()?;
    let context = AuthContext::new(principal, AuthMethod::WorkloadIdentity, authenticated_at, None)
        .map_err(|error| error.to_string())?;
    Ok(AllowAllAuthenticator::new(context))
}

fn receiver_error(
    effect_handler: &receiver::EffectHandler<OtapPdata>,
    kind: ReceiverErrorKind,
    error: impl Into<String>,
) -> Error {
    Error::ReceiverError {
        receiver: effect_handler.receiver_id(),
        kind,
        error: error.into(),
        source_detail: String::new(),
    }
}

fn task_result_message<E>(name: &str, result: Result<Result<(), E>, tokio::task::JoinError>) -> String
where
    E: std::fmt::Display,
{
    match result {
        Ok(Ok(())) => format!("{name} stopped before receiver shutdown"),
        Ok(Err(error)) => format!("{name} failed: {error}"),
        Err(error) => format!("{name} task failed: {error}"),
    }
}

async fn await_tasks(
    mut flight: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
    mut admin: tokio::task::JoinHandle<Result<(), std::io::Error>>,
    mut registration: tokio::task::JoinHandle<()>,
    timeout: Duration,
) {
    let wait = async {
        let flight = (&mut flight).await;
        let admin = (&mut admin).await;
        let registration = (&mut registration).await;
        if !matches!(flight, Ok(Ok(()))) || !matches!(admin, Ok(Ok(()))) || registration.is_err() {
            crate::shutdown::PROCESS_ROUTING_SHUTDOWN.record_failure();
            tracing::error!("dataflow receiver shutdown task failed");
        }
    };
    if tokio::time::timeout(timeout, wait).await.is_err() {
        crate::shutdown::PROCESS_ROUTING_SHUTDOWN.record_failure();
        tracing::error!("dataflow receiver shutdown tasks timed out");
        flight.abort();
        admin.abort();
        registration.abort();
    }
}

async fn register_collector(
    store: &Arc<dyn RoutingStore>,
    config: &FlightReceiverConfig,
    instance_id: CollectorInstanceId,
    metrics: &Arc<RuntimeMetrics>,
) -> Result<(), String> {
    let now = now_unix_millis()?;
    let expiry = checked_add_millis(now, config.registration.registration_ttl)?;
    store
        .register_collector(&CollectorRegistration {
            instance_id,
            instance_key: config.registration.instance_key.clone(),
            implementation_pool: ImplementationPool::Dataflow,
            flight_endpoint: config.registration.flight_endpoint,
            catalog_capable: true,
            max_concurrent_streams: PositiveMeasurement::new(
                u64::try_from(config.registration.max_concurrent_streams)
                    .map_err(|_| "max concurrent streams exceeds u64".to_owned())?,
            )
            .map_err(|error| error.to_string())?,
            started_at_unix_ms: now,
            heartbeat_at_unix_ms: now,
            lease_expires_at_unix_ms: expiry,
        })
        .await
        .map_err(|error| error.to_string())?;
    crate::shutdown::PROCESS_ROUTING_SHUTDOWN
        .register(Arc::clone(store), instance_id)
        .map_err(|error| error.to_string())?;
    metrics.publish_pressure(store.as_ref()).await?;
    metrics.set_registered(true);
    Ok(())
}

async fn registration_loop(
    store: Arc<dyn RoutingStore>,
    config: FlightReceiverConfig,
    instance_id: CollectorInstanceId,
    metrics: Arc<RuntimeMetrics>,
    shutdown: CancellationToken,
) {
    let started = now_unix_millis().ok();
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + config.registration.heartbeat_interval,
        config.registration.heartbeat_interval,
    );
    let mut pressure = tokio::time::interval_at(
        tokio::time::Instant::now() + config.registration.pressure_interval,
        config.registration.pressure_interval,
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    pressure.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = heartbeat.tick() => {
                let Some(started) = started else {
                    metrics.set_registered(false);
                    continue;
                };
                let Ok(now) = now_unix_millis() else {
                    metrics.set_registered(false);
                    continue;
                };
                let Ok(expiry) = checked_add_millis(now, config.registration.registration_ttl) else {
                    metrics.set_registered(false);
                    continue;
                };
                let registration = CollectorRegistration {
                    instance_id,
                    instance_key: config.registration.instance_key.clone(),
                    implementation_pool: ImplementationPool::Dataflow,
                    flight_endpoint: config.registration.flight_endpoint,
                    catalog_capable: true,
                    max_concurrent_streams: match PositiveMeasurement::new(
                        u64::try_from(config.registration.max_concurrent_streams).unwrap_or(u64::MAX)
                    ) {
                        Ok(value) => value,
                        Err(_) => {
                            metrics.set_registered(false);
                            continue;
                        }
                    },
                    started_at_unix_ms: started,
                    heartbeat_at_unix_ms: now,
                    lease_expires_at_unix_ms: expiry,
                };
                metrics.set_registered(store.register_collector(&registration).await.is_ok());
            }
            _ = pressure.tick() => {
                if metrics.publish_pressure(store.as_ref()).await.is_err() {
                    metrics.set_registered(false);
                }
            }
        }
    }
}

async fn begin_registration_drain(
    store: &Arc<dyn RoutingStore>,
    instance_id: CollectorInstanceId,
    config: &FlightReceiverConfig,
) {
    let result = crate::shutdown::PROCESS_ROUTING_SHUTDOWN
        .begin_drain(
            Arc::clone(store),
            instance_id,
            config.registration.heartbeat_interval,
            config.registration.registration_ttl,
        )
        .await;
    if let Err(error) = result {
        crate::shutdown::PROCESS_ROUTING_SHUTDOWN.record_failure();
        tracing::error!(%error, "dataflow could not persist ingress drain state");
    }
}

#[derive(Clone)]
struct AdminState {
    metrics: Arc<RuntimeMetrics>,
    max_request_bytes: u64,
    direct_topology: bool,
}

/// Pause after an admin accept error that does not concern a single connection; axum uses the
/// same pause for its own `TcpListener`.
const ADMIN_ACCEPT_ERROR_BACKOFF: Duration = Duration::from_secs(1);

/// Serves the admin endpoint from this core's engine acceptor. Admin metrics are process-wide, so
/// whichever core accepts a request can answer it.
struct AdminListener(TcpAcceptor);

impl AdminListener {
    async fn serve(self, state: AdminState, shutdown: CancellationToken) -> std::io::Result<()> {
        axum::serve(self, admin_router(state))
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
    }
}

impl axum::serve::Listener for AdminListener {
    type Io = AcceptedTcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok(accepted) => return accepted,
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::ConnectionReset
                    ) => {}
                Err(error) => {
                    tracing::error!(%error, "admin listener could not accept a connection");
                    tokio::time::sleep(ADMIN_ACCEPT_ERROR_BACKOFF).await;
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

fn admin_router(state: AdminState) -> Router {
    Router::new()
        .route("/healthz", get(admin_health))
        .route("/readyz", get(admin_readiness))
        .route("/v1/capabilities", get(admin_capabilities))
        .route("/v1/pressure", get(admin_pressure))
        .route("/metrics", get(admin_metrics))
        .route("/v1/isolation", get(admin_isolation))
        .with_state(state)
}

async fn admin_isolation() -> Response {
    let ingress = arrowcol_flight::isolation_ingress_snapshot();
    let physical = crate::isolation::isolation_stage_snapshot();
    if ingress.is_none() && physical.is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }
    Json(serde_json::json!({"ingress":ingress,"physical":physical})).into_response()
}

#[derive(Serialize)]
struct HealthDocument {
    healthy: bool,
}

async fn admin_health(State(state): State<AdminState>) -> impl IntoResponse {
    let healthy = state.metrics.healthy();
    (
        if healthy {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(HealthDocument { healthy }),
    )
}

#[derive(Serialize)]
struct ReadinessDocument {
    ready: bool,
    accepting_deliveries: bool,
    delivery_guarantee: &'static str,
    receipt_polling: bool,
}

async fn admin_readiness(State(state): State<AdminState>) -> impl IntoResponse {
    let ready = state.metrics.ready();
    (
        if ready {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(ReadinessDocument {
            ready,
            accepting_deliveries: ready,
            delivery_guarantee: state.metrics.delivery_guarantee(),
            receipt_polling: false,
        }),
    )
}

async fn admin_capabilities(State(state): State<AdminState>) -> impl IntoResponse {
    Json(state.metrics.capabilities(state.max_request_bytes))
}

async fn admin_pressure(State(state): State<AdminState>) -> Response {
    let mut diagnostic = PressureDiagnosticSample::start();
    let handler_started = diagnostic.as_ref().map(|_| Instant::now());
    let span = tracing::Span::current();
    let blocking_submitted = diagnostic.as_ref().map(|_| Instant::now());
    pressure_task_response(tokio::task::spawn_blocking(move || {
        let _entered = span.enter();
        if let (Some(diagnostic), Some(started)) = (diagnostic.as_mut(), blocking_submitted) {
            diagnostic.record_blocking_queue(started.elapsed());
        }
        let response = match state.metrics.pressure_for_admin(diagnostic.as_mut()) {
            Ok(mut pressure) => {
                if state.direct_topology && state.metrics.ready() {
                    pressure.resolved_buffering_mode = "memory_only";
                }
                let serialization_started = diagnostic.as_ref().map(|_| Instant::now());
                let response = Json(pressure).into_response();
                if let (Some(diagnostic), Some(started)) = (diagnostic.as_mut(), serialization_started) {
                    diagnostic.record_serialization(started.elapsed());
                }
                response
            }
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
        if let (Some(mut diagnostic), Some(started)) = (diagnostic, handler_started) {
            diagnostic.record_handler_total(started.elapsed());
            diagnostic.finish();
        }
        response
    }))
    .await
}

async fn pressure_task_response(task: tokio::task::JoinHandle<Response>) -> Response {
    match task.await {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(%error, "pressure snapshot task failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn admin_metrics(State(state): State<AdminState>) -> Response {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        state.metrics.prometheus(),
    )
        .into_response()
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::expect_used)]

    #[tokio::test]
    async fn pressure_attests_only_ready_direct_receivers() -> anyhow::Result<()> {
        async fn mode(state: AdminState) -> anyhow::Result<serde_json::Value> {
            let response = admin_pressure(State(state)).await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
            Ok(serde_json::from_slice::<serde_json::Value>(&body)?["resolved_buffering_mode"].clone())
        }

        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        let mut state = AdminState {
            metrics: Arc::clone(&metrics),
            max_request_bytes: 4096,
            direct_topology: true,
        };
        metrics.set_healthy(true);
        metrics.set_catalog_ready(true);
        metrics.set_registered(true);
        metrics.set_accepting(true);
        assert_eq!(mode(state.clone()).await?, "memory_only");
        metrics.set_accepting(false);
        assert_eq!(mode(state.clone()).await?, "unknown");
        metrics.set_accepting(true);
        state.direct_topology = false;
        assert_eq!(mode(state).await?, "unknown");
        Ok(())
    }

    #[tokio::test]
    async fn pressure_response_matches_direct_snapshot() -> anyhow::Result<()> {
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        metrics.set_healthy(true);
        metrics.set_catalog_ready(true);
        metrics.set_registered(true);
        metrics.set_accepting(true);
        let state = AdminState {
            metrics: Arc::clone(&metrics),
            max_request_bytes: 4096,
            direct_topology: true,
        };
        let mut snapshot = metrics.pressure_for_admin(None).map_err(anyhow::Error::msg)?;
        snapshot.resolved_buffering_mode = "memory_only";
        let mut expected = serde_json::to_value(snapshot)?;
        let response = admin_pressure(State(state)).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024).await?;
        let mut actual: serde_json::Value = serde_json::from_slice(&body)?;
        for value in [&mut expected, &mut actual] {
            value
                .as_object_mut()
                .expect("pressure object")
                .remove("actual_rss_bytes");
            let rich = value["rich"].as_object_mut().expect("rich pressure object");
            rich.remove("observed_at_unix_ms");
            rich.remove("rss_bytes");
        }
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pressure_task_runs_off_runtime_thread_and_handles_join_failures() {
        let runtime_thread = std::thread::current().id();
        let response = pressure_task_response(tokio::task::spawn_blocking(move || {
            assert_ne!(std::thread::current().id(), runtime_thread);
            StatusCode::NO_CONTENT.into_response()
        }))
        .await;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        let response = pressure_task_response(tokio::task::spawn_blocking(|| -> Response {
            panic!("pressure task failed");
        }))
        .await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);

        let task = tokio::spawn(async { std::future::pending::<Response>().await });
        task.abort();
        assert_eq!(
            pressure_task_response(task).await.status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    use std::sync::Mutex;

    use anyhow::Result;
    use arrow_array::{ArrayRef, Int32Array, Int64Array, StringArray, UInt64Array};
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_flight::error::FlightError;
    use arrow_flight::flight_descriptor::DescriptorType;
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::{FlightData, FlightDescriptor};
    use arrow_schema::{DataType, Field, Schema};
    use arrowcol_catalog::{CatalogControlPlane, CatalogStore, DdlParser, FlightSqlDdlHandler, MemoryCatalogStore};
    use arrowcol_flight::{DeliveryGuarantee, PutResultMetadata};
    use arrowcol_protocol::{
        BasisPoints, CatalogName, ClaimedSchemaFingerprint, IngestMetadata, Measurement, NOT_ADMITTED_METADATA_KEY,
        PressureGauge, ProtocolVersion, SchemaName, TableName, UnixMillis, fingerprint_schema,
    };
    use arrowcol_routing::{
        CollectorRegistration, LeaseClaim, LeaseKey, MemoryRoutingStore, RichPressureSnapshot, RoutingStore,
        SubsystemState,
    };
    use futures::{FutureExt, TryStreamExt, stream};
    use otel_arrow_dfe_engine::tcp_acceptor::{TcpAcceptorRegistry, TcpBalancing, TcpDistribution};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tonic::Request;
    use tonic::metadata::MetadataValue;

    use super::*;

    #[tokio::test]
    async fn accepted_flight_socket_applies_tcp_nodelay() -> std::io::Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let _client = tokio::net::TcpStream::connect(listener.local_addr()?).await?;
        let (stream, _) = listener.accept().await?;
        assert_eq!(configure_flight_socket(&stream, Some(true))?, Some(true));
        assert!(stream.nodelay()?);
        assert_eq!(configure_flight_socket(&stream, None)?, None);
        assert!(stream.nodelay()?);
        assert_eq!(configure_flight_socket(&stream, Some(false))?, Some(false));
        assert!(!stream.nodelay()?);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn flight_listener_buffers_reach_accepted_socket() -> Result<(), Box<dyn std::error::Error>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let config = arrowcol_tunables::CollectorSocketTunables {
            recv_buffer_bytes: Some(32_768),
            send_buffer_bytes: Some(32_768),
            ..Default::default()
        };
        let actual = configure_flight_listener(&listener, &config)?.ok_or("missing listener readback")?;
        let _client = tokio::net::TcpStream::connect(listener.local_addr()?).await?;
        let (stream, _) = listener.accept().await?;
        let socket = socket2::SockRef::from(&stream);
        assert_eq!(
            socket.recv_buffer_size()?,
            actual["recv_buffer_bytes"].as_u64().ok_or("missing receive readback")? as usize
        );
        assert_eq!(
            socket.send_buffer_size()?,
            actual["send_buffer_bytes"].as_u64().ok_or("missing send readback")? as usize
        );
        assert!(verify_linux_buffer_size("collector.socket.recv_buffer_bytes", 32_768, 65_536).is_ok());
        for observed in [32_768, 65_535, 65_537] {
            let error = verify_linux_buffer_size("collector.socket.recv_buffer_bytes", 32_768, observed)
                .err()
                .ok_or("clamped value was accepted")?;
            assert!(error.contains("collector.socket.recv_buffer_bytes"));
            assert!(error.contains("requested 32768 bytes"));
            assert!(error.contains(&format!("observed {observed} bytes")));
        }
        Ok(())
    }

    /// Failure guard for waits on core threads; no test relies on it elapsing.
    const CORE_DEADLINE: Duration = Duration::from_secs(30);

    /// Scenario: Four cores, each on its own thread with a current-thread runtime, serve one Flight
    /// address through the engine acceptor with least-active balancing (the Windows path), and 32
    /// clients each hold their own connection open and send one DoPut over it.
    /// Guarantees: The receiver's Flight serving path admits every DoPut on the core that accepted
    /// its connection, and every core serves some of the connections.
    #[test]
    fn flight_acceptor_spreads_connections_across_cores() -> Result<()> {
        const CORES: usize = 4;
        const CONNECTIONS: usize = 32;
        let client = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        let catalog = Arc::new(MemoryCatalogStore::new());
        let routing = Arc::new(MemoryRoutingStore::default());
        let instance_id = CollectorInstanceId::new();
        let (identity, current) = client.block_on(async {
            let ddl = CatalogControlPlane::new(DdlParser::default(), Arc::clone(&catalog) as Arc<dyn CatalogStore>)
                .execute_ddl(arrowcol_catalog::FlightSqlDdlRequest::new(
                    "CREATE TABLE demo.generated.events (id BIGINT NOT NULL) USING DELTA",
                ))
                .await?;
            routing_lease(&routing, instance_id, ddl.identity()).await?;
            let current = catalog
                .current_schema(ddl.identity())
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing schema"))?;
            anyhow::Ok((ddl.identity().clone(), current))
        })?;
        let schema = Arc::new(current.arrow_schema()?);
        let input = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef],
        )?;

        let registry = TcpAcceptorRegistry::with_strategy(TcpDistribution::Acceptor, TcpBalancing::LeastActive);
        let shutdown = CancellationToken::new();
        let (finished_tx, finished) = std::sync::mpsc::channel();
        let mut addr = SocketAddr::from(([127, 0, 0, 1], 0));
        let mut senders = Vec::new();
        let mut threads = Vec::new();
        for _ in 0..CORES {
            let sender = capture_sender();
            let metrics = Arc::new(RuntimeMetrics::new(instance_id));
            metrics.configure_receiver(2, 1_000_000_000, 1_000_000, 10_000, 16, 2);
            metrics.set_catalog_ready(true);
            metrics.set_registered(true);
            let admission = DfeAdmission::new(
                Arc::clone(&sender) as Arc<dyn PdataSender>,
                Arc::new(StoreLeaseResolver::new(
                    Arc::clone(&routing) as Arc<dyn RoutingStore>,
                    instance_id,
                )),
                instance_id,
                "dfe-flight-test",
                2,
                metrics,
            );
            let service = ArrowColFlightService::new(
                ImplementationPool::Dataflow,
                Arc::clone(&catalog) as Arc<dyn CatalogStore>,
                Arc::new(allow_all_authenticator().map_err(anyhow::Error::msg)?),
                Arc::new(admission) as Arc<dyn BatchAdmission>,
                arrowcol_flight::RuntimeLimits::default(),
            )?;
            let socket = arrowcol_tunables::CollectorSocketTunables {
                tcp_nodelay: Some(true),
                ..Default::default()
            };
            let (registry, shutdown, finished_tx) = (registry.clone(), shutdown.clone(), finished_tx.clone());
            let (registered_tx, registered) = std::sync::mpsc::channel();
            threads.push(std::thread::spawn(move || {
                let served = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(anyhow::Error::from)
                    .and_then(|runtime| {
                        runtime.block_on(async {
                            let acceptor = registry.acceptor(addr)?;
                            registered_tx.send(acceptor.local_addr()?)?;
                            FlightListener::Acceptor(acceptor)
                                .serve(service, socket, shutdown)
                                .await?;
                            anyhow::Ok(())
                        })
                    });
                let _ = finished_tx.send(served);
            }));
            // Core 0 binds an OS-assigned port; the other cores register with it.
            addr = registered.recv_timeout(CORE_DEADLINE)?;
            senders.push(sender);
        }

        let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))?;
        client.block_on(async {
            let mut channels = Vec::with_capacity(CONNECTIONS);
            for _ in 0..CONNECTIONS {
                channels.push(endpoint.connect().await?);
            }
            for channel in &channels {
                let request = flight_request(&identity, current.version(), Arc::clone(&schema), vec![input.clone()])
                    .await?
                    .map(|data| data.filter_map(|item| item.ok()));
                let results = FlightServiceClient::new(channel.clone())
                    .do_put(request)
                    .await?
                    .into_inner()
                    .try_collect::<Vec<_>>()
                    .await?;
                assert_eq!(results.len(), 1);
            }
            anyhow::Ok(())
        })?;
        // Dropping the client runtime closes every client connection, so graceful shutdown can finish.
        drop(client);

        let served = senders
            .iter()
            .map(|sender| sender.sent.lock().expect("capture lock").len())
            .collect::<Vec<_>>();
        eprintln!("Flight connections served per core: {served:?}");
        assert_eq!(served.iter().sum::<usize>(), CONNECTIONS);
        assert!(
            served.iter().all(|&count| count > 0),
            "a core served nothing: {served:?}"
        );
        shutdown.cancel();
        for _ in 0..CORES {
            finished.recv_timeout(CORE_DEADLINE)??;
        }
        for thread in threads {
            thread.join().map_err(|_| anyhow::anyhow!("core thread panicked"))?;
        }
        Ok(())
    }

    /// Scenario: The admin endpoint is served through the acceptor adapter with each TCP
    /// distribution: per-core `SO_REUSEPORT` listeners (Linux) and the engine acceptor (Windows).
    /// Guarantees: A health request over a plain TCP connection gets the admin router's response.
    #[tokio::test]
    async fn admin_listener_serves_requests_through_acceptor() -> Result<()> {
        for distribution in [TcpDistribution::ReusePort, TcpDistribution::Acceptor] {
            let acceptor = TcpAcceptorRegistry::with_strategy(distribution, TcpBalancing::LeastActive)
                .acceptor(SocketAddr::from(([127, 0, 0, 1], 0)))?;
            let addr = acceptor.local_addr()?;
            let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
            metrics.set_healthy(true);
            let state = AdminState {
                metrics,
                max_request_bytes: 4096,
                direct_topology: false,
            };
            let shutdown = CancellationToken::new();
            let server = tokio::spawn(AdminListener(acceptor).serve(state, shutdown.clone()));
            let mut connection = tokio::net::TcpStream::connect(addr).await?;
            connection
                .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await?;
            let mut response = String::new();
            connection.read_to_string(&mut response).await?;
            assert!(response.starts_with("HTTP/1.1 200 OK"), "{distribution:?}: {response}");
            assert!(
                response.ends_with(r#"{"healthy":true}"#),
                "{distribution:?}: {response}"
            );
            shutdown.cancel();
            server.await??;
        }
        Ok(())
    }

    pub(crate) struct CaptureSender {
        pub(crate) sent: Mutex<Vec<(u64, OtapPdata)>>,
        pub(crate) gate: Option<Arc<Semaphore>>,
    }

    #[async_trait]
    impl PdataSender for CaptureSender {
        async fn send(&self, correlation_id: u64, pdata: OtapPdata) -> Result<(), PdataSendError> {
            let _permit = match &self.gate {
                Some(gate) => Some(
                    Arc::clone(gate)
                        .acquire_owned()
                        .await
                        .map_err(|_| PdataSendError::Closed)?,
                ),
                None => None,
            };
            self.sent.lock().expect("capture lock").push((correlation_id, pdata));
            Ok(())
        }
    }

    struct FailingSender(PdataSendError);

    #[async_trait]
    impl PdataSender for FailingSender {
        async fn send(&self, _correlation_id: u64, _pdata: OtapPdata) -> Result<(), PdataSendError> {
            Err(self.0)
        }
    }

    struct FullChannelSender(flume::Sender<()>);

    #[async_trait]
    impl PdataSender for FullChannelSender {
        async fn send(&self, _correlation_id: u64, _pdata: OtapPdata) -> Result<(), PdataSendError> {
            self.0.send_async(()).await.map_err(|_| PdataSendError::Closed)
        }
    }

    fn envelope() -> ArrowcolBatchEnvelope {
        ArrowcolBatchEnvelope {
            publication_id: Some(arrowcol_protocol::PublicationId::new()),
            ingested_at_ms: Some(arrowcol_protocol::UnixMillis::new(1_700_000_012_345).expect("stamp")),
            table: arrowcol_protocol::TableIdentity::new(
                CatalogName::new("demo").expect("catalog"),
                SchemaName::new("generated").expect("schema"),
                TableName::new("events").expect("table"),
            ),
            source_schema_version: arrowcol_catalog::SchemaVersion::FIRST,
            target_schema_version: arrowcol_catalog::SchemaVersion::FIRST,
            lease_id: arrowcol_protocol::LeaseId::new(),
            holder_instance_id: CollectorInstanceId::new(),
            fencing_token: arrowcol_protocol::FencingToken::new(1).expect("fence"),
            instance_key: "dfe-flight-test".to_owned(),
        }
    }

    fn batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![1])) as ArrayRef]).expect("batch")
    }

    async fn flight_request(
        identity: &arrowcol_protocol::TableIdentity,
        version: arrowcol_catalog::SchemaVersion,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
    ) -> Result<Request<impl futures::Stream<Item = Result<FlightData, tonic::Status>> + Send + 'static>> {
        let descriptor = FlightDescriptor {
            r#type: DescriptorType::Path as i32,
            cmd: Default::default(),
            path: vec![
                identity.catalog().to_string(),
                identity.schema().to_string(),
                identity.table().to_string(),
                format!("v{version}"),
            ],
        };
        let encoded = FlightDataEncoderBuilder::new()
            .with_schema(Arc::clone(&schema))
            .with_flight_descriptor(Some(descriptor))
            .build(stream::iter(batches.into_iter().map(Ok::<RecordBatch, FlightError>)))
            .try_collect::<Vec<_>>()
            .await?;
        let mut request = Request::new(stream::iter(encoded.into_iter().map(Ok)));
        let metadata = IngestMetadata::new(
            ProtocolVersion::CURRENT,
            ImplementationPool::Dataflow,
            identity.clone(),
            ClaimedSchemaFingerprint::new(fingerprint_schema(schema.as_ref())),
        );
        for (key, value) in metadata.to_ascii_pairs() {
            request
                .metadata_mut()
                .insert(key, MetadataValue::try_from(value.as_str())?);
        }
        Ok(request)
    }

    async fn routing_lease(
        store: &Arc<MemoryRoutingStore>,
        instance_id: CollectorInstanceId,
        table: &arrowcol_protocol::TableIdentity,
    ) -> Result<()> {
        let now = ready_collector(store, instance_id).await?;
        store
            .claim_lease(&LeaseClaim {
                key: LeaseKey::new(ImplementationPool::Dataflow, table.clone()),
                candidate_instance_id: instance_id,
                now_unix_ms: now,
                expires_at_unix_ms: UnixMillis::new(now.get() + 60_000)?,
                minimum_snapshot_at_unix_ms: now,
                distinct_table_owners: false,
            })
            .await?;
        Ok(())
    }

    pub(crate) async fn ready_collector(
        store: &Arc<MemoryRoutingStore>,
        instance_id: CollectorInstanceId,
    ) -> Result<UnixMillis> {
        let now = now_unix_millis().map_err(anyhow::Error::msg)?;
        store
            .register_collector(&CollectorRegistration {
                instance_id,
                instance_key: "dfe-flight-test".to_owned(),
                implementation_pool: ImplementationPool::Dataflow,
                flight_endpoint: "127.0.0.1:32010".parse()?,
                catalog_capable: true,
                max_concurrent_streams: PositiveMeasurement::new(2)?,
                started_at_unix_ms: now,
                heartbeat_at_unix_ms: now,
                lease_expires_at_unix_ms: UnixMillis::new(now.get() + 60_000)?,
            })
            .await?;
        let zero = PressureGauge::new(Measurement::ZERO, PositiveMeasurement::new(2)?)?;
        store
            .publish_pressure(&RichPressureSnapshot {
                instance_id,
                observed_at_unix_ms: now,
                cpu_utilization_bps: BasisPoints::new(0)?,
                rss_bytes: Measurement::ZERO,
                rss_limit_bytes: PositiveMeasurement::new(1)?,
                active_streams: zero,
                received_bytes: Measurement::ZERO,
                received_rows: Measurement::ZERO,
                received_batches: Measurement::ZERO,
                buffered_bytes: zero,
                buffered_rows: zero,
                buffered_batches: zero,
                available_permits: PressureGauge::new(Measurement::new(2)?, PositiveMeasurement::new(2)?)?,
                pending_commits: zero,
                oldest_buffer_age_ms: Measurement::ZERO,
                delta_pressure_bps: BasisPoints::new(0)?,
                quiver_pressure_bps: BasisPoints::new(0)?,
                dfe_pressure_bps: BasisPoints::new(0)?,
                delta_state: SubsystemState::Ready,
                quiver_state: SubsystemState::Disabled,
                dfe_state: SubsystemState::Ready,
                accepting_deliveries: true,
                tables: Vec::new(),
            })
            .await?;
        Ok(now)
    }

    /// Scenario: A bounded DFE sender is saturated.
    /// Guarantees: The send future remains backpressured rather than dropping or bypassing capacity.
    #[tokio::test]
    async fn sender_backpressure_is_awaited() {
        let gate = Arc::new(Semaphore::new(0));
        let sender = Arc::new(CaptureSender {
            sent: Mutex::new(Vec::new()),
            gate: Some(Arc::clone(&gate)),
        });
        let records = crate::encode_record_batch(envelope(), batch()).expect("records");
        let pdata = OtapPdata::new_todo_context(OtapPayload::from_pdata_arrow(records));
        let send = sender.send(1, pdata);
        assert!(tokio::time::timeout(Duration::from_millis(20), send).await.is_err());
        gate.add_permits(1);
    }

    #[tokio::test]
    async fn concurrent_core_registration_and_pressure_writes_are_ordered() {
        let holder = CollectorInstanceId::new();
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        metrics.configure_receiver(4, 1_000_000_000, 1_000_000, 1_000, 10, 10);
        let config: FlightReceiverConfig = serde_json::from_value(serde_json::json!({
            "listening_addr": "127.0.0.1:32010",
            "admin_listening_addr": "127.0.0.1:32011",
            "catalog": {"type": "memory"},
            "routing": {"type": "memory"},
            "registration": {
                "instance_key": "concurrent-cores",
                "flight_endpoint": "127.0.0.1:32010"
            }
        }))
        .expect("config");
        let store: Arc<dyn RoutingStore> = Arc::new(MemoryRoutingStore::default());
        let (first, second) = tokio::join!(
            register_collector(&store, &config, holder, &metrics),
            register_collector(&store, &config, holder, &metrics)
        );
        first.expect("first core");
        second.expect("second core");
        for result in futures::future::join_all((0..64).map(|_| metrics.publish_pressure(store.as_ref()))).await {
            result.expect("strictly advancing publication");
        }
        assert!(metrics.healthy());
    }

    /// Scenario: A downstream DFE route fails after a Flight batch was decoded.
    /// Guarantees: The Flight lifecycle returns a capacity failure and removes the pressure entry.
    #[tokio::test]
    async fn downstream_failure_propagates_without_false_admission() {
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        metrics.configure_receiver(1, 1_000_000, 1_000_000, 100, 10, 1);
        metrics.configure_exporter(1);
        let pending = Arc::new(PendingTracker::new(Arc::clone(&metrics)));
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await.expect("permit");
        let envelope = envelope();
        metrics.stream_started(&envelope.table);
        let mut lifecycle = DfeStreamLifecycle {
            sender: Arc::new(FailingSender(PdataSendError::Unavailable)),
            pending,
            metrics: Arc::clone(&metrics),
            envelope,
            client_send_observation: None,
            permit: Some(permit),
            finished: false,
            durable: None,
        };

        let error = lifecycle.push_batch(batch()).await.expect_err("send failure");
        assert_eq!(error.code(), ErrorCode::CapacityExhausted);
        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(pressure.rich.buffered_batches.current().get(), 0);
    }

    #[tokio::test]
    async fn closed_downstream_route_is_not_marked_not_admitted() {
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        metrics.configure_receiver(1, 1_000_000, 1_000_000, 100, 10, 1);
        let pending = Arc::new(PendingTracker::new(Arc::clone(&metrics)));
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await.expect("permit");
        let envelope = envelope();
        metrics.stream_started(&envelope.table);
        let mut lifecycle = DfeStreamLifecycle {
            sender: Arc::new(FailingSender(PdataSendError::Closed)),
            pending,
            metrics,
            envelope,
            client_send_observation: None,
            permit: Some(permit),
            finished: false,
            durable: None,
        };

        let error = lifecycle.push_batch(batch()).await.expect_err("closed route");
        assert_eq!(error.code(), ErrorCode::PoolUnavailable);
        assert!(error.into_status().metadata().get(NOT_ADMITTED_METADATA_KEY).is_none());
    }

    /// Scenario: Flight admission is cancelled while a bounded DFE route is backpressured.
    /// Guarantees: The cancelled send removes its pending pressure entry instead of blocking drain forever.
    #[tokio::test]
    async fn cancelled_backpressured_send_releases_pending_pressure() {
        let (sender, receiver) = flume::bounded(1);
        sender.send(()).expect("fill channel");
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        metrics.configure_receiver(1, 1_000_000, 1_000_000, 100, 10, 1);
        metrics.configure_exporter(1);
        metrics.configure_publication_backlog(1).expect("backlog capacity");
        let pending = Arc::new(PendingTracker::new(Arc::clone(&metrics)));
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await.expect("permit");
        let envelope = envelope();
        metrics.stream_started(&envelope.table);
        let before = metrics.pressure().expect("pressure before admission");
        let before_backlog = metrics.publication_backlog_snapshot();
        let before_capacity = metrics.prometheus();
        let mut lifecycle = DfeStreamLifecycle {
            sender: Arc::new(FullChannelSender(sender)),
            pending: Arc::clone(&pending),
            metrics: Arc::clone(&metrics),
            envelope,
            client_send_observation: None,
            permit: Some(permit),
            finished: false,
            durable: None,
        };

        let mut send = Box::pin(lifecycle.push_batch(batch()));
        assert!(futures::poll!(&mut send).is_pending());
        assert_eq!(pending.pending_ids().len(), 1);
        let during = metrics.pressure().expect("pressure during admission");
        assert!(during.rich.buffered_bytes.current().get() > 0);
        assert!(during.rich.buffered_rows.current().get() > 0);
        assert_eq!(during.rich.buffered_batches.current().get(), 1);
        drop(send);
        assert_eq!(receiver.try_recv(), Ok(()));
        assert!(receiver.try_recv().is_err());
        assert!(pending.pending_ids().is_empty());
        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(
            pressure.rich.buffered_bytes.current(),
            before.rich.buffered_bytes.current()
        );
        assert_eq!(
            pressure.rich.buffered_rows.current(),
            before.rich.buffered_rows.current()
        );
        assert_eq!(
            pressure.rich.buffered_batches.current(),
            before.rich.buffered_batches.current()
        );
        assert_eq!(pressure.rich.oldest_buffer_age_ms, before.rich.oldest_buffer_age_ms);
        let table = &pressure.rich.tables[0];
        let before_table = &before.rich.tables[0];
        assert_eq!(table.buffered_bytes, before_table.buffered_bytes);
        assert_eq!(table.buffered_rows, before_table.buffered_rows);
        assert_eq!(table.buffered_batches, before_table.buffered_batches);
        assert_eq!(table.oldest_buffer_age_ms, before_table.oldest_buffer_age_ms);
        let backlog = metrics.publication_backlog_snapshot();
        assert_eq!(backlog.available, before_backlog.available);
        assert_eq!(backlog.publications, before_backlog.publications);
        assert_eq!(backlog.rows, before_backlog.rows);
        assert_eq!(backlog.logical_bytes, before_backlog.logical_bytes);
        assert_eq!(backlog.oldest_age, before_backlog.oldest_age);
        let capacity = metrics.prometheus();
        for scope in ["global", "table"] {
            for resource in ["bytes", "rows", "batches"] {
                let prefix =
                    format!("arrowcol_exporter_capacity_reserved{{scope=\"{scope}\",resource=\"{resource}\"}} ");
                let line = capacity.lines().find(|line| line.starts_with(&prefix));
                assert_eq!(line, before_capacity.lines().find(|line| line.starts_with(&prefix)));
                assert!(line.is_some(), "missing capacity evidence: {prefix}");
            }
        }
        Box::new(lifecycle).abort(StreamAbortReason::ClientCancelled).await;
    }

    /// Scenario: Flight cancellation aborts an admitted stream before completion.
    /// Guarantees: The stream permit and active-stream pressure are released exactly once.
    #[tokio::test]
    async fn cancellation_releases_stream_capacity() {
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        metrics.configure_receiver(1, 1_000_000, 1_000_000, 100, 10, 1);
        metrics.configure_exporter(1);
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await.expect("permit");
        let envelope = envelope();
        metrics.stream_started(&envelope.table);
        let lifecycle = DfeStreamLifecycle {
            sender: Arc::new(CaptureSender {
                sent: Mutex::new(Vec::new()),
                gate: None,
            }),
            pending: Arc::new(PendingTracker::new(Arc::clone(&metrics))),
            metrics: Arc::clone(&metrics),
            envelope,
            client_send_observation: None,
            permit: Some(permit),
            finished: false,
            durable: None,
        };

        Box::new(lifecycle).abort(StreamAbortReason::ClientCancelled).await;
        assert_eq!(semaphore.available_permits(), 1);
        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(pressure.rich.active_streams.current().get(), 0);
    }

    /// Scenario: Flight receives an exact arbitrary Arrow schema on an actively leased table.
    /// Guarantees: The batch enters Arrowcol pdata and the final PutResult is explicitly best-effort without a receipt.
    #[tokio::test]
    async fn exact_flight_ingest_returns_best_effort_pdata() -> Result<()> {
        let catalog = Arc::new(MemoryCatalogStore::new());
        let control = CatalogControlPlane::new(DdlParser::default(), Arc::clone(&catalog) as Arc<dyn CatalogStore>);
        let ddl = control
            .execute_ddl(arrowcol_catalog::FlightSqlDdlRequest::new(
                "CREATE TABLE demo.generated.events (id BIGINT NOT NULL, body STRING) USING DELTA",
            ))
            .await?;
        let current = catalog
            .current_schema(ddl.identity())
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing schema"))?;
        let schema = Arc::new(current.arrow_schema()?);
        let input = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("one"), None])) as ArrayRef,
            ],
        )?;
        let routing = Arc::new(MemoryRoutingStore::default());
        let instance_id = CollectorInstanceId::new();
        routing_lease(&routing, instance_id, ddl.identity()).await?;
        let sender = Arc::new(CaptureSender {
            sent: Mutex::new(Vec::new()),
            gate: None,
        });
        let metrics = Arc::new(RuntimeMetrics::new(instance_id));
        metrics.configure_receiver(2, 1_000_000_000, 1_000_000, 10_000, 16, 2);
        metrics.configure_exporter(2);
        let admission = Arc::new(DfeAdmission::new(
            Arc::clone(&sender) as Arc<dyn PdataSender>,
            Arc::new(StoreLeaseResolver::new(
                Arc::clone(&routing) as Arc<dyn RoutingStore>,
                instance_id,
            )),
            instance_id,
            "dfe-flight-test",
            2,
            Arc::clone(&metrics),
        ));
        let service = ArrowColFlightService::new(
            ImplementationPool::Dataflow,
            catalog as Arc<dyn CatalogStore>,
            Arc::new(allow_all_authenticator().map_err(anyhow::Error::msg)?),
            admission as Arc<dyn BatchAdmission>,
            arrowcol_flight::RuntimeLimits::default(),
        )?;
        let status = match service
            .handle_do_put(
                flight_request(
                    ddl.identity(),
                    current.version(),
                    Arc::clone(&schema),
                    vec![input.clone()],
                )
                .await?,
            )
            .await
        {
            Ok(_) => return Err(anyhow::anyhow!("unready collector accepted a delivery")),
            Err(status) => status,
        };
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(
            status
                .metadata()
                .get(NOT_ADMITTED_METADATA_KEY)
                .and_then(|value| value.to_str().ok()),
            Some("true")
        );
        metrics.set_catalog_ready(true);
        metrics.set_registered(true);
        let results = service
            .handle_do_put(flight_request(ddl.identity(), current.version(), Arc::clone(&schema), vec![input]).await?)
            .await?
            .into_inner()
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(results.len(), 1);
        let completion = PutResultMetadata::from_put_result(&results[0])?;
        assert_eq!(completion.delivery_guarantee(), Some(DeliveryGuarantee::BestEffort));
        let captured = sender.sent.lock().expect("capture lock");
        assert_eq!(captured.len(), 1);
        assert_eq!(
            captured[0].1.payload_ref().format(),
            otel_arrow_dfe_pdata_codec::PdataFormat::PluggableArrow
        );
        Ok(())
    }

    /// Scenario: Flight receives an unregistered breaking Arrow schema.
    /// Guarantees: Exact catalog validation rejects it before any DFE sender side effect.
    #[tokio::test]
    async fn breaking_flight_schema_is_rejected_before_dfe() -> Result<()> {
        let catalog = Arc::new(MemoryCatalogStore::new());
        let control = CatalogControlPlane::new(DdlParser::default(), Arc::clone(&catalog) as Arc<dyn CatalogStore>);
        let ddl = control
            .execute_ddl(arrowcol_catalog::FlightSqlDdlRequest::new(
                "CREATE TABLE demo.generated.events (id BIGINT NOT NULL) USING DELTA",
            ))
            .await?;
        let current = catalog
            .current_schema(ddl.identity())
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing schema"))?;
        let routing = Arc::new(MemoryRoutingStore::default());
        let instance_id = CollectorInstanceId::new();
        routing_lease(&routing, instance_id, ddl.identity()).await?;
        let sender = Arc::new(CaptureSender {
            sent: Mutex::new(Vec::new()),
            gate: None,
        });
        let metrics = Arc::new(RuntimeMetrics::new(instance_id));
        metrics.configure_receiver(2, 1_000_000_000, 1_000_000, 10_000, 16, 2);
        let admission = Arc::new(DfeAdmission::new(
            Arc::clone(&sender) as Arc<dyn PdataSender>,
            Arc::new(StoreLeaseResolver::new(
                Arc::clone(&routing) as Arc<dyn RoutingStore>,
                instance_id,
            )),
            instance_id,
            "dfe-flight-test",
            2,
            metrics,
        ));
        let service = ArrowColFlightService::new(
            ImplementationPool::Dataflow,
            catalog as Arc<dyn CatalogStore>,
            Arc::new(allow_all_authenticator().map_err(anyhow::Error::msg)?),
            admission as Arc<dyn BatchAdmission>,
            arrowcol_flight::RuntimeLimits::default(),
        )?;
        let bad_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let bad_batch = RecordBatch::try_new(
            Arc::clone(&bad_schema),
            vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef],
        )?;
        let status = match service
            .handle_do_put(flight_request(ddl.identity(), current.version(), bad_schema, vec![bad_batch]).await?)
            .await
        {
            Ok(_) => return Err(anyhow::anyhow!("schema unexpectedly reached DFE")),
            Err(status) => status,
        };
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(sender.sent.lock().expect("capture lock").is_empty());
        Ok(())
    }

    /// Scenario: `native_quiver: true` is configured on `receiver:arrow_flight`.
    /// Guarantees: Strict validation accepts durable admission now that the durable buffer persists
    /// Arrowcol pdata, while unknown receiver fields are still rejected.
    #[test]
    fn native_quiver_config_is_accepted() {
        let mut value = serde_json::json!({
            "listening_addr": "127.0.0.1:32010",
            "admin_listening_addr": "127.0.0.1:32011",
            "catalog": {"type": "memory"},
            "routing": {"type": "memory"},
            "registration": {
                "instance_key": "test",
                "flight_endpoint": "127.0.0.1:32010"
            },
            "native_quiver": true
        });
        validate_receiver_config(&value).expect("durable admission is supported");
        value["native_quiver_gap"] = serde_json::json!(true);
        assert!(validate_receiver_config(&value).is_err());
    }

    fn durable_metrics(native_quiver: bool) -> Arc<RuntimeMetrics> {
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        metrics.configure_receiver(4, u64::MAX / 4, 1_000_000, 1_000, 10, 4);
        metrics.configure_exporter(4);
        metrics
            .configure_admission("dfe-flight-test", native_quiver)
            .expect("admission mode");
        metrics
    }

    async fn durable_lifecycle(
        metrics: &Arc<RuntimeMetrics>,
        sender: Arc<dyn PdataSender>,
        timeout: Option<Duration>,
    ) -> (DfeStreamLifecycle, Arc<PendingTracker>, Arc<Semaphore>) {
        let pending = Arc::new(PendingTracker::new(Arc::clone(metrics)));
        let semaphore = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&semaphore).acquire_owned().await.expect("permit");
        let envelope = envelope();
        metrics.stream_started(&envelope.table);
        let lifecycle = DfeStreamLifecycle {
            sender,
            pending: Arc::clone(&pending),
            metrics: Arc::clone(metrics),
            envelope,
            client_send_observation: None,
            permit: Some(permit),
            finished: false,
            durable: timeout.map(DurableAdmission::new),
        };
        (lifecycle, pending, semaphore)
    }

    fn capture_sender() -> Arc<CaptureSender> {
        Arc::new(CaptureSender {
            sent: Mutex::new(Vec::new()),
            gate: None,
        })
    }

    fn sent_ids(sender: &CaptureSender) -> Vec<u64> {
        sender
            .sent
            .lock()
            .expect("capture lock")
            .iter()
            .map(|(id, _)| *id)
            .collect()
    }

    fn summary() -> StreamSummary {
        StreamSummary::new(2, 2, 16)
    }

    /// Scenario: A durable-admission stream pushed two batches and ends before the durable buffer
    /// acknowledged them.
    /// Guarantees: Completion stays pending until every correlated ACK arrives, then reports
    /// `durable_admission`, and pressure moves both batches from in-memory DFE work into the durable backlog.
    #[tokio::test]
    async fn durable_completion_waits_for_every_ack() {
        let metrics = durable_metrics(true);
        let sender = capture_sender();
        let (mut lifecycle, pending, semaphore) = durable_lifecycle(
            &metrics,
            Arc::clone(&sender) as Arc<dyn PdataSender>,
            Some(Duration::from_secs(5)),
        )
        .await;
        lifecycle.push_batch(batch()).await.expect("first batch");
        lifecycle.push_batch(batch()).await.expect("second batch");
        let ids = sent_ids(&sender);
        assert_eq!(ids.len(), 2);
        let envelopes = sender
            .sent
            .lock()
            .expect("capture lock")
            .drain(..)
            .map(|(_, pdata)| {
                let (_, payload) = pdata.into_parts();
                let Ok(records) = payload.into_pdata_arrow() else {
                    panic!("expected pluggable Arrow records");
                };
                crate::decode_record_set(*records)
                    .expect("decode")
                    .pop()
                    .expect("one batch")
                    .envelope
            })
            .collect::<Vec<_>>();
        assert!(envelopes.iter().all(|envelope| envelope.ingested_at_ms.is_some()));
        assert!(envelopes.iter().all(|envelope| envelope.publication_id.is_some()));
        assert_ne!(envelopes[0].publication_id, envelopes[1].publication_id);
        {
            let mut completion = lifecycle.complete(summary());
            assert!((&mut completion).now_or_never().is_none());
            pending.resolve(ids[0], true);
            assert!((&mut completion).now_or_never().is_none());
            pending.resolve(ids[1], true);
            let completion = tokio::time::timeout(Duration::from_secs(1), completion)
                .await
                .expect("bounded completion")
                .expect("durable admission");
            assert_eq!(completion, StreamCompletion::durable_admission());
        }
        drop(lifecycle);
        assert_eq!(semaphore.available_permits(), 1);

        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(pressure.rich.buffered_batches.current().get(), 2);
        assert_eq!(pressure.rich.dfe_pressure_bps.get(), 0);
        assert_eq!(pressure.rich.quiver_pressure_bps.get(), 2_000);
        assert_eq!(pressure.rich.quiver_state, SubsystemState::Ready);
        assert_eq!(pressure.rich.tables[0].buffered_batches.get(), 2);
        let encoded = serde_json::to_value(&pressure).expect("pressure JSON");
        assert_eq!(encoded["dfe_channel_occupancy"], 0);
        assert_eq!(
            encoded["dfe_channel_occupancy_source"],
            "ack_tracked_until_durable_admission"
        );
        assert_eq!(encoded["native_quiver_buffered_batches"], 2);
        assert!(
            metrics
                .prometheus()
                .contains("arrowcol_dataflow_durable_admitted_batches_total 2\n")
        );
    }

    /// Scenario: The durable buffer acknowledges one batch of a stream and rejects the other.
    /// Guarantees: Completion fails with a retryable UNAVAILABLE error, later pushes fail fast without
    /// reaching DFE, and only the acknowledged batch enters the durable backlog.
    #[tokio::test]
    async fn durable_nack_fails_stream_retryably() {
        let metrics = durable_metrics(true);
        let sender = capture_sender();
        let (mut lifecycle, pending, semaphore) = durable_lifecycle(
            &metrics,
            Arc::clone(&sender) as Arc<dyn PdataSender>,
            Some(Duration::from_secs(5)),
        )
        .await;
        lifecycle.push_batch(batch()).await.expect("first batch");
        lifecycle.push_batch(batch()).await.expect("second batch");
        let ids = sent_ids(&sender);
        pending.resolve(ids[0], true);
        pending.resolve(ids[1], false);

        let error = lifecycle.complete(summary()).await.expect_err("rejected batch");
        assert_eq!(error.code(), ErrorCode::CapacityExhausted);
        assert_eq!(error.grpc_code(), tonic::Code::Unavailable);
        assert!(error.code().is_retryable());
        assert!(error.public_message().contains("durable buffer rejected"));
        let error = lifecycle.push_batch(batch()).await.expect_err("fail fast");
        assert_eq!(error.code(), ErrorCode::CapacityExhausted);
        assert_eq!(sent_ids(&sender).len(), 2);

        Box::new(lifecycle).abort(StreamAbortReason::AdmissionFailure).await;
        assert_eq!(semaphore.available_permits(), 1);
        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(pressure.rich.active_streams.current().get(), 0);
        assert_eq!(pressure.rich.buffered_batches.current().get(), 1);
        assert!(
            metrics
                .prometheus()
                .contains("arrowcol_dataflow_durable_admission_failures_total 1\n")
        );
    }

    /// Scenario: The durable buffer never acknowledges a pushed batch before the admission timeout.
    /// Guarantees: Completion fails with a retryable UNAVAILABLE timeout, the batch stays in-flight DFE
    /// work until feedback arrives, and a late ACK still moves it into the durable backlog.
    #[tokio::test]
    async fn durable_timeout_fails_stream_retryably() {
        let metrics = durable_metrics(true);
        let sender = capture_sender();
        let (mut lifecycle, pending, _semaphore) = durable_lifecycle(
            &metrics,
            Arc::clone(&sender) as Arc<dyn PdataSender>,
            Some(Duration::from_millis(100)),
        )
        .await;
        lifecycle.push_batch(batch()).await.expect("batch");
        let error = tokio::time::timeout(Duration::from_secs(2), lifecycle.complete(summary()))
            .await
            .expect("bounded by the admission timeout")
            .expect_err("timeout");
        assert_eq!(error.code(), ErrorCode::BackpressureTimeout);
        assert_eq!(error.grpc_code(), tonic::Code::Unavailable);
        assert!(error.code().is_retryable());
        Box::new(lifecycle).abort(StreamAbortReason::AdmissionFailure).await;
        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(pressure.rich.dfe_pressure_bps.get(), 1_000);
        assert_eq!(pressure.rich.quiver_pressure_bps.get(), 0);

        pending.resolve(sent_ids(&sender)[0], true);
        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(pressure.rich.dfe_pressure_bps.get(), 0);
        assert_eq!(pressure.rich.buffered_batches.current().get(), 1);
        assert_eq!(pressure.rich.quiver_pressure_bps.get(), 1_000);
    }

    /// Scenario: Native Quiver is disabled and DFE feedback is still outstanding when a stream ends.
    /// Guarantees: Completion returns `best_effort_admission` immediately, exactly as before durable
    /// admission existed, and a later ACK never creates a durable backlog.
    #[tokio::test]
    async fn best_effort_completion_is_unchanged() {
        let metrics = durable_metrics(false);
        let sender = capture_sender();
        let (mut lifecycle, pending, semaphore) =
            durable_lifecycle(&metrics, Arc::clone(&sender) as Arc<dyn PdataSender>, None).await;
        lifecycle.push_batch(batch()).await.expect("batch");
        let completion = lifecycle
            .complete(summary())
            .now_or_never()
            .expect("immediate completion")
            .expect("best effort");
        assert_eq!(completion, StreamCompletion::best_effort());
        drop(lifecycle);
        assert_eq!(semaphore.available_permits(), 1);
        assert_eq!(
            metrics
                .pressure()
                .expect("pressure")
                .rich
                .buffered_batches
                .current()
                .get(),
            1
        );

        pending.resolve(sent_ids(&sender)[0], true);
        let pressure = metrics.pressure().expect("pressure");
        assert_eq!(pressure.rich.buffered_batches.current().get(), 0);
        assert_eq!(pressure.rich.quiver_state, SubsystemState::Disabled);
        assert!(
            metrics
                .prometheus()
                .contains("arrowcol_dataflow_durable_backlog_batches 0\n")
        );
    }

    /// Scenario: Native Quiver is disabled, the stream already completed as `best_effort_admission`, and DFE later
    /// NACKs the batch, as the exporter does for a lease-fence refusal.
    /// Guarantees: The NACK is counted once as a downstream NACK and refused batch and releases the pending entry, and
    /// nothing re-sends, rebinds or defers the batch, so a refused best-effort batch is not recovered by the receiver.
    #[tokio::test]
    async fn best_effort_nack_after_completion_is_counted_and_never_replayed() {
        let metrics = durable_metrics(false);
        let sender = capture_sender();
        let (mut lifecycle, pending, _semaphore) =
            durable_lifecycle(&metrics, Arc::clone(&sender) as Arc<dyn PdataSender>, None).await;
        lifecycle.push_batch(batch()).await.expect("batch");
        let completion = lifecycle
            .complete(summary())
            .now_or_never()
            .expect("immediate completion")
            .expect("best effort");
        assert_eq!(completion, StreamCompletion::best_effort());
        drop(lifecycle);
        let ids = sent_ids(&sender);
        assert_eq!(ids.len(), 1);

        pending.resolve(ids[0], false);

        assert!(pending.pending_ids().is_empty());
        assert_eq!(sent_ids(&sender), ids, "the batch is not sent again");
        assert_eq!(
            metrics
                .pressure()
                .expect("pressure")
                .rich
                .buffered_batches
                .current()
                .get(),
            0
        );
        let prometheus = metrics.prometheus();
        for line in [
            "arrowcol_downstream_nacks_total 1\n",
            "arrowcol_downstream_acks_total 0\n",
            "arrowcol_dataflow_durable_backlog_batches 0\n",
            "arrowcol_dataflow_replayed_batches_total 0\n",
            "arrowcol_dataflow_rebound_batches_total 0\n",
            "arrowcol_dataflow_replay_deferred_total 0\n",
        ] {
            assert!(prometheus.contains(line), "{line}");
        }
    }

    /// Scenario: Durable-admission streams are aborted while one batch awaits durable-buffer feedback
    /// and another send is still backpressured.
    /// Guarantees: The cancelled send releases its pending entry immediately, the late ACK releases the
    /// other, and neither leaves a per-stream waiter or pending entry behind.
    #[tokio::test]
    async fn aborted_durable_streams_release_waiters() {
        let metrics = durable_metrics(true);
        let sender = capture_sender();
        let (mut lifecycle, pending, semaphore) = durable_lifecycle(
            &metrics,
            Arc::clone(&sender) as Arc<dyn PdataSender>,
            Some(Duration::from_secs(5)),
        )
        .await;
        lifecycle.push_batch(batch()).await.expect("batch");
        let stream = Arc::clone(&lifecycle.durable.as_ref().expect("durable").stream);
        assert_eq!(Arc::strong_count(&stream), 3);
        Box::new(lifecycle).abort(StreamAbortReason::ClientCancelled).await;
        assert_eq!(semaphore.available_permits(), 1);
        assert_eq!(Arc::strong_count(&stream), 2);
        pending.resolve(sent_ids(&sender)[0], true);
        assert_eq!(Arc::strong_count(&stream), 1);
        assert!(pending.pending_ids().is_empty());

        let gate = Arc::new(Semaphore::new(0));
        let (mut blocked, pending, _semaphore) = durable_lifecycle(
            &metrics,
            Arc::new(CaptureSender {
                sent: Mutex::new(Vec::new()),
                gate: Some(gate),
            }),
            Some(Duration::from_secs(5)),
        )
        .await;
        let stream = Arc::clone(&blocked.durable.as_ref().expect("durable").stream);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), blocked.push_batch(batch()))
                .await
                .is_err()
        );
        assert!(pending.pending_ids().is_empty());
        assert_eq!(stream.progress().rejected, 1);
        Box::new(blocked).abort(StreamAbortReason::ClientCancelled).await;
        assert_eq!(Arc::strong_count(&stream), 1);
    }

    struct AckingSender {
        sent: Mutex<Vec<ArrowcolBatchEnvelope>>,
        acks: tokio::sync::mpsc::UnboundedSender<u64>,
    }

    #[async_trait]
    impl PdataSender for AckingSender {
        async fn send(&self, correlation_id: u64, pdata: OtapPdata) -> Result<(), PdataSendError> {
            let (_, payload) = pdata.into_parts();
            let Ok(records) = payload.into_pdata_arrow() else {
                return Err(PdataSendError::Unavailable);
            };
            let decoded = crate::decode_record_set(*records).map_err(|_| PdataSendError::Unavailable)?;
            self.sent
                .lock()
                .expect("capture lock")
                .extend(decoded.into_iter().map(|batch| batch.envelope));
            self.acks.send(correlation_id).map_err(|_| PdataSendError::Closed)
        }
    }

    /// Scenario: Flight ingests an exact schema with durable admission enabled while a fake durable
    /// buffer acknowledges each batch asynchronously through DFE feedback.
    /// Guarantees: The final PutResult is labeled `durable_admission` without a receipt, and every
    /// emitted envelope carries the receiver's instance key.
    #[tokio::test]
    async fn exact_flight_ingest_returns_durable_admission() -> Result<()> {
        let catalog = Arc::new(MemoryCatalogStore::new());
        let control = CatalogControlPlane::new(DdlParser::default(), Arc::clone(&catalog) as Arc<dyn CatalogStore>);
        let ddl = control
            .execute_ddl(arrowcol_catalog::FlightSqlDdlRequest::new(
                "CREATE TABLE demo.generated.events (id BIGINT NOT NULL) USING DELTA",
            ))
            .await?;
        let current = catalog
            .current_schema(ddl.identity())
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing schema"))?;
        let schema = Arc::new(current.arrow_schema()?);
        let batches = (0..3_i64)
            .map(|value| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![value])) as ArrayRef],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let routing = Arc::new(MemoryRoutingStore::default());
        let instance_id = CollectorInstanceId::new();
        routing_lease(&routing, instance_id, ddl.identity()).await?;
        let (acks, mut feedback) = tokio::sync::mpsc::unbounded_channel();
        let sender = Arc::new(AckingSender {
            sent: Mutex::new(Vec::new()),
            acks,
        });
        let metrics = Arc::new(RuntimeMetrics::new(instance_id));
        metrics.configure_receiver(2, u64::MAX / 4, 1_000_000, 10_000, 16, 2);
        metrics.set_catalog_ready(true);
        metrics.set_registered(true);
        metrics
            .configure_admission("dfe-flight-test", true)
            .map_err(anyhow::Error::msg)?;
        let admission = Arc::new(
            DfeAdmission::new(
                Arc::clone(&sender) as Arc<dyn PdataSender>,
                Arc::new(StoreLeaseResolver::new(
                    Arc::clone(&routing) as Arc<dyn RoutingStore>,
                    instance_id,
                )),
                instance_id,
                "dfe-flight-test",
                2,
                Arc::clone(&metrics),
            )
            .with_durable_admission(Duration::from_secs(5)),
        );
        let durable_buffer = {
            let admission = Arc::clone(&admission);
            tokio::spawn(async move {
                while let Some(correlation_id) = feedback.recv().await {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    admission.resolve_feedback(correlation_id, true);
                }
            })
        };
        let service = ArrowColFlightService::new(
            ImplementationPool::Dataflow,
            catalog as Arc<dyn CatalogStore>,
            Arc::new(allow_all_authenticator().map_err(anyhow::Error::msg)?),
            Arc::clone(&admission) as Arc<dyn BatchAdmission>,
            arrowcol_flight::RuntimeLimits::default(),
        )?;
        let results = service
            .handle_do_put(flight_request(ddl.identity(), current.version(), schema, batches).await?)
            .await?
            .into_inner()
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(results.len(), 1);
        let completion = PutResultMetadata::from_put_result(&results[0])?;
        assert_eq!(
            completion.delivery_guarantee(),
            Some(DeliveryGuarantee::DurableAdmission)
        );
        let sent = sender.sent.lock().expect("capture lock").clone();
        assert_eq!(sent.len(), 3);
        assert!(sent.iter().all(|envelope| envelope.instance_key == "dfe-flight-test"));
        assert!(sent.iter().all(|envelope| envelope.holder_instance_id == instance_id));
        let pressure = metrics.pressure().map_err(anyhow::Error::msg)?;
        assert_eq!(pressure.rich.buffered_batches.current().get(), 3);
        assert_eq!(pressure.rich.quiver_state, SubsystemState::Ready);
        drop(service);
        durable_buffer.abort();
        Ok(())
    }
}
