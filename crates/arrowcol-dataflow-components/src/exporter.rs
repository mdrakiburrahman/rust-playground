use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use arrow_deltalake::commit::{BatchedTable, CommitReceiptError};
use arrow_deltalake::delta::PublicationFenceErrorKind;
use arrow_deltalake::sizing::{AdaptiveFileSizeConfig, AdaptiveFileSizeEstimator, FlushTrigger};
use async_trait::async_trait;
use futures::future::{FutureExt, LocalBoxFuture};
use futures::stream::{FuturesUnordered, StreamExt};
use linkme::distributed_slice;
use otel_arrow_dfe_config::node::NodeUserConfig;
use otel_arrow_dfe_engine::config::ExporterConfig;
use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_engine::control::{AckMsg, NackCause, NackMsg, NodeControlMsg};
use otel_arrow_dfe_engine::error::{Error, ExporterErrorKind};
use otel_arrow_dfe_engine::exporter::ExporterWrapper;
use otel_arrow_dfe_engine::local::exporter;
use otel_arrow_dfe_engine::message::{ExporterInbox, Message};
use otel_arrow_dfe_engine::node::NodeId;
use otel_arrow_dfe_engine::terminal_state::TerminalState;
use otel_arrow_dfe_engine::{ConsumerEffectHandlerExtension, ExporterFactory};
use otel_arrow_dfe_otap::OTAP_EXPORTER_FACTORIES;
use otel_arrow_dfe_otap::pdata::OtapPdata;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::Instant;

use crate::DeltaExporterConfig;
use crate::config::{BatchCapacity, FileBatchConfig, config_error, parse_config, table_path};
use crate::envelope::{ArrowcolBatchEnvelope, DecodedArrowBatch, EnvelopeError, decode_record_set};
use crate::metrics::{
    CapacityResource, CapacityScope, ExporterGroupGuard, ExporterGroupState, ExporterOccupancy, FlushReason,
    PipelineStage, RuntimeMetrics, StageMetrics, global_metrics,
};
use crate::routing::{
    AuthorityClient, ExportingProcess, LEASE_VIEW_TTL, LeaseBinder, LeaseBinding, LeaseEvidence,
    RoutingPublicationFence,
};

/// DFE URN for arbitrary Arrow Delta output.
pub const ARROW_DELTALAKE_EXPORTER_URN: &str = "urn:otel:exporter:arrow_deltalake";

type BackendRegistry = Mutex<HashMap<PathBuf, Weak<DeltaBackend>>>;
static BACKENDS: LazyLock<BackendRegistry> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Generic Delta exporter runtime.
pub struct GenericDeltaExporter {
    backend: Arc<DeltaBackend>,
}

impl GenericDeltaExporter {
    fn shared(config: DeltaExporterConfig, metrics: Arc<RuntimeMetrics>) -> Result<Self, String> {
        let generation = arrowcol_buffer::CloudGeneration::capture(&config.base_path.to_string_lossy())
            .map_err(|error| error.to_string())?;
        if generation.is_some()
            && generation.as_ref().map(arrowcol_buffer::CloudGeneration::generation)
                != crate::config::process_cloud_generation()
        {
            return Err("cloud exporter requires matching process admission generation".to_owned());
        }
        let mut registry = BACKENDS
            .lock()
            .map_err(|_| "Delta backend registry lock poisoned".to_owned())?;
        if let Some(existing) = registry.get(&config.base_path).and_then(Weak::upgrade) {
            if existing.configuration.as_ref() != Some(&config) {
                return Err("conflicting Delta exporter configuration for the same root".to_owned());
            }
            return Ok(Self { backend: existing });
        }
        let store = config.routing.build()?;
        let options = config.commit.build()?;
        metrics.configure_exporter(options.max_pending_files);
        let backlog_capacity = metrics
            .register_publication_backlog_capacity(config.batching.global_capacity.batches)
            .map_err(|error| format!("configure durable publication backlog: {error}"))?;
        let authority =
            AuthorityClient::start(Arc::clone(&store), config.authority_timeout, options.max_pending_files)?;
        let backend = Arc::new(DeltaBackend {
            configuration: Some(config.clone()),
            base_path: config.base_path.clone(),
            options,
            batching: config.batching.clone(),
            capacity: Capacity::new(
                config.batching.global_capacity,
                CapacityScope::Global,
                Arc::clone(&metrics.exporter_occupancy),
            )?,
            flush_slots: Arc::new(Semaphore::new(config.batching.max_concurrent_flushes)),
            pending_commit_budget: PendingCommitBudget::new(config.batching.max_pending_commit_bytes),
            draining: std::sync::atomic::AtomicBool::new(false),
            backlog_capacity,
            authority,
            leases: LeaseBinder::new(store, LEASE_VIEW_TTL),
            metrics,
            tables: tokio::sync::Mutex::new(HashMap::new()),
            untracked_publication_log: std::sync::Mutex::new(LogThrottle::default()),
            #[cfg(test)]
            submission_probe: std::sync::Mutex::new(None),
        });
        registry.insert(config.base_path, Arc::downgrade(&backend));
        Ok(Self { backend })
    }

    #[cfg(test)]
    fn with_store(
        base_path: PathBuf,
        store: Arc<dyn arrowcol_routing::RoutingStore>,
        options: arrow_deltalake::commit::CommitOptions,
        metrics: Arc<RuntimeMetrics>,
    ) -> Result<Self, String> {
        Self::with_batching(
            base_path,
            store,
            options,
            FileBatchConfig {
                max_batches_per_flush: 1,
                ..Default::default()
            },
            metrics,
        )
    }

    #[cfg(test)]
    fn with_batching(
        base_path: PathBuf,
        store: Arc<dyn arrowcol_routing::RoutingStore>,
        options: arrow_deltalake::commit::CommitOptions,
        batching: FileBatchConfig,
        metrics: Arc<RuntimeMetrics>,
    ) -> Result<Self, String> {
        batching.validate()?;
        metrics.configure_exporter(options.max_pending_files);
        let backlog_capacity = metrics
            .register_publication_backlog_capacity(batching.global_capacity.batches)
            .map_err(|error| format!("configure durable publication backlog: {error}"))?;
        Ok(Self {
            backend: Arc::new(DeltaBackend {
                configuration: None,
                base_path,
                authority: AuthorityClient::start(
                    Arc::clone(&store),
                    std::time::Duration::from_secs(2),
                    options.max_pending_files,
                )?,
                leases: LeaseBinder::new(store, LEASE_VIEW_TTL),
                options,
                capacity: Capacity::new(
                    batching.global_capacity,
                    CapacityScope::Global,
                    Arc::clone(&metrics.exporter_occupancy),
                )?,
                flush_slots: Arc::new(Semaphore::new(batching.max_concurrent_flushes)),
                pending_commit_budget: PendingCommitBudget::new(batching.max_pending_commit_bytes),
                batching,
                backlog_capacity,
                draining: std::sync::atomic::AtomicBool::new(false),
                metrics,
                tables: tokio::sync::Mutex::new(HashMap::new()),
                untracked_publication_log: std::sync::Mutex::new(LogThrottle::default()),
                submission_probe: std::sync::Mutex::new(None),
            }),
        })
    }

    #[cfg(test)]
    async fn export(&self, pdata: OtapPdata) -> Result<(), ExportFailure> {
        self.stage(pdata).await?.wait().await
    }

    /// Decodes, binds, and stages one pdata batch.
    ///
    /// Batches admitted by this process under native Quiver carry a backlog
    /// release that settles with the final outcome: publication or a permanent
    /// failure removes the batch from the durable backlog, while a transient
    /// failure keeps it there because the durable buffer retries it.
    async fn stage(&self, pdata: OtapPdata) -> Result<PendingDelta, ExportFailure> {
        let (context, payload) = pdata.into_parts();
        let compact_feedback = self.backend.batching.max_pending_commit_bytes != 0 && !context.may_return_payload();
        drop(context);
        let records = match payload.into_pdata_arrow() {
            Ok(records) => *records,
            Err(_) => {
                return Err(ExportFailure::Permanent(
                    "generic Delta exporter accepts only Arrowcol pluggable Arrow pdata".to_owned(),
                ));
            }
        };
        let mut decoded = decode_record_set(records).map_err(ExportFailure::Envelope)?;
        if decoded.len() != 1 {
            return Err(ExportFailure::Permanent(
                "Arrowcol Flight pdata must contain exactly one root table".to_owned(),
            ));
        }
        let table = decoded
            .pop()
            .ok_or_else(|| ExportFailure::Permanent("Arrowcol Flight pdata contains no root table".to_owned()))?;
        if table.envelope.publication_id.is_none() || table.envelope.ingested_at_ms.is_none() {
            return Err(ExportFailure::Transient(
                "legacy durable Arrowcol batch has no stable publication identity or ingestion stamp; \
                 retained for operator reconciliation, not relabeled or acknowledged"
                    .to_owned(),
            ));
        }
        if let Some(publication_id) = table.envelope.publication_id {
            crate::shutdown::PROCESS_ROUTING_SHUTDOWN
                .publication_staged(publication_id)
                .map_err(|error| ExportFailure::Transient(error.to_string()))?;
        }
        let rows = u64::try_from(table.batch.num_rows()).unwrap_or(u64::MAX);
        let bytes = arrow_deltalake::record_batch_logical_bytes(&table.batch)
            .map_err(|error| ExportFailure::Permanent(error.to_string()));
        let release = self
            .backend
            .backlog_release(&table.envelope, rows, bytes.as_ref().copied().unwrap_or(0));
        let staged = match bytes {
            Ok(bytes) => self.backend.bind_and_stage(table, rows, bytes, compact_feedback).await,
            Err(error) => Err(error),
        };
        match staged {
            Ok(mut publication) => {
                publication.release = release;
                Ok(publication)
            }
            Err(error) => {
                if let Some(release) = release {
                    release.settle(Err(&error));
                }
                Err(error)
            }
        }
    }
}

struct DeltaBackend {
    configuration: Option<DeltaExporterConfig>,
    base_path: PathBuf,
    options: arrow_deltalake::commit::CommitOptions,
    batching: FileBatchConfig,
    capacity: Capacity,
    flush_slots: Arc<Semaphore>,
    pending_commit_budget: PendingCommitBudget,
    draining: std::sync::atomic::AtomicBool,
    authority: AuthorityClient,
    leases: LeaseBinder,
    backlog_capacity: Arc<crate::metrics::PublicationBacklogCapacityGuard>,
    metrics: Arc<RuntimeMetrics>,
    tables: tokio::sync::Mutex<HashMap<arrowcol_protocol::TableIdentity, Arc<TableOwner>>>,
    untracked_publication_log: std::sync::Mutex<LogThrottle>,
    #[cfg(test)]
    submission_probe: std::sync::Mutex<Option<oneshot::Sender<()>>>,
}

/// Minimum spacing between reports that accepted publications are no longer tracked in the backlog.
const UNTRACKED_PUBLICATION_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Folds repeated reports of one persistent condition into a first report and periodic summaries.
#[derive(Default)]
struct LogThrottle {
    last_reported: Option<Instant>,
    suppressed: u64,
}

impl LogThrottle {
    /// Returns the number of reports folded into this one when it is due, or `None` when it stays suppressed.
    fn admit(&mut self, now: Instant, interval: std::time::Duration) -> Option<u64> {
        let due = self
            .last_reported
            .is_none_or(|last| now.saturating_duration_since(last) >= interval);
        if !due {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.last_reported = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

impl Drop for DeltaBackend {
    fn drop(&mut self) {
        for owner in self.tables.get_mut().values() {
            owner.drain.send_replace(true);
        }
    }
}

impl DeltaBackend {
    /// Backlog accounting latches unavailable for the process lifetime, so every later accepted publication fails
    /// to start tracking. The first report is immediate; the rest are summarised once per interval.
    fn report_untracked_publication(
        &self,
        publication_id: arrowcol_protocol::PublicationId,
        rows: u64,
        bytes: u64,
        error: &str,
        now: Instant,
    ) {
        let suppressed = self
            .untracked_publication_log
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .admit(now, UNTRACKED_PUBLICATION_LOG_INTERVAL);
        if let Some(suppressed_failures) = suppressed {
            tracing::error!(
                publication_id = %publication_id,
                rows,
                logical_bytes = bytes,
                error = %error,
                suppressed_failures,
                "could not track accepted publication in durable backlog"
            );
        }
    }

    async fn owner(&self, decoded: &DecodedArrowBatch) -> Result<Arc<TableOwner>, ExportFailure> {
        let mut tables = self.tables.lock().await;
        if self.draining.load(std::sync::atomic::Ordering::Acquire) {
            return Err(ExportFailure::Transient("Delta exporter is draining".to_owned()));
        }
        if let Some(owner) = tables.get(&decoded.envelope.table) {
            if !owner.retired.load(std::sync::atomic::Ordering::Acquire) {
                return Ok(Arc::clone(owner));
            }
            // A failed commit poisons the shared commit worker. Its retired owner already released
            // the worker, so reopening below waits for that worker to stop and starts a fresh one.
            tables.remove(&decoded.envelope.table);
        }
        let evidence = LeaseEvidence::from_envelope(&decoded.envelope);
        let fence = Arc::new(RoutingPublicationFence::new(evidence.clone(), self.authority.clone()));
        let publication_fence: Arc<dyn arrow_deltalake::delta::PublicationFence> =
            Arc::clone(&fence) as Arc<dyn arrow_deltalake::delta::PublicationFence>;
        let root = table_path(&self.base_path, &decoded.envelope.table);
        let table = BatchedTable::open_uri_with_fence(&root.to_string_lossy(), self.options.clone(), publication_fence)
            .await
            .map_err(|error| ExportFailure::Transient(format!("{error:#}")))?;
        let (sender, receiver) = mpsc::channel(self.batching.per_table_capacity.batches as usize);
        let (drain, drain_rx) = watch::channel(false);
        let estimator = AdaptiveFileSizeEstimator::new(self.batching.adaptive_file.build())
            .map_err(|error| ExportFailure::Permanent(error.to_string()))?;
        let retired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let owner = Arc::new(TableOwner {
            sender,
            drain,
            capacity: Capacity::new(
                self.batching.per_table_capacity,
                CapacityScope::Table,
                Arc::clone(&self.metrics.exporter_occupancy),
            )
            .map_err(ExportFailure::Permanent)?,
            fence,
            state: Mutex::new(OwnerState { evidence, pending: 0 }),
            retired: Arc::clone(&retired),
        });
        arrow_deltalake::delta::spawn_shared_io(run_batch_worker(
            table,
            receiver,
            drain_rx,
            self.batching.clone(),
            estimator,
            Arc::clone(&self.flush_slots),
            self.pending_commit_budget.clone(),
            Arc::clone(&self.metrics),
            decoded.envelope.table.clone(),
            retired,
            self.options.max_pending_files,
        ))
        .map_err(|error| ExportFailure::Transient(format!("Delta owner runtime failed: {error:#}")))?;
        crate::shutdown::PROCESS_ROUTING_SHUTDOWN
            .track_worker(root, Arc::clone(&owner.retired))
            .map_err(|error| ExportFailure::Transient(error.to_string()))?;
        tables.insert(decoded.envelope.table.clone(), Arc::clone(&owner));
        Ok(owner)
    }

    /// Returns the durable-backlog release for a batch this process admitted under native Quiver.
    ///
    /// Batches replayed from a predecessor process lifetime never entered this
    /// process's backlog, so they are counted only by the replay metrics.
    fn backlog_release(&self, envelope: &ArrowcolBatchEnvelope, rows: u64, bytes: u64) -> Option<BacklogRelease> {
        BacklogRelease::for_admitted(&self.metrics, envelope, rows, bytes)
    }

    /// Binds the envelope to the authoritative lease held by this process, then stages it.
    ///
    /// A batch whose lease cannot be bound fails transiently, never
    /// permanently, so the durable buffer retains and retries it.
    async fn bind_and_stage(
        &self,
        mut decoded: DecodedArrowBatch,
        rows: u64,
        bytes: u64,
        compact_feedback: bool,
    ) -> Result<PendingDelta, ExportFailure> {
        if self.draining.load(std::sync::atomic::Ordering::Acquire) {
            return Err(ExportFailure::Transient("Delta exporter is draining".to_owned()));
        }
        let process = ExportingProcess {
            instance_id: self.metrics.instance_id(),
            instance_key: self.metrics.instance_key(),
        };
        if let Some(generation) = arrowcol_buffer::CloudGeneration::process() {
            let (_, persisted) = decoded.envelope.instance_key.rsplit_once("|cloud=").ok_or_else(|| {
                ExportFailure::Transient(
                    "cloud durable batch has no persisted generation; reconciliation required".to_owned(),
                )
            })?;
            generation
                .require_persisted_generation(persisted)
                .await
                .map_err(|error| ExportFailure::Transient(error.to_string()))?;
        }
        if decoded.envelope.holder_instance_id != process.instance_id {
            self.metrics.replayed_batch();
        }
        let binding = self
            .leases
            .bind(&decoded.envelope, process)
            .await
            .map_err(ExportFailure::Transient)?;
        match binding {
            LeaseBinding::Current => {}
            LeaseBinding::Rebind { .. } => {
                binding.apply(&mut decoded.envelope);
                self.metrics.rebound_batch();
            }
            LeaseBinding::Defer(reason) => {
                self.metrics.replay_deferred();
                return Err(ExportFailure::Transient(reason.to_owned()));
            }
        }
        self.stage_table(decoded, rows, bytes, compact_feedback).await
    }

    async fn stage_table(
        &self,
        decoded: DecodedArrowBatch,
        rows: u64,
        bytes: u64,
        compact_feedback: bool,
    ) -> Result<PendingDelta, ExportFailure> {
        if self.draining.load(std::sync::atomic::Ordering::Acquire) {
            return Err(ExportFailure::Transient("Delta exporter is draining".to_owned()));
        }
        let owner = self.owner(&decoded).await?;
        let evidence = LeaseEvidence::from_envelope(&decoded.envelope);
        let pending_owner = owner.begin(evidence)?;
        let publication_id = decoded
            .envelope
            .publication_id
            .ok_or_else(|| ExportFailure::Transient("publication identity missing".to_owned()))?;
        let ingested_at_ms = decoded
            .envelope
            .ingested_at_ms
            .ok_or_else(|| ExportFailure::Transient("ingestion timestamp missing".to_owned()))?;
        self.metrics.observe_schema_versions(
            &decoded.envelope.table,
            decoded.envelope.source_schema_version,
            decoded.envelope.target_schema_version,
        );
        let capacity = Box::new([
            self.capacity.acquire(rows, bytes).await?,
            owner.capacity.acquire(rows, bytes).await?,
        ]);
        let queue_permit = owner
            .sender
            .try_reserve()
            .map_err(|error| ExportFailure::Transient(format!("Delta file queue admission failed: {error}")))?;
        let accepted = Instant::now();
        let backlog_token =
            match self
                .metrics
                .publication_backlog_start(publication_id, rows, bytes, accepted.into_std())
            {
                Ok(token) => Some(token),
                Err(error) => {
                    self.metrics.publication_backlog_mark_unknown();
                    self.report_untracked_publication(publication_id, rows, bytes, &error, accepted);
                    None
                }
            };
        let (reply, receipt) = oneshot::channel();
        queue_permit.send(WorkerCommand::Batch(QueuedBatch {
            compact_feedback,
            ingested_at_ms,
            batch: decoded.batch,
            target_schema_version: decoded.envelope.target_schema_version.get(),
            rows,
            bytes,
            accepted,
            completion: BatchCompletion {
                capacity,
                publication_id,
                backlog_token,
                metrics: Arc::clone(&self.metrics),
                reply: Some(reply),
                #[cfg(test)]
                submitted: self
                    .submission_probe
                    .lock()
                    .map_err(|error| ExportFailure::Transient(format!("submission probe lock poisoned: {error}")))?
                    .take(),
                _pending_owner: pending_owner,
                _backlog_capacity: Arc::clone(&self.backlog_capacity),
            },
        }));
        Ok(PendingDelta {
            receipt,
            release: None,
            feedback_identity: compact_feedback.then_some(publication_id),
        })
    }

    async fn flush_pending(&self) -> Result<(), ExportFailure> {
        let owners = self.tables.lock().await.values().cloned().collect::<Vec<_>>();
        for owner in owners {
            let (reply, completion) = oneshot::channel();
            let flushed = match owner.sender.send(WorkerCommand::Flush(reply)).await {
                Ok(()) => completion
                    .await
                    .map_err(|error| format!("Delta flush worker disappeared: {error}")),
                Err(error) => Err(format!("Delta flush request failed: {error}")),
            };
            // A retired owner already failed every batch it held, so it has nothing left to flush.
            if let Err(message) = flushed
                && !owner.retired.load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(ExportFailure::Transient(message));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    async fn start_draining(&self) {
        self.draining.store(true, std::sync::atomic::Ordering::Release);
        let tables = self.tables.lock().await;
        for owner in tables.values() {
            owner.drain.send_replace(true);
        }
    }
}

struct PendingDelta {
    feedback_identity: Option<arrowcol_protocol::PublicationId>,
    receipt: oneshot::Receiver<Result<(), ExportFailure>>,
    release: Option<BacklogRelease>,
}

impl PendingDelta {
    fn compact_feedback(&self, pdata: &mut OtapPdata) -> Option<arrowcol_protocol::PublicationId> {
        if self.feedback_identity.is_some() {
            drop(pdata.take_payload());
        }
        self.feedback_identity
    }

    async fn wait(self) -> Result<(), ExportFailure> {
        let Self { receipt, release, .. } = self;
        let result = receipt.await.unwrap_or_else(|error| {
            Err(ExportFailure::Transient(format!(
                "Delta file publication worker disappeared: {error}"
            )))
        });
        if let Some(release) = release {
            release.settle(result.as_ref().map(|_| ()));
        }
        result
    }
}

/// Durable-backlog accounting for one batch admitted by this process.
///
/// Every exporter that consumes durable-buffer output must settle each admitted batch once its outcome is final;
/// otherwise the backlog only grows, eventually exceeds `registration.buffered_*_limit`, and standalone lease
/// claims fail because the collector reports that it is not accepting deliveries.
pub(crate) struct BacklogRelease {
    metrics: Arc<RuntimeMetrics>,
    table: arrowcol_protocol::TableIdentity,
    rows: u64,
    bytes: u64,
}

impl BacklogRelease {
    /// Returns the release for a batch this process admitted under native Quiver.
    ///
    /// Batches replayed from a predecessor process lifetime never entered this
    /// process's backlog, so they are counted only by the replay metrics.
    pub(crate) fn for_admitted(
        metrics: &Arc<RuntimeMetrics>,
        envelope: &ArrowcolBatchEnvelope,
        rows: u64,
        bytes: u64,
    ) -> Option<Self> {
        (metrics.native_quiver_enabled() && envelope.holder_instance_id == metrics.instance_id()).then(|| Self {
            metrics: Arc::clone(metrics),
            table: envelope.table.clone(),
            rows,
            bytes,
        })
    }

    /// Releases the batch once its outcome is final: published, or refused
    /// permanently so the durable buffer drops it. Transient failures keep it
    /// in the backlog because the durable buffer retries the batch.
    pub(crate) fn settle(self, outcome: Result<(), &ExportFailure>) {
        if outcome.is_ok() || outcome.is_err_and(ExportFailure::permanent) {
            self.metrics
                .durable_backlog_released(&self.table, self.rows, self.bytes);
        }
    }
}

struct Capacity {
    limits: BatchCapacity,
    bytes: Arc<Semaphore>,
    rows: Arc<Semaphore>,
    batches: Arc<Semaphore>,
    scope: CapacityScope,
    occupancy: Arc<ExporterOccupancy>,
}

impl Capacity {
    fn new(limits: BatchCapacity, scope: CapacityScope, occupancy: Arc<ExporterOccupancy>) -> Result<Self, String> {
        if limits.bytes > arrowcol_tunables::MAX_QUEUE_CAPACITY_BYTES
            || [limits.rows, limits.batches]
                .into_iter()
                .any(|value| u64::from(value) > Semaphore::MAX_PERMITS as u64)
        {
            return Err("Arrow file buffering capacity exceeds the semaphore limit".to_owned());
        }
        let bytes = usize::try_from(limits.bytes).map_err(|error| error.to_string())?;
        Ok(Self {
            limits,
            bytes: Arc::new(Semaphore::new(bytes)),
            rows: Arc::new(Semaphore::new(limits.rows as usize)),
            batches: Arc::new(Semaphore::new(limits.batches as usize)),
            scope,
            occupancy,
        })
    }

    #[cfg(test)]
    fn new_test(limits: BatchCapacity) -> Result<Self, String> {
        Self::new(limits, CapacityScope::Global, Arc::new(ExporterOccupancy::default()))
    }

    async fn acquire(&self, rows: u64, bytes: u64) -> Result<CapacityReservation, ExportFailure> {
        let rows = u32::try_from(rows).map_err(|error| ExportFailure::Permanent(error.to_string()))?;
        let bytes = u32::try_from(bytes).map_err(|error| ExportFailure::Permanent(error.to_string()))?;
        if rows > self.limits.rows || u64::from(bytes) > self.limits.bytes {
            return Err(ExportFailure::Transient(
                "Arrow file buffering capacity exhausted: batch exceeds configured capacity".to_owned(),
            ));
        }
        let mut reservation = CapacityReservation {
            permits: [None, None, None],
            occupancy: Arc::clone(&self.occupancy),
            scope: self.scope,
            amounts: [0; 3],
        };
        for (index, (capacity, amount, resource)) in [
            (Arc::clone(&self.bytes), bytes, CapacityResource::Bytes),
            (Arc::clone(&self.rows), rows, CapacityResource::Rows),
            (Arc::clone(&self.batches), 1, CapacityResource::Batches),
        ]
        .into_iter()
        .enumerate()
        {
            let wait = self.occupancy.wait(self.scope, resource);
            let permit = capacity.acquire_many_owned(amount).await.map_err(|error| {
                ExportFailure::Transient(format!("Arrow file buffering capacity unavailable: {error}"))
            })?;
            drop(wait);
            reservation.permits[index] = Some(permit);
            reservation.amounts[index] = u64::from(amount);
            self.occupancy.reserve(self.scope, resource, u64::from(amount));
        }
        Ok(reservation)
    }
}

struct CapacityReservation {
    permits: [Option<OwnedSemaphorePermit>; 3],
    occupancy: Arc<ExporterOccupancy>,
    scope: CapacityScope,
    amounts: [u64; 3],
}

impl CapacityReservation {
    fn release(&mut self, keep_global_batch: bool) {
        for (index, resource) in [
            CapacityResource::Bytes,
            CapacityResource::Rows,
            CapacityResource::Batches,
        ]
        .into_iter()
        .enumerate()
        {
            if keep_global_batch && matches!(resource, CapacityResource::Batches) {
                continue;
            }
            if let Some(permit) = self.permits[index].take() {
                drop(permit);
                self.occupancy.release(self.scope, resource, self.amounts[index]);
            }
        }
    }
}

impl Drop for CapacityReservation {
    fn drop(&mut self) {
        self.release(false);
    }
}

#[derive(Clone)]
struct PendingCommitBudget(Option<Arc<AtomicU64>>);

impl PendingCommitBudget {
    fn new(limit: u64) -> Self {
        Self((limit != 0).then(|| Arc::new(AtomicU64::new(limit))))
    }

    fn try_reserve(&self, bytes: u64) -> Option<PendingCommitCharge> {
        let remaining = self.0.as_ref()?;
        let bytes = bytes.max(1);
        remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |available| {
                available.checked_sub(bytes)
            })
            .ok()?;
        Some(PendingCommitCharge {
            remaining: Arc::clone(remaining),
            bytes,
        })
    }

    fn final_handoff(
        &self,
        bytes: u64,
        group: &mut Vec<QueuedBatch>,
        completions: &mut Vec<BatchCompletion>,
        slot: &mut Option<(tokio::sync::SemaphorePermit<'_>, ExporterGroupGuard)>,
    ) -> Option<PendingCommitCharge> {
        let charge = if self.0.is_some() && group.iter().all(|batch| batch.compact_feedback) {
            self.try_reserve(bytes)
        } else {
            None
        };
        if charge.is_some() {
            completions.extend(group.drain(..).map(|batch| {
                let mut completion = batch.into_completion();
                // Outstanding backlog admissions are bounded by global batch permits until settlement.
                completion.capacity[0].release(true);
                completion.capacity[1].release(false);
                completion
            }));
            drop(slot.take());
        }
        #[cfg(test)]
        for completion in completions
            .iter_mut()
            .chain(group.iter_mut().map(|batch| &mut batch.completion))
        {
            if let Some(submitted) = completion.submitted.take() {
                let _ = submitted.send(());
            }
        }
        charge
    }
}

struct PendingCommitCharge {
    remaining: Arc<AtomicU64>,
    bytes: u64,
}

impl Drop for PendingCommitCharge {
    fn drop(&mut self) {
        self.remaining.fetch_add(self.bytes, Ordering::Relaxed);
    }
}

enum WorkerCommand {
    Batch(QueuedBatch),
    Flush(oneshot::Sender<()>),
}

struct QueuedBatch {
    compact_feedback: bool,
    ingested_at_ms: arrowcol_protocol::UnixMillis,
    batch: arrow_array::RecordBatch,
    target_schema_version: u64,
    rows: u64,
    bytes: u64,
    accepted: Instant,
    completion: BatchCompletion,
}

impl QueuedBatch {
    fn into_completion(self) -> BatchCompletion {
        self.completion
    }
}

struct BatchCompletion {
    capacity: Box<[CapacityReservation; 2]>,
    publication_id: arrowcol_protocol::PublicationId,
    backlog_token: Option<crate::metrics::PublicationBacklogToken>,
    metrics: Arc<RuntimeMetrics>,
    reply: Option<oneshot::Sender<Result<(), ExportFailure>>>,
    #[cfg(test)]
    submitted: Option<oneshot::Sender<()>>,
    _pending_owner: PendingOwner,
    _backlog_capacity: Arc<crate::metrics::PublicationBacklogCapacityGuard>,
}

impl BatchCompletion {
    /// Settles this batch's publication-backlog admission as durably committed.
    fn commit_backlog(&mut self) {
        let Some(token) = self.backlog_token.take() else {
            return;
        };
        if let Err(error) = self.metrics.publication_backlog_commit(token) {
            self.metrics.publication_backlog_mark_unknown();
            tracing::error!(
                publication_id = %self.publication_id,
                error = %error,
                "could not settle durable publication backlog entry"
            );
        }
    }

    fn complete(mut self, result: &Result<(), ExportFailure>) {
        let reply = self.reply.take();
        let result = match result {
            Ok(()) => Ok(()),
            Err(ExportFailure::TerminalConfiguration(message)) => {
                Err(ExportFailure::TerminalConfiguration(message.clone()))
            }
            Err(error) if error.permanent() => Err(ExportFailure::Permanent(error.to_string())),
            Err(error) => Err(ExportFailure::Transient(error.to_string())),
        };
        drop(self);
        if let Some(reply) = reply {
            let _ = reply.send(result);
        }
    }
}

impl Drop for BatchCompletion {
    fn drop(&mut self) {
        // An admission not committed by now was refused or abandoned, so it leaves the backlog without settling
        // bytes. A replay is a new admission that an explicit sender or durable buffer may submit; none is
        // guaranteed. A failed release has already marked accounting unknown, which later admissions report
        // once per interval.
        if let Some(token) = self.backlog_token.take() {
            let _ = self.metrics.publication_backlog_release(token);
        }
        if let Some(reply) = self.reply.take() {
            let _ = reply.send(Err(ExportFailure::Transient(
                "Delta file worker stopped before publication completed".to_owned(),
            )));
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_batch_worker(
    table: Arc<BatchedTable>,
    mut receiver: mpsc::Receiver<WorkerCommand>,
    mut drain: watch::Receiver<bool>,
    policy: FileBatchConfig,
    mut estimator: AdaptiveFileSizeEstimator,
    flush_slots: Arc<Semaphore>,
    pending_commit_budget: PendingCommitBudget,
    metrics: Arc<RuntimeMetrics>,
    identity: arrowcol_protocol::TableIdentity,
    retired: Arc<std::sync::atomic::AtomicBool>,
    max_pending_files: usize,
) {
    let mut table = Some(table);
    let mut group: Vec<QueuedBatch> = Vec::new();
    let mut rows = 0;
    let mut bytes = 0;
    let mut closing = false;
    let mut age_ready_remaining = None;
    let mut schema_boundary: Option<(u64, Arc<arrow_schema::Schema>)> = None;
    let stage_metrics = StageMetrics::default();
    let mut publisher = GroupPublisher {
        table: &mut table,
        retired: &retired,
        flush_slots: &flush_slots,
        pending_commit_budget: &pending_commit_budget,
        metrics: &metrics,
        identity: &identity,
        stage_metrics: &stage_metrics,
        max_pending_files,
        coalesce_publications: policy.coalesce_publications,
        stage_file_concurrency: policy.stage_file_concurrency,
        stage_files_per_group: policy.stage_files_per_group,
        adaptive_defaults: policy.adaptive_file.build(),
        adaptive_readback: Arc::new(Mutex::new(AdaptivePolicyReadback::default())),
        adaptive_policy_refresh_interval: policy.adaptive_policy_refresh_interval,
        pipeline_depth: policy.pipeline_depth,
        force_commit: policy.pipeline_depth == 1,
        pending_flush: None,
        observations: Vec::new(),
        in_flight: VecDeque::new(),
    };
    loop {
        let collect_started = Instant::now();
        let next = if closing {
            receiver.recv().await
        } else if let Some(first) = group.first() {
            tokio::select! {
                next = receiver.recv(), if age_ready_remaining != Some(0) => {
                    if let Some(remaining) = age_ready_remaining.as_mut() {
                        *remaining -= 1;
                    }
                    next
                },
                _ = tokio::time::sleep_until(first.accepted + policy.max_age),
                    if age_ready_remaining.is_none_or(|remaining| remaining == 0) => {
                    if policy.age_flush_policy == arrowcol_tunables::AgeFlushPolicy::DrainReady
                        && age_ready_remaining.is_none()
                    {
                        let ready = receiver.len();
                        if ready > 0 {
                            // Count commands once; later arrivals cannot extend this collection window.
                            age_ready_remaining = Some(ready);
                            continue;
                        }
                    }
                    stage_metrics.record(PipelineStage::Collect, collect_started.elapsed());
                    stage_metrics.record_flush(FlushReason::Age);
                    publisher.publish(&mut group, &mut estimator).await;
                    rows = 0;
                    bytes = 0;
                    age_ready_remaining = None;
                    if publisher.retired() {
                        break;
                    }
                    continue;
                }
                _ = drain.changed() => {
                    stage_metrics.record(PipelineStage::Collect, collect_started.elapsed());
                    receiver.close();
                    closing = true;
                    age_ready_remaining = None;
                    continue;
                }
            }
        } else {
            tokio::select! {
                next = receiver.recv() => next,
                _ = drain.changed() => {
                    stage_metrics.record(PipelineStage::Collect, collect_started.elapsed());
                    receiver.close();
                    closing = true;
                    continue;
                }
            }
        };
        stage_metrics.record(PipelineStage::Collect, collect_started.elapsed());
        let Some(next) = next else {
            if !group.is_empty() {
                stage_metrics.record_flush(FlushReason::ShutdownDrain);
            }
            if let Some(table) = publisher.table.as_ref() {
                table.start_draining();
            }
            publisher.publish(&mut group, &mut estimator).await;
            publisher.finish_in_flight(&mut estimator).await;
            return;
        };
        let next = match next {
            WorkerCommand::Batch(batch) => batch,
            WorkerCommand::Flush(reply) => {
                if !group.is_empty() {
                    stage_metrics.record_flush(FlushReason::Explicit);
                }
                publisher.publish(&mut group, &mut estimator).await;
                publisher.finish_in_flight(&mut estimator).await;
                rows = 0;
                bytes = 0;
                age_ready_remaining = None;
                let _ = reply.send(());
                if publisher.retired() {
                    break;
                }
                continue;
            }
        };
        if schema_boundary.as_ref().is_some_and(|(version, schema)| {
            *version != next.target_schema_version || schema != next.batch.schema_ref()
        }) {
            stage_metrics.record_flush(FlushReason::SchemaChange);
            publisher.publish(&mut group, &mut estimator).await;
            publisher.finish_in_flight(&mut estimator).await;
            rows = 0;
            bytes = 0;
            age_ready_remaining = None;
            if publisher.retired() {
                next.into_completion().complete(&Err(retired_owner_failure()));
                break;
            }
        }
        if let Err(error) = publisher.refresh_estimator(&mut estimator).await {
            tracing::warn!(table = %identity, error_message = %error.safe_message(), "Delta grouping policy refresh failed");
            next.into_completion().complete(&Err(error));
            continue;
        }
        rows += next.rows;
        bytes += next.bytes;
        schema_boundary = Some((next.target_schema_version, next.batch.schema()));
        group.push(next);
        let flush_reason = estimator
            .flush_trigger(bytes)
            .map(|trigger| match trigger {
                FlushTrigger::TargetParquetBytes => FlushReason::TargetParquetBytes,
                FlushTrigger::MinInputBytes => FlushReason::MinInputBytes,
                FlushTrigger::MaxInputBytes => FlushReason::MaxInputBytes,
                _ => {
                    tracing::error!(trigger = ?trigger, "unrecognized adaptive flush trigger; using target metric");
                    FlushReason::TargetParquetBytes
                }
            })
            .or({
                if bytes >= policy.max_arrow_memory_per_flush {
                    Some(FlushReason::MemoryCap)
                } else if rows >= policy.max_rows_per_flush {
                    Some(FlushReason::RowCap)
                } else if group.len() as u64 >= policy.max_batches_per_flush {
                    Some(FlushReason::BatchCap)
                } else {
                    None
                }
            });
        if let Some(reason) = flush_reason {
            stage_metrics.record_flush(reason);
            publisher.publish(&mut group, &mut estimator).await;
            rows = 0;
            bytes = 0;
            age_ready_remaining = None;
            if publisher.retired() {
                break;
            }
        }
    }
    publisher.finish_in_flight(&mut estimator).await;
    // The owner retired after its commit worker failed: refuse everything still queued so the
    // durable buffer retries it through the replacement owner.
    receiver.close();
    while let Some(command) = receiver.recv().await {
        match command {
            WorkerCommand::Batch(batch) => batch.into_completion().complete(&Err(retired_owner_failure())),
            WorkerCommand::Flush(reply) => {
                let _ = reply.send(());
            }
        }
    }
}

fn retired_owner_failure() -> ExportFailure {
    ExportFailure::Transient(
        "Delta table owner retired after a failed publication; the batch will be retried with a fresh owner".to_owned(),
    )
}

/// Publishes grouped files through one table owner's shared commit worker.
///
/// The commit worker caches its first commit failure (a fence rejection, an
/// I/O error, or a stopped worker) and refuses every later file. After such a
/// failure the publisher releases the worker and retires the owner before it
/// settles the failed batches, so their retries reach a fresh owner that
/// reopens the table under the current lease.
struct PipelineOutcome {
    estimator: AdaptiveFileSizeEstimator,
    observations: Vec<arrow_deltalake::CompletedFileObservation>,
    retired: bool,
}

struct PipelinePublication {
    task: tokio::task::JoinHandle<PipelineOutcome>,
    flush: Arc<std::sync::atomic::AtomicBool>,
    _occupancy: ExporterGroupGuard,
}

struct GroupPublisher<'a> {
    table: &'a mut Option<Arc<BatchedTable>>,
    retired: &'a Arc<std::sync::atomic::AtomicBool>,
    flush_slots: &'a Arc<Semaphore>,
    pending_commit_budget: &'a PendingCommitBudget,
    metrics: &'a Arc<RuntimeMetrics>,
    identity: &'a arrowcol_protocol::TableIdentity,
    stage_metrics: &'a StageMetrics,
    max_pending_files: usize,
    coalesce_publications: bool,
    stage_file_concurrency: usize,
    stage_files_per_group: usize,
    adaptive_defaults: arrow_deltalake::sizing::AdaptiveFileSizeConfig,
    adaptive_readback: Arc<Mutex<AdaptivePolicyReadback>>,
    adaptive_policy_refresh_interval: std::time::Duration,
    pipeline_depth: usize,
    force_commit: bool,
    pending_flush: Option<Arc<std::sync::atomic::AtomicBool>>,
    observations: Vec<arrow_deltalake::CompletedFileObservation>,
    in_flight: VecDeque<PipelinePublication>,
}

#[derive(Default)]
struct AdaptivePolicyReadback {
    config: Option<AdaptiveFileSizeConfig>,
    refreshed_at: Option<Instant>,
}

fn install_estimator_config(
    estimator: &mut AdaptiveFileSizeEstimator,
    config: AdaptiveFileSizeConfig,
) -> Result<(), ExportFailure> {
    if estimator.config() != &config {
        *estimator = AdaptiveFileSizeEstimator::new(config)
            .map_err(|error| ExportFailure::Permanent(format!("invalid writer policy: {error}")))?;
    }
    Ok(())
}

impl GroupPublisher<'_> {
    fn retired(&self) -> bool {
        self.table.is_none()
    }

    fn adaptive_readback(&self) -> Result<std::sync::MutexGuard<'_, AdaptivePolicyReadback>, ExportFailure> {
        self.adaptive_readback
            .lock()
            .map_err(|_| ExportFailure::Permanent("adaptive policy readback lock poisoned".to_owned()))
    }

    async fn refresh_estimator(&self, estimator: &mut AdaptiveFileSizeEstimator) -> Result<(), ExportFailure> {
        let table = self.table.as_ref().ok_or_else(retired_owner_failure)?;
        if !self.adaptive_policy_refresh_interval.is_zero() {
            let cached = {
                let readback = self.adaptive_readback()?;
                readback
                    .refreshed_at
                    .filter(|refreshed| refreshed.elapsed() < self.adaptive_policy_refresh_interval)
                    .and(readback.config)
            };
            if let Some(config) = cached {
                return install_estimator_config(estimator, config);
            }
        }
        let config = table
            .adaptive_file_config(self.adaptive_defaults)
            .await
            .map_err(|error| ExportFailure::Transient(format!("writer policy refresh failed: {error:#}")))?;
        install_estimator_config(estimator, config)?;
        let mut readback = self.adaptive_readback()?;
        readback.refreshed_at = Some(Instant::now());
        if readback.config != Some(config) {
            let event = serde_json::json!({
                "table_name": self.identity.to_string(),
                "scope": "installed_estimator_not_full_run_history",
                "config": {
                    "target_parquet_bytes": config.target_parquet_bytes,
                    "min_input_bytes": config.min_input_bytes,
                    "max_input_bytes": config.max_input_bytes,
                    "cold_start_parquet_ratio": config.cold_start_parquet_ratio,
                    "ewma_weight": config.ewma_weight,
                    "min_parquet_ratio": config.min_parquet_ratio,
                    "max_parquet_ratio": config.max_parquet_ratio,
                }
            });
            eprintln!("arrowcol_adaptive_config {event}");
            readback.config = Some(config);
        }
        Ok(())
    }

    fn record_staging_metrics(
        &self,
        build: std::time::Duration,
        sort: Option<std::time::Duration>,
        encode: std::time::Duration,
        upload: Option<std::time::Duration>,
    ) {
        self.stage_metrics.record(PipelineStage::Build, build);
        if let Some(duration) = sort {
            self.stage_metrics.record(PipelineStage::Sort, duration);
        }
        self.stage_metrics.record(PipelineStage::Encode, encode);
        if let Some(duration) = upload {
            self.stage_metrics.record(PipelineStage::Upload, duration);
        }
    }

    fn record_published_files(
        &mut self,
        observations: impl IntoIterator<Item = arrow_deltalake::CompletedFileObservation>,
    ) {
        for observation in observations {
            self.observations.push(observation);
            match u64::try_from(observation.rows) {
                Ok(rows) => self.stage_metrics.record_file(observation.parquet_bytes, rows),
                Err(error) => tracing::error!(
                    row_count = observation.rows,
                    error = %error,
                    "cannot record published file metrics"
                ),
            }
        }
    }

    async fn publish(&mut self, group: &mut Vec<QueuedBatch>, estimator: &mut AdaptiveFileSizeEstimator) {
        while self
            .in_flight
            .front()
            .is_some_and(|publication| publication.task.is_finished())
        {
            self.finish_one(estimator).await;
        }
        if self.pipeline_depth == 1 || self.table.is_none() {
            let _pipeline =
                (!group.is_empty()).then(|| self.metrics.exporter_occupancy.group(ExporterGroupState::Pipeline));
            self.publish_inline(group, estimator).await;
            self.observations.clear();
            return;
        }
        if group.is_empty() {
            return;
        }
        let mut table = self.table.clone();
        let mut group = std::mem::take(group);
        let mut estimate = estimator.clone();
        let retired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flush_slots = Arc::clone(self.flush_slots);
        let pending_commit_budget = self.pending_commit_budget.clone();
        let metrics = Arc::clone(self.metrics);
        let identity = self.identity.clone();
        let stage_metrics = self.stage_metrics.clone();
        let max_pending_files = self.max_pending_files;
        let coalesce_publications = self.coalesce_publications;
        let stage_file_concurrency = self.stage_file_concurrency;
        let stage_files_per_group = self.stage_files_per_group;
        let adaptive_defaults = self.adaptive_defaults;
        let adaptive_readback = Arc::clone(&self.adaptive_readback);
        let adaptive_policy_refresh_interval = self.adaptive_policy_refresh_interval;
        let flush = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let pending_flush = Arc::clone(&flush);
        let task = arrow_deltalake::delta::spawn_shared_io(async move {
            let mut publisher = GroupPublisher {
                table: &mut table,
                retired: &retired,
                flush_slots: &flush_slots,
                pending_commit_budget: &pending_commit_budget,
                metrics: &metrics,
                identity: &identity,
                stage_metrics: &stage_metrics,
                max_pending_files,
                coalesce_publications,
                stage_file_concurrency,
                stage_files_per_group,
                adaptive_defaults,
                adaptive_readback,
                adaptive_policy_refresh_interval,
                pipeline_depth: 1,
                force_commit: false,
                pending_flush: Some(pending_flush),
                observations: Vec::new(),
                in_flight: VecDeque::new(),
            };
            publisher.publish_inline(&mut group, &mut estimate).await;
            PipelineOutcome {
                estimator: estimate,
                retired: publisher.retired(),
                observations: publisher.observations,
            }
        });
        match task {
            Ok(task) => self.in_flight.push_back(PipelinePublication {
                task,
                flush,
                _occupancy: self.metrics.exporter_occupancy.group(ExporterGroupState::Pipeline),
            }),
            Err(error) => {
                tracing::error!(error = %error, "Delta pipeline could not start a publication");
                self.metrics.publication_backlog_mark_unknown();
                self.metrics.set_healthy(false);
                *self.table = None;
                if self.in_flight.is_empty() {
                    self.retired.store(true, std::sync::atomic::Ordering::Release);
                }
            }
        }
        if self.in_flight.len() >= self.pipeline_depth {
            self.finish_one(estimator).await;
        }
    }

    async fn finish_one(&mut self, estimator: &mut AdaptiveFileSizeEstimator) {
        if let Some(publication) = self.in_flight.pop_front() {
            match publication.task.await {
                Ok(outcome) => {
                    if estimator.config() != outcome.estimator.config() {
                        *estimator = outcome.estimator;
                    } else {
                        for observation in outcome.observations {
                            if let Err(error) = estimator.observe(observation) {
                                tracing::error!(error = %error, "published file sizing observation failed");
                                self.metrics.set_healthy(false);
                                *self.table = None;
                            }
                        }
                    }
                    if outcome.retired {
                        *self.table = None;
                    }
                }
                Err(error) => {
                    tracing::error!(error = %error, "Delta publication pipeline task failed");
                    self.metrics.publication_backlog_mark_unknown();
                    self.metrics.set_healthy(false);
                    *self.table = None;
                }
            }
        }
        if self.table.is_none() && self.in_flight.is_empty() {
            self.retired.store(true, std::sync::atomic::Ordering::Release);
        }
    }

    async fn finish_in_flight(&mut self, estimator: &mut AdaptiveFileSizeEstimator) {
        for publication in &self.in_flight {
            publication.flush.store(true, std::sync::atomic::Ordering::Release);
        }
        if let Some(table) = self.table.as_ref() {
            table.flush_pending();
        }
        while !self.in_flight.is_empty() {
            self.finish_one(estimator).await;
        }
    }

    async fn publish_inline(&mut self, group: &mut Vec<QueuedBatch>, estimator: &mut AdaptiveFileSizeEstimator) {
        if group.is_empty() {
            return;
        }
        let Some(table) = self.table.clone() else {
            for entry in group.drain(..) {
                entry.into_completion().complete(&Err(retired_owner_failure()));
            }
            return;
        };
        let rows = group.iter().map(|entry| entry.rows).sum();
        let bytes = group.iter().map(|entry| entry.bytes).sum();
        self.metrics.publication_started(self.identity);
        let mut accounting = PublicationAccounting {
            metrics: self.metrics,
            identity: self.identity,
            rows,
            bytes,
            finished: false,
        };
        let mut worker_failed = false;
        let mut published_files = 0;
        let mut completions = Vec::new();
        let result = async {
            self.refresh_estimator(estimator).await?;
            let flush_wait = self.metrics.exporter_occupancy.group(ExporterGroupState::FlushWait);
            let slot = self
                .flush_slots
                .acquire()
                .await
                .map_err(|error| ExportFailure::Transient(error.to_string()))?;
            drop(flush_wait);
            let mut slot = Some((slot, self.metrics.exporter_occupancy.group(ExporterGroupState::FlushSlot)));
            let mut preparing = Some(self.metrics.exporter_occupancy.group(ExporterGroupState::Preparing));
            let mut staged = Vec::with_capacity(group.len());
            let mut updated_estimator = estimator.clone();
            let mut publications = HashMap::with_capacity(group.len());
            if self.coalesce_publications {
                let build_started = Instant::now();
                let mut inputs = Vec::with_capacity(group.len());
                for entry in group.iter() {
                    if let Some(stamp) = publications.insert(entry.completion.publication_id, entry.ingested_at_ms) {
                        arrow_deltalake::telemetry::mark_terminal_commit_incomplete();
                        if stamp != entry.ingested_at_ms {
                            return Err(ExportFailure::Transient(
                                "replayed publication has conflicting ingestion timestamps; retained for reconciliation"
                                    .to_owned(),
                            ));
                        }
                        continue;
                    }
                    inputs.push((
                        entry.batch.clone(),
                        format!("arrowcol.publication.{}", entry.completion.publication_id),
                        0,
                        i64::try_from(entry.ingested_at_ms.get())
                            .map_err(|error| ExportFailure::Transient(error.to_string()))?,
                    ));
                }
                self.stage_metrics.record(PipelineStage::Build, build_started.elapsed());
                let mut pending_groups = VecDeque::from([inputs]);
                let mut version = 0;
                let mut any_committed = false;
                while let Some(mut inputs) = pending_groups.pop_front() {
                    let prepared = match table
                        .stage_coalesced_publications_with_file_policy(
                            inputs.clone(), self.stage_file_concurrency, self.stage_files_per_group,
                        )
                        .await
                    {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            let capacity = error.downcast_ref::<CommitReceiptError>().and_then(|error| match error {
                                CommitReceiptError::GroupCapacityExceeded {
                                    required_files,
                                    max_files,
                                } => Some((*required_files, *max_files)),
                                _ => None,
                            });
                            if capacity.is_some() && inputs.len() > 1 {
                                let right = inputs.split_off(inputs.len() / 2);
                                pending_groups.push_front(right);
                                pending_groups.push_front(inputs);
                                continue;
                            }
                            if let Some((required_files, max_files)) = capacity {
                                return Err(ExportFailure::TerminalConfiguration(format!(
                                    "one logical publication requires at least {required_files} files, exceeding max_files_per_commit={max_files}; exporter stopped without acknowledging or rejecting the publication; increase the commit limit before restarting"
                                )));
                            }
                            worker_failed = true;
                            return Err(ExportFailure::Transient(format!("coalesced staging failed: {error:#}")));
                        }
                    };
                    drop(inputs);
                    self.stage_metrics.record(PipelineStage::Build, prepared.preparation_build);
                    if !prepared.preparation_sort.is_zero() {
                        self.stage_metrics.record(PipelineStage::Sort, prepared.preparation_sort);
                    }
                    published_files += prepared.appends.len() as u64;
                    for append in &prepared.appends {
                        let timings = append.stage_timings();
                        self.record_staging_metrics(timings.build, timings.sort, timings.encode, timings.upload);
                        updated_estimator.observe(append.observation()).map_err(|error| {
                            ExportFailure::Permanent(format!("file sizing observation failed: {error}"))
                        })?;
                    }
                    drop(preparing.take());
                    let committing = self.metrics.exporter_occupancy.group(ExporterGroupState::CommitWait);
                    let submission_started = Instant::now();
                    let submission = table.submit_prepared_group(prepared, self.force_commit).await;
                    if self.pending_flush.as_ref().is_some_and(|flush| flush.load(std::sync::atomic::Ordering::Acquire)) {
                        table.flush_pending();
                    }
                    self.stage_metrics.record_submission_wait(submission_started.elapsed());
                    let commit_result = match submission {
                        Ok(receipt) => {
                            let _charge = pending_groups.is_empty().then(|| {
                                self.pending_commit_budget.final_handoff(bytes, group, &mut completions, &mut slot)
                            });
                            let _receipt_wait = self.metrics.exporter_occupancy.group(ExporterGroupState::ReceiptWait);
                            receipt.wait_typed().await.map_err(|error| {
                                worker_failed = true;
                                let stale = matches!(
                                    &error,
                                    CommitReceiptError::PublicationFenced(fence)
                                        if fence.kind() == PublicationFenceErrorKind::StaleOwnership
                                );
                                let message = format!("atomic group commit failed: {:#}", anyhow::Error::new(error));
                                // An earlier group of this publish may already be in the log, so only the
                                // first group's fence proves nothing was committed.
                                if stale && !any_committed {
                                    ExportFailure::Fenced(message)
                                } else {
                                    ExportFailure::Transient(message)
                                }
                            })
                        }
                        Err(error) => {
                            worker_failed = true;
                            Err(ExportFailure::Transient(format!(
                                "atomic group submission failed: {error:#}"
                            )))
                        }
                    };
                    let committed = commit_result?;
                    any_committed = true;
                    if let Some(duration) = committed.commit_duration {
                        self.stage_metrics.record(PipelineStage::Commit, duration);
                    }
                    self.record_published_files(committed.file_observations);
                    version = version.max(committed.version);
                    drop(committing);
                    if !pending_groups.is_empty() {
                        preparing = Some(self.metrics.exporter_occupancy.group(ExporterGroupState::Preparing));
                    }
                }
                *estimator = updated_estimator;
                return Ok(version);
            }
            for entry in group.iter() {
                if let Some(stamp) = publications.insert(entry.completion.publication_id, entry.ingested_at_ms) {
                    arrow_deltalake::telemetry::mark_terminal_commit_incomplete();
                    if stamp != entry.ingested_at_ms {
                        return Err(ExportFailure::Transient(
                            "replayed publication has conflicting ingestion timestamps; retained for reconciliation"
                                .to_owned(),
                        ));
                    }
                    continue;
                }
                let stamp = i64::try_from(entry.ingested_at_ms.get())
                    .map_err(|error| ExportFailure::Transient(error.to_string()))?;
                let build_started = Instant::now();
                let files_result = table
                    .new_partitioned_publication_files(
                        entry.batch.clone(),
                        format!("arrowcol.publication.{}", entry.completion.publication_id),
                        0,
                        stamp,
                    )
                    .await;
                self.stage_metrics.record(PipelineStage::Build, build_started.elapsed());
                let files = files_result.map_err(|error| {
                    worker_failed = true;
                    ExportFailure::Transient(format!("{error:#}"))
                })?;
                for (mut writer, partition_batch) in files {
                    writer
                        .write(&partition_batch)
                        .await
                        .map_err(|error| {
                            if error.chain().any(|cause| cause.is::<arrow_deltalake::delta::StreamingUploadError>()) {
                                worker_failed = true;
                                ExportFailure::Transient(format!("{error:#}"))
                            } else {
                                ExportFailure::Permanent(format!("{error:#}"))
                            }
                        })?;
                    let append = writer
                        .stage()
                        .await
                        .map_err(|error| ExportFailure::Transient(format!("{error:#}")))?;
                    let timings = append.stage_timings();
                    self.record_staging_metrics(timings.build, timings.sort, timings.encode, timings.upload);
                    updated_estimator.observe(append.observation()).map_err(|error| {
                        ExportFailure::Permanent(format!("file sizing observation failed: {error}"))
                    })?;
                    staged.push(append);
                }
            }
            drop(preparing.take());
            let _committing = self.metrics.exporter_occupancy.group(ExporterGroupState::CommitWait);
            let mut receipts = Vec::with_capacity(staged.len());
            let total = staged.len();
            published_files = total as u64;
            for (index, append) in staged.into_iter().enumerate() {
                // Force only the last file of a dependency wave. Forcing each
                // file defeats commit batching; never fill all worker permits
                // with an unforced partial batch while awaiting another slot.
                let force = index + 1 == total || (index + 1) % self.max_pending_files == 0;
                let submission_started = Instant::now();
                let submission = table.submit(append, force).await;
                self.stage_metrics.record_submission_wait(submission_started.elapsed());
                receipts.push(submission.map_err(|error| {
                    worker_failed = true;
                    ExportFailure::Transient(format!("{error:#}"))
                })?);
            }
            let charge = if receipts.is_empty() {
                None
            } else {
                self.pending_commit_budget.final_handoff(bytes, group, &mut completions, &mut slot)
            };
            let mut version = 0;
            let mut failed = None;
            let mut any_committed = false;
            for receipt in receipts {
                let wait = self.metrics.exporter_occupancy.group(ExporterGroupState::ReceiptWait);
                let result = receipt.wait_typed().await;
                drop(wait);
                let committed = match result {
                    Ok(committed) => committed,
                    Err(error) => {
                        worker_failed = true;
                        let error = map_receipt_error(error);
                        if charge.is_none() && !matches!(error, ExportFailure::Fenced(_)) {
                            return Err(error);
                        }
                        // A fence refusal is definite once every receipt has resolved; any other failure
                        // leaves the outcome uncertain.
                        if failed.as_ref().is_none_or(|first| {
                            matches!(first, ExportFailure::Fenced(_)) && !matches!(error, ExportFailure::Fenced(_))
                        }) {
                            failed = Some(error);
                        }
                        continue;
                    }
                };
                any_committed = true;
                if let Some(duration) = committed.commit_duration {
                    self.stage_metrics.record(PipelineStage::Commit, duration);
                }
                self.record_published_files(committed.file_observations);
                version = version.max(committed.version);
            }
            if let Some(error) = failed {
                return Err(if any_committed { error.uncertain() } else { error });
            }
            *estimator = updated_estimator;
            Ok::<_, ExportFailure>(version)
        }
        .await;
        match &result {
            Ok(_) => {
                for entry in completions
                    .iter_mut()
                    .chain(group.iter_mut().map(|batch| &mut batch.completion))
                {
                    entry.commit_backlog();
                }
            }
            // The commit was refused before it reached the log; each batch releases its admission when
            // it completes, and any explicit or durable-buffer replay is a new admission.
            Err(ExportFailure::Fenced(_)) => {}
            Err(error) => {
                self.metrics.publication_backlog_mark_unknown();
                tracing::error!(
                    table = %self.identity,
                    error = %error.safe_message(),
                    "durable publication backlog outcome is unknown"
                );
            }
        }
        self.metrics.publication_finished(
            self.identity,
            rows,
            bytes,
            result.as_ref().ok().copied(),
            published_files,
        );
        accounting.finished = true;
        if worker_failed {
            // Release the poisoned worker before advertising retirement, so the replacement owner
            // can reopen the table as soon as it observes the flag.
            *self.table = None;
            self.retired.store(true, std::sync::atomic::Ordering::Release);
        }
        let outcome = result.map(|_| ());
        for entry in completions
            .into_iter()
            .chain(group.drain(..).map(QueuedBatch::into_completion))
        {
            if let Err(error) = &outcome {
                tracing::warn!(
                    table = %self.identity,
                    receipt_id = %entry.publication_id,
                    sink_kind = if error.permanent() { "permanent" } else { "transient" },
                    sink_code = ?arrowcol_protocol::ErrorCode::PublicationFailed,
                    error_message = %error.safe_message(),
                    "Delta publication failed"
                );
            }
            entry.complete(&outcome);
        }
    }
}

struct PublicationAccounting<'a> {
    metrics: &'a RuntimeMetrics,
    identity: &'a arrowcol_protocol::TableIdentity,
    rows: u64,
    bytes: u64,
    finished: bool,
}

impl Drop for PublicationAccounting<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.metrics.publication_backlog_mark_unknown();
            self.metrics
                .publication_finished(self.identity, self.rows, self.bytes, None, 0);
            self.metrics.set_healthy(false);
        }
    }
}

struct OwnerState {
    evidence: LeaseEvidence,
    pending: usize,
}

struct TableOwner {
    sender: mpsc::Sender<WorkerCommand>,
    drain: watch::Sender<bool>,
    capacity: Capacity,
    fence: Arc<RoutingPublicationFence>,
    state: Mutex<OwnerState>,
    /// Set once the owner's commit worker failed; the next batch replaces the owner.
    retired: Arc<std::sync::atomic::AtomicBool>,
}

impl TableOwner {
    fn begin(self: &Arc<Self>, evidence: LeaseEvidence) -> Result<PendingOwner, ExportFailure> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| ExportFailure::Transient("table owner lock poisoned".to_owned()))?;
        if state.evidence != evidence {
            if state.pending != 0 {
                return Err(ExportFailure::Transient(
                    "table lease changed while prior publications remain pending".to_owned(),
                ));
            }
            self.fence
                .replace_expected(evidence.clone())
                .map_err(ExportFailure::Transient)?;
            state.evidence = evidence;
        }
        state.pending = state.pending.saturating_add(1);
        Ok(PendingOwner {
            owner: Arc::clone(self),
        })
    }
}

struct PendingOwner {
    owner: Arc<TableOwner>,
}

impl Drop for PendingOwner {
    fn drop(&mut self) {
        if let Ok(mut state) = self.owner.state.lock() {
            state.pending = state.pending.saturating_sub(1);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ExportFailure {
    /// Stop the node without feedback so durable input stays unresolved for operator recovery.
    #[error("{0}")]
    TerminalConfiguration(String),
    #[error("{0}")]
    Permanent(String),
    #[error("{0}")]
    Transient(String),
    /// Every commit of the publish was refused before it reached the Delta log because lease ownership moved; an explicit sender or durable buffer may replay it, a best-effort sender does not.
    #[error("{0}")]
    Fenced(String),
    #[error("{0}")]
    Envelope(EnvelopeError),
}

impl ExportFailure {
    pub(crate) fn permanent(&self) -> bool {
        matches!(self, Self::Permanent(_) | Self::Envelope(_))
    }

    /// The refusal is definite only when nothing of the publish reached the log.
    fn uncertain(self) -> Self {
        match self {
            Self::Fenced(message) => Self::Transient(message),
            other => other,
        }
    }

    fn safe_message(&self) -> String {
        arrowcol_buffer::safe_error_message(&self.to_string())
    }
}

fn map_receipt_error(error: CommitReceiptError) -> ExportFailure {
    match error {
        CommitReceiptError::PublicationFenced(error) if error.kind() == PublicationFenceErrorKind::StaleOwnership => {
            ExportFailure::Fenced(error.to_string())
        }
        CommitReceiptError::PublicationFenced(error) => ExportFailure::Transient(error.to_string()),
        CommitReceiptError::CommitFailed { message } => ExportFailure::Transient(message),
        CommitReceiptError::WorkerStopped => ExportFailure::Transient("Delta commit worker stopped".to_owned()),
        _ => ExportFailure::Transient("Delta commit failed".to_owned()),
    }
}

fn validate_exporter_config(value: &serde_json::Value) -> Result<(), otel_arrow_dfe_config::error::Error> {
    let mut config: DeltaExporterConfig = parse_config(value)?;
    config.apply_environment().map_err(config_error)?;
    config.validate().map_err(config_error)
}

fn create_exporter(
    _pipeline: PipelineContext,
    node: NodeId,
    node_config: Arc<NodeUserConfig>,
    exporter_config: &ExporterConfig,
    _capabilities: &otel_arrow_dfe_engine::capability::registry::Capabilities,
) -> Result<ExporterWrapper<OtapPdata>, otel_arrow_dfe_config::error::Error> {
    let mut config: DeltaExporterConfig = parse_config(&node_config.config)?;
    config.apply_environment().map_err(config_error)?;
    if let Some(root) = std::env::var_os("ARROWCOL_DELTA_ROOT") {
        config.base_path = PathBuf::from(root);
    }
    config.validate().map_err(config_error)?;
    let effective_config = config.effective_config_json();
    eprintln!(
        "arrowcol_effective_config {}",
        serde_json::json!({
            "component": "exporter",
            "config": effective_config.clone()
        })
    );
    tracing::info!(
        component = "exporter",
        effective_config = %effective_config,
        "arrowcol_effective_config"
    );
    let exporter = GenericDeltaExporter::shared(config, global_metrics()).map_err(config_error)?;
    Ok(ExporterWrapper::local(exporter, node, node_config, exporter_config))
}

/// External DFE exporter registration.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Exporter)]
#[distributed_slice(OTAP_EXPORTER_FACTORIES)]
pub static ARROW_DELTALAKE_EXPORTER: ExporterFactory<OtapPdata> = ExporterFactory {
    name: ARROW_DELTALAKE_EXPORTER_URN,
    create: create_exporter,
    context_declarations: None,
    wiring_contract: otel_arrow_dfe_engine::wiring_contract::WiringContract::UNRESTRICTED
        .with_pdata(otel_arrow_dfe_engine::wiring_contract::PdataWiringContract::PLUGGABLE_ARROW_SINK),
    validate_config: validate_exporter_config,
};

#[async_trait(?Send)]
impl exporter::Exporter<OtapPdata> for GenericDeltaExporter {
    async fn start(
        self: Box<Self>,
        mut inbox: ExporterInbox<OtapPdata>,
        effect_handler: exporter::EffectHandler<OtapPdata>,
    ) -> Result<TerminalState, Error> {
        type Completion = (
            OtapPdata,
            Option<arrowcol_protocol::PublicationId>,
            Result<(), ExportFailure>,
        );
        let mut pending: FuturesUnordered<LocalBoxFuture<'static, Completion>> = FuturesUnordered::new();
        loop {
            let message = if pending.is_empty() {
                Some(inbox.recv().await?)
            } else {
                tokio::select! {
                    message = inbox.recv() => Some(message?),
                    completion = pending.next() => {
                        if let Some((pdata, identity, result)) = completion {
                            deliver_feedback(&effect_handler, pdata, identity, result).await?;
                        }
                        None
                    }
                }
            };
            let Some(message) = message else {
                continue;
            };
            match message {
                Message::PData(mut pdata) => {
                    let export_copy = pdata.clone();
                    match self.stage(export_copy).await {
                        Ok(publication) => {
                            let identity = publication.compact_feedback(&mut pdata);
                            pending.push(
                                async move {
                                    let result = publication.wait().await;
                                    (pdata, identity, result)
                                }
                                .boxed_local(),
                            );
                        }
                        Err(error) => {
                            complete_publication(&effect_handler, pdata, Err(error)).await?;
                        }
                    }
                }
                Message::Control(NodeControlMsg::Shutdown { .. }) => {
                    self.backend
                        .flush_pending()
                        .await
                        .map_err(|error| Error::ExporterError {
                            exporter: effect_handler.exporter_id(),
                            kind: ExporterErrorKind::Shutdown,
                            error: error.to_string(),
                            source_detail: String::new(),
                        })?;
                    while let Some((pdata, identity, result)) = pending.next().await {
                        deliver_feedback(&effect_handler, pdata, identity, result).await?;
                    }
                    break;
                }
                Message::Control(_) => {}
            }
        }
        Ok(TerminalState::default())
    }
}

pub(crate) async fn complete_publication(
    effect_handler: &exporter::EffectHandler<OtapPdata>,
    pdata: OtapPdata,
    result: Result<(), ExportFailure>,
) -> Result<(), Error> {
    deliver_feedback(effect_handler, pdata, None, result).await
}

async fn deliver_feedback(
    effect_handler: &exporter::EffectHandler<OtapPdata>,
    pdata: OtapPdata,
    identity: Option<arrowcol_protocol::PublicationId>,
    result: Result<(), ExportFailure>,
) -> Result<(), Error> {
    let shutdown = &crate::shutdown::PROCESS_ROUTING_SHUTDOWN;
    let tracked = match identity {
        Some(id) => shutdown.publication_finished(id, result.is_ok()).is_ok(),
        None => record_publication_outcome(shutdown, &pdata, result.is_ok()).is_ok(),
    };
    if !tracked {
        crate::shutdown::PROCESS_ROUTING_SHUTDOWN.record_failure();
        tracing::error!("dataflow publication outcome has no verifiable stable identity or accounting");
    }
    match result {
        Ok(()) => effect_handler.notify_ack(AckMsg::new(pdata)).await,
        Err(ExportFailure::TerminalConfiguration(message)) => Err(Error::ExporterError {
            exporter: effect_handler.exporter_id(),
            kind: ExporterErrorKind::Configuration,
            error: arrowcol_buffer::safe_error_message(&message),
            source_detail: String::new(),
        }),
        Err(error) if error.permanent() => {
            effect_handler
                .notify_nack(NackMsg::new_permanent_with_cause(
                    error.safe_message(),
                    pdata,
                    NackCause::Refused,
                ))
                .await
        }
        Err(error) => {
            effect_handler
                .notify_nack(NackMsg::new(error.safe_message(), pdata))
                .await
        }
    }
}

fn record_publication_outcome(
    shutdown: &crate::RoutingShutdown,
    pdata: &OtapPdata,
    published: bool,
) -> Result<(), String> {
    let (_, payload) = pdata.clone().into_parts();
    let Ok(records) = payload.into_pdata_arrow() else {
        return Err("publication outcome is not Arrowcol pdata".to_owned());
    };
    let batches = decode_record_set(*records).map_err(|error| error.to_string())?;
    let [batch] = batches.as_slice() else {
        return Err("publication outcome must contain one root table".to_owned());
    };
    let identity = batch
        .envelope
        .publication_id
        .ok_or("publication outcome has no stable identity")?;
    shutdown
        .publication_finished(identity, published)
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use std::sync::Arc;

    use arrow_array::{ArrayRef, StringArray, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use arrowcol_catalog::SchemaVersion;
    use arrowcol_protocol::{
        BasisPoints, CatalogName, CollectorInstanceId, FencingToken, ImplementationPool, LeaseId, Measurement,
        PositiveMeasurement, PressureGauge, SchemaName, TableIdentity, TableName, UnixMillis,
    };
    use arrowcol_routing::{
        CollectorRegistration, LeaseClaim, LeaseKey, LeaseRenewal, MemoryRoutingStore, RichPressureSnapshot,
        RoutingStore, SubsystemState,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::envelope::{ArrowcolBatchEnvelope, encode_record_batch};
    use crate::metrics::RuntimeMetrics;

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

    /// Scenario: exporter feedback NACKs a real encoded publication, then optionally ACKs its replay.
    /// Guarantees: production identity decoding permits recovery only after that publication succeeds.
    #[tokio::test]
    async fn exporter_feedback_recovers_same_encoded_publication_without_hiding_unpublished_work() {
        for recovered in [false, true] {
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let shutdown = crate::RoutingShutdown::default();
            shutdown
                .register(Arc::clone(&store) as Arc<dyn RoutingStore>, holder)
                .expect("register shutdown");
            let pdata = envelope_pdata(envelope_for(&lease));
            record_publication_outcome(&shutdown, &pdata, false).expect("NACK identity");
            if recovered {
                record_publication_outcome(&shutdown, &pdata, true).expect("replay publication");
            }
            let result = shutdown.finish(true).await;
            if recovered {
                assert!(result.is_ok());
            } else {
                assert!(
                    result
                        .expect_err("NACK must fail shutdown")
                        .to_string()
                        .contains("nacked=1")
                );
            }
            assert_eq!(
                store.load_view(now()).await.expect("view").collectors[&holder].state,
                if recovered {
                    arrowcol_routing::CollectorState::Stopped
                } else {
                    arrowcol_routing::CollectorState::Failed
                }
            );
        }
    }

    #[test]
    fn dfe_warn_and_nack_diagnostics_redact_raw_owner_and_group_error_chains() {
        let raw = concat!(
            "open owner: transient schema Int16 vs UInt8: ",
            "https://canary-user:canary-password@canary-host.invalid/private?sig=canary-sas&sv=canary-version ",
            "Authorization: Bearer canary-bearer ",
            "abfss://canary-container@canary-account.dfs.core.windows.net/canary-path ",
            "01234567-89ab-cdef-0123-456789abcdef ",
            "Password=canary-password;AccountKey=canary-key;SharedAccessSignature=canary-signature; ",
            "/canary-local/path file:///canary-file/path C:\\canary-windows\\path ",
            "eyJhbGciOiJIUzI1NiJ9.eyJjYW5hcnkiOiJwcml2YXRlIn0.canaryJWTsignature"
        );
        for error in [
            ExportFailure::Transient(raw.to_owned()),
            ExportFailure::Permanent(raw.to_owned()),
        ] {
            let permanent = error.permanent();
            let message = error.safe_message();
            assert!(!message.contains("canary"), "{message}");
            assert!(!message.contains("01234567-89ab-cdef-0123-456789abcdef"));
            assert!(!message.contains("eyJ"));
            assert!(message.contains("transient schema Int16 vs UInt8"));
            assert!(message.contains("[REDACTED]"));
            assert_eq!(error.permanent(), permanent);
        }
    }

    fn now() -> UnixMillis {
        crate::config::now_unix_millis().expect("now")
    }

    fn table() -> TableIdentity {
        TableIdentity::new(
            CatalogName::new("demo").expect("catalog"),
            SchemaName::new("generated").expect("schema"),
            TableName::new("events").expect("table"),
        )
    }

    async fn lease(store: &Arc<MemoryRoutingStore>, holder: CollectorInstanceId) -> arrowcol_routing::RoutingLease {
        lease_for(store, holder, 60_000).await
    }

    async fn lease_for(
        store: &Arc<MemoryRoutingStore>,
        holder: CollectorInstanceId,
        ttl_ms: u64,
    ) -> arrowcol_routing::RoutingLease {
        let observed = now();
        store
            .register_collector(&CollectorRegistration {
                instance_id: holder,
                instance_key: "test".to_owned(),
                implementation_pool: ImplementationPool::Dataflow,
                flight_endpoint: "127.0.0.1:32010".parse().expect("address"),
                catalog_capable: true,
                max_concurrent_streams: PositiveMeasurement::new(4).expect("positive"),
                started_at_unix_ms: observed,
                heartbeat_at_unix_ms: observed,
                lease_expires_at_unix_ms: UnixMillis::new(observed.get() + 60_000).expect("expiry"),
            })
            .await
            .expect("register");
        let zero =
            PressureGauge::new(Measurement::ZERO, PositiveMeasurement::new(4).expect("positive")).expect("gauge");
        store
            .publish_pressure(&RichPressureSnapshot {
                instance_id: holder,
                observed_at_unix_ms: observed,
                cpu_utilization_bps: BasisPoints::new(0).expect("bps"),
                rss_bytes: Measurement::ZERO,
                rss_limit_bytes: PositiveMeasurement::new(1).expect("positive"),
                active_streams: zero,
                received_bytes: Measurement::ZERO,
                received_rows: Measurement::ZERO,
                received_batches: Measurement::ZERO,
                buffered_bytes: zero,
                buffered_rows: zero,
                buffered_batches: zero,
                available_permits: PressureGauge::new(
                    Measurement::new(4).expect("measurement"),
                    PositiveMeasurement::new(4).expect("positive"),
                )
                .expect("gauge"),
                pending_commits: zero,
                oldest_buffer_age_ms: Measurement::ZERO,
                delta_pressure_bps: BasisPoints::new(0).expect("bps"),
                quiver_pressure_bps: BasisPoints::new(0).expect("bps"),
                dfe_pressure_bps: BasisPoints::new(0).expect("bps"),
                delta_state: SubsystemState::Ready,
                quiver_state: SubsystemState::Disabled,
                dfe_state: SubsystemState::Ready,
                accepting_deliveries: true,
                tables: Vec::new(),
            })
            .await
            .expect("pressure");
        store
            .claim_lease(&LeaseClaim {
                key: LeaseKey::new(ImplementationPool::Dataflow, table()),
                candidate_instance_id: holder,
                now_unix_ms: observed,
                expires_at_unix_ms: UnixMillis::new(observed.get() + ttl_ms).expect("expiry"),
                minimum_snapshot_at_unix_ms: observed,
                distinct_table_owners: false,
            })
            .await
            .expect("lease")
    }

    fn pdata(lease: &arrowcol_routing::RoutingLease, fencing_token: FencingToken) -> OtapPdata {
        versioned_pdata(lease, fencing_token, SchemaVersion::FIRST)
    }

    fn versioned_pdata(
        lease: &arrowcol_routing::RoutingLease,
        fencing_token: FencingToken,
        target_schema_version: SchemaVersion,
    ) -> OtapPdata {
        let mut envelope = envelope_for(lease);
        envelope.fencing_token = fencing_token;
        envelope.target_schema_version = target_schema_version;
        envelope_pdata(envelope)
    }

    /// Envelope admitted under `lease` by a collector registered with the `test` instance key.
    fn envelope_for(lease: &arrowcol_routing::RoutingLease) -> ArrowcolBatchEnvelope {
        ArrowcolBatchEnvelope {
            publication_id: Some(arrowcol_protocol::PublicationId::new()),
            ingested_at_ms: Some(crate::config::now_unix_millis().expect("stamp")),
            table: table(),
            source_schema_version: SchemaVersion::FIRST,
            target_schema_version: SchemaVersion::FIRST,
            lease_id: lease.lease_id,
            holder_instance_id: lease.holder_instance_id,
            fencing_token: lease.fencing_epoch,
            instance_key: "test".to_owned(),
        }
    }

    fn fixture_batch() -> arrow_array::RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
            ],
        )
        .expect("batch")
    }

    fn envelope_pdata(envelope: ArrowcolBatchEnvelope) -> OtapPdata {
        let records = encode_record_batch(envelope, fixture_batch()).expect("records");
        OtapPdata::new_todo_context(otel_arrow_dfe_pdata_codec::OtapPayload::from_pdata_arrow(records))
    }

    fn partitioned_envelope_pdata(envelope: ArrowcolBatchEnvelope, regions: &[String]) -> OtapPdata {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let rows = u64::try_from(regions.len()).expect("region count fits row ids");
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from_iter_values(0..rows)) as ArrayRef,
                Arc::new(StringArray::from(regions.to_vec())) as ArrayRef,
            ],
        )
        .expect("partitioned batch");
        let records = encode_record_batch(envelope, batch).expect("records");
        OtapPdata::new_todo_context(otel_arrow_dfe_pdata_codec::OtapPayload::from_pdata_arrow(records))
    }

    fn add_file_count(root: &std::path::Path) -> usize {
        std::fs::read_dir(root.join("_delta_log"))
            .expect("Delta log")
            .map(|entry| entry.expect("log entry").path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "json"))
            .map(|path| {
                std::fs::read_to_string(path)
                    .expect("log contents")
                    .lines()
                    .filter(|line| {
                        serde_json::from_str::<serde_json::Value>(line)
                            .expect("action")
                            .get("add")
                            .is_some()
                    })
                    .count()
            })
            .sum()
    }

    fn initialize_region_partition(root: &std::path::Path) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("region", DataType::Utf8, false),
        ]));
        let table = arrow_deltalake::delta::DeltaTable::open_url(
            format!("file://{}/", root.display()).parse().expect("table URL"),
            schema,
            vec!["region".to_owned()],
        )
        .expect("partitioned table");
        drop(table);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn commit_handoff_releases_capacity_but_not_delivery_or_ownership() {
        for (fence, cancel_waiter, undersized, return_data) in [
            (false, false, false, false),
            (true, false, false, false),
            (false, true, false, false),
            (false, false, true, false),
            (false, false, false, true),
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let bytes = arrow_deltalake::record_batch_logical_bytes(&fixture_batch()).expect("logical bytes");
            let limit = if undersized { bytes - 1 } else { bytes };
            let exporter = GenericDeltaExporter::with_batching(
                directory.path().to_path_buf(),
                Arc::clone(&store) as Arc<dyn RoutingStore>,
                arrow_deltalake::commit::CommitOptions {
                    batch_window: std::time::Duration::from_secs(60),
                    max_files_per_commit: 4,
                    max_pending_files: 4,
                    ..Default::default()
                },
                FileBatchConfig {
                    coalesce_publications: true,
                    pipeline_depth: 3,
                    max_concurrent_flushes: 1,
                    max_pending_commit_bytes: limit,
                    global_capacity: BatchCapacity {
                        bytes: 2 * bytes,
                        rows: 4,
                        batches: 2,
                    },
                    per_table_capacity: BatchCapacity {
                        bytes,
                        rows: 2,
                        batches: 1,
                    },
                    max_arrow_memory_per_flush: bytes,
                    max_rows_per_flush: 2,
                    max_batches_per_flush: 1,
                    ..Default::default()
                },
                Arc::new(RuntimeMetrics::new(holder)),
            )
            .expect("exporter");
            let stage = || async {
                let (probe, submitted) = oneshot::channel();
                *exporter.backend.submission_probe.lock().expect("probe") = Some(probe);
                let batch = fixture_batch();
                let column = Arc::downgrade(batch.column(0));
                let records = encode_record_batch(envelope_for(&lease), batch).expect("records");
                let mut feedback =
                    OtapPdata::new_todo_context(otel_arrow_dfe_pdata_codec::OtapPayload::from_pdata_arrow(records));
                if return_data {
                    feedback = feedback.test_subscribe_to(
                        otel_arrow_dfe_engine::Interests::ACKS | otel_arrow_dfe_engine::Interests::RETURN_DATA,
                        otel_arrow_dfe_engine::control::CallData::new(),
                        1,
                    );
                }
                let publication = exporter.stage(feedback.clone()).await.expect("admission");
                assert_eq!(publication.compact_feedback(&mut feedback).is_some(), !return_data);
                assert_eq!(feedback.is_empty(), !return_data);
                submitted.await.expect("final queue handoff");
                (publication, column, feedback)
            };
            let bound = std::time::Duration::from_secs(5);
            let (mut first, first_column, first_feedback) = tokio::time::timeout(bound, stage())
                .await
                .expect("handoff without waiting for commit");
            let release_early = !undersized && !return_data;
            assert_eq!(first_column.upgrade().is_none(), release_early);
            let owner = Arc::clone(exporter.backend.tables.lock().await.get(&table()).expect("table owner"));
            let available = || {
                exporter
                    .backend
                    .pending_commit_budget
                    .0
                    .as_ref()
                    .expect("enabled")
                    .load(Ordering::Relaxed)
            };
            let released = usize::from(release_early);
            assert_eq!(owner.capacity.batches.available_permits(), released);
            assert_eq!(owner.capacity.bytes.available_permits(), released * bytes as usize);
            assert_eq!(exporter.backend.flush_slots.available_permits(), released);
            assert_eq!(exporter.backend.capacity.batches.available_permits(), 1);
            assert_eq!(available(), if release_early { 0 } else { limit });
            assert!(matches!(
                first.receipt.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert!(!delta_version_exists(directory.path(), 1));

            let mut receipts = Vec::new();
            if cancel_waiter {
                drop(first);
                assert_eq!(available(), 0);
            } else {
                receipts.push(first);
            }
            if release_early {
                let (mut second, second_column, _second_feedback) = tokio::time::timeout(bound, stage())
                    .await
                    .expect("second group reused table and flush slot");
                assert!(second_column.upgrade().is_some());
                assert!(matches!(
                    second.receipt.try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ));
                assert_eq!(available(), 0);
                assert_eq!(owner.capacity.batches.available_permits(), 0);
                assert_eq!(exporter.backend.flush_slots.available_permits(), 0);
                assert_eq!(exporter.backend.capacity.batches.available_permits(), 0);
                assert!(exporter.backend.metrics.publication_backlog_snapshot().available);
                receipts.push(second);
            }
            if fence {
                let next = reissue_lease(&store, &lease, holder).await;
                let changed = exporter.stage(envelope_pdata(envelope_for(&next))).await;
                assert!(matches!(changed, Err(ExportFailure::Transient(message)) if message.contains("lease changed")));
            }
            tokio::time::timeout(bound, exporter.backend.flush_pending())
                .await
                .expect("flush deadline")
                .expect("flush");
            for receipt in receipts {
                let result = receipt.wait().await;
                if fence {
                    assert!(matches!(result, Err(ExportFailure::Transient(_))));
                } else {
                    result.expect("durable success");
                }
            }
            assert_eq!(delta_version_exists(directory.path(), 1), !fence);
            assert_eq!(available(), limit);
            assert_eq!(owner.capacity.bytes.available_permits(), bytes as usize);
            assert_eq!(exporter.backend.capacity.batches.available_permits(), 2);
            assert_eq!(exporter.backend.flush_slots.available_permits(), 1);
            assert_eq!(first_feedback.is_empty(), !return_data);
            drop(first_feedback);
            assert!(first_column.upgrade().is_none());
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pipelined_groups_share_commit_and_explicit_flush_waits_for_receipts() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                batch_window: std::time::Duration::from_secs(60),
                max_files_per_commit: 2,
                max_pending_files: 4,
                ..Default::default()
            },
            FileBatchConfig {
                coalesce_publications: true,
                pipeline_depth: 3,
                max_batches_per_flush: 1,
                max_concurrent_flushes: 3,
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        let first = exporter
            .stage(envelope_pdata(envelope_for(&lease)))
            .await
            .expect("first");
        let second = exporter
            .stage(envelope_pdata(envelope_for(&lease)))
            .await
            .expect("second");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            first.wait().await.expect("first commit");
            second.wait().await.expect("second commit");
        })
        .await
        .expect("second group must reach the file cap without waiting for the first receipt");
        let root = directory.path().join("demo/generated/events");
        let log = std::fs::read_to_string(root.join("_delta_log/00000000000000000001.json")).expect("shared commit");
        assert_eq!(log.lines().filter(|line| line.contains("\"add\":")).count(), 2);
        let third = exporter
            .stage(envelope_pdata(envelope_for(&lease)))
            .await
            .expect("third");
        tokio::time::timeout(std::time::Duration::from_secs(5), exporter.backend.flush_pending())
            .await
            .expect("flush must wake submissions prepared after the barrier")
            .expect("explicit barrier");
        third.wait().await.expect("barrier completed publication");
        assert_eq!(add_file_count(&root), 3);
        assert_eq!(exporter.backend.capacity.batches.available_permits(), 4096);
        let metrics = exporter.backend.metrics.prometheus();
        for state in ["pipeline", "flush_wait", "flush_slot", "preparing", "commit_wait"] {
            assert!(metrics.contains(&format!("arrowcol_exporter_group_occupancy{{state=\"{state}\"}} 0")));
        }
    }

    async fn assert_dispatched_boundary(evolve_physical_schema: bool, prior_error: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                batch_window: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            FileBatchConfig {
                coalesce_publications: true,
                pipeline_depth: 3,
                max_batches_per_flush: 1,
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        let (submitted, admitted) = oneshot::channel();
        *exporter.backend.submission_probe.lock().expect("submission probe") = Some(submitted);
        let mut first = exporter
            .stage(envelope_pdata(envelope_for(&lease)))
            .await
            .expect("first");
        let root = directory.path().join("demo/generated/events");
        tokio::time::timeout(std::time::Duration::from_secs(3), admitted)
            .await
            .expect("first group reached the commit actor")
            .expect("submission probe");
        assert!(matches!(
            first.receipt.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let snapshot = exporter.backend.metrics.prometheus();
        assert!(snapshot.contains("arrowcol_exporter_group_occupancy{state=\"commit_wait\"} 1"));
        assert!(snapshot.contains("arrowcol_exporter_group_occupancy{state=\"flush_slot\"} 1"));
        assert!(!root.join("_delta_log/00000000000000000001.json").exists());
        let mut envelope = envelope_for(&lease);
        if !evolve_physical_schema || prior_error {
            envelope.target_schema_version = SchemaVersion::new(2).expect("version");
        }
        let mut batch = fixture_batch();
        if evolve_physical_schema {
            let mut fields = batch.schema().fields().to_vec();
            fields.push(Arc::new(Field::new("new_value", DataType::Utf8, true)));
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(StringArray::from(vec![Some("new"), None])));
            batch = arrow_array::RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("evolved");
        }
        let second = if prior_error {
            let owner = Arc::clone(exporter.backend.tables.lock().await.get(&table()).expect("owner"));
            let rows = batch.num_rows() as u64;
            let bytes = arrow_deltalake::record_batch_logical_bytes(&batch).expect("bytes");
            let capacity = Box::new([
                exporter.backend.capacity.acquire(rows, bytes).await.expect("capacity"),
                owner.capacity.acquire(rows, bytes).await.expect("table capacity"),
            ]);
            let (reply, receipt) = oneshot::channel();
            let accepted = Instant::now();
            let publication_id = envelope.publication_id.expect("id");
            let backlog_token = exporter
                .backend
                .metrics
                .publication_backlog_start(publication_id, rows, bytes, accepted.into_std())
                .expect("backlog admission");
            let queued = QueuedBatch {
                compact_feedback: false,
                ingested_at_ms: envelope.ingested_at_ms.expect("stamp"),
                batch,
                target_schema_version: envelope.target_schema_version.get(),
                rows,
                bytes,
                accepted,
                completion: BatchCompletion {
                    capacity,
                    publication_id,
                    backlog_token: Some(backlog_token),
                    metrics: Arc::clone(&exporter.backend.metrics),
                    reply: Some(reply),
                    submitted: None,
                    _pending_owner: owner.begin(LeaseEvidence::from_envelope(&envelope)).expect("admitted"),
                    _backlog_capacity: Arc::clone(&exporter.backend.backlog_capacity),
                },
            };
            reissue_lease(&store, &lease, CollectorInstanceId::new()).await;
            owner
                .sender
                .send(WorkerCommand::Batch(queued))
                .await
                .expect("admitted boundary");
            PendingDelta {
                receipt,
                release: None,
                feedback_identity: None,
            }
        } else {
            let records = encode_record_batch(envelope, batch).expect("records");
            exporter
                .stage(OtapPdata::new_todo_context(
                    otel_arrow_dfe_pdata_codec::OtapPayload::from_pdata_arrow(records),
                ))
                .await
                .expect("second")
        };
        let first_result = tokio::time::timeout(std::time::Duration::from_secs(3), first.wait())
            .await
            .expect("dispatched boundary flush");
        if prior_error {
            assert!(first_result.is_err());
            assert!(
                tokio::time::timeout(std::time::Duration::from_secs(3), second.wait())
                    .await
                    .expect("boundary failure")
                    .is_err()
            );
            assert!(!root.join("_delta_log/00000000000000000001.json").exists());
            assert_eq!(exporter.backend.capacity.batches.available_permits(), 4096);
            let snapshot = exporter.backend.metrics.publication_backlog_snapshot();
            assert!(snapshot.available, "{:?}", snapshot.unknown_reason);
            assert_eq!((snapshot.publications, snapshot.rows), (Some(0), Some(0)));
            return;
        }
        first_result.expect("old schema committed before evolution");
        exporter.backend.start_draining().await;
        tokio::time::timeout(std::time::Duration::from_secs(3), second.wait())
            .await
            .expect("drain")
            .expect("new schema committed");
        assert_eq!(add_file_count(&root), 2);
        assert_eq!(exporter.backend.capacity.batches.available_permits(), 4096);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatched_version_boundary_drains() {
        assert_dispatched_boundary(false, false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatched_schema_boundary_drains() {
        assert_dispatched_boundary(true, false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dispatched_boundary_propagates_prior_error() {
        assert_dispatched_boundary(true, true).await;
    }

    fn coalescing_exporter(
        directory: &std::path::Path,
        store: &Arc<MemoryRoutingStore>,
        holder: CollectorInstanceId,
        max_pending_commit_bytes: u64,
    ) -> GenericDeltaExporter {
        GenericDeltaExporter::with_batching(
            directory.to_path_buf(),
            Arc::clone(store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                max_files_per_commit: 1,
                max_pending_files: 2,
                ..Default::default()
            },
            FileBatchConfig {
                coalesce_publications: true,
                max_pending_commit_bytes,
                max_batches_per_flush: 16,
                max_age: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("coalescing exporter")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn coalesced_publications_split_over_commit_cap_at_identity_boundaries_and_replay() {
        for budget in [0, 64 * 1024 * 1024] {
            let directory = tempfile::tempdir().expect("directory");
            let root = directory.path().join("demo/generated/events");
            initialize_region_partition(&root);
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let exporter = coalescing_exporter(directory.path(), &store, holder, budget);
            let first = partitioned_envelope_pdata(envelope_for(&lease), &["north".to_owned()]);
            let second = partitioned_envelope_pdata(envelope_for(&lease), &["south".to_owned()]);
            let first_receipt = exporter.stage(first.clone()).await.expect("first publication");
            let second_receipt = exporter.stage(second.clone()).await.expect("second publication");
            exporter.backend.flush_pending().await.expect("flush");
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                first_receipt.wait().await?;
                second_receipt.wait().await
            })
            .await
            .expect("split group commits")
            .expect("both publications commit");
            assert_eq!(add_file_count(&root), 2);

            let first_replay = exporter.stage(first).await.expect("first replay");
            let second_replay = exporter.stage(second).await.expect("second replay");
            exporter.backend.flush_pending().await.expect("replay flush");
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                first_replay.wait().await?;
                second_replay.wait().await
            })
            .await
            .expect("replay resolves")
            .expect("replays deduplicate");
            assert_eq!(add_file_count(&root), 2);
            if let Some(remaining) = &exporter.backend.pending_commit_budget.0 {
                assert_eq!(remaining.load(Ordering::Relaxed), budget);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn coalesced_single_publication_over_cap_stops_without_finalizing_delivery() {
        let directory = tempfile::tempdir().expect("directory");
        let root = directory.path().join("demo/generated/events");
        initialize_region_partition(&root);
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = coalescing_exporter(directory.path(), &store, holder, 64 * 1024 * 1024);
        let regions = (0..256).map(|value| format!("region-{value}")).collect::<Vec<_>>();
        let receipt = exporter
            .stage(partitioned_envelope_pdata(envelope_for(&lease), &regions))
            .await
            .expect("stage high-cardinality publication");
        exporter.backend.flush_pending().await.expect("flush");
        let error = tokio::time::timeout(std::time::Duration::from_secs(5), receipt.wait())
            .await
            .expect("capacity failure is bounded")
            .expect_err("one logical publication must not be split");
        assert!(matches!(error, ExportFailure::TerminalConfiguration(_)), "{error}");
        assert!(
            !error.permanent(),
            "terminal capacity errors must not reject durable input"
        );
        assert!(error.to_string().contains("at least 2 files"), "{error}");
        assert_eq!(add_file_count(&root), 0, "preflight rejection must write no output");
    }

    fn native_durable_buffer(
        runtime: &otel_arrow_dfe_engine::testing::processor::TestRuntime<OtapPdata>,
        path: &std::path::Path,
        deployment_generation: u64,
    ) -> otel_arrow_dfe_engine::processor::ProcessorWrapper<OtapPdata> {
        use otel_arrow_dfe_core_nodes::processors::durable_buffer_processor::{
            DURABLE_BUFFER_URN, create_durable_buffer,
        };
        use otel_arrow_dfe_engine::config::ProcessorConfig;
        use otel_arrow_dfe_engine::context::ControllerContext;
        use otel_arrow_dfe_engine::testing::test_node;

        let controller = ControllerContext::new(runtime.metrics_registry());
        let context = controller.pipeline_context_with_generation(
            "capacity-retention".into(),
            "test".into(),
            0,
            1,
            0,
            deployment_generation,
        );
        let mut config = NodeUserConfig::new_processor_config(DURABLE_BUFFER_URN);
        config.config = serde_json::json!({
            "path": path,
            "retention_size_cap": "256 MiB",
            "poll_interval": "10ms",
            "max_segment_open_duration": "1ms",
            "wal_flush_interval": "1ms"
        });
        create_durable_buffer(
            context,
            test_node("durable"),
            Arc::new(config),
            &ProcessorConfig::new("durable"),
            &otel_arrow_dfe_engine::capability::registry::Capabilities::empty(),
        )
        .expect("native durable buffer")
    }

    async fn next_durable_batch(
        context: &mut otel_arrow_dfe_engine::testing::processor::TestContext<OtapPdata>,
    ) -> OtapPdata {
        for _ in 0..100 {
            context
                .process(Message::Control(NodeControlMsg::TimerTick {}))
                .await
                .expect("durable tick");
            let mut output = context.drain_pdata().await;
            if !output.is_empty() {
                assert_eq!(output.len(), 1);
                return output.remove(0);
            }
            context.sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("native Quiver did not produce the retained publication");
    }

    #[test]
    fn coalesced_capacity_node_error_preserves_native_quiver_for_restart() {
        use otel_arrow_dfe_engine::Interests;
        use otel_arrow_dfe_engine::control::{
            PipelineCompletionMsg, pipeline_completion_msg_channel, runtime_ctrl_msg_channel,
        };
        use otel_arrow_dfe_engine::local::message::LocalReceiver;
        use otel_arrow_dfe_engine::message::Receiver;
        use otel_arrow_dfe_engine::node::NodeWithPDataReceiver;
        use otel_arrow_dfe_engine::testing::processor::TestRuntime;
        use otel_arrow_dfe_engine::testing::{create_not_send_channel, test_node, test_pipeline_runtime_services};

        let directory = tempfile::tempdir().expect("directory");
        let durable_path = directory.path().join("DurableData");
        let root = directory.path().join("demo/generated/events");
        initialize_region_partition(&root);
        let original = Arc::new(Mutex::new(None));
        let first_original = Arc::clone(&original);
        let first_directory = directory.path().to_path_buf();
        let runtime = TestRuntime::new();
        let processor = native_durable_buffer(&runtime, &durable_path, 0);
        let reporter = runtime.metrics_reporter();
        runtime
            .set_processor(processor)
            .run_test(move |mut context| async move {
                let (buffer_completions, _buffer_feedback) = pipeline_completion_msg_channel(10);
                context.set_pipeline_completion_sender(buffer_completions);
                let store = Arc::new(MemoryRoutingStore::default());
                let holder = CollectorInstanceId::new();
                let lease = lease(&store, holder).await;
                let envelope = envelope_for(&lease);
                *first_original.lock().expect("original envelope") = Some(envelope.clone());
                let input = partitioned_envelope_pdata(envelope, &["north".to_owned(), "south".to_owned()]);
                context.process(Message::PData(input)).await.expect("durable admission");
                let durable = next_durable_batch(&mut context).await;

                let metrics = durable_metrics(holder, Some("test"));
                metrics.durable_backlog_admitted(&table(), 2, 32);
                let exporter = GenericDeltaExporter::with_batching(
                    first_directory.clone(),
                    store as Arc<dyn RoutingStore>,
                    arrow_deltalake::commit::CommitOptions {
                        max_files_per_commit: 1,
                        max_pending_files: 2,
                        ..Default::default()
                    },
                    FileBatchConfig {
                        coalesce_publications: true,
                        max_batches_per_flush: 1,
                        ..Default::default()
                    },
                    Arc::clone(&metrics),
                )
                .expect("exporter");
                let config = NodeUserConfig::new_exporter_config(ARROW_DELTALAKE_EXPORTER_URN);
                let mut wrapper = ExporterWrapper::local(
                    exporter,
                    test_node("capacity-exporter"),
                    Arc::new(config),
                    &ExporterConfig::new("capacity-exporter"),
                );
                let (sender, receiver) = create_not_send_channel(2);
                wrapper
                    .set_pdata_receiver(test_node("durable"), Receiver::Local(LocalReceiver::mpsc(receiver)))
                    .expect("exporter input");
                sender.send(durable).expect("forward durable bundle");
                let (runtime_control, _runtime_feedback) = runtime_ctrl_msg_channel(10);
                let (completions, mut feedback) = pipeline_completion_msg_channel(10);
                let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::select! {
                        result = wrapper.start(
                            runtime_control,
                            completions,
                            reporter,
                            Interests::empty(),
                            test_pipeline_runtime_services(),
                        ) => result,
                        message = feedback.recv() => {
                            let message = message.expect("exporter feedback");
                            let message = match message {
                                PipelineCompletionMsg::DeliverAck { ack } => NodeControlMsg::Ack(ack),
                                PipelineCompletionMsg::DeliverNack { nack } => NodeControlMsg::Nack(nack),
                            };
                            context.process(Message::Control(message)).await.expect("native feedback");
                            panic!("capacity failure must not resolve or retry native Quiver input");
                        }
                    }
                })
                .await
                .expect("capacity failure must terminate the exporter without retry");
                assert!(
                    matches!(
                        result,
                        Err(Error::ExporterError {
                            kind: ExporterErrorKind::Configuration,
                            ..
                        })
                    ),
                    "capacity failure must surface as a terminal configuration error: {:?}",
                    result.as_ref().err()
                );
                assert!(
                    feedback.try_recv().is_err(),
                    "terminal capacity errors must not send ACK, permanent NACK, or retry NACK"
                );
                assert!(
                    metrics
                        .prometheus()
                        .contains("arrowcol_dataflow_durable_backlog_batches 1\n"),
                    "unresolved durable input must remain in backlog accounting"
                );
                context
                    .process(Message::Control(NodeControlMsg::TimerTick {}))
                    .await
                    .expect("post-error tick");
                assert!(context.drain_pdata().await.is_empty(), "held bundle must not hot-retry");
                assert_eq!(add_file_count(&first_directory.join("demo/generated/events")), 0);
                // Match a failing data-path task: drop the processor without a graceful ACK/drain.
            })
            .validate(|_| async {});

        let runtime = TestRuntime::new();
        // A restart is a new deployment generation even though the WAL path and node identity persist.
        let processor = native_durable_buffer(&runtime, &durable_path, 1);
        runtime
            .set_processor(processor)
            .run_test(move |mut context| async move {
                let recovered = next_durable_batch(&mut context).await;
                let (_, payload) = recovered.into_parts();
                let Ok(records) = payload.into_pdata_arrow() else {
                    panic!("recovered publication lost its Arrow representation");
                };
                let decoded = decode_record_set(*records).expect("recovered envelope");
                assert_eq!(decoded.len(), 1);
                assert_eq!(
                    Some(&decoded[0].envelope),
                    original.lock().expect("original envelope").as_ref(),
                    "restart must retain the exact publication identity, admission stamp, and lease"
                );
                assert_eq!(decoded[0].batch.num_rows(), 2);
                assert_eq!(
                    decoded[0].batch.column(1).as_any().downcast_ref::<StringArray>(),
                    Some(&StringArray::from(vec!["north", "south"])),
                    "restart must recover every original row, not just transaction metadata"
                );
                context
                    .process(Message::Control(NodeControlMsg::Shutdown {
                        deadline: std::time::Instant::now(),
                        reason: "retention verified".to_owned(),
                    }))
                    .await
                    .expect("recovered shutdown");
            })
            .validate(|_| async {});
    }

    /// Re-issues the table lease with a new lineage and the next epoch, as a reclaim, transfer, or
    /// crash succession does.
    async fn reissue_lease(
        store: &Arc<MemoryRoutingStore>,
        previous: &arrowcol_routing::RoutingLease,
        holder: CollectorInstanceId,
    ) -> arrowcol_routing::RoutingLease {
        let next = arrowcol_routing::RoutingLease {
            lease_id: LeaseId::new(),
            holder_instance_id: holder,
            fencing_epoch: previous.fencing_epoch.next().expect("next epoch"),
            lease_version: previous.lease_version + 1,
            ..previous.clone()
        };
        store.insert_lease(next.clone()).await.expect("re-issued lease");
        next
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn exporter_refreshes_catalog_adaptive_grouping_without_changing_publication_identity() -> anyhow::Result<()>
    {
        let fixture = tempfile::tempdir()?;
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let mut batching = FileBatchConfig {
            max_age: std::time::Duration::from_secs(60),
            ..Default::default()
        };
        batching.adaptive_file.min_input_bytes = 1;
        batching.adaptive_file.max_input_bytes = 1;
        let exporter = GenericDeltaExporter::with_batching(
            fixture.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            batching,
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .map_err(anyhow::Error::msg)?;
        let first = exporter.stage(envelope_pdata(envelope_for(&lease))).await?;
        tokio::time::timeout(std::time::Duration::from_secs(3), first.wait()).await??;
        let path = fixture.path().join("demo/generated/events");
        let alter = |input: &str| set_writer_input_policy(&path, input);
        tokio::task::block_in_place(|| alter("1024"))?;
        let retry = envelope_for(&lease);
        let publication = exporter.stage(envelope_pdata(retry.clone())).await?;
        let mut pending = Box::pin(publication.wait());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut pending)
                .await
                .is_err(),
            "table policy must override the process's one-byte immediate flush"
        );
        let log = path.join("_delta_log");
        let additions = || -> anyhow::Result<usize> {
            let mut count = 0;
            for entry in std::fs::read_dir(&log)? {
                let path = entry?.path();
                if path.extension().is_some_and(|ext| ext == "json") {
                    for line in std::fs::read_to_string(path)?.lines() {
                        if serde_json::from_str::<serde_json::Value>(line)?.get("add").is_some() {
                            count += 1;
                        }
                    }
                }
            }
            Ok(count)
        };
        assert_eq!(additions()?, 1);
        tokio::task::block_in_place(|| alter("1"))?;
        let next = exporter.stage(envelope_pdata(envelope_for(&lease))).await?;
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            pending.await?;
            next.wait().await
        })
        .await??;
        assert_eq!(
            additions()?,
            3,
            "same owner refreshed policy and committed two independent receipt files"
        );
        let replay = exporter.stage(envelope_pdata(retry)).await?;
        tokio::time::timeout(std::time::Duration::from_secs(3), replay.wait()).await??;
        assert_eq!(
            additions()?,
            3,
            "policy change must not change publication replay identity"
        );
        Ok(())
    }

    fn set_writer_input_policy(path: &std::path::Path, input: &str) -> anyhow::Result<()> {
        let url = format!("file://{}/", path.display()).parse()?;
        let catalog = arrow_deltalake::delta::DeltaTable::open_catalog(url)?;
        let snapshot = catalog.catalog_snapshot()?.expect("catalog table");
        let mut props = snapshot.properties;
        props.insert("catalog.schemaHistory".into(), "[]".into());
        for (key, value) in [
            ("arrowcol.writer.targetFileSize", "262144"),
            ("arrowcol.writer.minInputSize", input),
            ("arrowcol.writer.maxInputSize", input),
            ("arrowcol.writer.coldStartParquetRatio", "0.5"),
            ("arrowcol.writer.ewmaWeight", "0.4"),
            ("arrowcol.writer.minParquetRatio", "0.1"),
            ("arrowcol.writer.maxParquetRatio", "2"),
        ] {
            props.insert(key.into(), value.into());
        }
        catalog.commit_catalog(
            Some(snapshot.version),
            snapshot.schema,
            snapshot.partition_columns,
            props,
            snapshot.comment,
        )?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn exporter_reuses_adaptive_policy_within_refresh_interval() -> anyhow::Result<()> {
        let fixture = tempfile::tempdir()?;
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let mut batching = FileBatchConfig {
            max_age: std::time::Duration::from_secs(60),
            adaptive_policy_refresh_interval: std::time::Duration::from_secs(3600),
            ..Default::default()
        };
        batching.adaptive_file.min_input_bytes = 1;
        batching.adaptive_file.max_input_bytes = 1;
        let exporter = GenericDeltaExporter::with_batching(
            fixture.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            batching,
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .map_err(anyhow::Error::msg)?;
        let first = exporter.stage(envelope_pdata(envelope_for(&lease))).await?;
        tokio::time::timeout(std::time::Duration::from_secs(3), first.wait()).await??;
        let path = fixture.path().join("demo/generated/events");
        tokio::task::block_in_place(|| set_writer_input_policy(&path, "1024"))?;
        let next = exporter.stage(envelope_pdata(envelope_for(&lease))).await?;
        tokio::time::timeout(std::time::Duration::from_secs(3), next.wait())
            .await
            .map_err(|_| anyhow::anyhow!("cached one-byte policy must flush before the refresh interval elapses"))??;
        Ok(())
    }

    fn delta_version_exists(directory: &std::path::Path, version: u64) -> bool {
        directory
            .join(format!("demo/generated/events/_delta_log/{version:020}.json"))
            .exists()
    }

    fn durable_metrics(holder: CollectorInstanceId, instance_key: Option<&str>) -> Arc<RuntimeMetrics> {
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        metrics.configure_receiver(4, u64::MAX / 4, 1_000_000, 1_000, 16, 4);
        if let Some(instance_key) = instance_key {
            metrics.configure_admission(instance_key, true).expect("admission mode");
        }
        metrics
    }

    fn fast_exporter(
        directory: &std::path::Path,
        store: &Arc<MemoryRoutingStore>,
        metrics: &Arc<RuntimeMetrics>,
    ) -> GenericDeltaExporter {
        GenericDeltaExporter::with_store(
            directory.to_path_buf(),
            Arc::clone(store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                max_files_per_commit: 1,
                max_pending_files: 2,
                ..Default::default()
            },
            Arc::clone(metrics),
        )
        .expect("exporter")
    }

    /// Scenario: A deployment chooses an ADLS URI instead of a local root.
    /// Guarantees: Strict exporter validation preserves the URI and its table
    /// suffix, while still rejecting relative local paths.
    #[test]
    fn exporter_config_accepts_adls_root_without_local_path_rewriting() {
        let uri = "abfss://container@account.dfs.core.windows.net/prefix";
        let value = serde_json::json!({"base_path": uri, "routing": {"type": "memory"}});
        validate_exporter_config(&value).expect("ADLS root");
        let config: DeltaExporterConfig = parse_config(&value).expect("config");
        assert_eq!(
            table_path(&config.base_path, &table()).to_string_lossy(),
            format!("{uri}/demo/generated/events")
        );
        let relative = serde_json::json!({"base_path": "relative/root", "routing": {"type": "memory"}});
        assert!(validate_exporter_config(&relative).is_err());
    }

    fn metric_total(exposition: &str, prefix: &str, label: &str) -> u64 {
        exposition
            .lines()
            .filter(|line| line.starts_with(prefix) && line.contains(label))
            .filter_map(|line| line.split_whitespace().last()?.parse::<u64>().ok())
            .sum()
    }

    /// Scenario: Durable replay regroups a publication after equal independent
    /// payloads have already committed.
    /// Guarantees: Only the original publication UUID is deduplicated; each
    /// independent admission retains its logical transaction and timestamp even
    /// when opt-in coalescing shares the physical file.
    #[tokio::test]
    async fn replay_identity_is_independent_of_flush_grouping() {
        for (coalesce_publications, max_pending_commit_bytes) in [
            (false, 0),
            (false, 64 * 1024 * 1024),
            (true, 0),
            (true, 64 * 1024 * 1024),
        ] {
            let directory = tempfile::tempdir().expect("directory");
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let runtime_metrics = Arc::new(RuntimeMetrics::new(holder));
            let before = runtime_metrics.prometheus();
            let before_explicit_flushes =
                metric_total(&before, "arrowcol_pipeline_flushes_total{", "reason=\"explicit\"");
            let before_commits = metric_total(
                &before,
                "arrowcol_pipeline_stage_duration_seconds_count{",
                "stage=\"commit\"",
            );
            let before_submission_waits = metric_total(
                &before,
                "arrowcol_pipeline_submission_wait_seconds_count{",
                "component=\"arrowcol-dataflow-rust\"",
            );
            let before_files = metric_total(
                &before,
                "arrowcol_parquet_file_rows_count{",
                "component=\"arrowcol-dataflow-rust\"",
            );
            let exporter = GenericDeltaExporter::with_batching(
                directory.path().to_path_buf(),
                store as Arc<dyn RoutingStore>,
                arrow_deltalake::commit::CommitOptions {
                    batch_window: std::time::Duration::from_millis(5),
                    ..Default::default()
                },
                FileBatchConfig {
                    coalesce_publications,
                    max_pending_commit_bytes,
                    max_age: std::time::Duration::from_secs(60),
                    ..Default::default()
                },
                Arc::clone(&runtime_metrics),
            )
            .expect("exporter");
            let original = envelope_for(&lease);
            let mut independent = original.clone();
            independent.publication_id = Some(arrowcol_protocol::PublicationId::new());
            let first = exporter.stage(envelope_pdata(original.clone())).await.expect("first");
            let second = exporter.stage(envelope_pdata(independent)).await.expect("independent");
            let same_group_replay = exporter
                .stage(envelope_pdata(original.clone()))
                .await
                .expect("same-group replay");
            let pending = runtime_metrics.publication_backlog_snapshot();
            assert!(pending.available);
            assert_eq!(pending.publications, Some(2));
            assert_eq!(pending.rows, Some(4));
            assert!(pending.logical_bytes.is_some_and(|bytes| bytes > 0));
            assert!(pending.oldest_age.is_some());
            exporter.backend.flush_pending().await.expect("group flush");
            first.wait().await.expect("first published");
            second.wait().await.expect("independent published");
            same_group_replay.wait().await.expect("same-group replay deduplicated");
            let settled = runtime_metrics.publication_backlog_snapshot();
            assert!(settled.available);
            assert_eq!(settled.publications, Some(0));
            assert_eq!(settled.rows, Some(0));
            assert_eq!(settled.logical_bytes, Some(0));
            assert_eq!(settled.oldest_age, Some(std::time::Duration::ZERO));
            let replay = exporter.stage(envelope_pdata(original)).await.expect("replay");
            let replaying = runtime_metrics.publication_backlog_snapshot();
            assert_eq!(replaying.publications, Some(1));
            assert_eq!(replaying.rows, Some(2));
            exporter.backend.flush_pending().await.expect("replay flush");
            replay.wait().await.expect("idempotent replay");
            let exposition = runtime_metrics.prometheus();
            let expected_files = if coalesce_publications { 1 } else { 2 };
            let expected_submissions = if coalesce_publications { 2 } else { 3 };
            assert!(
                metric_total(&exposition, "arrowcol_pipeline_flushes_total{", "reason=\"explicit\"")
                    >= before_explicit_flushes + 2,
                "explicit flush reason must be emitted for both grouping modes"
            );
            assert!(
                metric_total(
                    &exposition,
                    "arrowcol_pipeline_stage_duration_seconds_count{",
                    "stage=\"commit\""
                ) > before_commits,
                "one durable commit duration must be emitted per physical commit"
            );
            assert!(
                metric_total(
                    &exposition,
                    "arrowcol_pipeline_submission_wait_seconds_count{",
                    "component=\"arrowcol-dataflow-rust\""
                ) >= before_submission_waits + expected_submissions,
                "commit-worker submission wait must be measured separately from durable commit"
            );
            assert!(
                metric_total(
                    &exposition,
                    "arrowcol_parquet_file_rows_count{",
                    "component=\"arrowcol-dataflow-rust\""
                ) >= before_files + expected_files,
                "only newly committed physical files must be recorded"
            );
            let adds = std::fs::read_dir(directory.path().join("demo/generated/events/_delta_log"))
                .expect("log")
                .map(|entry| entry.expect("log entry").path())
                .filter(|path| path.extension().is_some_and(|extension| extension == "json"))
                .map(|path| {
                    std::fs::read_to_string(path)
                        .expect("read log")
                        .lines()
                        .filter(|line| {
                            serde_json::from_str::<serde_json::Value>(line)
                                .expect("JSON")
                                .get("add")
                                .is_some()
                        })
                        .count()
                })
                .sum::<usize>();
            assert_eq!(
                adds,
                if coalesce_publications { 1 } else { 2 },
                "replay must not duplicate physical output"
            );
            let settled = runtime_metrics.publication_backlog_snapshot();
            assert!(settled.available);
            assert_eq!(settled.publications, Some(0));
            assert_eq!(settled.rows, Some(0));
            assert_eq!(settled.logical_bytes, Some(0));
            assert_eq!(settled.oldest_age, Some(std::time::Duration::ZERO));
        }
    }

    /// Scenario: Legacy durable pdata has no stable identity or ingestion time.
    /// Guarantees: It is retained for reconciliation, not restamped, dropped,
    /// acknowledged, or published as a new independent submission.
    #[tokio::test]
    async fn legacy_replay_without_identity_is_refused_transiently() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = fast_exporter(directory.path(), &store, &Arc::new(RuntimeMetrics::new(holder)));
        let mut legacy = envelope_for(&lease);
        legacy.publication_id = None;
        legacy.ingested_at_ms = None;
        let result = exporter.stage(envelope_pdata(legacy)).await;
        assert!(
            matches!(result, Err(ExportFailure::Transient(message)) if message.contains("operator reconciliation"))
        );
        assert!(!directory.path().join("demo/generated/events/_delta_log").exists());
    }

    #[tokio::test]
    async fn catalog_partitions_publish_all_rows_and_replay_across_commit_waves() {
        let directory = tempfile::tempdir().expect("directory");
        let root = directory.path().join("demo/generated/events");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("bucket", DataType::Int32, false),
        ]));
        let table = arrow_deltalake::delta::DeltaTable::open_url(
            format!("file://{}/", root.display()).parse().expect("url"),
            Arc::clone(&schema),
            vec!["region".to_owned(), "bucket".to_owned()],
        )
        .expect("partitioned table");
        drop(table);
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        let exporter = GenericDeltaExporter::with_store(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                max_files_per_commit: 1,
                max_pending_files: 2,
                ..Default::default()
            },
            Arc::clone(&metrics),
        )
        .expect("exporter");
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![0, 1, 2, 3, 4, 5, 6, 7])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    Some("US/East"),
                    None,
                    Some("US/East"),
                    Some("EU"),
                    None,
                    Some("EU"),
                    Some("US/East"),
                    None,
                ])) as ArrayRef,
                Arc::new(arrow_array::Int32Array::from(vec![1, 1, 2, 1, 1, 1, 1, 1])) as ArrayRef,
            ],
        )
        .expect("batch");
        let envelope = envelope_for(&lease);
        let partial = arrow_deltalake::delta::DeltaTable::open(&root).expect("partial writer");
        let mut files = partial
            .new_partitioned_publication_files(
                batch.clone(),
                format!(
                    "arrowcol.publication.{}",
                    envelope.publication_id.expect("publication id")
                ),
                0,
                i64::try_from(envelope.ingested_at_ms.expect("stamp").get()).expect("stamp"),
            )
            .expect("partitioned files")
            .into_iter();
        let (mut first, first_batch) = files.next().expect("first partition");
        first.write(&first_batch).await.expect("partial write");
        first.finish().await.expect("partial commit");
        drop(files);
        drop(partial);
        let records = encode_record_batch(envelope, batch).expect("records");
        let pdata = OtapPdata::new_todo_context(otel_arrow_dfe_pdata_codec::OtapPayload::from_pdata_arrow(records));
        exporter.export(pdata.clone()).await.expect("partition publication");
        exporter.export(pdata).await.expect("replay");
        let mut rows = 0;
        let mut committed_ids = Vec::new();
        let mut partitions = std::collections::BTreeMap::new();
        let mut transaction_ids = std::collections::BTreeSet::new();
        for log in std::fs::read_dir(root.join("_delta_log")).expect("logs") {
            let path = log.expect("entry").path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            for line in std::fs::read_to_string(path).expect("log").lines() {
                let action: serde_json::Value = serde_json::from_str(line).expect("action");
                if let Some(txn) = action.get("txn") {
                    transaction_ids.insert(txn["appId"].as_str().expect("app id").to_owned());
                }
                if let Some(add) = action.get("add") {
                    let stats: serde_json::Value =
                        serde_json::from_str(add["stats"].as_str().expect("stats")).expect("parsed stats");
                    let count = stats["numRecords"].as_u64().expect("rows");
                    rows += count;
                    let values = &add["partitionValues"];
                    let key = (
                        values["region"].as_str().map(str::to_owned),
                        values["bucket"].as_str().expect("bucket").to_owned(),
                    );
                    let region = key
                        .0
                        .as_deref()
                        .unwrap_or("__HIVE_DEFAULT_PARTITION__")
                        .replace('/', "%2F");
                    let filename = add["path"]
                        .as_str()
                        .expect("path")
                        .rsplit('/')
                        .next()
                        .expect("filename");
                    let path = root.join(format!("bucket={}/region={region}/{filename}", key.1));
                    let reader =
                        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).expect("committed parquet"))
                            .expect("reader")
                            .build()
                            .expect("build");
                    for batch in reader {
                        let batch = batch.expect("read committed data");
                        assert_eq!(
                            batch.num_columns(),
                            1,
                            "partition columns belong in Delta metadata, not the physical data"
                        );
                        committed_ids.extend_from_slice(
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<arrow_array::Int64Array>()
                                .expect("ids")
                                .values(),
                        );
                    }
                    assert!(
                        partitions.insert(key, count).is_none(),
                        "replay duplicated a partition Add"
                    );
                }
            }
        }
        assert_eq!(
            rows, 8,
            "admission alone is insufficient; every row must have a committed Add"
        );
        assert_eq!(partitions.len(), 4);
        assert_eq!(partitions[&(None, "1".to_owned())], 3);
        assert_eq!(partitions[&(Some("US/East".to_owned()), "1".to_owned())], 2);
        assert_eq!(partitions[&(Some("US/East".to_owned()), "2".to_owned())], 1);
        assert_eq!(partitions[&(Some("EU".to_owned()), "1".to_owned())], 2);
        assert_eq!(
            transaction_ids.len(),
            4,
            "each key must be independently replay-safe across commit waves"
        );
        committed_ids.sort_unstable();
        assert_eq!(
            committed_ids,
            (0..8).collect::<Vec<i64>>(),
            "partial commit and replay must neither lose nor duplicate row values"
        );
        assert!(root.join("bucket=1/region=US%2FEast").is_dir());
        assert!(root.join("bucket=1/region=__HIVE_DEFAULT_PARTITION__").is_dir());
        assert!(!root.join("bucket=1/region=US").exists());
    }

    /// Scenario: A generated non-OTAP Arrow schema reaches the generic Delta exporter.
    /// Guarantees: The original fields and values are written without OTAP normalization.
    #[tokio::test]
    async fn writes_generic_delta_output() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        let exporter = GenericDeltaExporter::with_store(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                max_files_per_commit: 1,
                max_pending_files: 2,
                ..Default::default()
            },
            Arc::clone(&metrics),
        )
        .expect("exporter");

        exporter
            .export(pdata(&lease, lease.fencing_epoch))
            .await
            .expect("export");

        let data_file = std::fs::read_dir(directory.path().join("demo/generated/events"))
            .expect("table")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .find(|path| path.extension().is_some_and(|extension| extension == "parquet"))
            .expect("parquet");
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(data_file).expect("file"))
            .expect("reader")
            .build()
            .expect("build");
        let batch = reader.next().expect("batch").expect("read");
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "value");
        assert_eq!(batch.num_rows(), 2);
        let pressure = serde_json::to_value(metrics.pressure().expect("pressure")).expect("pressure JSON");
        assert_eq!(pressure["table_versions"][0]["source_schema_version"], 1);
        assert_eq!(pressure["table_versions"][0]["target_schema_version"], 1);
        assert_eq!(pressure["table_versions"][0]["last_delta_version"], 1);
    }

    /// Scenario: The authoritative lease moves to another collector after a batch was staged under the
    /// current lease.
    /// Guarantees: The commit-boundary fence fails the publication transiently before a Delta log
    /// version becomes visible.
    #[tokio::test]
    async fn stale_fence_blocks_publication() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            FileBatchConfig {
                max_age: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        let publication = exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("stage");
        reissue_lease(&store, &lease, CollectorInstanceId::new()).await;
        exporter.backend.start_draining().await;

        let error = tokio::time::timeout(std::time::Duration::from_secs(3), publication.wait())
            .await
            .expect("bounded publication")
            .expect_err("fenced");
        assert!(!error.permanent());
        assert!(error.to_string().contains("routing lease"));
        assert!(!delta_version_exists(directory.path(), 1));
    }

    /// Scenario: The routing lease is re-issued after a publication was admitted, so the commit fence refuses it
    /// before any Delta version is written and the same publication is replayed under the new lease.
    /// Guarantees: The refusal is a known uncommitted outcome in both publication modes, so publication
    /// accounting stays available and forgets the refused publication; the replay is a fresh admission that
    /// settles on durable commit.
    #[tokio::test]
    async fn stale_fence_refusal_keeps_publication_accounting_available() {
        for coalesce_publications in [true, false] {
            let directory = tempfile::tempdir().expect("directory");
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let metrics = durable_metrics(holder, Some("test"));
            let exporter = GenericDeltaExporter::with_batching(
                directory.path().to_path_buf(),
                Arc::clone(&store) as Arc<dyn RoutingStore>,
                arrow_deltalake::commit::CommitOptions::default(),
                FileBatchConfig {
                    coalesce_publications,
                    max_age: std::time::Duration::from_secs(60),
                    ..Default::default()
                },
                Arc::clone(&metrics),
            )
            .expect("exporter");
            let envelope = envelope_for(&lease);
            let publication = exporter.stage(envelope_pdata(envelope.clone())).await.expect("stage");
            assert_eq!(metrics.publication_backlog_snapshot().publications, Some(1));
            let next = reissue_lease(&store, &lease, holder).await;
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                let _ = exporter.backend.flush_pending().await;
                publication.wait().await
            })
            .await
            .expect("bounded publication")
            .expect_err("fenced");
            assert!(!delta_version_exists(directory.path(), 1));
            let snapshot = metrics.publication_backlog_snapshot();
            assert!(snapshot.available, "{:?}", snapshot.unknown_reason);
            assert_eq!((snapshot.publications, snapshot.rows), (Some(0), Some(0)));

            let mut replay = envelope_for(&next);
            replay.publication_id = envelope.publication_id;
            replay.ingested_at_ms = envelope.ingested_at_ms;
            let publication = exporter.stage(envelope_pdata(replay)).await.expect("replay");
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                let _ = exporter.backend.flush_pending().await;
                publication.wait().await
            })
            .await
            .expect("bounded replay")
            .expect("replayed publication");
            assert!(delta_version_exists(directory.path(), 1));
            let snapshot = metrics.publication_backlog_snapshot();
            assert!(snapshot.available, "{:?}", snapshot.unknown_reason);
            assert_eq!((snapshot.publications, snapshot.rows), (Some(0), Some(0)));
        }
    }

    /// Scenario: A publication is admitted under a short table lease and its Delta commit is still waiting when the
    /// lease's original expiry passes, once without and once with in-place renewals by the router.
    /// Guarantees: Without renewal the commit boundary refuses it with a known-uncommitted retryable outcome. With
    /// renewal the lease keeps its lineage, the unchanged binding logic still treats the original envelope as current,
    /// and both the earlier and a later publication carrying the original lease commit past the original expiry
    /// without rebinding, deferral or a failure.
    #[tokio::test]
    async fn publications_admitted_before_lease_renewal_commit_past_the_original_expiry() {
        for renewed in [false, true] {
            let directory = tempfile::tempdir().expect("directory");
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease_for(&store, holder, 1_500).await;
            let metrics = durable_metrics(holder, Some("test"));
            let exporter = GenericDeltaExporter::with_batching(
                directory.path().to_path_buf(),
                Arc::clone(&store) as Arc<dyn RoutingStore>,
                arrow_deltalake::commit::CommitOptions::default(),
                FileBatchConfig {
                    max_age: std::time::Duration::from_secs(60),
                    ..Default::default()
                },
                Arc::clone(&metrics),
            )
            .expect("exporter");
            let envelope = envelope_for(&lease);
            let first = exporter.stage(envelope_pdata(envelope.clone())).await.expect("stage");

            let mut current = lease.clone();
            if renewed {
                for _ in 0..2 {
                    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
                    let observed = now();
                    let previous = current;
                    current = store
                        .renew_lease(&LeaseRenewal {
                            key: LeaseKey::new(ImplementationPool::Dataflow, table()),
                            expected_version: previous.lease_version,
                            now_unix_ms: observed,
                            expires_at_unix_ms: UnixMillis::new(observed.get() + 1_500).expect("expiry"),
                        })
                        .await
                        .expect("renewal");
                    assert_eq!(
                        (current.lease_id, current.fencing_epoch, current.holder_instance_id),
                        (lease.lease_id, lease.fencing_epoch, lease.holder_instance_id)
                    );
                    assert!(current.expires_at_unix_ms > previous.expires_at_unix_ms);
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(1_700)).await;
            }
            assert!(now() > lease.expires_at_unix_ms, "the original expiry has passed");

            if renewed {
                assert_eq!(
                    crate::routing::lease_binding(
                        &envelope,
                        Some(&current),
                        ExportingProcess {
                            instance_id: holder,
                            instance_key: Some("test"),
                        },
                        now(),
                    ),
                    LeaseBinding::Current
                );
                let second = exporter
                    .stage(envelope_pdata(envelope_for(&lease)))
                    .await
                    .expect("late stage");
                tokio::time::timeout(std::time::Duration::from_secs(3), async {
                    let _ = exporter.backend.flush_pending().await;
                    first.wait().await.expect("publication admitted before renewal");
                    second
                        .wait()
                        .await
                        .expect("publication admitted after the original expiry");
                })
                .await
                .expect("bounded publications");
                assert!(delta_version_exists(directory.path(), 1));
                let prometheus = metrics.prometheus();
                for line in [
                    "arrowcol_delta_failures_total 0\n",
                    "arrowcol_dataflow_rebound_batches_total 0\n",
                    "arrowcol_dataflow_replay_deferred_total 0\n",
                ] {
                    assert!(prometheus.contains(line), "{line}");
                }
            } else {
                let error = tokio::time::timeout(std::time::Duration::from_secs(3), async {
                    let _ = exporter.backend.flush_pending().await;
                    first.wait().await
                })
                .await
                .expect("bounded publication")
                .expect_err("expired lease");
                assert!(!error.permanent());
                assert!(error.to_string().contains("routing lease"), "{error}");
                assert!(!delta_version_exists(directory.path(), 1));
                assert!(metrics.prometheus().contains("arrowcol_delta_failures_total 1\n"));
                let snapshot = metrics.publication_backlog_snapshot();
                assert!(snapshot.available, "{:?}", snapshot.unknown_reason);
                assert_eq!((snapshot.publications, snapshot.rows), (Some(0), Some(0)));
            }
        }
    }

    /// Scenario: Shutdown begins with one file below the normal Delta batch threshold.
    /// Guarantees: Draining bypasses the collection window and publishes the bounded pending file.
    #[tokio::test]
    async fn graceful_drain_flushes_partial_publication() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = GenericDeltaExporter::with_store(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                batch_window: std::time::Duration::from_secs(60),
                max_files_per_commit: 2,
                max_pending_files: 2,
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        let publication = exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("stage");
        exporter.backend.start_draining().await;
        tokio::time::timeout(std::time::Duration::from_secs(3), publication.wait())
            .await
            .expect("bounded drain")
            .expect("publication");
        assert!(
            directory
                .path()
                .join("demo/generated/events/_delta_log/00000000000000000001.json")
                .exists()
        );
    }

    #[test]
    fn shared_owner_survives_first_pipeline_runtime_shutdown() {
        let directory = tempfile::tempdir().expect("directory");
        let first_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("first pipeline runtime");
        let (first, lease) = first_runtime.block_on(async {
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let exporter = GenericDeltaExporter::with_batching(
                directory.path().to_path_buf(),
                store as Arc<dyn RoutingStore>,
                arrow_deltalake::commit::CommitOptions::default(),
                FileBatchConfig {
                    max_age: std::time::Duration::from_secs(60),
                    ..Default::default()
                },
                Arc::new(RuntimeMetrics::new(holder)),
            )
            .expect("shared backend");
            let publication = exporter
                .stage(pdata(&lease, lease.fencing_epoch))
                .await
                .expect("first core stage");
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                exporter.backend.flush_pending().await.expect("first core flush");
                publication.wait().await.expect("first core publication");
            })
            .await
            .expect("bounded first core publication");
            (exporter, lease)
        });
        let second = GenericDeltaExporter {
            backend: Arc::clone(&first.backend),
        };
        drop(first);
        drop(first_runtime);
        let second_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("remaining pipeline runtime");
        second_runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                second
                    .backend
                    .flush_pending()
                    .await
                    .expect("remaining core shutdown flush");
                let publication = second
                    .stage(pdata(&lease, lease.fencing_epoch))
                    .await
                    .expect("remaining core stage");
                second
                    .backend
                    .flush_pending()
                    .await
                    .expect("remaining core final flush");
                publication.wait().await.expect("remaining core publication");
            })
            .await
            .expect("bounded remaining core publication");
            assert_eq!(
                second.backend.capacity.batches.available_permits(),
                second.backend.batching.global_capacity.batches as usize
            );
        });
    }

    #[tokio::test]
    async fn core_shutdown_flushes_without_poisoning_shared_recovery() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        let config = DeltaExporterConfig {
            base_path: directory.path().to_path_buf(),
            routing: crate::config::RoutingStoreConfig::Memory,
            commit: crate::config::CommitConfig::default(),
            batching: FileBatchConfig {
                max_age: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            authority_timeout: std::time::Duration::from_secs(2),
        };
        let mut first = GenericDeltaExporter::with_batching(
            config.base_path.clone(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            config.batching.clone(),
            Arc::clone(&metrics),
        )
        .expect("first");
        Arc::get_mut(&mut first.backend)
            .expect("exclusive backend")
            .configuration = Some(config.clone());
        BACKENDS
            .lock()
            .expect("registry")
            .insert(config.base_path.clone(), Arc::downgrade(&first.backend));
        let second = GenericDeltaExporter::shared(config.clone(), Arc::clone(&metrics)).expect("second");
        let publication = first.stage(pdata(&lease, lease.fencing_epoch)).await.expect("stage");
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            first.backend.flush_pending().await.expect("core flush");
            publication.wait().await.expect("publication");
        })
        .await
        .expect("bounded partial flush");
        drop(first);

        let replacement = GenericDeltaExporter::shared(config, Arc::clone(&metrics)).expect("replacement");
        assert!(Arc::ptr_eq(&replacement.backend, &second.backend));
        assert!(!replacement.backend.draining.load(std::sync::atomic::Ordering::Acquire));
        let publication = replacement
            .stage(pdata(&lease, lease.fencing_epoch))
            .await
            .expect("recovered stage");
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            replacement.backend.flush_pending().await.expect("final flush");
            publication.wait().await.expect("recovered publication");
        })
        .await
        .expect("bounded final flush");
        assert_eq!(
            replacement.backend.capacity.batches.available_permits(),
            replacement.backend.batching.global_capacity.batches as usize
        );
        let publication = replacement
            .stage(pdata(&lease, lease.fencing_epoch))
            .await
            .expect("last stage");
        drop(second);
        drop(replacement);
        tokio::time::timeout(std::time::Duration::from_secs(3), publication.wait())
            .await
            .expect("last core drains backend")
            .expect("last publication");
        assert!(metrics.prometheus().contains("arrowcol_delta_rows_total 6\n"));
    }

    /// Scenario: Two same-schema pdata batches reach the shared file-size threshold.
    /// Guarantees: Grouped scheduling preserves per-publication files and
    /// releases both batches' capacity only after durable commit.
    #[tokio::test]
    async fn groups_publication_scheduling_without_merging_receipt_files() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            FileBatchConfig {
                max_batches_per_flush: 2,
                max_age: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            Arc::clone(&metrics),
        )
        .expect("exporter");
        let first = exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("first");
        assert!(exporter.backend.capacity.batches.available_permits() < 4096);
        assert!(
            !directory
                .path()
                .join("demo/generated/events/_delta_log/00000000000000000001.json")
                .exists()
        );
        let second = exporter
            .stage(pdata(&lease, lease.fencing_epoch))
            .await
            .expect("second");
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            first.wait().await.expect("first publication");
            second.wait().await.expect("second publication");
        })
        .await
        .expect("bounded publication");
        let files = std::fs::read_dir(directory.path().join("demo/generated/events"))
            .expect("files")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "parquet"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 2);
        let log = std::fs::read_to_string(
            directory
                .path()
                .join("demo/generated/events/_delta_log/00000000000000000001.json"),
        )
        .expect("shared commit");
        let actions = log
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("log action"))
            .collect::<Vec<_>>();
        assert_eq!(actions.iter().filter(|action| action.get("add").is_some()).count(), 2);
        let ids = actions
            .iter()
            .filter_map(|action| action.get("txn"))
            .filter_map(|txn| txn.get("appId"))
            .filter_map(|id| id.as_str())
            .filter(|id| id.starts_with("arrowcol.publication."))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            ids.len(),
            2,
            "independent publications share one commit, never one identity"
        );
        assert!(
            !directory
                .path()
                .join("demo/generated/events/_delta_log/00000000000000000002.json")
                .exists()
        );
        let rows = files
            .iter()
            .map(|file| {
                ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(file).expect("file"))
                    .expect("reader")
                    .build()
                    .expect("build")
                    .map(|batch| batch.expect("batch").num_rows())
                    .sum::<usize>()
            })
            .sum::<usize>();
        assert_eq!(rows, 4);
        assert!(metrics.prometheus().contains("arrowcol_delta_files_total 2\n"));
        assert_eq!(exporter.backend.capacity.batches.available_permits(), 4096);
    }

    #[derive(Clone, Copy, Debug)]
    enum BacklogBoundary {
        None,
        Explicit,
        Schema,
        Drain,
        Refill,
    }

    fn aged_backlog_policy() -> FileBatchConfig {
        FileBatchConfig {
            coalesce_publications: true,
            max_age: std::time::Duration::from_millis(20),
            max_concurrent_flushes: 1,
            ..Default::default()
        }
    }

    async fn aged_backlog_fixture(
        policy: FileBatchConfig,
        batches: usize,
        boundary: BacklogBoundary,
    ) -> (Vec<usize>, Vec<u64>) {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            policy.clone(),
            Arc::clone(&metrics),
        )
        .expect("exporter");
        let publication_slot = Arc::clone(&exporter.backend.flush_slots)
            .acquire_owned()
            .await
            .expect("hold publication slot");
        let seed = envelope_for(&lease);
        let mut identities = vec![seed.publication_id.expect("seed identity").to_string()];
        let mut publications = vec![exporter.stage(envelope_pdata(seed)).await.expect("seed")];
        let owner = Arc::clone(exporter.backend.tables.lock().await.get(&table()).expect("owner"));
        let (reply, first_flush) = oneshot::channel();
        owner
            .sender
            .send(WorkerCommand::Flush(reply))
            .await
            .expect("seed barrier");
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while owner.sender.capacity() != policy.per_table_capacity.batches as usize {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("worker blocked publishing seed before backlog admission");
        let mut barrier = None;
        for index in 0..batches {
            if matches!(boundary, BacklogBoundary::Explicit) && index == batches / 2 {
                let (reply, completion) = oneshot::channel();
                owner
                    .sender
                    .send(WorkerCommand::Flush(reply))
                    .await
                    .expect("midpoint barrier");
                barrier = Some(completion);
            }
            let mut envelope = envelope_for(&lease);
            if matches!(boundary, BacklogBoundary::Schema) && index >= batches / 2 {
                envelope.target_schema_version = SchemaVersion::new(2).expect("second version");
            }
            identities.push(envelope.publication_id.expect("identity").to_string());
            publications.push(exporter.stage(envelope_pdata(envelope)).await.expect("backlog"));
        }
        let queued = batches + usize::from(barrier.is_some());
        assert_eq!(
            owner.sender.capacity(),
            policy.per_table_capacity.batches as usize - queued
        );
        tokio::time::sleep(policy.max_age * 2).await;
        if matches!(boundary, BacklogBoundary::Drain) {
            owner.drain.send_replace(true);
        }
        drop(publication_slot);
        tokio::time::timeout(std::time::Duration::from_secs(45), async {
            first_flush.await.expect("seed committed");
            if matches!(boundary, BacklogBoundary::Refill) {
                while owner.sender.capacity() <= policy.per_table_capacity.batches as usize - batches / 2 {
                    tokio::task::yield_now().await;
                }
                for index in 0..128 {
                    let envelope = envelope_for(&lease);
                    identities.push(envelope.publication_id.expect("late identity").to_string());
                    publications.push(exporter.stage(envelope_pdata(envelope)).await.expect("late arrival"));
                    if index == 0 {
                        assert!(
                            owner.sender.capacity() < policy.per_table_capacity.batches as usize - 32,
                            "late arrivals overlap collection, not just publication"
                        );
                    }
                }
            }
            if let Some(barrier) = barrier {
                barrier.await.expect("midpoint barrier completed");
            }
            for publication in publications {
                publication.wait().await.expect("original publication acknowledged");
            }
        })
        .await
        .expect("finite real-worker completion");

        let root = directory.path().join("demo/generated/events");
        let mut rows_per_file = std::fs::read_dir(&root)
            .expect("files")
            .map(|entry| entry.expect("entry").path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "parquet"))
            .map(|path| {
                ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).expect("file"))
                    .expect("reader")
                    .build()
                    .expect("build")
                    .map(|batch| batch.expect("batch").num_rows())
                    .sum::<usize>()
            })
            .collect::<Vec<_>>();
        rows_per_file.sort_unstable();
        let reasons = metrics
            .prometheus()
            .lines()
            .filter(|line| line.starts_with("arrowcol_pipeline_flushes_total{"))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        eprintln!(
            "AGED_BACKLOG policy={:?} boundary={boundary:?} batches={} rows={} files={} rows_per_file={rows_per_file:?} flushes={reasons:?}",
            policy.age_flush_policy,
            identities.len(),
            identities.len() * 2,
            rows_per_file.len()
        );
        assert_eq!(rows_per_file.iter().sum::<usize>(), identities.len() * 2);
        let mut committed = HashMap::new();
        for entry in std::fs::read_dir(root.join("_delta_log")).expect("Delta log") {
            let path = entry.expect("log entry").path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let version = path
                .file_stem()
                .expect("version")
                .to_str()
                .expect("UTF-8")
                .parse::<u64>()
                .expect("version");
            for action in std::fs::read_to_string(path).expect("log contents").lines() {
                let action: serde_json::Value = serde_json::from_str(action).expect("action");
                if let Some(id) = action
                    .pointer("/txn/appId")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|id| id.strip_prefix("arrowcol.publication."))
                {
                    assert_eq!(action["txn"]["version"], 0);
                    assert!(
                        committed.insert(id.to_owned(), version).is_none(),
                        "identity committed once"
                    );
                }
            }
        }
        assert_eq!(
            committed.len(),
            identities.len(),
            "no substituted or missing publication identity"
        );
        let versions = identities.iter().map(|id| committed[id]).collect::<Vec<_>>();
        assert_eq!(exporter.backend.capacity.batches.available_permits(), 4096);
        assert_eq!(owner.capacity.batches.available_permits(), 1024);
        exporter.backend.start_draining().await;
        (rows_per_file, versions)
    }

    #[tokio::test]
    async fn aged_ready_backlog_uses_real_worker_and_publication_path() {
        let policy = aged_backlog_policy();
        let (baseline, _) = aged_backlog_fixture(policy.clone(), 256, BacklogBoundary::None).await;
        assert!(baseline.len() > 32, "unchanged default fragments expired ready work");
        let (coalesced, _) = aged_backlog_fixture(
            FileBatchConfig {
                age_flush_policy: arrowcol_tunables::AgeFlushPolicy::DrainReady,
                ..policy
            },
            256,
            BacklogBoundary::None,
        )
        .await;
        assert_eq!(coalesced, [2, 512], "one seed file and one finite ready snapshot");
    }

    #[tokio::test]
    async fn aged_ready_snapshot_preserves_caps_barriers_schema_and_shutdown() {
        let policy = FileBatchConfig {
            age_flush_policy: arrowcol_tunables::AgeFlushPolicy::DrainReady,
            ..aged_backlog_policy()
        };
        let bytes = arrow_deltalake::record_batch_logical_bytes(&fixture_batch()).expect("logical batch bytes");
        for (capped, expected) in [
            (
                FileBatchConfig {
                    max_batches_per_flush: 8,
                    ..policy.clone()
                },
                vec![2, 16, 16, 16, 16],
            ),
            (
                FileBatchConfig {
                    max_rows_per_flush: 16,
                    ..policy.clone()
                },
                vec![2, 16, 16, 16, 16],
            ),
            (
                FileBatchConfig {
                    max_arrow_memory_per_flush: 8 * bytes,
                    ..policy.clone()
                },
                vec![2, 16, 16, 16, 16],
            ),
            (
                FileBatchConfig {
                    adaptive_file: crate::config::AdaptiveFileConfig {
                        min_input_bytes: 8 * bytes,
                        max_input_bytes: 8 * bytes,
                        ..policy.adaptive_file
                    },
                    ..policy.clone()
                },
                vec![2, 16, 16, 16, 16],
            ),
        ] {
            let (rows, _) = aged_backlog_fixture(capped, 32, BacklogBoundary::None).await;
            assert_eq!(rows, expected, "each existing cap still ends collection");
        }
        for boundary in [BacklogBoundary::Explicit, BacklogBoundary::Schema] {
            let (rows, versions) = aged_backlog_fixture(policy.clone(), 32, boundary).await;
            assert_eq!(rows, [2, 32, 32]);
            assert!(
                versions[1..17].iter().max() < versions[17..].iter().min(),
                "{boundary:?}"
            );
        }
        let (rows, _) = aged_backlog_fixture(policy, 32, BacklogBoundary::Drain).await;
        assert_eq!(rows, [2, 64], "drain closes admission and completes finite queued work");
    }

    #[tokio::test]
    async fn aged_ready_snapshot_is_not_extended_by_arrivals_during_collection() {
        let (rows, versions) = aged_backlog_fixture(
            FileBatchConfig {
                age_flush_policy: arrowcol_tunables::AgeFlushPolicy::DrainReady,
                max_batches_per_flush: 1024,
                ..aged_backlog_policy()
            },
            800,
            BacklogBoundary::Refill,
        )
        .await;
        assert!(versions[1..801].iter().max() < versions[801..].iter().min());
        assert!(
            rows.contains(&1600),
            "later ready arrivals do not extend the expired snapshot"
        );
    }

    /// Scenario: A sparse table receives one batch below the size and row thresholds.
    /// Guarantees: The age timer publishes it without additional traffic or a shutdown request.
    #[tokio::test]
    async fn sparse_tables_flush_at_max_age() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            FileBatchConfig {
                max_age: std::time::Duration::from_millis(20),
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        let publication = exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("stage");
        tokio::time::timeout(std::time::Duration::from_secs(3), publication.wait())
            .await
            .expect("age flush")
            .expect("publication");
    }

    /// Scenario: Admitted work temporarily exhausts publication capacity.
    /// Guarantees: Work waits without a NACK, and cancellation refunds partial reservations.
    #[tokio::test]
    async fn temporary_capacity_waits_and_cancellation_refunds_reservations() {
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        let capacity = Arc::new(
            Capacity::new(
                BatchCapacity {
                    bytes: 16,
                    rows: 2,
                    batches: 2,
                },
                CapacityScope::Global,
                Arc::clone(&metrics.exporter_occupancy),
            )
            .expect("valid capacity"),
        );
        let held = capacity.acquire(1, 8).await.expect("first reservation");
        let mut queued = Box::pin(capacity.acquire(2, 8));
        assert!(queued.as_mut().now_or_never().is_none());
        assert_eq!(capacity.bytes.available_permits(), 0);
        let snapshot = metrics.prometheus();
        assert!(snapshot.contains("arrowcol_exporter_capacity_reserved{scope=\"global\",resource=\"bytes\"} 16"));
        assert!(snapshot.contains("arrowcol_exporter_capacity_waiters{scope=\"global\",resource=\"rows\"} 1"));
        drop(queued);
        assert_eq!(capacity.bytes.available_permits(), 8);
        assert_eq!(capacity.rows.available_permits(), 1);
        let snapshot = metrics.prometheus();
        assert!(snapshot.contains("arrowcol_exporter_capacity_reserved{scope=\"global\",resource=\"bytes\"} 8"));
        assert!(snapshot.contains("arrowcol_exporter_capacity_waiters{scope=\"global\",resource=\"rows\"} 0"));
        assert!(
            snapshot
                .contains("arrowcol_exporter_capacity_acquire_attempts_total{scope=\"global\",resource=\"rows\"} 2")
        );
        let mut queued = Box::pin(capacity.acquire(1, 16));
        assert!(queued.as_mut().now_or_never().is_none());
        drop(held);
        let resumed = tokio::time::timeout(std::time::Duration::from_secs(2), queued)
            .await
            .expect("reservation resumed")
            .expect("reservation succeeded");
        assert_eq!(capacity.bytes.available_permits(), 0);
        drop(resumed);
        assert_eq!(capacity.bytes.available_permits(), 16);
        assert_eq!(capacity.rows.available_permits(), 2);
        assert_eq!(capacity.batches.available_permits(), 2);
    }

    #[cfg(target_pointer_width = "64")]
    #[tokio::test]
    async fn large_byte_pool_keeps_exact_reservations_and_cancellation() {
        let capacity = Capacity::new_test(BatchCapacity {
            bytes: 6_000_000_000,
            rows: 2,
            batches: 2,
        })
        .expect("valid capacity");
        let first = capacity.acquire(1, 3_000_000_000).await.expect("first reservation");
        let mut queued = Box::pin(capacity.acquire(2, 3_000_000_000));
        assert!(queued.as_mut().now_or_never().is_none());
        assert_eq!(capacity.bytes.available_permits(), 0);
        drop(queued);
        assert_eq!(capacity.bytes.available_permits(), 3_000_000_000);
        let second = capacity.acquire(1, 3_000_000_000).await.expect("second reservation");
        assert_eq!(capacity.bytes.available_permits(), 0);
        assert!(matches!(
            capacity.acquire(1, u64::from(u32::MAX) + 1).await,
            Err(ExportFailure::Permanent(_))
        ));
        assert_eq!(capacity.bytes.available_permits(), 0);
        drop(first);
        drop(second);
        assert_eq!(capacity.bytes.available_permits(), 6_000_000_000);
        assert_eq!(capacity.rows.available_permits(), 2);
        assert_eq!(capacity.batches.available_permits(), 2);

        let smaller = Capacity::new_test(BatchCapacity {
            bytes: 2_000_000_000,
            rows: 2,
            batches: 2,
        })
        .expect("valid capacity");
        assert!(matches!(
            smaller.acquire(1, 3_000_000_000).await,
            Err(ExportFailure::Transient(_))
        ));
        assert_eq!(smaller.bytes.available_permits(), 2_000_000_000);
    }

    /// Scenario: One scheduled group exceeds the commit worker's pending-file
    /// capacity while the collection window would otherwise take a minute.
    /// Guarantees: Bounded forced waves commit without deadlocking admission.
    #[tokio::test]
    async fn grouped_files_flush_bounded_worker_capacity_waves() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions {
                batch_window: std::time::Duration::from_secs(60),
                max_files_per_commit: 2,
                max_pending_files: 2,
                ..Default::default()
            },
            FileBatchConfig {
                max_age: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        let mut publications = Vec::new();
        for _ in 0..5 {
            publications.push(exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("stage"));
        }
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            exporter.backend.flush_pending().await.expect("flush waves");
            for publication in publications {
                publication.wait().await.expect("committed wave");
            }
        })
        .await
        .expect("bounded wave publication");
        assert!(delta_version_exists(directory.path(), 3));
        assert!(!delta_version_exists(directory.path(), 4));
    }

    /// Scenario: A batch exceeds the configured row capacity.
    /// Guarantees: Admission fails explicitly, refunds partial capacity, and never creates a data file.
    #[tokio::test]
    async fn exhausted_capacity_is_explicit_and_refunded() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let mut policy = FileBatchConfig::default();
        policy.global_capacity.rows = 1;
        policy.per_table_capacity.rows = 1;
        policy.max_rows_per_flush = 1;
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            store as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            policy.clone(),
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        let result = exporter.stage(pdata(&lease, lease.fencing_epoch)).await;
        assert!(matches!(result, Err(ExportFailure::Transient(message)) if message.contains("capacity exhausted")));
        assert_eq!(
            exporter.backend.capacity.bytes.available_permits(),
            policy.global_capacity.bytes as usize
        );
        assert!(!directory.path().join("demo/generated/events/_delta_log").exists());
    }

    /// Scenario: The authoritative lease is re-issued to the same collector with a new epoch while a
    /// partial old-epoch file is retained.
    /// Guarantees: The new-epoch batch is refused transiently instead of mixing epochs in one file, the
    /// retained old-epoch batch fails its commit fence transiently, and its retry is rebound to the new
    /// epoch and published.
    #[tokio::test]
    async fn ownership_transition_cannot_mix_pending_batches() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        let exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            FileBatchConfig {
                max_age: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            Arc::clone(&metrics),
        )
        .expect("exporter");
        let publication = exporter
            .stage(pdata(&lease, lease.fencing_epoch))
            .await
            .expect("old epoch");
        let next = reissue_lease(&store, &lease, holder).await;
        let mixed = exporter.stage(pdata(&next, next.fencing_epoch)).await;
        assert!(matches!(mixed, Err(ExportFailure::Transient(message)) if message.contains("lease changed")));

        exporter.backend.flush_pending().await.expect("flush");
        let error = tokio::time::timeout(std::time::Duration::from_secs(3), publication.wait())
            .await
            .expect("bounded publication")
            .expect_err("old epoch fenced");
        assert!(!error.permanent());
        assert!(!delta_version_exists(directory.path(), 1));

        let retry = exporter
            .stage(pdata(&lease, lease.fencing_epoch))
            .await
            .expect("rebound retry");
        exporter.backend.flush_pending().await.expect("flush");
        tokio::time::timeout(std::time::Duration::from_secs(3), retry.wait())
            .await
            .expect("bounded publication")
            .expect("rebound publication");
        assert!(delta_version_exists(directory.path(), 1));
        assert!(
            metrics
                .prometheus()
                .contains("arrowcol_dataflow_rebound_batches_total 1\n")
        );
    }

    /// Scenario: Same-shaped batches have different catalog schema versions.
    /// Guarantees: The catalog boundary splits files, and draining publishes the residual group.
    #[tokio::test]
    async fn schema_version_transition_splits_files() {
        for pipeline_depth in [1, 3] {
            let directory = tempfile::tempdir().expect("directory");
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let exporter = GenericDeltaExporter::with_batching(
                directory.path().to_path_buf(),
                store as Arc<dyn RoutingStore>,
                arrow_deltalake::commit::CommitOptions::default(),
                FileBatchConfig {
                    max_age: std::time::Duration::from_secs(60),
                    pipeline_depth,
                    coalesce_publications: pipeline_depth > 1,
                    ..Default::default()
                },
                Arc::new(RuntimeMetrics::new(holder)),
            )
            .expect("exporter");
            let first = exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("first");
            let second = exporter
                .stage(versioned_pdata(
                    &lease,
                    lease.fencing_epoch,
                    SchemaVersion::new(2).expect("version"),
                ))
                .await
                .expect("second");
            tokio::time::timeout(std::time::Duration::from_secs(3), first.wait())
                .await
                .expect("schema boundary")
                .expect("first publication");
            exporter.backend.start_draining().await;
            tokio::time::timeout(std::time::Duration::from_secs(3), second.wait())
                .await
                .expect("drain")
                .expect("second publication");
            let files = std::fs::read_dir(directory.path().join("demo/generated/events"))
                .expect("files")
                .map(|entry| entry.expect("entry").path())
                .filter(|path| path.extension().is_some_and(|extension| extension == "parquet"))
                .count();
            assert_eq!(files, 2);
        }
    }

    /// Scenario: Multiple batches in one grouped file lose their authoritative lease before the commit
    /// boundary.
    /// Guarantees: Every completion fails transiently, capacity is refunded, and no output is reported
    /// as published.
    #[tokio::test]
    async fn grouped_publication_failure_settles_all_batches() {
        for pipeline_depth in [1, 3] {
            let directory = tempfile::tempdir().expect("directory");
            let store = Arc::new(MemoryRoutingStore::default());
            let holder = CollectorInstanceId::new();
            let lease = lease(&store, holder).await;
            let metrics = Arc::new(RuntimeMetrics::new(holder));
            let exporter = GenericDeltaExporter::with_batching(
                directory.path().to_path_buf(),
                Arc::clone(&store) as Arc<dyn RoutingStore>,
                arrow_deltalake::commit::CommitOptions::default(),
                FileBatchConfig {
                    max_batches_per_flush: 3,
                    max_age: std::time::Duration::from_secs(60),
                    pipeline_depth,
                    coalesce_publications: pipeline_depth > 1,
                    ..Default::default()
                },
                Arc::clone(&metrics),
            )
            .expect("exporter");
            let first = exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("first");
            let second = exporter
                .stage(pdata(&lease, lease.fencing_epoch))
                .await
                .expect("second");
            reissue_lease(&store, &lease, CollectorInstanceId::new()).await;
            exporter.backend.flush_pending().await.expect("flush");
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                assert!(
                    first
                        .wait()
                        .await
                        .expect_err("first fenced")
                        .to_string()
                        .contains("routing lease")
                );
                assert!(
                    second
                        .wait()
                        .await
                        .expect_err("second fenced")
                        .to_string()
                        .contains("routing lease")
                );
            })
            .await
            .expect("bounded failures");
            assert_eq!(exporter.backend.capacity.batches.available_permits(), 4096);
            assert!(metrics.prometheus().contains("arrowcol_delta_files_total 0\n"));
            assert!(metrics.prometheus().contains("arrowcol_delta_failures_total 1\n"));
        }
    }

    /// Scenario: A batch this process admitted under an older lease is retried after the lease was
    /// re-issued to this process with a new lineage and epoch.
    /// Guarantees: The exporter rebinds the envelope to the current lease, publishes it, and counts a
    /// rebind without counting a predecessor replay.
    #[tokio::test]
    async fn same_process_older_lease_is_rebound() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let older = lease(&store, holder).await;
        reissue_lease(&store, &older, holder).await;
        let metrics = Arc::new(RuntimeMetrics::new(holder));
        let exporter = fast_exporter(directory.path(), &store, &metrics);

        exporter
            .export(pdata(&older, older.fencing_epoch))
            .await
            .expect("rebound publication");
        assert!(delta_version_exists(directory.path(), 1));
        let exposition = metrics.prometheus();
        assert!(exposition.contains("arrowcol_dataflow_rebound_batches_total 1\n"));
        assert!(exposition.contains("arrowcol_dataflow_replayed_batches_total 0\n"));
    }

    /// Scenario: After a crash, the restarted process replays a batch whose envelope names its dead
    /// predecessor's lease, and the lease was handed to this successor with the same instance key.
    /// Guarantees: The batch is rebound to the successor's lease and published; the replay is counted
    /// separately and never subtracted from the successor's own durable backlog.
    #[tokio::test]
    async fn predecessor_replay_with_same_instance_key_is_rebound() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let predecessor = CollectorInstanceId::new();
        let successor = CollectorInstanceId::new();
        let predecessor_lease = lease(&store, predecessor).await;
        reissue_lease(&store, &predecessor_lease, successor).await;
        let metrics = durable_metrics(successor, Some("test"));
        metrics.durable_backlog_admitted(&table(), 2, 64);
        let exporter = fast_exporter(directory.path(), &store, &metrics);

        exporter
            .export(pdata(&predecessor_lease, predecessor_lease.fencing_epoch))
            .await
            .expect("replayed publication");
        assert!(delta_version_exists(directory.path(), 1));
        let exposition = metrics.prometheus();
        assert!(exposition.contains("arrowcol_dataflow_replayed_batches_total 1\n"));
        assert!(exposition.contains("arrowcol_dataflow_rebound_batches_total 1\n"));
        assert!(exposition.contains("arrowcol_dataflow_durable_backlog_batches 1\n"));
        assert!(exposition.contains("arrowcol_dataflow_durable_released_batches_total 0\n"));
    }

    #[tokio::test]
    async fn stale_cloud_generation_cannot_publish_even_with_current_lease() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let current = lease(&store, holder).await;
        let mut original = envelope_for(&current);
        original.instance_key = "collector|cloud=g1".to_owned();

        let g2 = durable_metrics(holder, Some("collector|cloud=g2"));
        let exporter = fast_exporter(directory.path(), &store, &g2);
        let error = exporter
            .stage(envelope_pdata(original.clone()))
            .await
            .err()
            .expect("G1 cannot be replayed as G2");
        assert!(matches!(error, ExportFailure::Transient(message) if message.contains("stale cloud-generation")));
        assert!(!directory.path().join("demo/generated/events/_delta_log").exists());

        let g1 = durable_metrics(holder, Some("collector|cloud=g1"));
        let exporter = fast_exporter(directory.path(), &store, &g1);
        exporter
            .export(envelope_pdata(original))
            .await
            .expect("same-generation replay");
        assert!(delta_version_exists(directory.path(), 1));
    }

    /// Scenario: A replayed batch was admitted by a collector with a different instance key, or this
    /// process has not learned its own instance key.
    /// Guarantees: The exporter refuses it transiently, never permanently, so the durable buffer keeps
    /// retrying it, and no Delta output appears.
    #[tokio::test]
    async fn unrelated_or_unknown_instance_key_is_deferred() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let predecessor = CollectorInstanceId::new();
        let successor = CollectorInstanceId::new();
        let predecessor_lease = lease(&store, predecessor).await;
        reissue_lease(&store, &predecessor_lease, successor).await;

        let metrics = durable_metrics(successor, Some("another-deployment"));
        let exporter = fast_exporter(directory.path(), &store, &metrics);
        let error = exporter
            .stage(pdata(&predecessor_lease, predecessor_lease.fencing_epoch))
            .await
            .err()
            .expect("different instance key");
        assert!(matches!(&error, ExportFailure::Transient(message) if message.contains("instance key")));
        assert!(!error.permanent());
        assert!(
            metrics
                .prometheus()
                .contains("arrowcol_dataflow_replay_deferred_total 1\n")
        );

        let unknown = durable_metrics(successor, None);
        let exporter = fast_exporter(directory.path(), &store, &unknown);
        let error = exporter
            .stage(pdata(&predecessor_lease, predecessor_lease.fencing_epoch))
            .await
            .err()
            .expect("unknown instance key");
        assert!(!error.permanent());
        assert!(!directory.path().join("demo/generated/events/_delta_log").exists());
    }

    /// Scenario: A replayed batch's lease is still held by its dead predecessor, then moves to an
    /// unrelated collector, and is finally handed to this process.
    /// Guarantees: The exporter never publishes under another collector's lease and never drops the
    /// batch: it defers transiently until this process holds the lease, then rebinds and publishes it.
    #[tokio::test]
    async fn lease_held_elsewhere_is_deferred_until_succession() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let predecessor = CollectorInstanceId::new();
        let successor = CollectorInstanceId::new();
        let predecessor_lease = lease(&store, predecessor).await;
        let metrics = durable_metrics(successor, Some("test"));
        let mut exporter = fast_exporter(directory.path(), &store, &metrics);
        Arc::get_mut(&mut exporter.backend)
            .expect("exclusive backend")
            .leases
            .set_ttl(std::time::Duration::ZERO);

        for holder in [None, Some(CollectorInstanceId::new())] {
            let current = match holder {
                None => predecessor_lease.clone(),
                Some(other) => reissue_lease(&store, &predecessor_lease, other).await,
            };
            let error = exporter
                .stage(pdata(&predecessor_lease, predecessor_lease.fencing_epoch))
                .await
                .err()
                .expect("lease held elsewhere");
            assert!(
                matches!(&error, ExportFailure::Transient(message) if message.contains("held by another collector"))
            );
            assert!(!error.permanent());
            assert_ne!(current.holder_instance_id, successor);
        }
        assert!(!directory.path().join("demo/generated/events/_delta_log").exists());

        let unrelated = store
            .load_view(now())
            .await
            .expect("view")
            .leases
            .get(&LeaseKey::new(ImplementationPool::Dataflow, table()))
            .cloned()
            .expect("lease");
        reissue_lease(&store, &unrelated, successor).await;
        exporter
            .export(pdata(&predecessor_lease, predecessor_lease.fencing_epoch))
            .await
            .expect("published after succession");
        assert!(delta_version_exists(directory.path(), 1));
        let exposition = metrics.prometheus();
        assert!(exposition.contains("arrowcol_dataflow_replay_deferred_total 2\n"));
        assert!(exposition.contains("arrowcol_dataflow_replayed_batches_total 3\n"));
    }

    /// Scenario: Batches this process durably admitted are published, refused permanently, or refused
    /// transiently.
    /// Guarantees: Publication and permanent refusal remove a batch from the durable backlog, while a
    /// transient refusal keeps it counted because the durable buffer retries it.
    #[tokio::test]
    async fn durable_backlog_is_released_on_final_outcomes() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = durable_metrics(holder, Some("test"));
        let backlog = |metrics: &RuntimeMetrics| {
            serde_json::to_value(metrics.pressure().expect("pressure")).expect("pressure JSON")
                ["native_quiver_buffered_batches"]
                .clone()
        };
        metrics.durable_backlog_admitted(&table(), 2, 32);
        let exporter = fast_exporter(directory.path(), &store, &metrics);
        exporter
            .export(pdata(&lease, lease.fencing_epoch))
            .await
            .expect("publication");
        assert_eq!(backlog(&metrics), 0);

        for _ in 0..2 {
            metrics.durable_backlog_admitted(&table(), 2, 32);
        }
        let release = |metrics: &Arc<RuntimeMetrics>| BacklogRelease {
            metrics: Arc::clone(metrics),
            table: table(),
            rows: 2,
            bytes: 32,
        };
        release(&metrics).settle(Err(&ExportFailure::Transient("retry".to_owned())));
        assert_eq!(backlog(&metrics), 2);
        release(&metrics).settle(Err(&ExportFailure::Permanent("refused".to_owned())));
        assert_eq!(backlog(&metrics), 1);
    }

    /// Scenario: publication accounting is already unavailable when several publications are accepted and published.
    /// Guarantees: every publication still reaches Delta, the failure is reported once instead of per batch, and a
    /// later report after the interval carries the number of reports it replaces.
    #[tokio::test]
    async fn unavailable_backlog_accounting_reports_once_per_interval_and_still_publishes() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let metrics = durable_metrics(holder, Some("test"));
        let exporter = fast_exporter(directory.path(), &store, &metrics);
        metrics.publication_backlog_mark_unknown();
        let logs = LogCapture::default();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(logs.clone())
                .with_max_level(tracing::Level::ERROR)
                .with_ansi(false)
                .finish(),
        );
        for _ in 0..3 {
            exporter
                .export(pdata(&lease, lease.fencing_epoch))
                .await
                .expect("publication");
        }
        let lines = logs.lines();
        assert_eq!(lines.len(), 1, "{lines:?}");
        for expected in [
            "could not track accepted publication in durable backlog",
            "publication backlog accounting unavailable: unknown_outcome",
            "suppressed_failures=0",
        ] {
            assert!(lines[0].contains(expected), "missing {expected}: {}", lines[0]);
        }
        assert!(metrics.prometheus().contains("arrowcol_delta_rows_total 6\n"));

        exporter.backend.report_untracked_publication(
            arrowcol_protocol::PublicationId::new(),
            2,
            32,
            "publication backlog accounting unavailable: unknown_outcome",
            Instant::now() + UNTRACKED_PUBLICATION_LOG_INTERVAL,
        );
        let lines = logs.lines();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[1].contains("suppressed_failures=2"), "{}", lines[1]);
    }

    /// Scenario: More batches for an already-open table arrive with the current lease within the view TTL.
    /// Guarantees: They are bound from the cached authoritative lease without another routing read per batch.
    #[tokio::test]
    async fn hot_path_reuses_fresh_routing_view() {
        let directory = tempfile::tempdir().expect("directory");
        let store = Arc::new(MemoryRoutingStore::default());
        let holder = CollectorInstanceId::new();
        let lease = lease(&store, holder).await;
        let mut exporter = GenericDeltaExporter::with_batching(
            directory.path().to_path_buf(),
            Arc::clone(&store) as Arc<dyn RoutingStore>,
            arrow_deltalake::commit::CommitOptions::default(),
            FileBatchConfig {
                max_age: std::time::Duration::from_secs(60),
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("exporter");
        // Initial table I/O must not expire the freshness premise under load.
        Arc::get_mut(&mut exporter.backend)
            .expect("exclusive backend")
            .leases
            .set_ttl(std::time::Duration::from_secs(60));
        let mut publications = vec![exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("first")];
        let before = store.operation_counts().load_view;
        for _ in 0..3 {
            publications.push(exporter.stage(pdata(&lease, lease.fencing_epoch)).await.expect("stage"));
        }
        assert_eq!(store.operation_counts().load_view, before);
        exporter.backend.start_draining().await;
        for publication in publications {
            tokio::time::timeout(std::time::Duration::from_secs(3), publication.wait())
                .await
                .expect("bounded drain")
                .expect("publication");
        }
    }

    /// Scenario: Concurrent pipeline cores create exporters for the same root.
    /// Guarantees: They share one backend, and incompatible policies are rejected rather than silently reused.
    #[test]
    fn concurrent_exporters_share_only_matching_configuration() {
        let directory = tempfile::tempdir().expect("directory");
        let config = DeltaExporterConfig {
            base_path: directory.path().to_path_buf(),
            routing: crate::config::RoutingStoreConfig::Memory,
            commit: crate::config::CommitConfig::default(),
            batching: FileBatchConfig::default(),
            authority_timeout: std::time::Duration::from_secs(2),
        };
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let metrics = Arc::new(RuntimeMetrics::new(CollectorInstanceId::new()));
        let exporters = std::thread::scope(|scope| {
            (0..4)
                .map(|_| {
                    let config = config.clone();
                    let barrier = Arc::clone(&barrier);
                    let metrics = Arc::clone(&metrics);
                    scope.spawn(move || {
                        barrier.wait();
                        GenericDeltaExporter::shared(config, metrics).expect("shared")
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|thread| thread.join().expect("thread"))
                .collect::<Vec<_>>()
        });
        assert!(
            exporters
                .iter()
                .all(|exporter| Arc::ptr_eq(&exporter.backend, &exporters[0].backend))
        );
        let mut different = config;
        different.batching.max_age = std::time::Duration::from_secs(1);
        assert!(GenericDeltaExporter::shared(different, metrics).is_err());
    }

    /// Scenario: A grouped file task disappears after accounting begins.
    /// Guarantees: Pending publication pressure is released and health reports the failure.
    #[test]
    fn cancelled_publication_releases_accounting_and_marks_unhealthy() {
        let metrics = RuntimeMetrics::new(CollectorInstanceId::new());
        let identity = table();
        metrics.publication_started(&identity);
        {
            let _accounting = PublicationAccounting {
                metrics: &metrics,
                identity: &identity,
                rows: 2,
                bytes: 32,
                finished: false,
            };
        }
        assert!(!metrics.healthy());
        assert!(metrics.prometheus().contains("arrowcol_delta_failures_total 1\n"));
        assert_eq!(
            metrics
                .pressure()
                .expect("pressure")
                .rich
                .pending_commits
                .current()
                .get(),
            0
        );
    }

    /// Scenario: Remote Schema Catalog, SQL Server routing leases, and local Delta are live.
    /// Guarantees: Strict catalog validation and authoritative fencing precede generic Delta publication.
    #[tokio::test]
    #[ignore = "requires projects/arrowcol-infra and a running remote catalog service"]
    async fn live_remote_catalog_delta() {
        if std::env::var("ARROWCOL_RUN_LIVE_TESTS").as_deref() != Ok("1") {
            return;
        }
        use crate::{CatalogConfig, RoutingStoreConfig, SqlServerConnectionConfig};
        use arrow_array::Int64Array;
        use arrowcol_catalog::SchemaValidator;
        use arrowcol_protocol::{ClaimedSchemaFingerprint, fingerprint_schema};

        let repository_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let password_file = std::env::var("ARROWCOL_SQL_PASSWORD_FILE")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| repository_root.join("projects/arrowcol-infra/secrets/arrowcol-app-password.txt"));
        let sql = SqlServerConnectionConfig {
            host: std::env::var("ARROWCOL_SQL_HOST").unwrap_or_else(|_| "127.0.0.1".to_owned()),
            port: std::env::var("ARROWCOL_SQL_PORT")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(14_333),
            database: "arrowcol".to_owned(),
            username: "arrowcol_app".to_owned(),
            password_file,
            trust_server_certificate: true,
            connect_timeout: std::time::Duration::from_secs(15),
            command_timeout: std::time::Duration::from_secs(30),
            pool_max_size: 0,
            pool_acquire_timeout: std::time::Duration::from_secs(5),
        };
        let catalog_config = CatalogConfig::Remote {
            endpoint: std::env::var("ARROWCOL_CATALOG_ENDPOINT")
                .expect("ARROWCOL_CATALOG_ENDPOINT must point to the running catalog service"),
            maximum_cache_age: std::time::Duration::from_secs(10),
        };
        let (catalog_store, control) = catalog_config.start().await.expect("start live catalog");
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let table_name = format!("dfe_events_{}", &suffix[..12]);
        let completion = control
            .execute_ddl(arrowcol_catalog::FlightSqlDdlRequest::new(format!(
                "CREATE TABLE arrowcol.live.{table_name} (id BIGINT NOT NULL, label STRING) USING DELTA"
            )))
            .await
            .expect("live DDL");
        let schema = catalog_store
            .current_schema(completion.identity())
            .await
            .expect("current schema")
            .expect("registered schema");
        let arrow_schema = Arc::new(schema.arrow_schema().expect("Arrow schema"));
        SchemaValidator::new(Arc::clone(&catalog_store))
            .validate(
                completion.identity(),
                ClaimedSchemaFingerprint::new(fingerprint_schema(arrow_schema.as_ref())),
                arrow_schema.as_ref(),
            )
            .await
            .expect("exact live validation");

        let routing_config = RoutingStoreConfig::SqlServer { connection: sql };
        let routing = routing_config.build().expect("routing store");
        let holder = CollectorInstanceId::new();
        let observed = now();
        routing
            .register_collector(&CollectorRegistration {
                instance_id: holder,
                instance_key: "dfe-live-e2e".to_owned(),
                implementation_pool: ImplementationPool::Dataflow,
                flight_endpoint: "127.0.0.1:32010".parse().expect("address"),
                catalog_capable: true,
                max_concurrent_streams: PositiveMeasurement::new(4).expect("positive"),
                started_at_unix_ms: observed,
                heartbeat_at_unix_ms: observed,
                lease_expires_at_unix_ms: UnixMillis::new(observed.get() + 60_000).expect("expiry"),
            })
            .await
            .expect("live registration");
        let zero =
            PressureGauge::new(Measurement::ZERO, PositiveMeasurement::new(4).expect("positive")).expect("gauge");
        routing
            .publish_pressure(&RichPressureSnapshot {
                instance_id: holder,
                observed_at_unix_ms: observed,
                cpu_utilization_bps: BasisPoints::new(0).expect("bps"),
                rss_bytes: Measurement::ZERO,
                rss_limit_bytes: PositiveMeasurement::new(1).expect("positive"),
                active_streams: zero,
                received_bytes: Measurement::ZERO,
                received_rows: Measurement::ZERO,
                received_batches: Measurement::ZERO,
                buffered_bytes: zero,
                buffered_rows: zero,
                buffered_batches: zero,
                available_permits: PressureGauge::new(
                    Measurement::new(4).expect("measurement"),
                    PositiveMeasurement::new(4).expect("positive"),
                )
                .expect("gauge"),
                pending_commits: zero,
                oldest_buffer_age_ms: Measurement::ZERO,
                delta_pressure_bps: BasisPoints::new(0).expect("bps"),
                quiver_pressure_bps: BasisPoints::new(0).expect("bps"),
                dfe_pressure_bps: BasisPoints::new(0).expect("bps"),
                delta_state: SubsystemState::Ready,
                quiver_state: SubsystemState::Disabled,
                dfe_state: SubsystemState::Ready,
                accepting_deliveries: true,
                tables: Vec::new(),
            })
            .await
            .expect("live pressure");
        let lease = routing
            .claim_lease(&LeaseClaim {
                key: LeaseKey::new(ImplementationPool::Dataflow, completion.identity().clone()),
                candidate_instance_id: holder,
                now_unix_ms: observed,
                expires_at_unix_ms: UnixMillis::new(observed.get() + 60_000).expect("expiry"),
                minimum_snapshot_at_unix_ms: observed,
                distinct_table_owners: false,
            })
            .await
            .expect("live lease");

        let output = repository_root.join("projects/arrowcol-dataflow-rust/.temp/live-remote-catalog-delta");
        let _ = std::fs::remove_dir_all(&output);
        std::fs::create_dir_all(&output).expect("create output");
        let delta_log = output
            .join("arrowcol/live")
            .join(&table_name)
            .join("_delta_log/00000000000000000001.json");
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(output.clone());
        let exporter = GenericDeltaExporter::with_store(
            output,
            Arc::clone(&routing),
            arrow_deltalake::commit::CommitOptions {
                max_files_per_commit: 1,
                max_pending_files: 2,
                ..Default::default()
            },
            Arc::new(RuntimeMetrics::new(holder)),
        )
        .expect("live exporter");
        let batch = arrow_array::RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int64Array::from(vec![1_i64])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("live")])) as ArrayRef,
            ],
        )
        .expect("live batch");
        let records = encode_record_batch(
            ArrowcolBatchEnvelope {
                publication_id: Some(arrowcol_protocol::PublicationId::new()),
                ingested_at_ms: Some(crate::config::now_unix_millis().expect("stamp")),
                table: completion.identity().clone(),
                source_schema_version: schema.version(),
                target_schema_version: schema.version(),
                lease_id: lease.lease_id,
                holder_instance_id: lease.holder_instance_id,
                fencing_token: lease.fencing_epoch,
                instance_key: "dfe-live-e2e".to_owned(),
            },
            batch,
        )
        .expect("live pdata");
        exporter
            .export(OtapPdata::new_todo_context(
                otel_arrow_dfe_pdata_codec::OtapPayload::from_pdata_arrow(records),
            ))
            .await
            .expect("live Delta export");
        assert!(delta_log.exists());
    }
}
