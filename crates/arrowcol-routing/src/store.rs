use arrowcol_protocol::{CollectorInstanceId, UnixMillis};
use async_trait::async_trait;

use crate::{
    CollectorRegistration, CollectorState, LeaseKey, RichPressureSnapshot, RoutingError, RoutingErrorKind,
    RoutingLease, RoutingResult, RoutingView, RunTablePin,
};

/// Request to create or observe an active lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseClaim {
    /// Ownership key.
    pub key: LeaseKey,
    /// Deterministically selected candidate.
    pub candidate_instance_id: CollectorInstanceId,
    /// Lease issue time.
    pub now_unix_ms: UnixMillis,
    /// Exclusive lease expiry.
    pub expires_at_unix_ms: UnixMillis,
    /// Oldest pressure timestamp acceptable at compare-and-set time.
    pub minimum_snapshot_at_unix_ms: UnixMillis,
    /// Prevent assignment to a collector that owns another active table lease.
    pub distinct_table_owners: bool,
}

/// Compare-and-set request to begin drain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseCas {
    /// Ownership key.
    pub key: LeaseKey,
    /// Expected logical version.
    pub expected_version: u64,
    /// Mutation time.
    pub now_unix_ms: UnixMillis,
}

/// Compare-and-set request to extend an active lease without changing its
/// lineage, holder, or fencing epoch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseRenewal {
    /// Ownership key.
    pub key: LeaseKey,
    /// Expected logical version.
    pub expected_version: u64,
    /// Mutation time.
    pub now_unix_ms: UnixMillis,
    /// New exclusive expiry; must be later than the current expiry.
    pub expires_at_unix_ms: UnixMillis,
}

impl LeaseRenewal {
    /// Validates request bounds before any persistence access.
    ///
    /// # Errors
    ///
    /// Returns invalid configuration when the renewed lease window is empty.
    pub fn validate(&self) -> RoutingResult<()> {
        if self.expires_at_unix_ms <= self.now_unix_ms {
            return Err(RoutingError::new(
                RoutingErrorKind::InvalidConfiguration,
                "routing lease expiry must be later than renewal",
            ));
        }
        Ok(())
    }
}

/// Compare-and-set request to transfer a fully drained lease.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseTransfer {
    /// Ownership key.
    pub key: LeaseKey,
    /// Expected draining version.
    pub expected_version: u64,
    /// New owner.
    pub candidate_instance_id: CollectorInstanceId,
    /// New lease issue time.
    pub now_unix_ms: UnixMillis,
    /// New exclusive expiry.
    pub expires_at_unix_ms: UnixMillis,
    /// Oldest pressure timestamp acceptable for the new owner.
    pub minimum_snapshot_at_unix_ms: UnixMillis,
    /// Prevent assignment to a collector that owns another active table lease.
    pub distinct_table_owners: bool,
}

/// Compare-and-set request to hand a crashed holder's lease directly to the
/// restarted process registered under the same instance key.
///
/// No drain proof is required: the successor owns the predecessor's durable
/// buffer volume and replays its persisted backlog.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseSuccession {
    /// Ownership key.
    pub key: LeaseKey,
    /// Expected active or draining version.
    pub expected_version: u64,
    /// Current holder whose registration expired or reached a terminal state.
    pub predecessor_instance_id: CollectorInstanceId,
    /// Live process lifetime registered under the predecessor's instance key.
    pub successor_instance_id: CollectorInstanceId,
    /// New lease issue time.
    pub now_unix_ms: UnixMillis,
    /// New exclusive expiry.
    pub expires_at_unix_ms: UnixMillis,
    /// Oldest pressure timestamp acceptable for the successor.
    pub minimum_snapshot_at_unix_ms: UnixMillis,
    /// Prevent assignment to a collector that owns another active table lease.
    pub distinct_table_owners: bool,
}

impl LeaseSuccession {
    /// Validates request bounds before any persistence access.
    ///
    /// # Errors
    ///
    /// Returns invalid configuration when the new lease window is empty or the
    /// predecessor and successor are the same process lifetime.
    pub fn validate(&self) -> RoutingResult<()> {
        if self.expires_at_unix_ms <= self.now_unix_ms {
            return Err(RoutingError::new(
                RoutingErrorKind::InvalidConfiguration,
                "routing lease expiry must be later than issuance",
            ));
        }
        if self.predecessor_instance_id == self.successor_instance_id {
            return Err(RoutingError::new(
                RoutingErrorKind::InvalidConfiguration,
                "routing lease successor must be a different process lifetime",
            ));
        }
        Ok(())
    }
}

/// Persistence contract shared by router replicas.
#[async_trait]
pub trait RoutingStore: Send + Sync {
    /// Registers or refreshes one collector process lifetime.
    async fn register_collector(&self, registration: &CollectorRegistration) -> RoutingResult<()>;

    /// Extends a collector registration lease without reviving an expired draining collector.
    async fn heartbeat_collector(
        &self,
        instance_id: CollectorInstanceId,
        heartbeat_at: UnixMillis,
        lease_expires_at: UnixMillis,
    ) -> RoutingResult<()>;

    /// Changes collector lifecycle state without extending the lease or advancing the heartbeat past its bounds.
    async fn set_collector_state(
        &self,
        instance_id: CollectorInstanceId,
        state: CollectorState,
        changed_at: UnixMillis,
    ) -> RoutingResult<()>;

    /// Publishes a validated latest pressure snapshot plus history.
    async fn publish_pressure(&self, snapshot: &RichPressureSnapshot) -> RoutingResult<()>;

    /// Loads the complete immutable routing view.
    async fn load_view(&self, loaded_at: UnixMillis) -> RoutingResult<RoutingView>;

    /// Atomically creates a lease or returns the unexpired winner.
    async fn claim_lease(&self, claim: &LeaseClaim) -> RoutingResult<RoutingLease>;

    /// Atomically creates or verifies the complete immutable table set for a run.
    ///
    /// An exact retry is allowed only while the original set and expiry remain
    /// intact; missing, additional, or expired rows are never recreated.
    async fn initialize_run_table_set(
        &self,
        run_id: &str,
        expected: &[LeaseKey],
        expires_at: UnixMillis,
        now: UnixMillis,
    ) -> RoutingResult<()>;

    /// Loads and validates an existing run pin against the current table lease.
    ///
    /// An expired or changed pin is an error, never an invitation to select a
    /// replacement collector.
    async fn get_run_table_pin(
        &self,
        run_id: &str,
        key: &LeaseKey,
        now: UnixMillis,
    ) -> RoutingResult<Option<RunTablePin>>;

    /// Binds an initial owner only for an existing, live pending run/table marker
    /// and a still-current SQL lease. Exact retries return the original binding.
    async fn bind_initial_run_table_pin(&self, pin: &RunTablePin, now: UnixMillis) -> RoutingResult<RunTablePin>;

    /// Returns whether any unexpired run pin protects this table lease from transfer.
    async fn has_active_run_table_pin(&self, key: &LeaseKey, now: UnixMillis) -> RoutingResult<bool>;

    /// Atomically extends an unexpired active lease for its current holder.
    ///
    /// The lease ID, holder, and fencing epoch are preserved, so work admitted
    /// under the lease and run-table pins remain valid. A missing, draining,
    /// expired, concurrently changed, or non-extended lease returns
    /// [`RoutingErrorKind::Conflict`] without mutation.
    async fn renew_lease(&self, request: &LeaseRenewal) -> RoutingResult<RoutingLease>;

    /// Atomically changes an active lease to draining.
    async fn begin_lease_drain(&self, request: &LeaseCas) -> RoutingResult<RoutingLease>;

    /// Atomically transfers a draining lease with a greater fencing epoch.
    async fn transfer_drained_lease(&self, request: &LeaseTransfer) -> RoutingResult<RoutingLease>;

    /// Atomically transfers a valid active or draining lease from a dead
    /// holder to its same-instance-key successor without a drain proof.
    ///
    /// The predecessor must still hold the expected lease version, and its
    /// registration must have expired or reached the stopped or failed state.
    /// The successor must be a different, live, ready process lifetime in the
    /// lease's pool with the predecessor's instance key and fresh accepting
    /// pressure. Success issues a new active lease ID with the next fencing
    /// epoch and lease version. Invalid request bounds return
    /// [`RoutingErrorKind::InvalidConfiguration`]; any unmet persisted
    /// precondition returns [`RoutingErrorKind::Conflict`] without mutation.
    async fn transfer_to_successor(&self, request: &LeaseSuccession) -> RoutingResult<RoutingLease>;
}
