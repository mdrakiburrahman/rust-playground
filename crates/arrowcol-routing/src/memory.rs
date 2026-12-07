use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrowcol_protocol::{CollectorInstanceId, FencingToken, LeaseId, UnixMillis};
use async_trait::async_trait;
use tokio::sync::Mutex;

use crate::{
    CollectorRecord, CollectorRegistration, CollectorState, LeaseCas, LeaseClaim, LeaseRenewal, LeaseState,
    LeaseSuccession, LeaseTransfer, RichPressureSnapshot, RoutingError, RoutingErrorKind, RoutingLease, RoutingResult,
    RoutingStore, RoutingView, RunTablePin,
};

#[derive(Default)]
struct MemoryState {
    collectors: BTreeMap<CollectorInstanceId, CollectorRecord>,
    leases: BTreeMap<crate::LeaseKey, RoutingLease>,
    run_pin_sets: BTreeMap<String, (Vec<crate::LeaseKey>, UnixMillis)>,
    run_pin_markers: BTreeMap<(String, crate::LeaseKey), bool>,
    run_table_pins: BTreeMap<(String, crate::LeaseKey), RunTablePin>,
}

/// Operation counts used to prove request-path cache behavior.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemoryOperationCounts {
    /// View loads.
    pub load_view: u64,
    /// Lease claims.
    pub claim_lease: u64,
    /// Initial run-table owner binding attempts.
    pub bind_initial_run_table_pin: u64,
    /// Renewal compare-and-set operations.
    pub renew: u64,
    /// Drain compare-and-set operations.
    pub begin_drain: u64,
    /// Transfer compare-and-set operations.
    pub transfer: u64,
    /// Crash-succession compare-and-set operations.
    pub succession: u64,
}

/// Deterministic in-memory implementation for unit and race tests.
#[derive(Clone)]
pub struct MemoryRoutingStore {
    state: Arc<Mutex<MemoryState>>,
    available: Arc<AtomicBool>,
    load_view: Arc<AtomicU64>,
    claim_lease: Arc<AtomicU64>,
    bind_initial_run_table_pin: Arc<AtomicU64>,
    renew: Arc<AtomicU64>,
    begin_drain: Arc<AtomicU64>,
    transfer: Arc<AtomicU64>,
    succession: Arc<AtomicU64>,
}

impl Default for MemoryRoutingStore {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(MemoryState::default())),
            available: Arc::new(AtomicBool::new(true)),
            load_view: Arc::new(AtomicU64::new(0)),
            claim_lease: Arc::new(AtomicU64::new(0)),
            bind_initial_run_table_pin: Arc::new(AtomicU64::new(0)),
            renew: Arc::new(AtomicU64::new(0)),
            begin_drain: Arc::new(AtomicU64::new(0)),
            transfer: Arc::new(AtomicU64::new(0)),
            succession: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl MemoryRoutingStore {
    /// Enables or disables the in-memory persistence service.
    ///
    /// This is intended for deterministic SQL-outage tests.
    pub fn set_available(&self, available: bool) {
        self.available.store(available, Ordering::Relaxed);
    }

    /// Returns persistence operation counts.
    #[must_use]
    pub fn operation_counts(&self) -> MemoryOperationCounts {
        MemoryOperationCounts {
            load_view: self.load_view.load(Ordering::Relaxed),
            claim_lease: self.claim_lease.load(Ordering::Relaxed),
            bind_initial_run_table_pin: self.bind_initial_run_table_pin.load(Ordering::Relaxed),
            renew: self.renew.load(Ordering::Relaxed),
            begin_drain: self.begin_drain.load(Ordering::Relaxed),
            transfer: self.transfer.load(Ordering::Relaxed),
            succession: self.succession.load(Ordering::Relaxed),
        }
    }

    /// Inserts a lease fixture after validation.
    ///
    /// # Errors
    ///
    /// Returns corrupt state for an invalid lease fixture.
    pub async fn insert_lease(&self, lease: RoutingLease) -> RoutingResult<()> {
        lease.validate()?;
        self.state.lock().await.leases.insert(lease.key.clone(), lease);
        Ok(())
    }

    /// Removes only the owner row to model authority-row loss in fail-closed tests.
    #[doc(hidden)]
    pub async fn remove_run_table_pin_for_test(&self, run_id: &str, key: &crate::LeaseKey) -> bool {
        self.state
            .lock()
            .await
            .run_table_pins
            .remove(&(run_id.to_owned(), key.clone()))
            .is_some()
    }
}

#[async_trait]
impl RoutingStore for MemoryRoutingStore {
    async fn register_collector(&self, registration: &CollectorRegistration) -> RoutingResult<()> {
        self.ensure_available()?;
        registration.validate()?;
        let mut state = self.state.lock().await;
        let mut registration = registration.clone();
        let mut pressure = None;
        if let Some(existing) = state.collectors.get(&registration.instance_id) {
            if existing.state != CollectorState::Ready {
                return Err(RoutingError::new(
                    RoutingErrorKind::Conflict,
                    "collector registration was fenced: the instance already left the ready state",
                ));
            }
            registration.heartbeat_at_unix_ms = registration
                .heartbeat_at_unix_ms
                .max(existing.registration.heartbeat_at_unix_ms);
            registration.lease_expires_at_unix_ms = registration
                .lease_expires_at_unix_ms
                .max(existing.registration.lease_expires_at_unix_ms);
            pressure = existing.pressure.clone();
        }
        state.collectors.insert(
            registration.instance_id,
            CollectorRecord {
                registration,
                state: CollectorState::Ready,
                pressure,
            },
        );
        Ok(())
    }

    async fn heartbeat_collector(
        &self,
        instance_id: CollectorInstanceId,
        heartbeat_at: UnixMillis,
        lease_expires_at: UnixMillis,
    ) -> RoutingResult<()> {
        self.ensure_available()?;
        let mut state = self.state.lock().await;
        let collector = state.collectors.get_mut(&instance_id).ok_or_else(|| {
            RoutingError::new(
                RoutingErrorKind::PoolUnavailable,
                "collector registration was not found",
            )
        })?;
        if lease_expires_at <= heartbeat_at {
            return Err(RoutingError::new(
                RoutingErrorKind::InvalidConfiguration,
                "collector heartbeat timestamps are invalid",
            ));
        }
        if !matches!(collector.state, CollectorState::Ready | CollectorState::Draining)
            || (collector.state == CollectorState::Draining
                && heartbeat_at >= collector.registration.lease_expires_at_unix_ms)
        {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "collector heartbeat was fenced: the instance is missing, terminal, or expired while draining",
            ));
        }
        collector.registration.heartbeat_at_unix_ms = collector.registration.heartbeat_at_unix_ms.max(heartbeat_at);
        collector.registration.lease_expires_at_unix_ms =
            collector.registration.lease_expires_at_unix_ms.max(lease_expires_at);
        Ok(())
    }

    async fn set_collector_state(
        &self,
        instance_id: CollectorInstanceId,
        new_state: CollectorState,
        changed_at: UnixMillis,
    ) -> RoutingResult<()> {
        self.ensure_available()?;
        let mut state = self.state.lock().await;
        let collector = state.collectors.get_mut(&instance_id).ok_or_else(|| {
            RoutingError::new(
                RoutingErrorKind::PoolUnavailable,
                "collector registration was not found",
            )
        })?;
        if !collector.state.may_transition_to(new_state) {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "collector state change was fenced: the instance is missing or the transition would regress",
            ));
        }
        collector.state = new_state;
        if changed_at < collector.registration.lease_expires_at_unix_ms {
            collector.registration.heartbeat_at_unix_ms = collector.registration.heartbeat_at_unix_ms.max(changed_at);
        }
        Ok(())
    }

    async fn publish_pressure(&self, snapshot: &RichPressureSnapshot) -> RoutingResult<()> {
        self.ensure_available()?;
        snapshot.validate_at(snapshot.observed_at_unix_ms, &crate::PressurePolicy::default())?;
        let mut state = self.state.lock().await;
        let collector = state.collectors.get_mut(&snapshot.instance_id).ok_or_else(|| {
            RoutingError::new(
                RoutingErrorKind::PoolUnavailable,
                "collector registration was not found",
            )
        })?;
        if collector
            .pressure
            .as_ref()
            .is_some_and(|current| current.observed_at_unix_ms >= snapshot.observed_at_unix_ms)
        {
            return Err(RoutingError::new(
                RoutingErrorKind::InvalidSnapshot,
                "collector pressure timestamp did not advance",
            ));
        }
        collector.pressure = Some(snapshot.clone());
        Ok(())
    }

    async fn load_view(&self, loaded_at: UnixMillis) -> RoutingResult<RoutingView> {
        self.load_view.fetch_add(1, Ordering::Relaxed);
        self.ensure_available()?;
        let state = self.state.lock().await;
        Ok(RoutingView {
            loaded_at_unix_ms: loaded_at,
            collectors: state.collectors.clone(),
            leases: state.leases.clone(),
        })
    }

    async fn claim_lease(&self, claim: &LeaseClaim) -> RoutingResult<RoutingLease> {
        self.claim_lease.fetch_add(1, Ordering::Relaxed);
        self.ensure_available()?;
        if claim.expires_at_unix_ms <= claim.now_unix_ms {
            return Err(RoutingError::new(
                RoutingErrorKind::InvalidConfiguration,
                "routing lease expiry must be later than issuance",
            ));
        }
        let mut state = self.state.lock().await;
        if let Some(existing) = state.leases.get(&claim.key)
            && existing.is_valid_at(claim.now_unix_ms)
        {
            if claim.distinct_table_owners {
                validate_distinct_table_owner(&state, &claim.key, existing.holder_instance_id, claim.now_unix_ms)?;
            }
            return Ok(existing.clone());
        }
        if has_active_run_pin(&state, &claim.key, claim.now_unix_ms) {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "expired table lease is protected by an active immutable OAT run pin",
            ));
        }
        validate_candidate(
            &state,
            claim.candidate_instance_id,
            claim.key.implementation_pool,
            claim.minimum_snapshot_at_unix_ms,
        )?;
        if claim.distinct_table_owners {
            validate_distinct_table_owner(&state, &claim.key, claim.candidate_instance_id, claim.now_unix_ms)?;
        }
        let (epoch, version) = state.leases.get(&claim.key).map_or((1, 1), |existing| {
            (
                existing.fencing_epoch.get().saturating_add(1),
                existing.lease_version.saturating_add(1),
            )
        });
        let lease = RoutingLease {
            key: claim.key.clone(),
            lease_id: LeaseId::new(),
            holder_instance_id: claim.candidate_instance_id,
            fencing_epoch: FencingToken::new(epoch).map_err(|cause| {
                RoutingError::new(
                    RoutingErrorKind::CorruptState,
                    format!("fencing epoch is exhausted: {cause}"),
                )
            })?,
            lease_version: version,
            state: LeaseState::Active,
            issued_at_unix_ms: claim.now_unix_ms,
            renewed_at_unix_ms: claim.now_unix_ms,
            expires_at_unix_ms: claim.expires_at_unix_ms,
            drain_started_at_unix_ms: None,
        };
        lease.validate()?;
        state.leases.insert(claim.key.clone(), lease.clone());
        Ok(lease)
    }

    async fn initialize_run_table_set(
        &self,
        run_id: &str,
        expected: &[crate::LeaseKey],
        expires_at: UnixMillis,
        now: UnixMillis,
    ) -> RoutingResult<()> {
        self.ensure_available()?;
        if uuid::Uuid::parse_str(run_id).is_err()
            || expires_at <= now
            || expected.is_empty()
            || expected.len() > 32
            || expected.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(RoutingError::new(
                RoutingErrorKind::InvalidConfiguration,
                "OAT run pin set requires a UUID, future expiry, and 1..=32 sorted unique table keys",
            ));
        }
        let mut state = self.state.lock().await;
        if let Some((existing, existing_expiry)) = state.run_pin_sets.get(run_id) {
            let marker_keys = state
                .run_pin_markers
                .keys()
                .filter(|(candidate_run, _)| candidate_run == run_id)
                .map(|(_, key)| key.clone())
                .collect::<Vec<_>>();
            let pin_keys = state
                .run_table_pins
                .keys()
                .filter(|(candidate_run, _)| candidate_run == run_id)
                .map(|(_, key)| key.clone())
                .collect::<Vec<_>>();
            if *existing_expiry <= now
                || *existing_expiry != expires_at
                || existing != expected
                || marker_keys.as_slice() != existing.as_slice()
                || pin_keys.iter().any(|key| !existing.contains(key))
            {
                return Err(RoutingError::new(
                    RoutingErrorKind::Conflict,
                    "immutable OAT run pin set is expired, incomplete, or different from its original identity set",
                ));
            }
            return Ok(());
        }
        state
            .run_pin_sets
            .insert(run_id.to_owned(), (expected.to_vec(), expires_at));
        for key in expected {
            state.run_pin_markers.insert((run_id.to_owned(), key.clone()), false);
        }
        Ok(())
    }

    async fn get_run_table_pin(
        &self,
        run_id: &str,
        key: &crate::LeaseKey,
        now: UnixMillis,
    ) -> RoutingResult<Option<RunTablePin>> {
        self.ensure_available()?;
        let state = self.state.lock().await;
        let (expected, expiry) = state
            .run_pin_sets
            .get(run_id)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "immutable OAT run pin set is missing"))?;
        if *expiry <= now || !expected.contains(key) {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "immutable OAT run pin set is expired or does not include this table",
            ));
        }
        let marker = state
            .run_pin_markers
            .get(&(run_id.to_owned(), key.clone()))
            .ok_or_else(|| {
                RoutingError::new(
                    RoutingErrorKind::CorruptState,
                    "OAT table initialization marker is missing",
                )
            })?;
        let pin = state.run_table_pins.get(&(run_id.to_owned(), key.clone()));
        match (*marker, pin) {
            (false, None) => return Ok(None),
            (false, Some(_)) => {
                return Err(RoutingError::new(
                    RoutingErrorKind::CorruptState,
                    "pending OAT table marker unexpectedly has an owner binding",
                ));
            }
            (true, None) => {
                return Err(RoutingError::new(
                    RoutingErrorKind::CorruptState,
                    "bound OAT table marker is missing its immutable owner",
                ));
            }
            (true, Some(pin)) => {
                let pin = pin.clone();
                validate_run_pin_against_lease(&state, &pin, now)?;
                return Ok(Some(pin));
            }
        }
    }

    async fn bind_initial_run_table_pin(&self, pin: &RunTablePin, now: UnixMillis) -> RoutingResult<RunTablePin> {
        self.bind_initial_run_table_pin.fetch_add(1, Ordering::Relaxed);
        self.ensure_available()?;
        pin.validate(now)?;
        let mut state = self.state.lock().await;
        let (expected, expiry) = state
            .run_pin_sets
            .get(&pin.run_id)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "immutable OAT run pin set is missing"))?;
        if *expiry <= now || *expiry != pin.expires_at_unix_ms || !expected.contains(&pin.key) {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "OAT pin does not match a live immutable run/table initialization marker",
            ));
        }
        let marker_key = (pin.run_id.clone(), pin.key.clone());
        let marker = state.run_pin_markers.get(&marker_key).copied().ok_or_else(|| {
            RoutingError::new(
                RoutingErrorKind::CorruptState,
                "OAT table initialization marker is missing",
            )
        })?;
        if marker {
            let existing = state.run_table_pins.get(&marker_key).ok_or_else(|| {
                RoutingError::new(
                    RoutingErrorKind::CorruptState,
                    "bound OAT table marker is missing its owner",
                )
            })?;
            if !same_run_pin(existing, pin) {
                return Err(RoutingError::new(
                    RoutingErrorKind::Conflict,
                    "immutable OAT run-table pin already exists with a different owner",
                ));
            }
            validate_run_pin_against_lease(&state, existing, now)?;
            return Ok(existing.clone());
        }
        if state.run_table_pins.contains_key(&marker_key) {
            return Err(RoutingError::new(
                RoutingErrorKind::CorruptState,
                "pending OAT table marker unexpectedly has an owner binding",
            ));
        }
        validate_run_pin_against_lease(&state, pin, now)?;
        state.run_table_pins.insert(marker_key.clone(), pin.clone());
        state.run_pin_markers.insert(marker_key, true);
        Ok(pin.clone())
    }

    async fn has_active_run_table_pin(&self, key: &crate::LeaseKey, now: UnixMillis) -> RoutingResult<bool> {
        self.ensure_available()?;
        let state = self.state.lock().await;
        Ok(has_active_run_pin(&state, key, now))
    }

    async fn renew_lease(&self, request: &LeaseRenewal) -> RoutingResult<RoutingLease> {
        self.renew.fetch_add(1, Ordering::Relaxed);
        self.ensure_available()?;
        request.validate()?;
        let mut state = self.state.lock().await;
        let existing = state
            .leases
            .get_mut(&request.key)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "routing lease was not found"))?;
        if existing.lease_version != request.expected_version
            || existing.state != LeaseState::Active
            || !existing.is_valid_at(request.now_unix_ms)
            || request.expires_at_unix_ms <= existing.expires_at_unix_ms
        {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "routing lease changed or cannot be extended before renewal compare-and-set",
            ));
        }
        existing.lease_version = existing
            .lease_version
            .checked_add(1)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::CorruptState, "routing lease version is exhausted"))?;
        existing.renewed_at_unix_ms = request.now_unix_ms;
        existing.expires_at_unix_ms = request.expires_at_unix_ms;
        existing.validate()?;
        Ok(existing.clone())
    }

    async fn begin_lease_drain(&self, request: &LeaseCas) -> RoutingResult<RoutingLease> {
        self.begin_drain.fetch_add(1, Ordering::Relaxed);
        self.ensure_available()?;
        let mut state = self.state.lock().await;
        if has_active_run_pin(&state, &request.key, request.now_unix_ms) {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "table lease is protected by an active immutable OAT run pin",
            ));
        }
        let existing = state
            .leases
            .get_mut(&request.key)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "routing lease was not found"))?;
        if existing.lease_version != request.expected_version || existing.state != LeaseState::Active {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "routing lease changed before drain compare-and-set",
            ));
        }
        existing.lease_version = existing
            .lease_version
            .checked_add(1)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::CorruptState, "routing lease version is exhausted"))?;
        existing.state = LeaseState::Draining;
        existing.renewed_at_unix_ms = request.now_unix_ms;
        existing.drain_started_at_unix_ms = Some(request.now_unix_ms);
        existing.validate()?;
        Ok(existing.clone())
    }

    async fn transfer_drained_lease(&self, request: &LeaseTransfer) -> RoutingResult<RoutingLease> {
        self.transfer.fetch_add(1, Ordering::Relaxed);
        self.ensure_available()?;
        let mut state = self.state.lock().await;
        if has_active_run_pin(&state, &request.key, request.now_unix_ms) {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "table lease is protected by an active immutable OAT run pin",
            ));
        }
        let existing = state
            .leases
            .get(&request.key)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "routing lease was not found"))?;
        if existing.lease_version != request.expected_version || existing.state != LeaseState::Draining {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "routing lease changed before transfer compare-and-set",
            ));
        }
        validate_candidate(
            &state,
            request.candidate_instance_id,
            request.key.implementation_pool,
            request.minimum_snapshot_at_unix_ms,
        )?;
        if request.distinct_table_owners {
            validate_distinct_table_owner(&state, &request.key, request.candidate_instance_id, request.now_unix_ms)?;
        }
        let existing = state
            .leases
            .get_mut(&request.key)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "routing lease was not found"))?;

        existing.lease_id = LeaseId::new();
        existing.holder_instance_id = request.candidate_instance_id;
        existing.fencing_epoch = existing.fencing_epoch.next().map_err(|cause| {
            RoutingError::new(
                RoutingErrorKind::CorruptState,
                format!("fencing epoch is exhausted: {cause}"),
            )
        })?;
        existing.lease_version = existing
            .lease_version
            .checked_add(1)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::CorruptState, "routing lease version is exhausted"))?;
        existing.state = LeaseState::Active;
        existing.issued_at_unix_ms = request.now_unix_ms;
        existing.renewed_at_unix_ms = request.now_unix_ms;
        existing.expires_at_unix_ms = request.expires_at_unix_ms;
        existing.drain_started_at_unix_ms = None;
        existing.validate()?;
        Ok(existing.clone())
    }

    async fn transfer_to_successor(&self, request: &LeaseSuccession) -> RoutingResult<RoutingLease> {
        self.succession.fetch_add(1, Ordering::Relaxed);
        self.ensure_available()?;
        request.validate()?;
        let mut state = self.state.lock().await;
        if has_active_run_pin(&state, &request.key, request.now_unix_ms) {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "table lease is protected by an active immutable OAT run pin",
            ));
        }
        let existing = state
            .leases
            .get(&request.key)
            .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "routing lease was not found"))?;
        if existing.lease_version != request.expected_version
            || existing.holder_instance_id != request.predecessor_instance_id
            || !existing.is_valid_at(request.now_unix_ms)
        {
            return Err(RoutingError::new(
                RoutingErrorKind::Conflict,
                "routing lease changed or expired before succession compare-and-set",
            ));
        }
        validate_successor(&state, request)?;
        if request.distinct_table_owners {
            validate_distinct_table_owner(&state, &request.key, request.successor_instance_id, request.now_unix_ms)?;
        }
        let lease = RoutingLease {
            key: request.key.clone(),
            lease_id: LeaseId::new(),
            holder_instance_id: request.successor_instance_id,
            fencing_epoch: existing.fencing_epoch.next().map_err(|cause| {
                RoutingError::new(
                    RoutingErrorKind::CorruptState,
                    format!("fencing epoch is exhausted: {cause}"),
                )
            })?,
            lease_version: existing.lease_version.checked_add(1).ok_or_else(|| {
                RoutingError::new(RoutingErrorKind::CorruptState, "routing lease version is exhausted")
            })?,
            state: LeaseState::Active,
            issued_at_unix_ms: request.now_unix_ms,
            renewed_at_unix_ms: request.now_unix_ms,
            expires_at_unix_ms: request.expires_at_unix_ms,
            drain_started_at_unix_ms: None,
        };
        lease.validate()?;
        state.leases.insert(request.key.clone(), lease.clone());
        Ok(lease)
    }
}

impl MemoryRoutingStore {
    fn ensure_available(&self) -> RoutingResult<()> {
        if self.available.load(Ordering::Relaxed) {
            Ok(())
        } else {
            Err(RoutingError::new(
                RoutingErrorKind::Database,
                "in-memory routing store is simulating an outage",
            ))
        }
    }
}

fn has_active_run_pin(state: &MemoryState, key: &crate::LeaseKey, now: UnixMillis) -> bool {
    state
        .run_table_pins
        .values()
        .any(|pin| pin.key == *key && pin.expires_at_unix_ms > now)
}

fn validate_run_pin_against_lease(state: &MemoryState, pin: &RunTablePin, now: UnixMillis) -> RoutingResult<()> {
    pin.validate(now)?;
    let lease = state
        .leases
        .get(&pin.key)
        .ok_or_else(|| RoutingError::new(RoutingErrorKind::Conflict, "pinned routing lease is missing"))?;
    let collector = state.collectors.get(&pin.holder_instance_id).ok_or_else(|| {
        RoutingError::new(
            RoutingErrorKind::Conflict,
            "pinned collector process registration is missing",
        )
    })?;
    if !lease.is_routable_at(now)
        || lease.holder_instance_id != pin.holder_instance_id
        || lease.lease_id != pin.lease_id
        || lease.fencing_epoch != pin.fencing_epoch
        || collector.registration.implementation_pool != pin.key.implementation_pool
        || !collector.registration.is_live_at(now)
        || collector.state != CollectorState::Ready
    {
        return Err(RoutingError::new(
            RoutingErrorKind::Conflict,
            "pinned table owner, lease epoch, or collector process lifetime changed or expired",
        ));
    }
    Ok(())
}

fn same_run_pin(existing: &RunTablePin, requested: &RunTablePin) -> bool {
    existing.run_id == requested.run_id
        && existing.key == requested.key
        && existing.holder_instance_id == requested.holder_instance_id
        && existing.lease_id == requested.lease_id
        && existing.fencing_epoch == requested.fencing_epoch
}

fn validate_distinct_table_owner(
    state: &MemoryState,
    key: &crate::LeaseKey,
    candidate: CollectorInstanceId,
    now: UnixMillis,
) -> RoutingResult<()> {
    if state.leases.values().any(|lease| {
        lease.key.implementation_pool == key.implementation_pool
            && lease.key != *key
            && lease.holder_instance_id == candidate
            && lease.is_routable_at(now)
    }) {
        return Err(RoutingError::new(
            RoutingErrorKind::Conflict,
            "collector already owns another active table lease in distinct table-owner mode",
        ));
    }
    Ok(())
}

fn validate_candidate(
    state: &MemoryState,
    candidate: CollectorInstanceId,
    implementation_pool: arrowcol_protocol::ImplementationPool,
    minimum_snapshot_at: UnixMillis,
) -> RoutingResult<()> {
    let collector = state.collectors.get(&candidate).ok_or_else(|| {
        RoutingError::new(
            RoutingErrorKind::PoolUnavailable,
            "selected collector registration was not found",
        )
    })?;
    if !candidate_is_ready(collector, implementation_pool, minimum_snapshot_at) {
        return Err(RoutingError::new(
            RoutingErrorKind::PoolUnavailable,
            "selected collector is no longer ready with fresh accepting pressure",
        ));
    }
    Ok(())
}

fn candidate_is_ready(
    collector: &CollectorRecord,
    implementation_pool: arrowcol_protocol::ImplementationPool,
    minimum_snapshot_at: UnixMillis,
) -> bool {
    collector.state == CollectorState::Ready
        && collector.registration.implementation_pool == implementation_pool
        && collector.pressure.as_ref().is_some_and(|pressure| {
            pressure.observed_at_unix_ms >= minimum_snapshot_at && pressure.accepting_deliveries
        })
}

fn validate_successor(state: &MemoryState, request: &LeaseSuccession) -> RoutingResult<()> {
    let implementation_pool = request.key.implementation_pool;
    let now = request.now_unix_ms;
    let predecessor = state
        .collectors
        .get(&request.predecessor_instance_id)
        .filter(|predecessor| {
            predecessor.registration.implementation_pool == implementation_pool && predecessor.is_terminated_at(now)
        })
        .ok_or_else(|| {
            RoutingError::new(
                RoutingErrorKind::Conflict,
                "routing lease predecessor registration is missing or still live",
            )
        })?;
    let is_same_key_restart = state
        .collectors
        .get(&request.successor_instance_id)
        .is_some_and(|successor| {
            successor.registration.instance_id != predecessor.registration.instance_id
                && successor.registration.instance_key == predecessor.registration.instance_key
                && successor.registration.lease_expires_at_unix_ms > now
                && candidate_is_ready(successor, implementation_pool, request.minimum_snapshot_at_unix_ms)
        });
    if !is_same_key_restart {
        return Err(RoutingError::new(
            RoutingErrorKind::Conflict,
            "routing lease successor is not a live, ready restart with the predecessor's instance key",
        ));
    }
    Ok(())
}
