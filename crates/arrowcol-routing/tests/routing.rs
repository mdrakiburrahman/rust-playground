use std::sync::Arc;

use arrowcol_protocol::{
    BasisPoints, CatalogName, ClaimedSchemaFingerprint, CollectorInstanceId, ImplementationPool, IngestMetadata,
    Measurement, PositiveMeasurement, PressureGauge, ProtocolVersion, SchemaFingerprint, SchemaName, TableIdentity,
    TableName, UnixMillis,
};
use arrowcol_routing::{
    CollectorRegistration, CollectorState, LeaseCas, LeaseClaim, LeaseKey, LeaseRenewal, LeaseState, LeaseSuccession,
    LeaseTransfer, MemoryRoutingStore, RebalanceReport, RichPressureSnapshot, RouteSource, RoutingEngine,
    RoutingErrorKind, RoutingLease, RoutingPolicy, RoutingStore, SubsystemState, TablePressure, rank_collectors,
};

const OAT_RUN_CONCURRENT: &str = "00000000-0000-0000-0000-000000000001";
const OAT_RUN_EXPIRY: &str = "00000000-0000-0000-0000-000000000002";
const OAT_RUN_RESTART: &str = "00000000-0000-0000-0000-000000000003";
const OAT_RUN_REPLACEMENT: &str = "00000000-0000-0000-0000-000000000004";
const OAT_RUN_CANONICAL: &str = "00000000-0000-0000-0000-000000000005";
const OAT_RUN_UNAUTHORIZED: &str = "00000000-0000-0000-0000-000000000006";

fn millis(value: u64) -> UnixMillis {
    UnixMillis::new(value).unwrap_or_else(|error| panic!("invalid test timestamp: {error}"))
}

fn oat_policy(run_id: &str) -> RoutingPolicy {
    RoutingPolicy {
        oat_run_id: Some(run_id.to_owned()),
        lease_ttl_ms: 200_000,
        ..RoutingPolicy::default()
    }
}

async fn initialize_memory_oat_pin(engine: &RoutingEngine, run_id: &str, now: UnixMillis, expires_at: UnixMillis) {
    let expected = [LeaseKey::new(ImplementationPool::Dataflow, table())];
    let pins = engine
        .initialize_run_table_pins_with_clock(run_id, &expected, expires_at, now, || Ok(now))
        .await
        .unwrap_or_else(|error| panic!("initialize complete fixture OAT pin set and owner: {error}"));
    assert_eq!(pins.len(), 1);
}

fn measurement(value: u64) -> Measurement {
    Measurement::new(value).unwrap_or_else(|error| panic!("invalid test measurement: {error}"))
}

fn positive(value: u64) -> PositiveMeasurement {
    PositiveMeasurement::new(value).unwrap_or_else(|error| panic!("invalid test positive measurement: {error}"))
}

fn gauge(current: u64, limit: u64) -> PressureGauge {
    PressureGauge::new(measurement(current), positive(limit))
        .unwrap_or_else(|error| panic!("invalid test gauge: {error}"))
}

fn table() -> TableIdentity {
    table_named("traces")
}

fn table_named(name: &str) -> TableIdentity {
    TableIdentity::new(
        CatalogName::new("telemetry").unwrap_or_else(|error| panic!("invalid catalog: {error}")),
        SchemaName::new("prod").unwrap_or_else(|error| panic!("invalid schema: {error}")),
        TableName::new(name).unwrap_or_else(|error| panic!("invalid table: {error}")),
    )
}

fn metadata() -> IngestMetadata {
    metadata_for("traces")
}

fn metadata_for(name: &str) -> IngestMetadata {
    IngestMetadata::new(
        ProtocolVersion::CURRENT,
        ImplementationPool::Dataflow,
        table_named(name),
        ClaimedSchemaFingerprint::new(SchemaFingerprint::from_bytes([7; 32])),
    )
}

fn registration(instance_id: CollectorInstanceId, port: u16, started_at: u64) -> CollectorRegistration {
    CollectorRegistration {
        instance_id,
        instance_key: format!("collector-{port}"),
        implementation_pool: ImplementationPool::Dataflow,
        flight_endpoint: format!("127.0.0.1:{port}")
            .parse()
            .unwrap_or_else(|error| panic!("invalid endpoint: {error}")),
        catalog_capable: true,
        max_concurrent_streams: positive(64),
        started_at_unix_ms: millis(started_at),
        heartbeat_at_unix_ms: millis(100_000),
        lease_expires_at_unix_ms: millis(200_000),
    }
}

#[derive(Clone, Copy)]
struct TableWork {
    active_streams: u64,
    buffered_bytes: u64,
    buffered_rows: u64,
    buffered_batches: u64,
    pending_commits: u64,
}

impl TableWork {
    const DRAINED: Self = Self {
        active_streams: 0,
        buffered_bytes: 0,
        buffered_rows: 0,
        buffered_batches: 0,
        pending_commits: 0,
    };

    const fn queued(active_streams: u64) -> Self {
        Self {
            active_streams,
            buffered_bytes: 10,
            buffered_rows: 10,
            buffered_batches: 1,
            pending_commits: 0,
        }
    }
}

fn snapshot(
    instance_id: CollectorInstanceId,
    observed_at: u64,
    cpu_bps: u16,
    table_streams: u64,
) -> RichPressureSnapshot {
    snapshot_with_work(instance_id, observed_at, cpu_bps, TableWork::queued(table_streams))
}

fn drained_snapshot(instance_id: CollectorInstanceId, observed_at: u64, cpu_bps: u16) -> RichPressureSnapshot {
    snapshot_with_work(instance_id, observed_at, cpu_bps, TableWork::DRAINED)
}

fn global_snapshot_with_work(
    instance_id: CollectorInstanceId,
    observed_at: u64,
    cpu_bps: u16,
    work: TableWork,
) -> RichPressureSnapshot {
    let mut snapshot = snapshot_with_work(instance_id, observed_at, cpu_bps, work);
    snapshot.tables.clear();
    snapshot
}

fn snapshot_with_work(
    instance_id: CollectorInstanceId,
    observed_at: u64,
    cpu_bps: u16,
    work: TableWork,
) -> RichPressureSnapshot {
    let oldest_age = u64::from(work.buffered_batches > 0);
    RichPressureSnapshot {
        instance_id,
        observed_at_unix_ms: millis(observed_at),
        cpu_utilization_bps: BasisPoints::new(cpu_bps).unwrap_or_else(|error| panic!("invalid CPU pressure: {error}")),
        rss_bytes: measurement(100),
        rss_limit_bytes: positive(1_000),
        active_streams: gauge(work.active_streams, 64),
        received_bytes: measurement(1_000),
        received_rows: measurement(100),
        received_batches: measurement(10),
        buffered_bytes: gauge(work.buffered_bytes, 1_000),
        buffered_rows: gauge(work.buffered_rows, 1_000),
        buffered_batches: gauge(work.buffered_batches, 100),
        available_permits: gauge(64_u64.saturating_sub(work.active_streams), 64),
        pending_commits: gauge(work.pending_commits, 16),
        oldest_buffer_age_ms: measurement(oldest_age),
        delta_pressure_bps: BasisPoints::new(100).unwrap_or_else(|error| panic!("invalid Delta pressure: {error}")),
        quiver_pressure_bps: BasisPoints::new(100).unwrap_or_else(|error| panic!("invalid Quiver pressure: {error}")),
        dfe_pressure_bps: BasisPoints::new(0).unwrap_or_else(|error| panic!("invalid DFE pressure: {error}")),
        delta_state: SubsystemState::Ready,
        quiver_state: SubsystemState::Ready,
        dfe_state: SubsystemState::Disabled,
        accepting_deliveries: true,
        tables: vec![TablePressure {
            table: table(),
            active_streams: measurement(work.active_streams),
            buffered_bytes: measurement(work.buffered_bytes),
            buffered_rows: measurement(work.buffered_rows),
            buffered_batches: measurement(work.buffered_batches),
            oldest_buffer_age_ms: measurement(oldest_age),
            pending_commits: measurement(work.pending_commits),
        }],
    }
}

async fn seeded_store() -> (Arc<MemoryRoutingStore>, CollectorInstanceId, CollectorInstanceId) {
    let store = Arc::new(MemoryRoutingStore::default());
    let first = CollectorInstanceId::new();
    let second = CollectorInstanceId::new();
    store
        .register_collector(&registration(first, 5001, 20_000))
        .await
        .unwrap_or_else(|error| panic!("register first collector: {error}"));
    store
        .register_collector(&registration(second, 5002, 20_000))
        .await
        .unwrap_or_else(|error| panic!("register second collector: {error}"));
    store
        .publish_pressure(&snapshot(first, 99_000, 1_000, 0))
        .await
        .unwrap_or_else(|error| panic!("publish first pressure: {error}"));
    store
        .publish_pressure(&snapshot(second, 99_000, 1_000, 0))
        .await
        .unwrap_or_else(|error| panic!("publish second pressure: {error}"));
    (store, first, second)
}

#[tokio::test]
async fn pinned_oat_holder_at_hard_pressure_is_a_transient_overload() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_CONCURRENT))
        .unwrap_or_else(|error| panic!("create OAT routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh initial routing view: {error}"));
    let expected = [LeaseKey::new(ImplementationPool::Dataflow, table())];
    let pins = engine
        .initialize_run_table_pins(OAT_RUN_CONCURRENT, &expected, millis(200_000), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initialize OAT holder pin: {error}"));
    let holder = pins[0].holder_instance_id;
    store
        .publish_pressure(&snapshot(holder, 100_002, 9_500, 0))
        .await
        .unwrap_or_else(|error| panic!("publish hard-pressure snapshot: {error}"));
    engine
        .refresh(millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("refresh hard-pressure view: {error}"));

    let result = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_CONCURRENT, millis(200_000), millis(100_002))
        .await;
    let Err(error) = result else {
        panic!("hard-pressure pin must not be assigned");
    };
    assert_eq!(error.kind(), RoutingErrorKind::LeaseHolderOverloaded);
}

#[tokio::test]
async fn valid_cached_lease_avoids_per_request_store_access() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("initial refresh: {error}"));

    let first = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial route: {error}"));
    assert_eq!(first.source, RouteSource::LeaseClaim);
    let after_claim = store.operation_counts();

    let cached = engine
        .route_ingest(&metadata(), millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("cached route: {error}"));
    assert_eq!(cached.source, RouteSource::CachedLease);
    assert_eq!(cached.instance_id, first.instance_id);
    assert_eq!(store.operation_counts(), after_claim);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_router_replicas_converge_on_one_sql_winner() {
    let (store, _, _) = seeded_store().await;
    let left_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let right_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let left = Arc::new(
        RoutingEngine::new(left_store, RoutingPolicy::default())
            .unwrap_or_else(|error| panic!("create left engine: {error}")),
    );
    let right = Arc::new(
        RoutingEngine::new(right_store, RoutingPolicy::default())
            .unwrap_or_else(|error| panic!("create right engine: {error}")),
    );
    left.refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh left: {error}"));
    right
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh right: {error}"));
    let left_task = {
        let left = Arc::clone(&left);
        tokio::spawn(async move { left.route_ingest(&metadata(), millis(100_001)).await })
    };
    let right_task = {
        let right = Arc::clone(&right);
        tokio::spawn(async move { right.route_ingest(&metadata(), millis(100_001)).await })
    };
    let left_route = left_task
        .await
        .unwrap_or_else(|error| panic!("left task failed: {error}"))
        .unwrap_or_else(|error| panic!("left route failed: {error}"));
    let right_route = right_task
        .await
        .unwrap_or_else(|error| panic!("right task failed: {error}"))
        .unwrap_or_else(|error| panic!("right route failed: {error}"));
    assert_eq!(left_route.lease, right_route.lease);
    assert_eq!(left_route.instance_id, right_route.instance_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_oat_router_instances_read_one_prebound_table_owner() {
    let (store, _, _) = seeded_store().await;
    let left_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let right_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let left = Arc::new(
        RoutingEngine::new(left_store, oat_policy(OAT_RUN_CONCURRENT))
            .unwrap_or_else(|error| panic!("create left engine: {error}")),
    );
    let right = Arc::new(
        RoutingEngine::new(right_store, oat_policy(OAT_RUN_CONCURRENT))
            .unwrap_or_else(|error| panic!("create right engine: {error}")),
    );
    left.refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh left: {error}"));
    right
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh right: {error}"));
    let expected = [LeaseKey::new(ImplementationPool::Dataflow, table())];
    let prepared = left
        .initialize_run_table_pins_with_clock(OAT_RUN_CONCURRENT, &expected, millis(200_000), millis(100_001), || {
            Ok(millis(100_001))
        })
        .await
        .unwrap_or_else(|error| panic!("initialize and bind complete OAT pin set: {error}"));
    assert_eq!(prepared.len(), 1);
    let prepared_pin = &prepared[0];
    let setup_counts = store.operation_counts();

    let left_task = {
        let left = Arc::clone(&left);
        tokio::spawn(async move {
            left.route_ingest_for_run(&metadata(), OAT_RUN_CONCURRENT, millis(200_000), millis(100_001))
                .await
        })
    };
    let right_task = {
        let right = Arc::clone(&right);
        tokio::spawn(async move {
            right
                .route_ingest_for_run(&metadata(), OAT_RUN_CONCURRENT, millis(200_000), millis(100_001))
                .await
        })
    };
    let left_route = left_task
        .await
        .unwrap_or_else(|error| panic!("left task failed: {error}"))
        .unwrap_or_else(|error| panic!("left OAT route failed: {error}"));
    let right_route = right_task
        .await
        .unwrap_or_else(|error| panic!("right task failed: {error}"))
        .unwrap_or_else(|error| panic!("right OAT route failed: {error}"));
    assert_eq!(left_route.instance_id, right_route.instance_id);
    assert_eq!(left_route.lease, right_route.lease);
    assert_eq!(left_route.instance_id, prepared_pin.holder_instance_id);
    let route_lease = left_route
        .lease
        .as_ref()
        .unwrap_or_else(|| panic!("left OAT route has no lease"));
    assert_eq!(route_lease.key, prepared_pin.key);
    assert_eq!(route_lease.lease_id, prepared_pin.lease_id);
    assert_eq!(route_lease.fencing_epoch, prepared_pin.fencing_epoch);
    assert_eq!(
        store
            .get_run_table_pin(
                OAT_RUN_CONCURRENT,
                &LeaseKey::new(ImplementationPool::Dataflow, table()),
                millis(100_002),
            )
            .await
            .unwrap_or_else(|error| panic!("read immutable OAT pin: {error}"))
            .map(|pin| pin.holder_instance_id),
        Some(left_route.instance_id)
    );
    let after_routes = store.operation_counts();
    assert_eq!(after_routes.claim_lease, setup_counts.claim_lease);
    assert_eq!(
        after_routes.bind_initial_run_table_pin,
        setup_counts.bind_initial_run_table_pin
    );
}

#[tokio::test]
async fn trusted_oat_initializer_rejects_run_longer_than_owner_lease() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let mut policy = oat_policy(OAT_RUN_CANONICAL);
    policy.lease_ttl_ms = 30_000;
    let engine = RoutingEngine::new(engine_store, policy)
        .unwrap_or_else(|error| panic!("create short-lease setup engine: {error}"));
    let expected = [LeaseKey::new(ImplementationPool::Dataflow, table())];
    let before = store.operation_counts();

    let result = engine
        .initialize_run_table_pins(OAT_RUN_CANONICAL, &expected, millis(160_000), millis(100_000))
        .await;

    assert!(matches!(
        result,
        Err(error)
            if error.kind() == RoutingErrorKind::InvalidConfiguration
                && error.to_string().contains("lease")
    ));
    let after = store.operation_counts();
    assert_eq!(after.claim_lease, before.claim_lease);
    assert_eq!(after.bind_initial_run_table_pin, before.bind_initial_run_table_pin);
}

#[tokio::test]
async fn trusted_oat_initializer_binds_multiple_tables_to_one_eligible_collector() {
    let (store, _, unavailable) = seeded_store().await;
    store
        .set_collector_state(unavailable, CollectorState::Stopped, millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("make second collector ineligible: {error}"));
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let policy = RoutingPolicy {
        distinct_table_owners: false,
        ..oat_policy(OAT_RUN_CONCURRENT)
    };
    let engine =
        RoutingEngine::new(engine_store, policy).unwrap_or_else(|error| panic!("create OAT setup engine: {error}"));
    let mut expected = vec![
        LeaseKey::new(ImplementationPool::Dataflow, table_named("traces")),
        LeaseKey::new(ImplementationPool::Dataflow, table_named("spans")),
    ];
    expected.sort();

    let pins = engine
        .initialize_run_table_pins(OAT_RUN_CONCURRENT, &expected, millis(200_000), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("bind complete two-table OAT set: {error}"));
    assert_eq!(pins.len(), 2);
    assert_eq!(pins[0].key, expected[0]);
    assert_eq!(pins[1].key, expected[1]);
    assert_eq!(pins[0].holder_instance_id, pins[1].holder_instance_id);
    let after_initialization = store.operation_counts();
    assert_eq!(after_initialization.claim_lease, 2);
    assert_eq!(after_initialization.bind_initial_run_table_pin, 2);

    let retry = engine
        .initialize_run_table_pins(OAT_RUN_CONCURRENT, &expected, millis(200_000), millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("retry identical complete OAT pin setup: {error}"));
    assert_eq!(retry, pins);
    let after_retry = store.operation_counts();
    assert_eq!(after_retry.claim_lease, after_initialization.claim_lease);
    assert_eq!(
        after_retry.bind_initial_run_table_pin,
        after_initialization.bind_initial_run_table_pin
    );
}

#[tokio::test]
async fn trusted_oat_initializer_skips_occupied_preferred_collector_in_distinct_mode() {
    let (store, _, _) = seeded_store().await;
    let expected_key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let policy = RoutingPolicy {
        distinct_table_owners: true,
        ..oat_policy(OAT_RUN_REPLACEMENT)
    };
    let view = store
        .load_view(millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("load candidate-selection fixture: {error}"));
    let ranked = rank_collectors(&view, &expected_key, millis(100_001), &policy, false);
    assert_eq!(ranked.len(), 2);
    let preferred = ranked[0];
    let occupied = store
        .claim_lease(&LeaseClaim {
            key: LeaseKey::new(ImplementationPool::Dataflow, table_named("occupied")),
            candidate_instance_id: preferred,
            now_unix_ms: millis(100_001),
            expires_at_unix_ms: millis(130_001),
            minimum_snapshot_at_unix_ms: millis(99_000),
            distinct_table_owners: true,
        })
        .await
        .unwrap_or_else(|error| panic!("occupy the expected table's actual preferred collector: {error}"));
    assert_eq!(preferred, occupied.holder_instance_id);
    let occupied_view = store
        .load_view(millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("load occupied candidate fixture: {error}"));
    assert_eq!(
        rank_collectors(&occupied_view, &expected_key, millis(100_002), &policy, false),
        ranked
    );

    let setup_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let setup = RoutingEngine::new(setup_store, policy)
        .unwrap_or_else(|error| panic!("create distinct-owner OAT setup engine: {error}"));
    setup
        .refresh(millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("refresh distinct-owner OAT setup engine: {error}"));
    let pins = setup
        .initialize_run_table_pins(
            OAT_RUN_REPLACEMENT,
            std::slice::from_ref(&expected_key),
            millis(200_000),
            millis(100_002),
        )
        .await
        .unwrap_or_else(|error| panic!("select free alternative collector for OAT pin: {error}"));
    assert_eq!(pins.len(), 1);
    assert_ne!(pins[0].holder_instance_id, occupied.holder_instance_id);
    assert_eq!(pins[0].holder_instance_id, ranked[1]);
}

#[tokio::test]
async fn trusted_oat_initializer_uses_fresh_time_for_delayed_pressure() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (store, first, _) = seeded_store().await;
    store
        .publish_pressure(&snapshot(first, 103_000, 1_000, 0))
        .await
        .unwrap_or_else(|error| panic!("publish pressure after simulated setup delay: {error}"));
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_CANONICAL))
        .unwrap_or_else(|error| panic!("create delayed-pressure setup engine: {error}"));
    let expected = [LeaseKey::new(ImplementationPool::Dataflow, table())];
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let clock = {
        let clock_calls = Arc::clone(&clock_calls);
        move || {
            let call = clock_calls.fetch_add(1, Ordering::Relaxed);
            Ok(if call == 0 { millis(100_000) } else { millis(103_000) })
        }
    };

    let pins = engine
        .initialize_run_table_pins_with_clock(OAT_RUN_CANONICAL, &expected, millis(200_000), millis(100_000), clock)
        .await
        .unwrap_or_else(|error| panic!("initialize using refreshed setup time: {error}"));
    assert_eq!(pins.len(), 1);
}

#[tokio::test]
async fn trusted_oat_initializer_stops_when_fixed_expiry_is_crossed() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_CANONICAL))
        .unwrap_or_else(|error| panic!("create expiring setup engine: {error}"));
    let key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let expected = [key.clone()];
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let clock = {
        let clock_calls = Arc::clone(&clock_calls);
        move || {
            let call = clock_calls.fetch_add(1, Ordering::Relaxed);
            let now = match call {
                0 => 100_000,
                1 => 100_001,
                2 => 100_002,
                3 => 100_003,
                _ => 100_005,
            };
            Ok(millis(now))
        }
    };
    let before = store.operation_counts();
    let result = engine
        .initialize_run_table_pins_with_clock(OAT_RUN_CANONICAL, &expected, millis(100_005), millis(100_000), clock)
        .await;
    assert!(matches!(result, Err(error) if error.kind() == RoutingErrorKind::Conflict));
    let after = store.operation_counts();
    assert_eq!(after.claim_lease, before.claim_lease);
    assert_eq!(after.bind_initial_run_table_pin, before.bind_initial_run_table_pin);
    assert!(
        store
            .get_run_table_pin(OAT_RUN_CANONICAL, &key, millis(100_004))
            .await
            .unwrap_or_else(|error| panic!("verify only a pending marker remains: {error}"))
            .is_none()
    );
}

#[tokio::test]
async fn trusted_oat_initializer_retries_an_existing_binding_with_fresh_setup_time() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_CANONICAL))
        .unwrap_or_else(|error| panic!("create existing-pin retry engine: {error}"));
    let key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let expected = [key];
    let original = engine
        .initialize_run_table_pins(OAT_RUN_CANONICAL, &expected, millis(200_000), millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("prepare original immutable OAT pin: {error}"));

    let clock_calls = Arc::new(AtomicUsize::new(0));
    let clock = {
        let clock_calls = Arc::clone(&clock_calls);
        move || {
            let now = match clock_calls.fetch_add(1, Ordering::Relaxed) {
                0 => 100_010,
                1 => 100_011,
                2 => 100_012,
                3 => 100_013,
                _ => 100_014,
            };
            Ok(millis(now))
        }
    };
    let retry = engine
        .initialize_run_table_pins_with_clock(OAT_RUN_CANONICAL, &expected, millis(200_000), millis(100_010), clock)
        .await
        .unwrap_or_else(|error| panic!("retry existing immutable OAT pin with fresh time: {error}"));
    assert_eq!(retry, original);
    assert_eq!(clock_calls.load(Ordering::Relaxed), 5);
}

#[tokio::test]
async fn trusted_oat_initializer_rejects_expiry_crossed_during_final_bound_pin_read() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_CANONICAL))
        .unwrap_or_else(|error| panic!("create final-expiry setup engine: {error}"));
    let key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let expected = [key.clone()];
    let original = engine
        .initialize_run_table_pins_with_clock(OAT_RUN_CANONICAL, &expected, millis(100_015), millis(100_000), || {
            Ok(millis(100_000))
        })
        .await
        .unwrap_or_else(|error| panic!("prepare near-expiry immutable OAT pin: {error}"));
    let before_retry = store.operation_counts();

    let clock_calls = Arc::new(AtomicUsize::new(0));
    let clock = {
        let clock_calls = Arc::clone(&clock_calls);
        move || {
            let now = match clock_calls.fetch_add(1, Ordering::Relaxed) {
                0 => 100_010,
                1 => 100_011,
                2 => 100_012,
                3 => 100_013,
                _ => 100_015,
            };
            Ok(millis(now))
        }
    };
    let retry = engine
        .initialize_run_table_pins_with_clock(OAT_RUN_CANONICAL, &expected, millis(100_015), millis(100_010), clock)
        .await;
    assert!(matches!(retry, Err(error) if error.kind() == RoutingErrorKind::Conflict));
    let after_retry = store.operation_counts();
    assert_eq!(after_retry.claim_lease, before_retry.claim_lease);
    assert_eq!(
        after_retry.bind_initial_run_table_pin,
        before_retry.bind_initial_run_table_pin
    );
    assert_eq!(
        store
            .get_run_table_pin(OAT_RUN_CANONICAL, &key, millis(100_014))
            .await
            .unwrap_or_else(|error| panic!("verify original pin remains intact: {error}")),
        Some(original[0].clone())
    );
}

#[tokio::test]
async fn fresh_oat_router_does_not_replace_a_missing_bound_owner() {
    let (store, _, _) = seeded_store().await;
    let key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let setup_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let setup = RoutingEngine::new(setup_store, oat_policy(OAT_RUN_RESTART))
        .unwrap_or_else(|error| panic!("create OAT setup engine: {error}"));
    let pins = setup
        .initialize_run_table_pins(
            OAT_RUN_RESTART,
            std::slice::from_ref(&key),
            millis(200_000),
            millis(100_001),
        )
        .await
        .unwrap_or_else(|error| panic!("initialize OAT owner before simulating authority loss: {error}"));
    let original_lease_id = pins[0].lease_id;
    let before_loss = store.operation_counts();
    assert!(store.remove_run_table_pin_for_test(OAT_RUN_RESTART, &key).await);
    let retained_authority = store
        .load_view(millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("verify table lease remains authoritative: {error}"));
    assert_eq!(
        retained_authority.leases.get(&key).map(|lease| lease.lease_id),
        Some(original_lease_id)
    );

    let fresh_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let fresh = RoutingEngine::new(fresh_store, oat_policy(OAT_RUN_RESTART))
        .unwrap_or_else(|error| panic!("create fresh OAT router: {error}"));
    fresh
        .refresh(millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("refresh fresh OAT router: {error}"));
    let route = fresh
        .route_ingest_for_run(&metadata(), OAT_RUN_RESTART, millis(200_000), millis(100_003))
        .await;
    assert!(matches!(route, Err(error) if error.kind() == RoutingErrorKind::CorruptState));
    let after_route = store.operation_counts();
    assert_eq!(after_route.claim_lease, before_loss.claim_lease);
    assert_eq!(
        after_route.bind_initial_run_table_pin,
        before_loss.bind_initial_run_table_pin
    );
}

#[tokio::test]
async fn oat_forwarding_rejects_deadlines_crossed_during_authority_reads() {
    for boundary in ["pin", "lease", "collector", "pressure"] {
        let store = Arc::new(MemoryRoutingStore::default());
        let instance = CollectorInstanceId::new();
        let mut collector = registration(instance, 5001, 20_000);
        if boundary == "collector" {
            collector.lease_expires_at_unix_ms = millis(100_015);
        }
        store
            .register_collector(&collector)
            .await
            .unwrap_or_else(|error| panic!("register fixture: {error}"));
        store
            .publish_pressure(&snapshot(instance, 99_000, 1_000, 0))
            .await
            .unwrap_or_else(|error| panic!("publish fixture pressure: {error}"));
        let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
        let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_EXPIRY))
            .unwrap_or_else(|error| panic!("create delayed-read OAT engine: {error}"));
        let pin_expiry = millis(if boundary == "pin" { 100_015 } else { 200_000 });
        engine
            .initialize_run_table_pins_with_clock(
                OAT_RUN_EXPIRY,
                &[LeaseKey::new(ImplementationPool::Dataflow, table())],
                pin_expiry,
                millis(100_001),
                || Ok(millis(100_001)),
            )
            .await
            .unwrap_or_else(|error| panic!("initialize fixed-clock fixture: {error}"));
        let selected = engine
            .route_ingest_for_run(&metadata(), OAT_RUN_EXPIRY, pin_expiry, millis(100_002))
            .await
            .unwrap_or_else(|error| panic!("select delayed-read fixture: {error}"));
        if boundary == "lease" {
            let mut lease = selected
                .lease
                .clone()
                .unwrap_or_else(|| panic!("selected lease missing"));
            lease.expires_at_unix_ms = millis(100_015);
            store
                .insert_lease(lease)
                .await
                .unwrap_or_else(|error| panic!("shorten fixture lease: {error}"));
        }
        let (before_expiry, expired) = if boundary == "pressure" {
            (114_000, 114_001)
        } else {
            (100_014, 100_015)
        };
        for (after_reads, should_succeed) in [(100_002, false), (before_expiry, true), (expired, false)] {
            let before = store.operation_counts();
            let outcome = engine
                .revalidate_run_assignment_with_clock(OAT_RUN_EXPIRY, &selected, millis(100_003), || {
                    assert_eq!(
                        store.operation_counts().load_view,
                        before.load_view + 1,
                        "forwarding clock must be sampled after the final awaited view read"
                    );
                    Ok(millis(after_reads))
                })
                .await;
            assert_eq!(outcome.is_ok(), should_succeed, "{boundary}: {outcome:?}");
            let after = store.operation_counts();
            assert_eq!(after.claim_lease, before.claim_lease);
            assert_eq!(after.bind_initial_run_table_pin, before.bind_initial_run_table_pin);
        }
    }
}

#[tokio::test]
async fn oat_forwarding_rechecks_authority_after_upstream_selection() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_RESTART))
        .unwrap_or_else(|error| panic!("create OAT engine: {error}"));
    initialize_memory_oat_pin(&engine, OAT_RUN_RESTART, millis(100_001), millis(200_000)).await;
    let selected = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_RESTART, millis(200_000), millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("select pinned upstream: {error}"));
    assert_eq!(
        engine
            .revalidate_run_assignment(OAT_RUN_RESTART, &selected, millis(100_003))
            .await
            .unwrap_or_else(|error| panic!("revalidate unchanged upstream: {error}")),
        selected
    );
    let before = store.operation_counts();
    let mut changed_endpoint = selected.clone();
    changed_endpoint.flight_endpoint.set_port(1);
    assert!(
        engine
            .revalidate_run_assignment(OAT_RUN_RESTART, &changed_endpoint, millis(100_003))
            .await
            .is_err()
    );
    store.set_available(false);
    assert!(
        engine
            .revalidate_run_assignment(OAT_RUN_RESTART, &selected, millis(100_003))
            .await
            .is_err()
    );
    store.set_available(true);
    assert!(
        store
            .remove_run_table_pin_for_test(OAT_RUN_RESTART, &LeaseKey::new(ImplementationPool::Dataflow, table()))
            .await
    );
    assert!(
        engine
            .revalidate_run_assignment(OAT_RUN_RESTART, &selected, millis(100_003))
            .await
            .is_err()
    );
    assert_eq!(store.operation_counts().claim_lease, before.claim_lease);
    assert_eq!(
        store.operation_counts().bind_initial_run_table_pin,
        before.bind_initial_run_table_pin
    );
}

#[tokio::test]
async fn fresh_oat_router_rejects_missing_bound_owner_even_with_a_valid_replacement_lease() {
    let (store, first, second) = seeded_store().await;
    let key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let setup_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let setup = RoutingEngine::new(setup_store, oat_policy(OAT_RUN_RESTART))
        .unwrap_or_else(|error| panic!("create OAT setup engine: {error}"));
    let pins = setup
        .initialize_run_table_pins(
            OAT_RUN_RESTART,
            std::slice::from_ref(&key),
            millis(200_000),
            millis(100_001),
        )
        .await
        .unwrap_or_else(|error| panic!("bind real OAT owner before simulating authority loss: {error}"));
    let original_pin = pins[0].clone();
    let original_lease = store
        .load_view(millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("load initialized table lease: {error}"))
        .leases
        .get(&key)
        .cloned()
        .unwrap_or_else(|| panic!("trusted initializer did not create the table lease"));
    assert_eq!(original_lease.holder_instance_id, original_pin.holder_instance_id);
    assert_eq!(original_lease.lease_id, original_pin.lease_id);
    assert!(original_lease.is_routable_at(millis(100_002)));

    assert!(store.remove_run_table_pin_for_test(OAT_RUN_RESTART, &key).await);
    let replacement = if original_pin.holder_instance_id == first {
        second
    } else {
        first
    };
    let mut replacement_lease = original_lease;
    replacement_lease.holder_instance_id = replacement;
    replacement_lease.lease_id = arrowcol_protocol::LeaseId::new();
    replacement_lease.fencing_epoch = arrowcol_protocol::FencingToken::new(
        replacement_lease
            .fencing_epoch
            .get()
            .checked_add(1)
            .unwrap_or_else(|| panic!("test fencing epoch overflow")),
    )
    .unwrap_or_else(|error| panic!("create replacement fencing epoch: {error}"));
    replacement_lease.lease_version = replacement_lease
        .lease_version
        .checked_add(1)
        .unwrap_or_else(|| panic!("test lease version overflow"));
    replacement_lease.issued_at_unix_ms = millis(100_002);
    replacement_lease.renewed_at_unix_ms = millis(100_002);
    replacement_lease.expires_at_unix_ms = millis(180_000);
    store
        .insert_lease(replacement_lease.clone())
        .await
        .unwrap_or_else(|error| panic!("install controlled valid replacement lease: {error}"));

    let request_now = millis(100_003);
    let replacement_view = store
        .load_view(request_now)
        .await
        .unwrap_or_else(|error| panic!("verify replacement lease and collector: {error}"));
    let replacement_collector = replacement_view
        .collectors
        .get(&replacement)
        .unwrap_or_else(|| panic!("replacement collector is absent from the live routing view"));
    assert_eq!(replacement_collector.state, CollectorState::Ready);
    assert!(replacement_collector.registration.is_live_at(request_now));
    assert!(replacement_lease.is_routable_at(request_now));
    assert_ne!(replacement_lease.holder_instance_id, original_pin.holder_instance_id);
    assert_ne!(replacement_lease.lease_id, original_pin.lease_id);
    assert!(
        rank_collectors(
            &replacement_view,
            &key,
            request_now,
            &oat_policy(OAT_RUN_RESTART),
            false
        )
        .contains(&replacement),
        "replacement collector must be eligible, not merely registered"
    );

    let authority_error = store
        .get_run_table_pin(OAT_RUN_RESTART, &key, request_now)
        .await
        .err()
        .unwrap_or_else(|| panic!("bound run/table authority must remain while its owner row is missing"));
    assert_eq!(authority_error.kind(), RoutingErrorKind::CorruptState);
    assert!(
        authority_error
            .to_string()
            .contains("bound OAT table marker is missing its immutable owner")
    );

    let before_route = store.operation_counts();
    let fresh_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let fresh = RoutingEngine::new(fresh_store, oat_policy(OAT_RUN_RESTART))
        .unwrap_or_else(|error| panic!("create fresh OAT router: {error}"));
    let route = fresh
        .route_ingest_for_run(&metadata(), OAT_RUN_RESTART, millis(200_000), request_now)
        .await;
    assert!(matches!(route, Err(error) if error.kind() == RoutingErrorKind::CorruptState));

    let after_route = store.operation_counts();
    assert_eq!(after_route.claim_lease, before_route.claim_lease);
    assert_eq!(
        after_route.bind_initial_run_table_pin,
        before_route.bind_initial_run_table_pin
    );
    let missing_owner_again = store
        .get_run_table_pin(OAT_RUN_RESTART, &key, request_now)
        .await
        .err()
        .unwrap_or_else(|| panic!("failed request must not recreate the missing owner row"));
    assert_eq!(missing_owner_again.kind(), RoutingErrorKind::CorruptState);
    assert!(
        missing_owner_again
            .to_string()
            .contains("bound OAT table marker is missing its immutable owner")
    );
    let after_rejection = store
        .load_view(request_now)
        .await
        .unwrap_or_else(|error| panic!("verify rejected route did not rewrite lease state: {error}"));
    assert_eq!(after_rejection.leases.get(&key), Some(&replacement_lease));
}

#[tokio::test]
async fn oat_pin_fails_closed_on_lease_expiry_without_selecting_a_replacement() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let mut policy = oat_policy(OAT_RUN_EXPIRY);
    policy.lease_ttl_ms = 30_000;
    let engine =
        RoutingEngine::new(engine_store, policy).unwrap_or_else(|error| panic!("create routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("initial refresh: {error}"));
    initialize_memory_oat_pin(&engine, OAT_RUN_EXPIRY, millis(100_001), millis(130_000)).await;
    let initial = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_EXPIRY, millis(130_000), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial OAT route: {error}"));
    let mut pinned = initial
        .lease
        .unwrap_or_else(|| panic!("OAT route did not return a lease"));
    pinned.expires_at_unix_ms = millis(120_000);
    store
        .insert_lease(pinned.clone())
        .await
        .unwrap_or_else(|error| panic!("expire the pinned owner before the run: {error}"));
    let replacement = if pinned.holder_instance_id == first {
        second
    } else {
        first
    };
    let claim = store
        .claim_lease(&LeaseClaim {
            key: pinned.key.clone(),
            candidate_instance_id: replacement,
            now_unix_ms: millis(120_001),
            expires_at_unix_ms: millis(150_001),
            minimum_snapshot_at_unix_ms: millis(99_000),
            distinct_table_owners: false,
        })
        .await;
    assert!(matches!(claim, Err(error) if error.kind() == RoutingErrorKind::Conflict));

    let retry = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_EXPIRY, millis(130_000), millis(120_001))
        .await;
    assert!(matches!(retry, Err(error) if error.kind() == RoutingErrorKind::Conflict));
}

#[tokio::test]
async fn oat_pin_fails_closed_when_pinned_collector_process_restarts() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_RESTART))
        .unwrap_or_else(|error| panic!("create routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("initial refresh: {error}"));
    initialize_memory_oat_pin(&engine, OAT_RUN_RESTART, millis(100_001), millis(200_000)).await;
    let initial = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_RESTART, millis(200_000), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial OAT route: {error}"));
    store
        .set_collector_state(initial.instance_id, CollectorState::Stopped, millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("stop pinned collector: {error}"));

    let retry = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_RESTART, millis(200_000), millis(100_003))
        .await;
    assert!(matches!(retry, Err(error) if error.kind() == RoutingErrorKind::Conflict));
    let forwarded = engine
        .revalidate_run_assignment(OAT_RUN_RESTART, &initial, millis(100_003))
        .await;
    assert!(matches!(forwarded, Err(error) if error.kind() == RoutingErrorKind::Conflict));
}

#[tokio::test]
async fn oat_pin_rejects_an_attempt_to_replace_the_run_owner() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_REPLACEMENT))
        .unwrap_or_else(|error| panic!("create routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("initial refresh: {error}"));
    initialize_memory_oat_pin(&engine, OAT_RUN_REPLACEMENT, millis(100_001), millis(200_000)).await;
    let initial = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_REPLACEMENT, millis(200_000), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial OAT route: {error}"));
    let expected_owner = initial.instance_id;
    let replacement = if expected_owner == first { second } else { first };
    let mut conflicting = store
        .get_run_table_pin(
            OAT_RUN_REPLACEMENT,
            &LeaseKey::new(ImplementationPool::Dataflow, table()),
            millis(100_002),
        )
        .await
        .unwrap_or_else(|error| panic!("read initial pin: {error}"))
        .unwrap_or_else(|| panic!("initial OAT pin is missing"));
    conflicting.holder_instance_id = replacement;
    let replace_result = store.bind_initial_run_table_pin(&conflicting, millis(100_002)).await;
    assert!(matches!(replace_result, Err(error) if error.kind() == RoutingErrorKind::Conflict));

    let mut same_owner = conflicting;
    same_owner.holder_instance_id = expected_owner;
    let idempotent = store
        .bind_initial_run_table_pin(&same_owner, millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("repeat same-owner pin: {error}"));
    assert_eq!(idempotent.expires_at_unix_ms, millis(200_000));
    let mut changed_expiry = same_owner;
    changed_expiry.expires_at_unix_ms = millis(250_000);
    let expiry_result = store.bind_initial_run_table_pin(&changed_expiry, millis(100_002)).await;
    assert!(matches!(expiry_result, Err(error) if error.kind() == RoutingErrorKind::Conflict));

    let retry = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_REPLACEMENT, millis(200_000), millis(100_003))
        .await
        .unwrap_or_else(|error| panic!("retry OAT route: {error}"));
    assert_eq!(retry.instance_id, expected_owner);
}

#[tokio::test]
async fn oat_pin_uses_canonical_full_table_identity() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_CANONICAL))
        .unwrap_or_else(|error| panic!("create routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("initial refresh: {error}"));
    initialize_memory_oat_pin(&engine, OAT_RUN_CANONICAL, millis(100_001), millis(200_000)).await;
    let lower = engine
        .route_ingest_for_run(
            &metadata_for("traces"),
            OAT_RUN_CANONICAL,
            millis(200_000),
            millis(100_001),
        )
        .await
        .unwrap_or_else(|error| panic!("route lower-case table: {error}"));
    let mixed = engine
        .route_ingest_for_run(
            &metadata_for("TrAcEs"),
            OAT_RUN_CANONICAL,
            millis(200_000),
            millis(100_002),
        )
        .await
        .unwrap_or_else(|error| panic!("route mixed-case table: {error}"));
    assert_eq!(lower.instance_id, mixed.instance_id);
    assert_eq!(lower.lease, mixed.lease);
    assert_eq!(
        store
            .get_run_table_pin(
                OAT_RUN_CANONICAL,
                &LeaseKey::new(ImplementationPool::Dataflow, table()),
                millis(100_003),
            )
            .await
            .unwrap_or_else(|error| panic!("read canonical OAT pin: {error}"))
            .map(|pin| pin.key.table),
        Some(table())
    );
}

#[tokio::test]
async fn oat_pin_rejects_unconfigured_run_ids_before_creating_a_pin() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("initial refresh: {error}"));
    let before = store.operation_counts();
    let route = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_UNAUTHORIZED, millis(200_000), millis(100_001))
        .await;
    assert!(matches!(route, Err(error) if error.kind() == RoutingErrorKind::InvalidConfiguration));
    assert_eq!(store.operation_counts(), before);
    let rejected_pin = store
        .get_run_table_pin(
            OAT_RUN_UNAUTHORIZED,
            &LeaseKey::new(ImplementationPool::Dataflow, table()),
            millis(100_002),
        )
        .await;
    assert!(matches!(rejected_pin, Err(error) if error.kind() == RoutingErrorKind::Conflict));
    let view = store
        .load_view(millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("check rejected run created no lease: {error}"));
    assert!(view.leases.is_empty());
}

#[tokio::test]
async fn missing_or_unavailable_oat_pin_authority_never_falls_back_to_collector_selection() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, oat_policy(OAT_RUN_UNAUTHORIZED))
        .unwrap_or_else(|error| panic!("create routing engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("initial refresh: {error}"));
    let before = store.operation_counts();
    let missing = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_UNAUTHORIZED, millis(200_000), millis(100_001))
        .await;
    assert!(matches!(missing, Err(error) if error.kind() == RoutingErrorKind::Conflict));
    assert_eq!(store.operation_counts().claim_lease, before.claim_lease);

    store.set_available(false);
    let unavailable = engine
        .route_ingest_for_run(&metadata(), OAT_RUN_UNAUTHORIZED, millis(200_000), millis(100_002))
        .await;
    assert!(matches!(unavailable, Err(error) if error.kind() == RoutingErrorKind::Database));
    assert_eq!(store.operation_counts().claim_lease, before.claim_lease);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distinct_owner_policy_partitions_concurrent_table_claims() {
    let (store, _, _) = seeded_store().await;
    let policy = RoutingPolicy {
        distinct_table_owners: true,
        ..RoutingPolicy::default()
    };
    let left_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let right_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let left = Arc::new(
        RoutingEngine::new(left_store, policy.clone()).unwrap_or_else(|error| panic!("create left engine: {error}")),
    );
    let right = Arc::new(
        RoutingEngine::new(right_store, policy).unwrap_or_else(|error| panic!("create right engine: {error}")),
    );
    left.refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh left: {error}"));
    right
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh right: {error}"));

    let left_task = {
        let left = Arc::clone(&left);
        tokio::spawn(async move { left.route_ingest(&metadata_for("table_a"), millis(100_001)).await })
    };
    let right_task = {
        let right = Arc::clone(&right);
        tokio::spawn(async move { right.route_ingest(&metadata_for("table_b"), millis(100_001)).await })
    };
    let left_route = left_task
        .await
        .unwrap_or_else(|error| panic!("left task failed: {error}"))
        .unwrap_or_else(|error| panic!("left route failed: {error}"));
    let right_route = right_task
        .await
        .unwrap_or_else(|error| panic!("right task failed: {error}"))
        .unwrap_or_else(|error| panic!("right route failed: {error}"));
    assert_ne!(left_route.instance_id, right_route.instance_id);

    let third = left.route_ingest(&metadata_for("table_c"), millis(100_002)).await;
    assert!(matches!(
        third,
        Err(error) if error.kind() == RoutingErrorKind::PoolUnavailable
    ));
}

#[tokio::test]
async fn shared_owner_policy_allows_one_collector_to_own_multiple_tables() {
    let (store, first, _) = seeded_store().await;
    for (index, table_name) in (0_u64..).zip(["table_a", "table_b"]) {
        let lease = store
            .claim_lease(&LeaseClaim {
                key: LeaseKey::new(ImplementationPool::Dataflow, table_named(table_name)),
                candidate_instance_id: first,
                now_unix_ms: millis(100_001 + index),
                expires_at_unix_ms: millis(130_001 + index),
                minimum_snapshot_at_unix_ms: millis(99_000),
                distinct_table_owners: false,
            })
            .await
            .unwrap_or_else(|error| panic!("claim lease for {table_name}: {error}"));
        assert_eq!(lease.holder_instance_id, first);
    }
}
#[tokio::test]
async fn distinct_owner_store_rejects_conflicting_table_claims() {
    let (store, first, _) = seeded_store().await;
    let first_table = LeaseKey::new(ImplementationPool::Dataflow, table_named("table_a"));
    store
        .claim_lease(&LeaseClaim {
            key: first_table,
            candidate_instance_id: first,
            now_unix_ms: millis(100_001),
            expires_at_unix_ms: millis(130_001),
            minimum_snapshot_at_unix_ms: millis(99_000),
            distinct_table_owners: true,
        })
        .await
        .unwrap_or_else(|error| panic!("claim first table: {error}"));

    let conflict = store
        .claim_lease(&LeaseClaim {
            key: LeaseKey::new(ImplementationPool::Dataflow, table_named("table_b")),
            candidate_instance_id: first,
            now_unix_ms: millis(100_002),
            expires_at_unix_ms: millis(130_002),
            minimum_snapshot_at_unix_ms: millis(99_000),
            distinct_table_owners: true,
        })
        .await;
    assert!(matches!(
        conflict,
        Err(error) if error.kind() == RoutingErrorKind::Conflict
    ));
}

#[tokio::test]
async fn valid_lease_winner_does_not_depend_on_a_losing_candidate() {
    let (store, first, second) = seeded_store().await;
    let key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let winner = store
        .claim_lease(&LeaseClaim {
            key: key.clone(),
            candidate_instance_id: first,
            now_unix_ms: millis(100_001),
            expires_at_unix_ms: millis(130_001),
            minimum_snapshot_at_unix_ms: millis(99_000),
            distinct_table_owners: false,
        })
        .await
        .unwrap_or_else(|error| panic!("claim initial lease: {error}"));
    store
        .set_collector_state(second, CollectorState::Draining, millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("drain losing candidate: {error}"));

    let observed = store
        .claim_lease(&LeaseClaim {
            key,
            candidate_instance_id: second,
            now_unix_ms: millis(100_003),
            expires_at_unix_ms: millis(130_003),
            minimum_snapshot_at_unix_ms: millis(99_000),
            distinct_table_owners: false,
        })
        .await
        .unwrap_or_else(|error| panic!("read authoritative lease winner: {error}"));

    assert_eq!(observed, winner);
}

#[tokio::test]
async fn eligible_holder_is_not_drained_for_soft_pressure_imbalance() {
    let (store, _, _) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let assigned = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    store
        .publish_pressure(&snapshot(assigned.instance_id, 100_002, 9_499, 0))
        .await
        .unwrap_or_else(|error| panic!("publish soft pressure: {error}"));

    let report = engine
        .rebalance(millis(100_003))
        .await
        .unwrap_or_else(|error| panic!("rebalance: {error}"));
    assert_eq!(report.drains_started, 0);
    let routed = engine
        .route_ingest(&metadata(), millis(100_004))
        .await
        .unwrap_or_else(|error| panic!("route stable lease: {error}"));
    assert_eq!(routed.instance_id, assigned.instance_id);
}

#[tokio::test]
async fn hard_pressure_starts_drain_then_fully_drained_snapshot_allows_transfer() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let assigned = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    let holder = assigned.instance_id;
    let fallback = if holder == first { second } else { first };

    store
        .publish_pressure(&snapshot(holder, 100_002, 9_900, 1))
        .await
        .unwrap_or_else(|error| panic!("publish hard pressure: {error}"));
    let first_pass = engine
        .rebalance(millis(100_003))
        .await
        .unwrap_or_else(|error| panic!("start drain: {error}"));
    assert_eq!(first_pass.drains_started, 1);
    let Err(draining) = engine.route_ingest(&metadata(), millis(100_004)).await else {
        panic!("new stream should be rejected during drain");
    };
    assert_eq!(draining.kind(), RoutingErrorKind::LeaseDraining);

    store
        .publish_pressure(&drained_snapshot(holder, 100_005, 9_900))
        .await
        .unwrap_or_else(|error| panic!("publish drained pressure: {error}"));
    let second_pass = engine
        .rebalance(millis(100_006))
        .await
        .unwrap_or_else(|error| panic!("transfer drained lease: {error}"));
    assert_eq!(second_pass.transfers_completed, 1);
    let transferred = engine
        .route_ingest(&metadata(), millis(100_007))
        .await
        .unwrap_or_else(|error| panic!("route after transfer: {error}"));
    assert_eq!(transferred.instance_id, fallback);
    let old_epoch = assigned
        .lease
        .as_ref()
        .unwrap_or_else(|| panic!("initial route must have lease"))
        .fencing_epoch;
    let new_epoch = transferred
        .lease
        .as_ref()
        .unwrap_or_else(|| panic!("transferred route must have lease"))
        .fencing_epoch;
    assert!(new_epoch > old_epoch);
}

#[tokio::test]
async fn pre_drain_zero_snapshot_cannot_authorize_transfer() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let assigned = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    let holder = assigned.instance_id;
    let fallback = if holder == first { second } else { first };

    store
        .publish_pressure(&drained_snapshot(holder, 100_002, 9_900))
        .await
        .unwrap_or_else(|error| panic!("publish pre-drain zero pressure: {error}"));
    let draining = engine
        .rebalance(millis(100_003))
        .await
        .unwrap_or_else(|error| panic!("start drain: {error}"));
    assert_eq!(draining.drains_started, 1);

    let premature = engine
        .rebalance(millis(100_004))
        .await
        .unwrap_or_else(|error| panic!("recheck pre-drain snapshot: {error}"));
    assert_eq!(premature.transfers_completed, 0);

    store
        .publish_pressure(&drained_snapshot(holder, 100_005, 9_900))
        .await
        .unwrap_or_else(|error| panic!("publish post-drain zero pressure: {error}"));
    let transferred = engine
        .rebalance(millis(100_006))
        .await
        .unwrap_or_else(|error| panic!("transfer after post-drain snapshot: {error}"));
    assert_eq!(transferred.transfers_completed, 1);
    let routed = engine
        .route_ingest(&metadata(), millis(100_007))
        .await
        .unwrap_or_else(|error| panic!("route after safe transfer: {error}"));
    assert_eq!(routed.instance_id, fallback);
}

#[tokio::test]
async fn zero_streams_with_buffered_or_committing_work_cannot_transfer() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let assigned = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    let holder = assigned.instance_id;
    let fallback = if holder == first { second } else { first };

    store
        .publish_pressure(&snapshot(holder, 100_002, 9_900, 1))
        .await
        .unwrap_or_else(|error| panic!("publish pressure: {error}"));
    engine
        .rebalance(millis(100_003))
        .await
        .unwrap_or_else(|error| panic!("start drain: {error}"));

    store
        .publish_pressure(&snapshot_with_work(
            holder,
            100_004,
            9_900,
            TableWork {
                active_streams: 0,
                buffered_bytes: 10,
                buffered_rows: 10,
                buffered_batches: 1,
                pending_commits: 1,
            },
        ))
        .await
        .unwrap_or_else(|error| panic!("publish queued drain pressure: {error}"));
    let blocked = engine
        .rebalance(millis(100_005))
        .await
        .unwrap_or_else(|error| panic!("evaluate queued drain pressure: {error}"));
    assert_eq!(blocked.transfers_completed, 0);

    store
        .publish_pressure(&drained_snapshot(holder, 100_006, 9_900))
        .await
        .unwrap_or_else(|error| panic!("publish fully drained pressure: {error}"));
    let transferred = engine
        .rebalance(millis(100_007))
        .await
        .unwrap_or_else(|error| panic!("transfer fully drained lease: {error}"));
    assert_eq!(transferred.transfers_completed, 1);
    let routed = engine
        .route_ingest(&metadata(), millis(100_008))
        .await
        .unwrap_or_else(|error| panic!("route after fully drained transfer: {error}"));
    assert_eq!(routed.instance_id, fallback);
}

#[tokio::test]
async fn global_fallback_requires_every_drain_counter_to_reach_zero() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let assigned = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    let holder = assigned.instance_id;
    let fallback = if holder == first { second } else { first };

    store
        .publish_pressure(&snapshot(holder, 100_002, 9_900, 1))
        .await
        .unwrap_or_else(|error| panic!("publish pressure: {error}"));
    engine
        .rebalance(millis(100_003))
        .await
        .unwrap_or_else(|error| panic!("start drain: {error}"));

    store
        .publish_pressure(&global_snapshot_with_work(
            holder,
            100_004,
            9_900,
            TableWork {
                active_streams: 0,
                buffered_bytes: 0,
                buffered_rows: 0,
                buffered_batches: 0,
                pending_commits: 1,
            },
        ))
        .await
        .unwrap_or_else(|error| panic!("publish global pending-commit pressure: {error}"));
    let blocked = engine
        .rebalance(millis(100_005))
        .await
        .unwrap_or_else(|error| panic!("evaluate global drain pressure: {error}"));
    assert_eq!(blocked.transfers_completed, 0);

    store
        .publish_pressure(&global_snapshot_with_work(holder, 100_006, 9_900, TableWork::DRAINED))
        .await
        .unwrap_or_else(|error| panic!("publish global fully drained pressure: {error}"));
    let transferred = engine
        .rebalance(millis(100_007))
        .await
        .unwrap_or_else(|error| panic!("transfer globally drained lease: {error}"));
    assert_eq!(transferred.transfers_completed, 1);
    let routed = engine
        .route_ingest(&metadata(), millis(100_008))
        .await
        .unwrap_or_else(|error| panic!("route after global fallback transfer: {error}"));
    assert_eq!(routed.instance_id, fallback);
}

#[tokio::test]
async fn stale_snapshots_and_expired_leases_fail_closed() {
    let (store, _, _) = seeded_store().await;
    let mut policy = RoutingPolicy::default();
    policy.pressure.max_snapshot_age_ms = 100;
    policy.lease_ttl_ms = 50;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, policy).unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(99_050))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let route = engine
        .route_ingest(&metadata(), millis(99_050))
        .await
        .unwrap_or_else(|error| panic!("route with fresh pressure: {error}"));
    assert!(route.lease.is_some());

    let Err(stale) = engine.route_ingest(&metadata(), millis(99_200)).await else {
        panic!("expired lease and stale pressure must fail closed");
    };
    assert_eq!(stale.kind(), RoutingErrorKind::PoolUnavailable);
}

#[tokio::test]
async fn sql_outage_uses_only_unexpired_cached_lease_then_fails_closed() {
    let (store, _, _) = seeded_store().await;
    let policy = RoutingPolicy {
        lease_ttl_ms: 50,
        ..RoutingPolicy::default()
    };
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, policy).unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial route: {error}"));

    store.set_available(false);
    let cached = engine
        .route_ingest(&metadata(), millis(100_025))
        .await
        .unwrap_or_else(|error| panic!("valid cached lease should survive SQL outage: {error}"));
    assert_eq!(cached.source, RouteSource::CachedLease);

    let Err(expired) = engine.route_ingest(&metadata(), millis(100_060)).await else {
        panic!("expired cached lease must not invent ownership during SQL outage");
    };
    assert_eq!(expired.kind(), RoutingErrorKind::Database);
}

#[tokio::test]
async fn weighted_rendezvous_is_deterministic_and_excludes_hard_pressure() {
    let (store, first, second) = seeded_store().await;
    store
        .publish_pressure(&snapshot(first, 100_000, 9_900, 0))
        .await
        .unwrap_or_else(|error| panic!("publish hard pressure: {error}"));
    let view = store
        .load_view(millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("load view: {error}"));
    let key = LeaseKey::new(ImplementationPool::Dataflow, table());
    let left = rank_collectors(&view, &key, millis(100_001), &RoutingPolicy::default(), false);
    let right = rank_collectors(&view, &key, millis(100_001), &RoutingPolicy::default(), false);
    assert_eq!(left, right);
    assert_eq!(left, vec![second]);
}

#[test]
fn pressure_validation_rejects_duplicate_tables_and_future_observations() {
    let instance = CollectorInstanceId::new();
    let mut pressure = snapshot(instance, 100_000, 100, 0);
    pressure.tables.push(pressure.tables[0].clone());
    let Err(duplicate) = pressure.validate_at(millis(100_000), &arrowcol_routing::PressurePolicy::default()) else {
        panic!("duplicate table must fail");
    };
    assert_eq!(duplicate.kind(), RoutingErrorKind::InvalidSnapshot);

    let future = snapshot(instance, 200_000, 100, 0);
    let Err(future_error) = future.validate_at(millis(100_000), &arrowcol_routing::PressurePolicy::default()) else {
        panic!("far-future observation must fail");
    };
    assert_eq!(future_error.kind(), RoutingErrorKind::InvalidSnapshot);
}

/// Instance key reused by a crashed collector and its restarted process.
const RESTARTED_KEY: &str = "loadtest-dataflow-1";
/// Production-like lease duration that outlives the crashed registration.
const LONG_LEASE_TTL_MS: u64 = 86_400_000;

#[test]
fn ordinary_long_leases_do_not_require_an_oat_pin_lifetime() {
    let mut policy = RoutingPolicy {
        lease_ttl_ms: LONG_LEASE_TTL_MS,
        ..RoutingPolicy::default()
    };
    assert!(policy.oat_run_id.is_none());
    assert!(policy.oat_run_pin_ttl_ms < policy.lease_ttl_ms);
    assert!(policy.validate().is_ok());

    policy.oat_run_id = Some(OAT_RUN_CONCURRENT.to_owned());
    assert!(matches!(
        policy.validate(),
        Err(error) if error.kind() == RoutingErrorKind::InvalidConfiguration
    ));
    policy.oat_run_pin_ttl_ms = LONG_LEASE_TTL_MS;
    assert!(policy.validate().is_ok());

    for run_id in [None, Some(OAT_RUN_CONCURRENT.to_owned())] {
        policy.oat_run_id = run_id;
        for invalid_ttl in [0, LONG_LEASE_TTL_MS + 1] {
            policy.oat_run_pin_ttl_ms = invalid_ttl;
            assert!(matches!(
                policy.validate(),
                Err(error) if error.kind() == RoutingErrorKind::InvalidConfiguration
            ));
        }
    }
}

fn keyed_registration(
    instance_id: CollectorInstanceId,
    instance_key: &str,
    port: u16,
    started_at: u64,
    lease_expires_at: u64,
) -> CollectorRegistration {
    CollectorRegistration {
        instance_key: instance_key.to_owned(),
        heartbeat_at_unix_ms: millis(started_at),
        lease_expires_at_unix_ms: millis(lease_expires_at),
        ..registration(instance_id, port, started_at)
    }
}

async fn register_with_pressure(store: &MemoryRoutingStore, registration: CollectorRegistration, observed_at: u64) {
    let instance_id = registration.instance_id;
    store
        .register_collector(&registration)
        .await
        .unwrap_or_else(|error| panic!("register collector: {error}"));
    store
        .publish_pressure(&snapshot(instance_id, observed_at, 1_000, 0))
        .await
        .unwrap_or_else(|error| panic!("publish collector pressure: {error}"));
}

fn long_lease_engine(store: &Arc<MemoryRoutingStore>) -> RoutingEngine {
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(store);
    let policy = RoutingPolicy {
        lease_ttl_ms: LONG_LEASE_TTL_MS,
        ..RoutingPolicy::default()
    };
    RoutingEngine::new(engine_store, policy).unwrap_or_else(|error| panic!("create engine: {error}"))
}

/// A holder that crashed after claiming a lease, its same-key restart, and a
/// healthy collector deployed under a different instance key.
struct CrashedHolder {
    store: Arc<MemoryRoutingStore>,
    crashed: CollectorInstanceId,
    restart: CollectorInstanceId,
    stranger: CollectorInstanceId,
    lease: RoutingLease,
}

impl CrashedHolder {
    /// The holder claims at 100_001 and its registration expires at 200_000;
    /// the restart and the stranger publish fresh pressure at 250_000.
    async fn new(lease_ttl_ms: u64) -> Self {
        let store = Arc::new(MemoryRoutingStore::default());
        let crashed = CollectorInstanceId::new();
        let restart = CollectorInstanceId::new();
        let stranger = CollectorInstanceId::new();
        register_with_pressure(
            &store,
            keyed_registration(crashed, RESTARTED_KEY, 5001, 20_000, 200_000),
            99_000,
        )
        .await;
        let lease = store
            .claim_lease(&LeaseClaim {
                key: LeaseKey::new(ImplementationPool::Dataflow, table()),
                candidate_instance_id: crashed,
                now_unix_ms: millis(100_001),
                expires_at_unix_ms: millis(100_001 + lease_ttl_ms),
                minimum_snapshot_at_unix_ms: millis(99_000),
                distinct_table_owners: false,
            })
            .await
            .unwrap_or_else(|error| panic!("claim crashed holder lease: {error}"));
        register_with_pressure(
            &store,
            keyed_registration(restart, RESTARTED_KEY, 5003, 250_000, 400_000),
            250_000,
        )
        .await;
        register_with_pressure(
            &store,
            keyed_registration(stranger, "loadtest-dataflow-2", 5002, 20_000, 400_000),
            250_000,
        )
        .await;
        Self {
            store,
            crashed,
            restart,
            stranger,
            lease,
        }
    }

    fn succession(&self, successor: CollectorInstanceId, now: u64) -> LeaseSuccession {
        LeaseSuccession {
            key: self.lease.key.clone(),
            expected_version: self.lease.lease_version,
            predecessor_instance_id: self.crashed,
            successor_instance_id: successor,
            now_unix_ms: millis(now),
            expires_at_unix_ms: millis(now + LONG_LEASE_TTL_MS),
            minimum_snapshot_at_unix_ms: millis(now - RoutingPolicy::default().pressure.max_snapshot_age_ms),
            distinct_table_owners: false,
        }
    }

    async fn stored_lease(&self) -> RoutingLease {
        self.store
            .load_view(millis(250_000))
            .await
            .unwrap_or_else(|error| panic!("load view: {error}"))
            .leases
            .get(&self.lease.key)
            .cloned()
            .unwrap_or_else(|| panic!("fixture lease disappeared"))
    }

    async fn assert_rejected(&self, request: &LeaseSuccession, kind: RoutingErrorKind) {
        let before = self.stored_lease().await;
        let Err(error) = self.store.transfer_to_successor(request).await else {
            panic!("succession must be rejected");
        };
        assert_eq!(error.kind(), kind);
        assert_eq!(self.stored_lease().await, before);
    }
}

/// Scenario: a SIGKILLed holder's registration expired while its 24-hour lease
/// is valid, and its restart registered under the same instance key.
/// Guarantees: the restart receives a new active lease ID with the next epoch
/// and version, and replaying the consumed request conflicts.
#[tokio::test]
async fn succession_hands_crashed_holder_lease_to_same_key_restart() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    let request = fixture.succession(fixture.restart, 250_001);
    let succeeded = fixture
        .store
        .transfer_to_successor(&request)
        .await
        .unwrap_or_else(|error| panic!("succession: {error}"));

    assert_eq!(succeeded.key, fixture.lease.key);
    assert_eq!(succeeded.holder_instance_id, fixture.restart);
    assert_ne!(succeeded.lease_id, fixture.lease.lease_id);
    assert_eq!(succeeded.fencing_epoch.get(), fixture.lease.fencing_epoch.get() + 1);
    assert_eq!(succeeded.lease_version, fixture.lease.lease_version + 1);
    assert_eq!(succeeded.state, LeaseState::Active);
    assert_eq!(succeeded.issued_at_unix_ms, millis(250_001));
    assert_eq!(succeeded.renewed_at_unix_ms, millis(250_001));
    assert_eq!(succeeded.expires_at_unix_ms, request.expires_at_unix_ms);
    assert_eq!(succeeded.drain_started_at_unix_ms, None);
    assert_eq!(fixture.stored_lease().await, succeeded);

    let Err(replayed) = fixture.store.transfer_to_successor(&request).await else {
        panic!("a consumed succession version must not apply twice");
    };
    assert_eq!(replayed.kind(), RoutingErrorKind::Conflict);
    assert_eq!(fixture.stored_lease().await, succeeded);
}

/// Scenario: the holder's registration is still live and ready when a router
/// proposes succession to a same-key process.
/// Guarantees: succession conflicts and the lease is unchanged; a live holder
/// keeps ownership until it expires or reports a terminal state.
#[tokio::test]
async fn succession_rejects_predecessor_with_live_registration() -> anyhow::Result<()> {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    fixture
        .store
        .heartbeat_collector(fixture.crashed, millis(249_000), millis(252_000))
        .await?;

    fixture
        .assert_rejected(
            &fixture.succession(fixture.restart, 250_001),
            RoutingErrorKind::Conflict,
        )
        .await;
    fixture
        .store
        .set_collector_state(fixture.crashed, CollectorState::Draining, millis(251_000))
        .await?;
    fixture
        .store
        .heartbeat_collector(fixture.crashed, millis(251_500), millis(311_500))
        .await?;
    fixture
        .assert_rejected(
            &fixture.succession(fixture.restart, 252_001),
            RoutingErrorKind::Conflict,
        )
        .await;
    fixture
        .store
        .set_collector_state(fixture.crashed, CollectorState::Stopped, millis(252_002))
        .await?;
    let successor = fixture
        .store
        .transfer_to_successor(&fixture.succession(fixture.restart, 252_003))
        .await?;
    assert_eq!(successor.holder_instance_id, fixture.restart);
    Ok(())
}

/// Scenario: the holder's registration is unexpired, but its shutdown recorded
/// the terminal failed state before the same-key restart registered.
/// Guarantees: a terminal predecessor counts as dead, so the restart inherits
/// the lease without waiting for registration expiry.
#[tokio::test]
async fn succession_accepts_failed_predecessor_before_registration_expiry() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    fixture
        .store
        .heartbeat_collector(fixture.crashed, millis(249_000), millis(300_000))
        .await
        .unwrap_or_else(|error| panic!("extend holder registration: {error}"));
    fixture
        .store
        .set_collector_state(fixture.crashed, CollectorState::Failed, millis(249_500))
        .await
        .unwrap_or_else(|error| panic!("record failed shutdown: {error}"));

    let succeeded = fixture
        .store
        .transfer_to_successor(&fixture.succession(fixture.restart, 250_001))
        .await
        .unwrap_or_else(|error| panic!("succession from failed holder: {error}"));
    assert_eq!(succeeded.holder_instance_id, fixture.restart);
    assert_eq!(succeeded.fencing_epoch.get(), fixture.lease.fencing_epoch.get() + 1);
}

/// Scenario: the holder crashed, but the proposed successor is a healthy
/// collector deployed under a different instance key.
/// Guarantees: succession conflicts and the lease is unchanged because only a
/// same-key restart replays the predecessor's durable backlog.
#[tokio::test]
async fn succession_rejects_successor_with_different_instance_key() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    fixture
        .assert_rejected(
            &fixture.succession(fixture.stranger, 250_001),
            RoutingErrorKind::Conflict,
        )
        .await;
}

/// Scenario: the same-key restart's pressure is stale, and later it reports
/// draining.
/// Guarantees: succession applies the normal candidate checks and conflicts
/// without changing the lease.
#[tokio::test]
async fn succession_rejects_restart_without_fresh_ready_pressure() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    fixture
        .assert_rejected(
            &fixture.succession(fixture.restart, 270_000),
            RoutingErrorKind::Conflict,
        )
        .await;

    fixture
        .store
        .set_collector_state(fixture.restart, CollectorState::Draining, millis(250_000))
        .await
        .unwrap_or_else(|error| panic!("drain restart: {error}"));
    fixture
        .assert_rejected(
            &fixture.succession(fixture.restart, 250_001),
            RoutingErrorKind::Conflict,
        )
        .await;
}

/// Scenario: a router proposes succession with a stale lease version, or names
/// a dead same-key process that is not the current holder.
/// Guarantees: compare-and-set evidence must match exactly, so both conflict
/// and the lease is unchanged.
#[tokio::test]
async fn succession_rejects_stale_version_or_non_holder_predecessor() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    let mut stale = fixture.succession(fixture.restart, 250_001);
    stale.expected_version += 1;
    fixture.assert_rejected(&stale, RoutingErrorKind::Conflict).await;

    let ghost = CollectorInstanceId::new();
    register_with_pressure(
        &fixture.store,
        keyed_registration(ghost, RESTARTED_KEY, 5004, 20_000, 200_000),
        99_500,
    )
    .await;
    let mut non_holder = fixture.succession(fixture.restart, 250_001);
    non_holder.predecessor_instance_id = ghost;
    fixture.assert_rejected(&non_holder, RoutingErrorKind::Conflict).await;
}

/// Scenario: the crashed holder's lease expired before succession was
/// attempted.
/// Guarantees: succession conflicts, and the expired lease is reassigned only
/// through the normal claim path.
#[tokio::test]
async fn succession_rejects_expired_lease() {
    let fixture = CrashedHolder::new(100_000).await;
    let request = fixture.succession(fixture.restart, 250_001);
    fixture.assert_rejected(&request, RoutingErrorKind::Conflict).await;

    let claimed = fixture
        .store
        .claim_lease(&LeaseClaim {
            key: request.key.clone(),
            candidate_instance_id: fixture.restart,
            now_unix_ms: request.now_unix_ms,
            expires_at_unix_ms: request.expires_at_unix_ms,
            minimum_snapshot_at_unix_ms: request.minimum_snapshot_at_unix_ms,
            distinct_table_owners: false,
        })
        .await
        .unwrap_or_else(|error| panic!("claim expired lease: {error}"));
    assert_eq!(claimed.holder_instance_id, fixture.restart);
}

/// Scenario: a hard-pressure drain started before the holder crashed, so its
/// draining lease can never receive a post-drain proof.
/// Guarantees: the same-key restart takes over the draining lease as active
/// with a new lease ID, the next epoch and version, and no drain metadata.
#[tokio::test]
async fn succession_takes_over_draining_lease() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    let draining = fixture
        .store
        .begin_lease_drain(&LeaseCas {
            key: fixture.lease.key.clone(),
            expected_version: fixture.lease.lease_version,
            now_unix_ms: millis(100_002),
        })
        .await
        .unwrap_or_else(|error| panic!("begin drain: {error}"));
    assert_eq!(draining.state, LeaseState::Draining);

    let mut request = fixture.succession(fixture.restart, 250_001);
    request.expected_version = draining.lease_version;
    let succeeded = fixture
        .store
        .transfer_to_successor(&request)
        .await
        .unwrap_or_else(|error| panic!("succession from draining lease: {error}"));
    assert_eq!(succeeded.holder_instance_id, fixture.restart);
    assert_eq!(succeeded.state, LeaseState::Active);
    assert_eq!(succeeded.drain_started_at_unix_ms, None);
    assert_ne!(succeeded.lease_id, draining.lease_id);
    assert_eq!(succeeded.fencing_epoch.get(), draining.fencing_epoch.get() + 1);
    assert_eq!(succeeded.lease_version, draining.lease_version + 1);
    assert_eq!(fixture.stored_lease().await, succeeded);
}

/// Scenario: a caller proposes self-succession or an empty new lease window.
/// Guarantees: both requests fail validation as invalid configuration before
/// any lease mutation.
#[tokio::test]
async fn succession_rejects_self_succession_and_empty_lease_window() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    let self_succession = fixture.succession(fixture.crashed, 250_001);
    assert_eq!(
        self_succession.validate().map_err(|error| error.kind()),
        Err(RoutingErrorKind::InvalidConfiguration)
    );
    fixture
        .assert_rejected(&self_succession, RoutingErrorKind::InvalidConfiguration)
        .await;

    let mut empty_window = fixture.succession(fixture.restart, 250_001);
    empty_window.expires_at_unix_ms = empty_window.now_unix_ms;
    assert_eq!(
        empty_window.validate().map_err(|error| error.kind()),
        Err(RoutingErrorKind::InvalidConfiguration)
    );
    fixture
        .assert_rejected(&empty_window, RoutingErrorKind::InvalidConfiguration)
        .await;
}

/// Scenario: a SIGKILLed holder's registration expired with a valid 24-hour
/// lease while its same-key restart and a different-key collector are both
/// eligible.
/// Guarantees: one rebalance pass hands the lease to the restart without a
/// drain, and new streams route there from the cache without store access.
#[tokio::test]
async fn rebalance_hands_crashed_holder_lease_to_same_key_restart() {
    let fixture = CrashedHolder::new(LONG_LEASE_TTL_MS).await;
    let engine = long_lease_engine(&fixture.store);
    engine
        .refresh(millis(250_001))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let Err(stranded) = engine.route_ingest(&metadata(), millis(250_001)).await else {
        panic!("a crashed holder must not receive new streams");
    };
    assert_eq!(stranded.kind(), RoutingErrorKind::LeaseHolderUnavailable);

    let report = engine
        .rebalance(millis(250_002))
        .await
        .unwrap_or_else(|error| panic!("rebalance: {error}"));
    assert_eq!(
        report,
        RebalanceReport {
            successions_completed: 1,
            ..RebalanceReport::default()
        }
    );

    let before_route = fixture.store.operation_counts();
    let routed = engine
        .route_ingest(&metadata(), millis(250_003))
        .await
        .unwrap_or_else(|error| panic!("route after succession: {error}"));
    assert_eq!(fixture.store.operation_counts(), before_route);
    assert_eq!(routed.source, RouteSource::CachedLease);
    assert_eq!(routed.instance_id, fixture.restart);
    assert_eq!(routed.flight_endpoint.port(), 5003);
    let lease = routed
        .lease
        .unwrap_or_else(|| panic!("succession route must carry a lease"));
    assert_eq!(lease, fixture.stored_lease().await);
    assert_ne!(lease.lease_id, fixture.lease.lease_id);
    assert_eq!(lease.fencing_epoch.get(), fixture.lease.fencing_epoch.get() + 1);
}

/// Scenario: hard pressure started a drain, then the holder crashed before
/// publishing a post-drain snapshot and restarted under the same key.
/// Guarantees: rebalance hands the draining lease to the restart instead of
/// waiting for a drain proof, and new streams route to the restart.
#[tokio::test]
async fn rebalance_hands_crashed_draining_lease_to_same_key_restart() {
    let store = Arc::new(MemoryRoutingStore::default());
    let crashed = CollectorInstanceId::new();
    let restart = CollectorInstanceId::new();
    let stranger = CollectorInstanceId::new();
    register_with_pressure(
        &store,
        keyed_registration(crashed, RESTARTED_KEY, 5001, 20_000, 200_000),
        99_000,
    )
    .await;
    let engine = long_lease_engine(&store);
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let assigned = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    assert_eq!(assigned.instance_id, crashed);
    register_with_pressure(
        &store,
        keyed_registration(stranger, "loadtest-dataflow-2", 5002, 20_000, 400_000),
        100_002,
    )
    .await;
    store
        .publish_pressure(&snapshot(crashed, 100_003, 9_900, 1))
        .await
        .unwrap_or_else(|error| panic!("publish hard pressure: {error}"));
    let drain = engine
        .rebalance(millis(100_004))
        .await
        .unwrap_or_else(|error| panic!("start drain: {error}"));
    assert_eq!(
        drain,
        RebalanceReport {
            drains_started: 1,
            ..RebalanceReport::default()
        }
    );

    register_with_pressure(
        &store,
        keyed_registration(restart, RESTARTED_KEY, 5003, 250_000, 400_000),
        250_000,
    )
    .await;
    store
        .publish_pressure(&snapshot(stranger, 250_000, 1_000, 0))
        .await
        .unwrap_or_else(|error| panic!("refresh stranger pressure: {error}"));
    let report = engine
        .rebalance(millis(250_001))
        .await
        .unwrap_or_else(|error| panic!("rebalance after crash: {error}"));
    assert_eq!(
        report,
        RebalanceReport {
            successions_completed: 1,
            ..RebalanceReport::default()
        }
    );

    let routed = engine
        .route_ingest(&metadata(), millis(250_002))
        .await
        .unwrap_or_else(|error| panic!("route after succession: {error}"));
    assert_eq!(routed.instance_id, restart);
    let initial = assigned
        .lease
        .unwrap_or_else(|| panic!("initial route must carry a lease"));
    let lease = routed
        .lease
        .unwrap_or_else(|| panic!("succession route must carry a lease"));
    assert_eq!(lease.state, LeaseState::Active);
    assert_eq!(lease.drain_started_at_unix_ms, None);
    assert_ne!(lease.lease_id, initial.lease_id);
    assert_eq!(lease.fencing_epoch.get(), initial.fencing_epoch.get() + 1);
    assert_eq!(lease.lease_version, initial.lease_version + 2);
}

/// Scenario: a crashed holder has no same-key restart, only a healthy
/// collector deployed under a different instance key.
/// Guarantees: rebalance never attempts succession or transfer without a drain
/// proof, so the lease stays draining with its original holder.
#[tokio::test]
async fn rebalance_never_moves_crashed_lease_to_different_key_without_drain_proof() {
    let store = Arc::new(MemoryRoutingStore::default());
    let crashed = CollectorInstanceId::new();
    let stranger = CollectorInstanceId::new();
    register_with_pressure(
        &store,
        keyed_registration(crashed, RESTARTED_KEY, 5001, 20_000, 200_000),
        99_000,
    )
    .await;
    let engine = long_lease_engine(&store);
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let assigned = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    assert_eq!(assigned.instance_id, crashed);
    register_with_pressure(
        &store,
        keyed_registration(stranger, "loadtest-dataflow-2", 5002, 20_000, 400_000),
        250_000,
    )
    .await;

    let first = engine
        .rebalance(millis(250_001))
        .await
        .unwrap_or_else(|error| panic!("first rebalance: {error}"));
    assert_eq!(
        first,
        RebalanceReport {
            drains_started: 1,
            ..RebalanceReport::default()
        }
    );
    let second = engine
        .rebalance(millis(250_002))
        .await
        .unwrap_or_else(|error| panic!("second rebalance: {error}"));
    assert_eq!(second, RebalanceReport::default());

    let Err(draining) = engine.route_ingest(&metadata(), millis(250_003)).await else {
        panic!("a draining lease must reject new streams");
    };
    assert_eq!(draining.kind(), RoutingErrorKind::LeaseDraining);
    let counts = store.operation_counts();
    assert_eq!(counts.succession, 0);
    assert_eq!(counts.transfer, 0);
    let view = store
        .load_view(millis(250_003))
        .await
        .unwrap_or_else(|error| panic!("load view: {error}"));
    let lease = view
        .leases
        .get(&LeaseKey::new(ImplementationPool::Dataflow, table()))
        .unwrap_or_else(|| panic!("crashed holder lease disappeared"));
    assert_eq!(lease.holder_instance_id, crashed);
    assert_eq!(lease.state, LeaseState::Draining);
}

/// Scenario: one collector process has several writers for its routing row.
/// One core records `draining` while another core's heartbeat or registration
/// refresh is stamped later or lands afterwards; then shutdown records
/// `stopped`, and stale writers arrive late.
/// Guarantees: the drain never loses to the instance's own later heartbeat;
/// repeated drains are idempotent; a registration refresh cannot resurrect
/// `ready`; heartbeats never move the lease backwards; a terminal state never
/// regresses or changes.
#[tokio::test]
async fn collector_timestamp_writes_preserve_registration_check() -> anyhow::Result<()> {
    let store = MemoryRoutingStore::default();
    let id = CollectorInstanceId::new();
    let original = registration(id, 5101, 90_000);
    let expiry = original.lease_expires_at_unix_ms;

    for (heartbeat, expires) in [
        (millis(89_999), expiry),
        (original.heartbeat_at_unix_ms, original.heartbeat_at_unix_ms),
    ] {
        let invalid = CollectorRegistration {
            heartbeat_at_unix_ms: heartbeat,
            lease_expires_at_unix_ms: expires,
            ..original.clone()
        };
        assert!(store.register_collector(&invalid).await.is_err());
    }
    store.register_collector(&original).await?;
    assert!(store.heartbeat_collector(id, expiry, expiry).await.is_err());
    store.heartbeat_collector(id, millis(89_999), millis(90_000)).await?;
    store.set_collector_state(id, CollectorState::Draining, expiry).await?;
    let late = store
        .heartbeat_collector(id, expiry, millis(expiry.get() + 1_000))
        .await;
    assert_eq!(late.err().map(|error| error.kind()), Some(RoutingErrorKind::Conflict));
    let draining = &store.load_view(expiry).await?.collectors[&id];
    draining.registration.validate()?;
    assert_eq!(draining.state, CollectorState::Draining);
    assert_eq!(draining.registration, original);
    Ok(())
}

#[tokio::test]
async fn terminal_collector_state_after_expiry_does_not_change_lease() -> anyhow::Result<()> {
    let store = MemoryRoutingStore::default();
    for terminal in [CollectorState::Stopped, CollectorState::Failed] {
        let id = CollectorInstanceId::new();
        let original = registration(id, 5101, 90_000);
        let expiry = original.lease_expires_at_unix_ms;
        store.register_collector(&original).await?;
        let draining_at = millis(expiry.get() - 1);
        store
            .set_collector_state(id, CollectorState::Draining, draining_at)
            .await?;
        for terminal_at in [expiry, millis(expiry.get() + 1_000)] {
            store.set_collector_state(id, terminal, terminal_at).await?;
            let view = store.load_view(terminal_at).await?;
            let stopped = &view.collectors[&id];
            assert_eq!(stopped.state, terminal);
            assert_eq!(stopped.registration.heartbeat_at_unix_ms, draining_at);
            assert_eq!(stopped.registration.lease_expires_at_unix_ms, expiry);
            stopped.registration.validate()?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn collector_state_is_monotone_across_same_instance_writers() {
    let store = MemoryRoutingStore::default();
    let collector = CollectorInstanceId::new();
    store
        .register_collector(&registration(collector, 5101, 90_000))
        .await
        .unwrap_or_else(|error| panic!("register collector: {error}"));
    store
        .heartbeat_collector(collector, millis(100_050), millis(200_050))
        .await
        .unwrap_or_else(|error| panic!("later heartbeat: {error}"));
    store
        .set_collector_state(collector, CollectorState::Draining, millis(100_010))
        .await
        .unwrap_or_else(|error| panic!("drain stamped before the latest heartbeat: {error}"));
    store
        .set_collector_state(collector, CollectorState::Draining, millis(100_005))
        .await
        .unwrap_or_else(|error| panic!("second core repeats drain: {error}"));
    store
        .heartbeat_collector(collector, millis(100_001), millis(150_000))
        .await
        .unwrap_or_else(|error| panic!("stale heartbeat while draining: {error}"));
    let refresh = store.register_collector(&registration(collector, 5101, 90_000)).await;
    assert_eq!(
        refresh.err().map(|error| error.kind()),
        Some(RoutingErrorKind::Conflict)
    );
    let view = store
        .load_view(millis(100_060))
        .await
        .unwrap_or_else(|error| panic!("load view: {error}"));
    let record = &view.collectors[&collector];
    assert_eq!(record.state, CollectorState::Draining);
    assert_eq!(record.registration.heartbeat_at_unix_ms, millis(100_050));
    assert_eq!(record.registration.lease_expires_at_unix_ms, millis(200_050));

    store
        .set_collector_state(collector, CollectorState::Stopped, millis(100_020))
        .await
        .unwrap_or_else(|error| panic!("stop: {error}"));
    for late in [CollectorState::Ready, CollectorState::Draining, CollectorState::Failed] {
        let regressed = store.set_collector_state(collector, late, millis(100_100)).await;
        assert_eq!(
            regressed.err().map(|error| error.kind()),
            Some(RoutingErrorKind::Conflict),
            "stopped must not change to {late:?}"
        );
    }
    let heartbeat = store
        .heartbeat_collector(collector, millis(100_100), millis(200_100))
        .await;
    assert_eq!(
        heartbeat.err().map(|error| error.kind()),
        Some(RoutingErrorKind::Conflict)
    );
    store
        .set_collector_state(collector, CollectorState::Stopped, millis(100_200))
        .await
        .unwrap_or_else(|error| panic!("repeated stop is idempotent: {error}"));
    let view = store
        .load_view(millis(100_060))
        .await
        .unwrap_or_else(|error| panic!("load view: {error}"));
    assert_eq!(view.collectors[&collector].state, CollectorState::Stopped);
}

#[tokio::test]
async fn registration_refresh_keeps_published_pressure_for_new_claims() {
    let (store, _, _) = seeded_store().await;
    let view = store
        .load_view(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("load view: {error}"));
    for (instance_id, record) in &view.collectors {
        let port = record.registration.flight_endpoint.port();
        store
            .register_collector(&registration(*instance_id, port, 20_000))
            .await
            .unwrap_or_else(|error| panic!("refresh registration: {error}"));
    }
    let engine = long_lease_engine(&store);
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let route = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("claim after registration refresh: {error}"));
    assert_eq!(route.source, RouteSource::LeaseClaim);
}

fn renewal(lease: &RoutingLease, now: u64, expires: u64) -> LeaseRenewal {
    LeaseRenewal {
        key: lease.key.clone(),
        expected_version: lease.lease_version,
        now_unix_ms: millis(now),
        expires_at_unix_ms: millis(expires),
    }
}

async fn claimed_lease(store: &MemoryRoutingStore, holder: CollectorInstanceId) -> RoutingLease {
    store
        .claim_lease(&LeaseClaim {
            key: LeaseKey::new(ImplementationPool::Dataflow, table()),
            candidate_instance_id: holder,
            now_unix_ms: millis(100_001),
            expires_at_unix_ms: millis(130_001),
            minimum_snapshot_at_unix_ms: millis(99_000),
            distinct_table_owners: false,
        })
        .await
        .unwrap_or_else(|error| panic!("claim lease: {error}"))
}

async fn stored_lease(store: &MemoryRoutingStore, key: &LeaseKey) -> RoutingLease {
    store
        .load_view(millis(100_002))
        .await
        .unwrap_or_else(|error| panic!("load view: {error}"))
        .leases
        .get(key)
        .cloned()
        .unwrap_or_else(|| panic!("lease must exist"))
}

async fn assert_renewal_rejected(store: &MemoryRoutingStore, request: &LeaseRenewal, kind: RoutingErrorKind) {
    let before = stored_lease(store, &request.key).await;
    let Err(error) = store.renew_lease(request).await else {
        panic!("renewal must be rejected: {request:?}");
    };
    assert_eq!(error.kind(), kind, "{request:?}");
    assert_eq!(stored_lease(store, &request.key).await, before);
}

async fn publish_fresh_pressure(store: &MemoryRoutingStore, collectors: [CollectorInstanceId; 2], observed_at: u64) {
    for collector in collectors {
        store
            .publish_pressure(&snapshot(collector, observed_at, 1_000, 0))
            .await
            .unwrap_or_else(|error| panic!("publish fresh pressure: {error}"));
    }
}

/// Scenario: an active lease is renewed by its holder before it expires.
/// Guarantees: the lease keeps its ID, holder, epoch, and issue time while its
/// version, renewal time, and expiry advance, so fenced work admitted under it
/// stays valid.
#[tokio::test]
async fn renewal_extends_expiry_and_preserves_lease_lineage() {
    let (store, first, _) = seeded_store().await;
    let lease = claimed_lease(&store, first).await;

    let renewed = store
        .renew_lease(&renewal(&lease, 120_000, 150_000))
        .await
        .unwrap_or_else(|error| panic!("renew lease: {error}"));

    assert_eq!(renewed.lease_id, lease.lease_id);
    assert_eq!(renewed.holder_instance_id, lease.holder_instance_id);
    assert_eq!(renewed.fencing_epoch.get(), lease.fencing_epoch.get());
    assert_eq!(renewed.issued_at_unix_ms, lease.issued_at_unix_ms);
    assert_eq!(renewed.state, LeaseState::Active);
    assert_eq!(renewed.lease_version, lease.lease_version + 1);
    assert_eq!(renewed.renewed_at_unix_ms, millis(120_000));
    assert_eq!(renewed.expires_at_unix_ms, millis(150_000));
    assert_eq!(stored_lease(&store, &lease.key).await, renewed);
}

/// Scenario: renewals race a version change, follow an expiry or drain, fail to
/// extend the lease, or carry an empty window.
/// Guarantees: every request is rejected without mutating the stored lease, and
/// an expired lease can only be reissued through the normal claim path.
#[tokio::test]
async fn renewal_rejects_stale_expired_draining_and_non_extending_requests() {
    let (store, first, _) = seeded_store().await;
    let lease = claimed_lease(&store, first).await;

    let mut stale = renewal(&lease, 120_000, 150_000);
    stale.expected_version += 1;
    assert_renewal_rejected(&store, &stale, RoutingErrorKind::Conflict).await;
    assert_renewal_rejected(&store, &renewal(&lease, 130_001, 160_000), RoutingErrorKind::Conflict).await;
    assert_renewal_rejected(&store, &renewal(&lease, 120_000, 130_001), RoutingErrorKind::Conflict).await;
    assert_renewal_rejected(
        &store,
        &renewal(&lease, 120_000, 120_000),
        RoutingErrorKind::InvalidConfiguration,
    )
    .await;

    let draining = store
        .begin_lease_drain(&LeaseCas {
            key: lease.key.clone(),
            expected_version: lease.lease_version,
            now_unix_ms: millis(110_000),
        })
        .await
        .unwrap_or_else(|error| panic!("begin drain: {error}"));
    assert_renewal_rejected(
        &store,
        &renewal(&draining, 120_000, 150_000),
        RoutingErrorKind::Conflict,
    )
    .await;
}

/// Scenario: a healthy holder keeps its only table lease while the router
/// control loop runs past the lease's original expiry.
/// Guarantees: the lease is renewed once, only after half its TTL has elapsed,
/// and new streams keep routing to the same lease ID and epoch from the cache
/// after the original expiry without another claim.
#[tokio::test]
async fn rebalance_renews_healthy_lease_so_it_outlives_its_original_expiry() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let original = engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"))
        .lease
        .unwrap_or_else(|| panic!("assignment carries its lease"));
    assert_eq!(original.expires_at_unix_ms, millis(130_001));

    publish_fresh_pressure(&store, [first, second], 105_000).await;
    let early = engine
        .rebalance(millis(105_001))
        .await
        .unwrap_or_else(|error| panic!("early rebalance: {error}"));
    assert_eq!(early.renewals_completed, 0);
    assert_eq!(store.operation_counts().renew, 0);

    publish_fresh_pressure(&store, [first, second], 118_000).await;
    let due = engine
        .rebalance(millis(118_001))
        .await
        .unwrap_or_else(|error| panic!("due rebalance: {error}"));
    assert_eq!(due.renewals_completed, 1);

    publish_fresh_pressure(&store, [first, second], 134_900).await;
    engine
        .refresh(millis(134_900))
        .await
        .unwrap_or_else(|error| panic!("refresh after original expiry: {error}"));
    let routed = engine
        .route_ingest(&metadata(), millis(135_000))
        .await
        .unwrap_or_else(|error| panic!("route after original expiry: {error}"));
    assert_eq!(routed.source, RouteSource::CachedLease);
    let renewed = routed.lease.unwrap_or_else(|| panic!("assignment carries its lease"));
    assert_eq!(renewed.lease_id, original.lease_id);
    assert_eq!(renewed.fencing_epoch.get(), original.fencing_epoch.get());
    assert_eq!(renewed.holder_instance_id, original.holder_instance_id);
    assert_eq!(renewed.expires_at_unix_ms, millis(148_001));
    assert_eq!(store.operation_counts().claim_lease, 1);
}

/// Scenario: the holder of a lease that is due for renewal has failed and no
/// replacement exists.
/// Guarantees: the control loop does not renew the lease, so it lapses and the
/// normal claim path can reassign the table.
#[tokio::test]
async fn rebalance_does_not_renew_a_lease_held_by_a_failed_collector() {
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let engine = RoutingEngine::new(engine_store, RoutingPolicy::default())
        .unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    engine
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"));
    for collector in [first, second] {
        store
            .set_collector_state(collector, CollectorState::Failed, millis(118_000))
            .await
            .unwrap_or_else(|error| panic!("fail collector: {error}"));
    }

    let report = engine
        .rebalance(millis(118_001))
        .await
        .unwrap_or_else(|error| panic!("rebalance: {error}"));
    assert_eq!(report.renewals_completed, 0);
    assert_eq!(store.operation_counts().renew, 0);
}

/// Scenario: the router control loop runs every second, as in production, for
/// two and a half lease lifetimes while the only holder keeps heartbeating and
/// publishing pressure.
/// Guarantees: the table keeps one lease ID and epoch across several renewals,
/// each renewal comes only after half the lifetime has elapsed, the lease is
/// never expired when a stream arrives, and no stream needs a new claim.
#[tokio::test]
async fn periodic_rebalance_keeps_one_lease_lineage_across_several_lease_lifetimes() {
    const TTL_MS: u64 = 3_600_000;
    const TICK_MS: u64 = 1_000;
    const START_MS: u64 = 100_000;
    let (store, first, second) = seeded_store().await;
    let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
    let policy = RoutingPolicy {
        lease_ttl_ms: TTL_MS,
        ..RoutingPolicy::default()
    };
    let engine = RoutingEngine::new(engine_store, policy).unwrap_or_else(|error| panic!("create engine: {error}"));
    engine
        .refresh(millis(START_MS))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let original = engine
        .route_ingest(&metadata(), millis(START_MS + 1))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"))
        .lease
        .unwrap_or_else(|| panic!("assignment carries its lease"));

    let mut renewed_at = Vec::new();
    for tick in 1..=(TTL_MS * 5 / 2 / TICK_MS) {
        let now = START_MS + tick * TICK_MS;
        for collector in [first, second] {
            store
                .heartbeat_collector(collector, millis(now), millis(now + 30_000))
                .await
                .unwrap_or_else(|error| panic!("heartbeat: {error}"));
            store
                .publish_pressure(&snapshot(collector, now, 1_000, 0))
                .await
                .unwrap_or_else(|error| panic!("publish pressure: {error}"));
        }
        let report = engine
            .rebalance(millis(now))
            .await
            .unwrap_or_else(|error| panic!("rebalance at {now}: {error}"));
        assert_eq!(report.conflicts, 0, "at {now}");
        renewed_at.extend((report.renewals_completed > 0).then_some(now));

        let routed = engine
            .route_ingest(&metadata(), millis(now))
            .await
            .unwrap_or_else(|error| panic!("route at {now}: {error}"));
        assert_eq!(routed.source, RouteSource::CachedLease, "at {now}");
        let lease = routed.lease.unwrap_or_else(|| panic!("assignment carries its lease"));
        assert_eq!(lease.lease_id, original.lease_id, "at {now}");
        assert_eq!(lease.fencing_epoch.get(), original.fencing_epoch.get(), "at {now}");
        assert_eq!(lease.holder_instance_id, original.holder_instance_id, "at {now}");
        assert!(lease.expires_at_unix_ms > millis(now), "at {now}");
    }

    assert_eq!(renewed_at, [1_901_000, 3_701_000, 5_501_000, 7_301_000]);
    assert!(renewed_at.iter().any(|&at| millis(at) > original.expires_at_unix_ms));
    assert_eq!(store.operation_counts().claim_lease, 1);
}

/// Scenario: a renewal and a drain are both computed from the same lease
/// version, in either commit order.
/// Guarantees: exactly one wins, the loser is a conflict that leaves the
/// winner's lease intact, and a renewal can never undo a drain.
#[tokio::test]
async fn renewal_and_drain_computed_from_one_version_commit_exactly_one() {
    let (store, first, _) = seeded_store().await;
    let lease = claimed_lease(&store, first).await;
    let drain = LeaseCas {
        key: lease.key.clone(),
        expected_version: lease.lease_version,
        now_unix_ms: millis(120_001),
    };
    let renewed = store
        .renew_lease(&renewal(&lease, 120_000, 150_000))
        .await
        .unwrap_or_else(|error| panic!("renew lease: {error}"));
    let Err(error) = store.begin_lease_drain(&drain).await else {
        panic!("a drain built from the pre-renewal version must conflict");
    };
    assert_eq!(error.kind(), RoutingErrorKind::Conflict);
    assert_eq!(stored_lease(&store, &lease.key).await, renewed);

    let (store, first, _) = seeded_store().await;
    let lease = claimed_lease(&store, first).await;
    let draining = store
        .begin_lease_drain(&LeaseCas {
            key: lease.key.clone(),
            expected_version: lease.lease_version,
            now_unix_ms: millis(120_000),
        })
        .await
        .unwrap_or_else(|error| panic!("begin drain: {error}"));
    assert_renewal_rejected(&store, &renewal(&lease, 120_001, 150_000), RoutingErrorKind::Conflict).await;
    assert_eq!(stored_lease(&store, &lease.key).await, draining);
}

/// Scenario: a renewal computed for a holder arrives after its lease was
/// drained and transferred to another collector.
/// Guarantees: the stale renewal cannot extend the new owner's lease, and the
/// new owner's own renewal keeps the transferred lease ID, holder, and epoch.
#[tokio::test]
async fn stale_renewal_cannot_extend_a_transferred_lease() {
    let (store, first, second) = seeded_store().await;
    let lease = claimed_lease(&store, first).await;
    let draining = store
        .begin_lease_drain(&LeaseCas {
            key: lease.key.clone(),
            expected_version: lease.lease_version,
            now_unix_ms: millis(110_000),
        })
        .await
        .unwrap_or_else(|error| panic!("begin drain: {error}"));
    store
        .publish_pressure(&drained_snapshot(first, 110_001, 1_000))
        .await
        .unwrap_or_else(|error| panic!("publish drained pressure: {error}"));
    store
        .publish_pressure(&snapshot(second, 110_001, 1_000, 0))
        .await
        .unwrap_or_else(|error| panic!("publish candidate pressure: {error}"));
    let transferred = store
        .transfer_drained_lease(&LeaseTransfer {
            key: lease.key.clone(),
            expected_version: draining.lease_version,
            candidate_instance_id: second,
            now_unix_ms: millis(110_002),
            expires_at_unix_ms: millis(140_002),
            minimum_snapshot_at_unix_ms: millis(110_001),
            distinct_table_owners: false,
        })
        .await
        .unwrap_or_else(|error| panic!("transfer drained lease: {error}"));
    assert_eq!(transferred.holder_instance_id, second);

    assert_renewal_rejected(&store, &renewal(&lease, 120_000, 150_000), RoutingErrorKind::Conflict).await;
    assert_renewal_rejected(
        &store,
        &renewal(&draining, 120_000, 150_000),
        RoutingErrorKind::Conflict,
    )
    .await;

    let renewed = store
        .renew_lease(&renewal(&transferred, 120_000, 150_000))
        .await
        .unwrap_or_else(|error| panic!("renew transferred lease: {error}"));
    assert_eq!(renewed.lease_id, transferred.lease_id);
    assert_eq!(renewed.holder_instance_id, second);
    assert_eq!(renewed.fencing_epoch, transferred.fencing_epoch);
}

/// Scenario: several renewals with different expiries are computed from the
/// same lease version and committed concurrently, then a later renewal tries
/// to shorten the winner's expiry.
/// Guarantees: exactly one commits, the stored expiry is the winner's, and an
/// earlier expiry can never replace a later one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_renewals_commit_one_winner_and_never_shorten_expiry() {
    let (store, first, _) = seeded_store().await;
    let lease = claimed_lease(&store, first).await;
    let mut attempts = tokio::task::JoinSet::new();
    for expires in [140_000, 150_000, 160_000, 170_000] {
        let store = Arc::clone(&store);
        let request = renewal(&lease, 120_000, expires);
        attempts.spawn(async move { store.renew_lease(&request).await });
    }
    let mut winners = Vec::new();
    while let Some(attempt) = attempts.join_next().await {
        match attempt.unwrap_or_else(|error| panic!("renewal task: {error}")) {
            Ok(renewed) => winners.push(renewed),
            Err(error) => assert_eq!(error.kind(), RoutingErrorKind::Conflict),
        }
    }
    assert_eq!(winners.len(), 1);
    let stored = stored_lease(&store, &lease.key).await;
    assert_eq!(stored, winners[0]);
    assert_eq!(stored.lease_version, lease.lease_version + 1);

    let shorter = renewal(&stored, 121_000, stored.expires_at_unix_ms.get() - 1);
    assert_renewal_rejected(&store, &shorter, RoutingErrorKind::Conflict).await;
}

/// Scenario: two router replicas run their control loops concurrently while
/// the one holder's lease is due for renewal.
/// Guarantees: the lease is renewed exactly once with its lineage preserved, so
/// replicas never stack renewals or leave the table without a valid lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_router_replicas_renew_a_due_lease_once() {
    let (store, first, second) = seeded_store().await;
    let engines: Vec<Arc<RoutingEngine>> = (0..2)
        .map(|_| {
            let engine_store: Arc<dyn RoutingStore> = Arc::<MemoryRoutingStore>::clone(&store);
            Arc::new(
                RoutingEngine::new(engine_store, RoutingPolicy::default())
                    .unwrap_or_else(|error| panic!("create engine: {error}")),
            )
        })
        .collect();
    engines[0]
        .refresh(millis(100_000))
        .await
        .unwrap_or_else(|error| panic!("refresh: {error}"));
    let original = engines[0]
        .route_ingest(&metadata(), millis(100_001))
        .await
        .unwrap_or_else(|error| panic!("initial assignment: {error}"))
        .lease
        .unwrap_or_else(|| panic!("assignment carries its lease"));
    publish_fresh_pressure(&store, [first, second], 118_000).await;

    let mut passes = tokio::task::JoinSet::new();
    for engine in &engines {
        let engine = Arc::clone(engine);
        passes.spawn(async move { engine.rebalance(millis(118_001)).await });
    }
    let mut renewals = 0;
    while let Some(pass) = passes.join_next().await {
        let report = pass
            .unwrap_or_else(|error| panic!("rebalance task: {error}"))
            .unwrap_or_else(|error| panic!("rebalance: {error}"));
        renewals += report.renewals_completed;
    }
    assert_eq!(renewals, 1);
    let stored = stored_lease(&store, &original.key).await;
    assert_eq!(stored.lease_id, original.lease_id);
    assert_eq!(stored.fencing_epoch, original.fencing_epoch);
    assert_eq!(stored.lease_version, original.lease_version + 1);
}
