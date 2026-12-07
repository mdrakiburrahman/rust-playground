//! Pressure-aware routing and SQL-coordinated ownership for Arrowcol routers.
//!
//! The request path reads an immutable cached view. SQL is consulted only when
//! a lease is absent or expired, while the background control loop refreshes
//! registrations, snapshots, and leases, extends healthy holders' leases before
//! they expire, performs fenced drain transfers, and hands crashed holders'
//! leases to their same-instance-key restart.

#![forbid(unsafe_code)]

mod engine;
mod error;
mod memory;
mod model;
mod selection;
mod sql_server;
mod store;

pub use engine::{ControlOperation, ControlRoute, RebalanceReport, RouteAssignment, RouteSource, RoutingEngine};
pub use error::{RoutingError, RoutingErrorKind, RoutingResult};
pub use memory::{MemoryOperationCounts, MemoryRoutingStore};
pub use model::{
    AdmissionPressureGauge, CollectorRecord, CollectorRegistration, CollectorState, LeaseKey, LeaseState,
    PressurePolicy, RichPressureSnapshot, RoutingLease, RoutingPolicy, RoutingView, RunTablePin, SubsystemState,
    TablePressure,
};
pub use selection::{collector_is_eligible, collector_is_overloaded, rank_collectors};
pub use sql_server::{SqlOperationObserver, SqlServerRoutingConfig, SqlServerRoutingStore, run_table_pin_set_digest};
pub use store::{LeaseCas, LeaseClaim, LeaseRenewal, LeaseSuccession, LeaseTransfer, RoutingStore};
