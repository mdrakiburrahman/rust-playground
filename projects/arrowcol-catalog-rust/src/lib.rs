//! Standalone Spark SQL catalog, durable Delta metadata and CES notifications.
#![forbid(unsafe_code)]

mod flight;
pub use flight::CatalogFlightService;
mod identity;
pub use identity::{DdlIdentityPolicy, DdlIdentityVerifier};
mod service;
mod telemetry;
pub use service::{CatalogCesService, CatalogConfig, CatalogService, schema_catalog_server};
mod native;
pub use native::{NativeConfig, NativeProvider, inspect_hive_table};
