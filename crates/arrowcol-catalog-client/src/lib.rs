//! Catalog RPC contract and CES-backed schema clients.
#![forbid(unsafe_code)]

mod internal_auth;
mod remote;
pub use internal_auth::{
    INTERNAL_AUTH_CONTEXT_HEADER, INTERNAL_AUTH_EXPIRES_HEADER, INTERNAL_AUTH_METHOD_HEADER,
    INTERNAL_AUTH_NONCE_HEADER, INTERNAL_AUTH_PAYLOAD_DIGEST_HEADER, INTERNAL_AUTH_SIGNATURE_HEADER,
    InternalRequestSigner, MAX_INTERNAL_AUTH_TTL_MS, canonical_request, payload_digest,
};
pub use remote::{CacheMetrics, RemoteCatalogClient, decode_table, identity_from_request, table_request};

/// Largest catalog RPC response the remote client decodes and the catalog encodes. A full `GetSnapshot` carries every
/// table's schema history and descriptors, so a few hundred tables outgrow tonic's 4 MiB default.
pub const MAX_CATALOG_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// Generated catalog metadata and change-event RPC types.
pub mod rpc {
    #![allow(missing_docs, clippy::missing_errors_doc, clippy::clone_on_ref_ptr)]
    tonic::include_proto!("arrowcol.catalog.v1");
}

use arrowcol_catalog::{CatalogResult, CatalogSchemaVersion};
use arrowcol_protocol::TableIdentity;
use async_trait::async_trait;

/// Catalog high watermark paired with one immutable table history.
#[derive(Clone, Debug)]
pub struct CachedTable {
    /// Position at which this snapshot was observed.
    pub position: rpc::EventPosition,
    /// HMS-shaped table and committed descriptor artifacts.
    pub snapshot: rpc::TableSnapshot,
    /// Oldest to newest committed schema versions.
    pub versions: Vec<CatalogSchemaVersion>,
}

/// Fetch-through table cache consumed by ingestion and maintenance.
#[async_trait]
pub trait CatalogClient: Send + Sync {
    /// Returns a fresh-enough immutable snapshot; a warm hit performs no RPC.
    async fn table(&self, identity: &TableIdentity) -> CatalogResult<CachedTable>;

    /// Discards locally cached state so the next access must revalidate remotely.
    async fn invalidate(&self, identity: &TableIdentity);
}
