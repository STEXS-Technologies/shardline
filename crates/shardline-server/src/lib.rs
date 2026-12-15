#![deny(unsafe_code)]
#![cfg_attr(
    test,
    allow(
        clippy::indexing_slicing,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::shadow_unrelated,
        clippy::format_push_string,
        clippy::let_underscore_must_use
    )
)]

//! HTTP server runtime and operator workflows for Shardline.
//!
//! This crate owns the deployable server boundary: HTTP routing, configuration,
//! local and Postgres metadata backends, provider token issuance, integrity
//! checks, repair flows, garbage collection, backup manifests, and storage
//! migration.
//!
//! Most embedders only need [`ServerConfig`] and [`serve`]. Operational tooling
//! can use the same library entry points exposed by the `shardline` CLI, such as
//! [`run_fsck`], [`run_lifecycle_repair`], [`run_gc`], and
//! [`run_storage_migration`].
//!
//! # Quick start
//!
//! The fastest way to stand up a Shardline server is to build a [`ServerConfig`]
//! and hand it to [`serve`]:
//!
//! ```no_run
//! use shardline_server::{ServerConfig, serve};
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let config = ServerConfig::from_env()?;
//!     serve(config).await?;
//!     Ok(())
//! }
//! ```
//!
//! Embedders that need programmatic control (for example in tests or fixtures)
//! can construct [`ServerConfig::new`] directly instead of parsing the
//! environment:
//!
//! ```
//! use shardline_server::ServerConfig;
//! use std::net::{IpAddr, Ipv4Addr, SocketAddr};
//! use std::num::NonZeroUsize;
//!
//! let config = ServerConfig::new(
//!     SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8080),
//!     "http://127.0.0.1:8080".to_owned(),
//!     std::env::temp_dir(),
//!     NonZeroUsize::new(64 * 1024).expect("64 KiB chunk size is non-zero"),
//! );
//!
//! assert_eq!(config.bind_addr().port(), 8080);
//! assert_eq!(config.public_base_url(), "http://127.0.0.1:8080");
//! ```
//!
//! To validate a configuration before starting the server, use
//! [`run_config_check`] (see its docs for a runnable example).
//!
//! # Operational workflows
//!
//! The operator-facing entry points mirror the `shardline` CLI: [`run_fsck`] and
//! [`run_local_fsck`] verify storage integrity, [`run_gc`] and
//! [`run_gc_diagnostics`] reclaim unreachable chunks, [`run_lifecycle_repair`]
//! repairs provider lifecycle metadata, and [`run_index_rebuild`] rebuilds the
//! latest-record index from immutable version records.

mod admission;
pub mod app;
mod auth;
mod backend;
mod backup;
mod chunk_store;
mod clock;
mod config;
mod database_migration;
pub mod download_stream;
mod error;
mod external_jwt_claims;
mod fsck;
#[cfg(feature = "fuzzing")]
mod fuzz;
pub(crate) mod gc;
mod gc_runtime;
mod hub_checkpoint;
mod hub_recovery_resources;
mod hub_secret_upgrade;
mod ingest_bench;
mod jwks_provider;
mod jwt_algorithm;
mod jwt_keys;
mod lifecycle_repair;
mod local_backend;
mod local_fs;
mod local_path;
mod maintenance_barrier;
pub mod metrics;
mod model;
mod object_store;
pub(crate) mod oci_adapter;
mod oidc_provider;
mod ops_record_store;
mod overflow;
mod postgres_backend;
mod protocol_support;
mod provider;
mod provider_events;
mod rebuild;
mod reconstruction_cache;
mod record_store;
mod remote_delete_inspection;
mod remote_delete_recovery;
pub use remote_delete_inspection::{PendingDeleteInspectionPage, pending_delete_inspection_page};
mod repository_scope_path;
mod retention_runtime;
mod route_policy;
mod runtime_check;
mod server_frontend;
mod server_role;
mod storage_migration;
mod storage_stats;
pub mod task_tracking;
pub mod test_fixtures;
pub mod test_invariant_error;
#[cfg(test)]
mod test_support;
pub(crate) mod xet_adapter;

pub use admission::{ExecutionPools, WeightedAdmission};
pub use app::ProtocolMetrics;
pub use app::{
    AppState, LfsPatchEvidenceRepairInput, MAX_PROVIDER_NAME_BYTES, MAX_PROVIDER_SUBJECT_BYTES,
    MAX_PROVIDER_TOKEN_REQUEST_BODY_BYTES, MAX_PROVIDER_WEBHOOK_BODY_BYTES,
    acquire_chunk_transfer_permit, full_byte_stream_response, repair_lfs_patch_evidence,
};
pub use backend::{
    BenchmarkBackend, ServerBackend, forget_repository_reference_probe_count,
    repository_reference_probe_count, reset_repository_reference_probe_count_for_hash,
};
pub use download_stream::{STREAM_READ_BUFFER_BYTES, ServerByteStream};
pub use local_backend::chunk_hash;
pub use object_store::ServerObjectStore;
pub use object_store::object_store_from_config;
pub use oci_adapter::{oci_blob_key, oci_manifest_key, oci_manifest_media_type_key};
pub use protocol_support::shared_sha256_object_key;
pub use reconstruction_cache::ReconstructionCacheService;
pub use shardline_protocol_adapters::{BazelCacheKind, bazel_cache_object_key, lfs_object_key};
pub use transfer_limiter::TransferLimiter;
#[cfg(test)]
mod gc_tests;
mod native_chunk_read;
mod transfer_limiter;
mod upload_identity;
pub mod upload_ingest;
mod upload_intent_recovery;
mod validation;

pub use app::{serve, serve_with_listener};
pub use backup::{BackupManifestReport, write_backup_manifest};
#[cfg(feature = "fuzzing")]
pub use config::file::parse_toml_config_for_fuzzing;
pub use config::{
    AuthProviderKind, DeploymentMode, ObjectStorageAdapter, S3SigningIdentity, ServerConfig,
    ServerConfigError, ShardMetadataLimits, env::load_index_postgres_url_from_toml,
    file::load_toml_config, load_server_config_from_env_with_toml, validate_chunk_size,
};
pub use database_migration::{
    DatabaseMigration, DatabaseMigrationBoundary, DatabaseMigrationCommand, DatabaseMigrationError,
    DatabaseMigrationOptions, DatabaseMigrationReport, DatabaseMigrationStatusEntry,
    apply_database_migrations, bundled_database_migrations, check_database_schema_compatibility,
    run_database_migration,
};
#[cfg(feature = "fuzzing")]
pub(crate) use error::InvalidReconstructionResponseError;
pub(crate) use error::InvalidSerializedShardError;
pub use error::{ObjectStoreError, ServerError};
pub use fsck::{
    FsckIssueDetail, FsckIssueKind, FsckReconstructionPlanDetail, LocalFsckIssue,
    LocalFsckIssueKind, LocalFsckReport, ProviderRepositoryStateTimestampField, run_fsck,
    run_local_fsck,
};
#[doc(hidden)]
#[cfg(feature = "fuzzing")]
pub use fuzz::{
    FuzzBazelHttpFrontendSummary, FuzzLfsFrontendSummary, FuzzLifecycleRepairSummary,
    FuzzOciFrontendSummary, FuzzProtocolFrontendSummary, FuzzQuarantineAction,
    FuzzReconstructionResponseSummary, FuzzRetainedShardSummary, FuzzRetentionAction,
    FuzzValidatedXorbSummary, FuzzWebhookAction, fuzz_admin_api_cursor, fuzz_admin_api_query,
    fuzz_bazel_http_frontend_summary, fuzz_classify_quarantine, fuzz_classify_retention,
    fuzz_classify_webhook, fuzz_lfs_frontend_summary, fuzz_lifecycle_repair_summary,
    fuzz_normalize_and_validate_xorb, fuzz_oci_frontend_summary, fuzz_protocol_frontend_summary,
    fuzz_reconstruction_response_summary, fuzz_retained_shard_chunk_hashes,
};
pub use gc::{
    DEFAULT_LOCAL_GC_RETENTION_SECONDS, LocalGcDiagnostics, LocalGcOptions, LocalGcReport,
    MINIMUM_GC_RETENTION_SECONDS,
};
pub use gc_runtime::{run_gc, run_gc_diagnostics};
pub use hub_checkpoint::{create_hub_ref_state_checkpoint, hub_ref_archive_backlog};
pub use ingest_bench::ingest_without_storage_with_parallelism;
pub use lifecycle_repair::{
    DEFAULT_WEBHOOK_DELIVERY_RETENTION_SECONDS, LifecycleRepairBoundary, LifecycleRepairOptions,
    LifecycleRepairReport, run_lifecycle_repair, run_local_lifecycle_repair,
};
pub use local_backend::LocalBackend;
pub use model::{
    GitLfsAuthenticateResponse, HealthResponse, ProviderTokenIssueRequest,
    ProviderTokenIssueResponse, ProviderWebhookResponse, ReadyResponse, ServerStatsResponse,
    XetCasTokenResponse,
};
pub use postgres_backend::PostgresBackend;
pub use rebuild::{
    IndexRebuildIssueDetail, IndexRebuildReconstructionPlanDetail, LocalIndexRebuildIssue,
    LocalIndexRebuildIssueKind, LocalIndexRebuildReport, run_index_rebuild,
    run_local_index_rebuild,
};
pub use reconstruction_cache::{
    ReconstructionCacheBenchReport, benchmark_memory_reconstruction_cache,
};
pub use retention_runtime::{
    MetadataWriteBarrier, acquire_metadata_write_barrier, release_retention_hold,
    set_retention_hold, set_retention_hold_with,
};
pub use runtime_check::{ConfigCheckReport, run_config_check};
pub use server_frontend::{ServerFrontend, ServerFrontendParseError};
pub use server_role::{ServerRole, ServerRoleParseError};
pub(crate) use shardline_protocol_adapters::{
    LFS_CONTENT_TYPE, LfsBatchRequest, LfsBatchResponse, LfsObjectError, LfsObjectResponse,
    LfsOperation, cas_headers,
};
pub(crate) use shardline_xet_adapter::ShardUploadResponse;
pub use storage_migration::{
    StorageMigrationEndpoint, StorageMigrationOptions, StorageMigrationReport,
    run_storage_migration,
};
pub use xet_adapter::{
    BatchReconstructionResponse, FileReconstructionResponse, FileReconstructionV2Response,
    XorbUploadResponse, decode_serialized_xorb_chunks, try_for_each_serialized_xorb_chunk,
    try_for_each_serialized_xorb_chunk_async_trusted, try_for_each_serialized_xorb_chunk_trusted,
    validate_serialized_xorb,
};
