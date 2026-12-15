#![deny(unsafe_code)]

//! Metadata index contracts and adapters for Shardline.
//!
//! This crate models the metadata Shardline needs to reconstruct files from
//! immutable content-addressed objects:
//!
//! - [`FileId`] and [`StoredObjectId`] wrap protocol hashes with domain-specific meaning.
//! - [`FileReconstruction`] stores the ordered recipe for one file.
//! - [`IndexStore`] and [`RecordStore`] describe the synchronous metadata
//!   contracts used by local and Postgres-backed deployments.
//! - [`AsyncIndexStore`] exposes the same boundary for async server workflows.
//!
//! # Quick start
//!
//! Create an upload intent and follow its state machine, then validate the
//! reconstruction plan of a stored [`FileRecord`]:
//!
//! ```
//! use shardline_index::{
//!     FileChunkRecord, FileRecord, StorageRepresentation, UploadIntent, UploadIntentState,
//! };
//!
//! // A durable upload intent starts in the `Created` state and can only move
//! // forward through the persistence boundaries.
//! let intent = UploadIntent::new(
//!     "intent-1".to_owned(),
//!     "chunks/aa/bb/example.xorb".to_owned(),
//!     "a".repeat(64),
//!     1024,
//! );
//! assert_eq!(intent.state(), UploadIntentState::Created);
//! assert!(intent.state().can_transition_to(UploadIntentState::Storing));
//! assert!(!intent.state().can_transition_to(UploadIntentState::Visible));
//!
//! // A stored file record must describe a contiguous, ordered chunk plan.
//! let hash = "a".repeat(64);
//! let record = FileRecord {
//!     file_id: "assets/logo.png".to_owned(),
//!     content_hash: hash.clone(),
//!     total_bytes: 1024,
//!     chunk_size: 1024,
//!     storage_repr: StorageRepresentation::FixedChunkV1,
//!     repository_scope: None,
//!     deduplication_domain: None,
//!     chunks: vec![FileChunkRecord {
//!         hash,
//!         offset: 0,
//!         length: 1024,
//!         range_start: 0,
//!         range_end: 1,
//!         packed_start: 0,
//!         packed_end: 1,
//!     }],
//! };
//! record.validate_reconstruction_plan()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#[macro_use]
mod store;

mod dedupe;
mod deduplication_domain;
pub mod hub;
mod hub_local_sqlite;
mod hub_postgres;
mod hub_recovery;
mod ids;
mod lfs_locks;
mod lifecycle;
pub use lfs_locks::{CreateLfsLockOutcome, LfsLockRecord, LfsLockStore, UnlockLfsOutcome};
mod local_sqlite;
mod memory;
mod oci_objects;
mod oci_referrers;
mod oci_tags;
pub use oci_referrers::OciManifestSubject;
mod postgres;
mod provider;
mod version_manifest;
pub use version_manifest::{
    FileVersionManifestV1, HubTreeVersionManifestV1, ManifestLocator, VersionManifestError,
};
mod provider_evidence;
mod reconstruction;
mod record;
mod record_key;
mod record_kind;
mod resource_fence;
mod resumable_session;
mod resumable_snapshot;
mod s3_objects;
#[cfg(test)]
mod test_invariant_error;
mod tree;
mod upload_intent;
mod xet_hash;
mod xet_repository_file;
mod xet_xorb;
pub use xet_xorb::{MAX_XET_DESCRIPTOR_CHUNKS, XetXorbChunk, XetXorbDescriptor};

pub use dedupe::DedupeShardMapping;
pub use deduplication_domain::DeduplicationDomain;
pub use hub_recovery::{
    HubMetadataReplay, HubRecoveryArchiveObject, HubRecoveryError, HubRecoveryMode,
    HubRecoveryOutboxItem, HubRecoveryOutboxStore, HubRefArchiveBacklog, HubRefCheckpointSource,
    HubRefStateCheckpointArchiveObject, HubRefStateCheckpointReadPin, MAX_PENDING_REPOSITORY_PAGE,
    archive_next_hub_ref_event, put_hub_ref_archive_record, put_hub_ref_state_checkpoint,
    read_hub_ref_archive_record, read_hub_ref_archive_record_with_previous,
    read_hub_ref_state_checkpoint, replay_hub_metadata, verify_hub_ref_checkpoint_archive,
    verify_hub_ref_checkpoint_history,
};
pub use ids::{FileId, StoredObjectId, XorbId};
pub use lifecycle::{
    ProviderRepositoryState, QuarantineCandidate, QuarantineCandidateError, RetentionHold,
    RetentionHoldError, WebhookDelivery, WebhookDeliveryError,
};
pub use local_sqlite::{
    LocalIndexStore, LocalIndexStoreError, LocalRecordLocator, LocalRecordStore,
    LocalTaskArtifactPage,
};
pub use memory::{
    MemoryIndexStore, MemoryIndexStoreError, MemoryRecordLocator, MemoryRecordStore,
    MemoryRecordStoreError,
};
pub use oci_objects::{
    OciObjectKey, OciObjectKind, OciObjectKindParseError, OciObjectStore, OciObjectTombstone,
};
pub use oci_tags::{OciTagEntry, OciTagStore};
pub use postgres::{
    PostgresIndexStore, PostgresMetadataStoreError, PostgresProviderMutation,
    PostgresProviderMutationOutcome, PostgresRecordLocator, PostgresRecordStore,
    PostgresRemoteDeletePermit, PostgresResourceFence, PostgresTaskArtifact, ProviderRepositoryKey,
    RemoteDeletePending, RemoteDeleteReceipt, RemoteDeleteReceiptSettlement,
};
pub use reconstruction::{FileReconstruction, ReconstructionTerm};
pub use record::{
    FileChunkRecord, FileRecord, FileRecordInvariantError, FileRecordStorageLayout, RecordMutation,
    RecordStore, RecordStoreFuture, RecordTraversal, RepositoryRecordScope, StorageRepresentation,
    StoredRecord, XetFileIdentity,
};
pub use resource_fence::{ResourceLockDomain, ResourceLockKey};
pub use resumable_session::{
    CreateResumableSessionOutcome, PublishResumablePartOutcome, ResumableCompletionFence,
    ResumablePartRange, ResumableSession, ResumableSessionAttributes, ResumableSessionError,
    ResumableSessionGcInventory, ResumableSessionPart, ResumableSessionProtocol,
    ResumableSessionState,
};
pub use resumable_snapshot::resumable_state_digest;
pub use s3_objects::{
    S3ObjectEntry, S3ObjectIndexStore, S3ObjectScanStart, S3PublishCondition, s3_prefix_successor,
};
pub use shardline_reliability::HubRefBatchManifestReferenceV1;
pub use store::{
    AsyncIndexStore, DedupeStore, IndexStore, IndexStoreFuture, LifecycleStore,
    ReconstructionStore, Repository,
};
pub use tree::{
    RepoKey, RevisionCreationOutcome, RevisionRecord, TreeEntry, TreeEntryOutcome, TreeKey,
    TreeRegistrationOutcome, TreeStore,
};
pub use upload_intent::{
    UploadIntent, UploadIntentConflictError, UploadIntentState, UploadIntentStore,
};
pub use xet_hash::{parse_xet_hash_hex, xet_hash_hex_string};
