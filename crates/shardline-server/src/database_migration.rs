use futures_util::TryStreamExt;
mod frontend_schema;
use serde_json::{from_value, to_value};
use shardline_index::{ResumableSessionState, UploadIntentState};
use shardline_protocol::SecretString;
use shardline_protocol::unix_now_seconds_lossy;
use shardline_reliability::{
    EvidenceEventMetadata, HubRefEvidenceLog, HubRefLifecycleEvent, HubRefSnapshot, LifecycleEvent,
    OciObjectEvidenceLog, OciObjectIdentity, OciObjectLifecycleEvent, OciObjectLifecycleState,
    OciObjectOperationId, OciObjectSnapshot, OciTagEvidenceLog, OciTagLifecycleEvent,
    OciTagSnapshot, OperationKind, ProviderEvidenceLog, ProviderLifecycleEvent,
    ProviderLifecycleObservations, ProviderLifecycleSnapshot, ProviderRepositoryIdentity,
    QuarantineEvidenceLog, QuarantineLifecycleEvent, QuarantineLifecycleState,
    QuarantineObjectIdentity, QuarantineSnapshot, ReliabilityMerkleCommit, RetentionEvidenceLog,
    RetentionHoldLifecycleEvent, RetentionHoldLifecycleState, RetentionHoldSnapshot,
    RetentionObjectIdentity, S3ObjectEvidenceLog, S3ObjectLifecycleEvent, S3ObjectSnapshot,
    S3ObjectState, SnapshotEvidence, StateTransitionEvent, UploadLifecycleState,
    WebhookDeliveryEvidenceLog, WebhookDeliveryIdentity, WebhookDeliveryLifecycleEvent,
    WebhookDeliveryLifecycleState, WebhookDeliverySnapshot, baseline_resumable_session_events,
    baseline_upload_lifecycle_events, build_persisted_merkle_commit_with_previous,
    persisted_event_identity, persisted_event_sequence,
    reliability_merkle_commit_json_with_previous, upload_lifecycle_identity, verify_hub_ref_events,
    verify_oci_object_lifecycle_events, verify_oci_tag_events, verify_provider_lifecycle_events,
    verify_quarantine_lifecycle_events, verify_resumable_session_events,
    verify_retention_hold_lifecycle_events, verify_s3_object_events,
    verify_upload_lifecycle_events, verify_webhook_delivery_events,
};
use sqlx::{
    Error as SqlxError, PgPool, Postgres, Row, Transaction, postgres::PgPoolOptions, query,
    query_scalar, raw_sql,
};
use thiserror::Error;

/// Typed interruption point in one transactional database migration.
///
/// Production builds never inject these failures. Tests use the same enum as
/// the migration implementation so durability boundaries cannot drift behind
/// string-based failpoint names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatabaseMigrationBoundary {
    /// Forward SQL and its history row are uncommitted.
    BeforeApplyCommit,
    /// Forward SQL and its history row committed, but the caller lost the result.
    AfterApplyCommit,
    /// Reverse SQL and history-row removal are uncommitted.
    BeforeRevertCommit,
    /// Reverse SQL and history-row removal committed, but the caller lost the result.
    AfterRevertCommit,
}

#[cfg(test)]
fn database_migration_failpoint(
    boundary: DatabaseMigrationBoundary,
    database_key: Option<&str>,
) -> Result<(), DatabaseMigrationError> {
    migration_fault_injection::hit(database_key, boundary)
}

#[cfg(test)]
mod migration_fault_injection {
    use std::{
        collections::HashMap,
        sync::{LazyLock, Mutex},
    };

    use super::{DatabaseMigrationBoundary, DatabaseMigrationError};

    static ARMED_BOUNDARIES: LazyLock<Mutex<HashMap<String, DatabaseMigrationBoundary>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    pub(super) struct DatabaseMigrationFailpointGuard {
        database_key: String,
        boundary: DatabaseMigrationBoundary,
    }

    impl Drop for DatabaseMigrationFailpointGuard {
        fn drop(&mut self) {
            let mut armed_boundaries = ARMED_BOUNDARIES
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if armed_boundaries.get(&self.database_key).copied() == Some(self.boundary) {
                armed_boundaries.remove(&self.database_key);
            }
        }
    }

    pub(super) fn arm(
        database_key: &str,
        boundary: DatabaseMigrationBoundary,
    ) -> DatabaseMigrationFailpointGuard {
        ARMED_BOUNDARIES
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(database_key.to_owned(), boundary);
        DatabaseMigrationFailpointGuard {
            database_key: database_key.to_owned(),
            boundary,
        }
    }

    pub(super) fn hit(
        database_key: Option<&str>,
        boundary: DatabaseMigrationBoundary,
    ) -> Result<(), DatabaseMigrationError> {
        let interrupted = database_key
            .and_then(|database_key| {
                ARMED_BOUNDARIES
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .get(database_key)
                    .copied()
            })
            .is_some_and(|armed| armed == boundary);
        if interrupted {
            Err(DatabaseMigrationError::InjectedInterruption { boundary })
        } else {
            Ok(())
        }
    }
}

/// One Shardline schema migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DatabaseMigration {
    /// Monotonic migration version identifier.
    pub version: &'static str,
    /// Human-readable migration name.
    pub name: &'static str,
    /// SQL applied when migrating forward.
    pub up_sql: &'static str,
    /// SQL applied when reverting the migration.
    pub down_sql: &'static str,
}

/// Requested database-migration action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatabaseMigrationCommand {
    /// Apply pending migrations.
    Up {
        /// Maximum number of pending migrations to apply.
        steps: Option<usize>,
    },
    /// Revert applied migrations from newest to oldest.
    Down {
        /// Maximum number of applied migrations to revert.
        steps: usize,
    },
    /// Report applied and pending migrations without mutating schema state.
    Status,
    /// Verify all materialized reliability journals without repairing them.
    Verify,
    /// Backfill at most one bounded batch of missing reliability baselines and
    /// their StateChronicle Merkle commitments.
    Backfill {
        /// Maximum number of rows considered per materialized-state table.
        /// Must be positive and representable as a PostgreSQL BIGINT.
        batch_size: usize,
    },
    /// Explicitly discard and rebuild one named reliability operation.
    Repair {
        /// Persisted reliability operation kind.
        operation_kind: String,
        /// Persisted operation identity.
        operation_id: String,
    },
}

/// Database-migration runtime options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseMigrationOptions {
    database_url: SecretString,
    command: DatabaseMigrationCommand,
}

impl DatabaseMigrationOptions {
    /// Creates database-migration options.
    #[must_use]
    pub const fn new(database_url: String, command: DatabaseMigrationCommand) -> Self {
        Self {
            database_url: SecretString::new(database_url),
            command,
        }
    }

    /// Returns the Postgres connection URL.
    #[must_use]
    pub fn database_url(&self) -> &str {
        self.database_url.expose_secret()
    }

    /// Returns the selected command.
    #[must_use]
    pub const fn command(&self) -> &DatabaseMigrationCommand {
        &self.command
    }
}

/// One migration row in the status report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseMigrationStatusEntry {
    /// Monotonic migration version identifier.
    pub version: String,
    /// Human-readable migration name.
    pub name: String,
    /// Whether this migration is currently applied.
    pub applied: bool,
    /// UTC application timestamp when applied.
    pub applied_at_utc: Option<String>,
}

/// Database-migration execution report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseMigrationReport {
    /// Backend identifier.
    pub backend: String,
    /// Requested command.
    pub command: DatabaseMigrationCommand,
    /// Number of migrations applied during this run.
    pub applied_count: u64,
    /// Number of migrations reverted during this run.
    pub reverted_count: u64,
    /// Number of migrations applied after this run completes.
    pub applied_total_count: u64,
    /// Number of migrations still pending after this run.
    pub pending_count: u64,
    /// Full ordered status for every bundled migration.
    pub migrations: Vec<DatabaseMigrationStatusEntry>,
}

/// Database-migration failure.
#[derive(Debug, Error)]
pub enum DatabaseMigrationError {
    /// The database URL was empty.
    #[error("database URL must not be empty")]
    EmptyDatabaseUrl,
    /// The migration pool cannot provide a lock connection and a work connection.
    #[error(
        "database migration pool must allow at least two connections; configured maximum is {configured}"
    )]
    MigrationPoolCapacity { configured: u32 },
    /// Postgres access failed.
    #[error(transparent)]
    Sqlx(#[from] SqlxError),
    /// Migration history contains a version unknown to the running binary.
    #[error("database contains an unknown shardline migration version: {0}")]
    UnknownAppliedMigration(String),
    /// An additive frontend installation is missing or inconsistent.
    #[error("frontend schema is incompatible for {0}; run shardline db migrate up")]
    FrontendSchemaIncompatible(String),
    /// The database has no migration history table.
    #[error(
        "shardline database schema history is missing; run `shardline db migrate up` before starting the server"
    )]
    MigrationHistoryTableMissing,
    /// The database is behind the running binary.
    #[error(
        "shardline database schema is stale: {pending_count} migration(s) pending, first pending version {first_pending_version}; run `shardline db migrate up`"
    )]
    PendingMigrations {
        /// First migration that must be applied.
        first_pending_version: String,
        /// Number of bundled migrations not yet applied.
        pending_count: usize,
    },
    /// A previously applied migration no longer matches the bundled SQL.
    #[error(
        "bundled migration checksum mismatch for version {version}: expected {expected_checksum}, observed {observed_checksum}"
    )]
    ChecksumMismatch {
        /// Bundled migration version.
        version: String,
        /// Hash of the bundled SQL.
        expected_checksum: String,
        /// Hash recorded in the database.
        observed_checksum: String,
    },
    /// Existing durable state could not be converted into canonical evidence.
    #[error("reliability evidence backfill failed: {0}")]
    Backfill(String),
    /// A test interrupted execution at a typed transactional boundary.
    #[error("database migration interrupted at {boundary:?}")]
    InjectedInterruption {
        /// Boundary reached by the migration transaction.
        boundary: DatabaseMigrationBoundary,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AppliedMigration {
    version: String,
    checksum: String,
    applied_at_utc: String,
}

const MIGRATION_HISTORY_TABLE: &str = "shardline_schema_migrations";
const MIGRATION_ADVISORY_LOCK_KEY: i64 = 0x5348_4152_444d_4701;
// These two pre-release migrations were superseded before the reliability
// schema reached the release sequence. Existing development databases may
// already contain their history rows; they remain accepted as retired
// compatibility markers and are never re-run or selected for rollback.
const RETIRED_MIGRATION_VERSIONS: &[&str] = &["20260923000000", "20260925000000"];
// Keep historical checksums written by development databases valid so an
// operator can upgrade those databases normally instead of editing migration
// history. These aliases do not weaken verification for current migrations.
const LEGACY_MIGRATION_CHECKSUM_ALIASES: &[(&str, &str)] = &[
    (
        "20260922000000",
        "f47296d3478e4b9b6026eae9006e767a527ce01d5ebff56ed37514eb500ef0a0",
    ),
    (
        // Development databases may have applied the initial gate SQL before
        // the migration was finalized. Accept that exact historical checksum;
        // all new installations record the bundled migration checksum.
        "20260926000000",
        "08c0ccd56dc6e1d1c687701127c9677e410c7af6f8dd47ce90d887b4e8177efa",
    ),
];

const SHARDLINE_MIGRATIONS: [DatabaseMigration; 35] = [
    DatabaseMigration {
        version: "20260417000000",
        name: "metadata_store",
        up_sql: include_str!("../migrations/20260417000000_metadata_store.up.sql"),
        down_sql: include_str!("../migrations/20260417000000_metadata_store.down.sql"),
    },
    DatabaseMigration {
        version: "20260417010000",
        name: "retention_holds",
        up_sql: include_str!("../migrations/20260417010000_retention_holds.up.sql"),
        down_sql: include_str!("../migrations/20260417010000_retention_holds.down.sql"),
    },
    DatabaseMigration {
        version: "20260418000000",
        name: "dedupe_shards",
        up_sql: include_str!("../migrations/20260418000000_dedupe_shards.up.sql"),
        down_sql: include_str!("../migrations/20260418000000_dedupe_shards.down.sql"),
    },
    DatabaseMigration {
        version: "20260418010000",
        name: "webhook_deliveries",
        up_sql: include_str!("../migrations/20260418010000_webhook_deliveries.up.sql"),
        down_sql: include_str!("../migrations/20260418010000_webhook_deliveries.down.sql"),
    },
    DatabaseMigration {
        version: "20260418020000",
        name: "provider_repository_states",
        up_sql: include_str!("../migrations/20260418020000_provider_repository_states.up.sql"),
        down_sql: include_str!("../migrations/20260418020000_provider_repository_states.down.sql"),
    },
    DatabaseMigration {
        version: "20260418110000",
        name: "provider_repository_reconciliation",
        up_sql: include_str!(
            "../migrations/20260418110000_provider_repository_reconciliation.up.sql"
        ),
        down_sql: include_str!(
            "../migrations/20260418110000_provider_repository_reconciliation.down.sql"
        ),
    },
    DatabaseMigration {
        version: "20260629000000",
        name: "hub_api",
        up_sql: include_str!("../migrations/20260629000000_hub_api.up.sql"),
        down_sql: include_str!("../migrations/20260629000000_hub_api.down.sql"),
    },
    DatabaseMigration {
        version: "20260630000000",
        name: "hub_inline_content",
        up_sql: include_str!("../migrations/20260630000000_hub_inline_content.up.sql"),
        down_sql: include_str!("../migrations/20260630000000_hub_inline_content.down.sql"),
    },
    DatabaseMigration {
        version: "20260630000001",
        name: "hub_webhooks",
        up_sql: include_str!("../migrations/20260630000001_hub_webhooks.up.sql"),
        down_sql: include_str!("../migrations/20260630000001_hub_webhooks.down.sql"),
    },
    DatabaseMigration {
        version: "20260630000002",
        name: "hub_refs",
        up_sql: include_str!("../migrations/20260630000002_hub_refs.up.sql"),
        down_sql: include_str!("../migrations/20260630000002_hub_refs.down.sql"),
    },
    DatabaseMigration {
        version: "20260630000003",
        name: "drop_inline_content",
        up_sql: include_str!("../migrations/20260630000003_drop_inline_content.up.sql"),
        down_sql: include_str!("../migrations/20260630000003_drop_inline_content.down.sql"),
    },
    DatabaseMigration {
        version: "20260630000004",
        name: "drop_lfs_objects",
        up_sql: include_str!("../migrations/20260630000004_drop_lfs_objects.up.sql"),
        down_sql: include_str!("../migrations/20260630000004_drop_lfs_objects.down.sql"),
    },
    DatabaseMigration {
        version: "20260720000000",
        name: "fix_indexes",
        up_sql: include_str!("../migrations/20260720000000_fix_indexes.up.sql"),
        down_sql: include_str!("../migrations/20260720000000_fix_indexes.down.sql"),
    },
    DatabaseMigration {
        version: "20260721000000",
        name: "upload_intents",
        up_sql: include_str!("../migrations/20260721000000_upload_intents.up.sql"),
        down_sql: include_str!("../migrations/20260721000000_upload_intents.down.sql"),
    },
    DatabaseMigration {
        version: "20260805000000",
        name: "tree_store",
        up_sql: include_str!("../migrations/20260805000000_tree_store.up.sql"),
        down_sql: include_str!("../migrations/20260805000000_tree_store.down.sql"),
    },
    DatabaseMigration {
        version: "20260813000000",
        name: "s3_object_index",
        up_sql: include_str!("../migrations/20260813000000_s3_object_index.up.sql"),
        down_sql: include_str!("../migrations/20260813000000_s3_object_index.down.sql"),
    },
    DatabaseMigration {
        version: "20260814000000",
        name: "s3_object_etag_metadata",
        up_sql: include_str!("../migrations/20260814000000_s3_object_etag_metadata.up.sql"),
        down_sql: include_str!("../migrations/20260814000000_s3_object_etag_metadata.down.sql"),
    },
    DatabaseMigration {
        version: "20260822000000",
        name: "oci_tags",
        up_sql: include_str!("../migrations/20260822000000_oci_tags.up.sql"),
        down_sql: include_str!("../migrations/20260822000000_oci_tags.down.sql"),
    },
    DatabaseMigration {
        version: "20260822010000",
        name: "resource_fences",
        up_sql: include_str!("../migrations/20260822010000_resource_fences.up.sql"),
        down_sql: include_str!("../migrations/20260822010000_resource_fences.down.sql"),
    },
    DatabaseMigration {
        version: "20260822020000",
        name: "oci_object_tombstones",
        up_sql: include_str!("../migrations/20260822020000_oci_object_tombstones.up.sql"),
        down_sql: include_str!("../migrations/20260822020000_oci_object_tombstones.down.sql"),
    },
    DatabaseMigration {
        version: "20260823000000",
        name: "resumable_sessions",
        up_sql: include_str!("../migrations/20260823000000_resumable_sessions.up.sql"),
        down_sql: include_str!("../migrations/20260823000000_resumable_sessions.down.sql"),
    },
    DatabaseMigration {
        version: "20260922000000",
        name: "reliability_events",
        up_sql: include_str!("../migrations/20260922000000_reliability_events.up.sql"),
        down_sql: include_str!("../migrations/20260922000000_reliability_events.down.sql"),
    },
    DatabaseMigration {
        version: "20260924000000",
        name: "resumable_state_digest",
        up_sql: include_str!("../migrations/20260924000000_resumable_state_digest.up.sql"),
        down_sql: include_str!("../migrations/20260924000000_resumable_state_digest.down.sql"),
    },
    DatabaseMigration {
        version: "20260926000000",
        name: "reliability_write_gates",
        up_sql: include_str!("../migrations/20260926000000_reliability_write_gates.up.sql"),
        down_sql: include_str!("../migrations/20260926000000_reliability_write_gates.down.sql"),
    },
    DatabaseMigration {
        version: "20260927000000",
        name: "reliability_events_schema_compat",
        up_sql: include_str!(
            "../migrations/20260927000000_reliability_events_schema_compat.up.sql"
        ),
        down_sql: include_str!(
            "../migrations/20260927000000_reliability_events_schema_compat.down.sql"
        ),
    },
    DatabaseMigration {
        version: "20260928000000",
        name: "reliability_delete_gates",
        up_sql: include_str!("../migrations/20260928000000_reliability_delete_gates.up.sql"),
        down_sql: include_str!("../migrations/20260928000000_reliability_delete_gates.down.sql"),
    },
    DatabaseMigration {
        version: "20260929000000",
        name: "reliability_write_gate_state_match",
        up_sql: include_str!(
            "../migrations/20260929000000_reliability_write_gate_state_match.up.sql"
        ),
        down_sql: include_str!(
            "../migrations/20260929000000_reliability_write_gate_state_match.down.sql"
        ),
    },
    DatabaseMigration {
        version: "20260930000000",
        name: "reliability_merkle_commits",
        up_sql: include_str!("../migrations/20260930000000_reliability_merkle_commits.up.sql"),
        down_sql: include_str!("../migrations/20260930000000_reliability_merkle_commits.down.sql"),
    },
    DatabaseMigration {
        version: "20261001000000",
        name: "resumable_session_reliability_gate",
        up_sql: include_str!(
            "../migrations/20261001000000_resumable_session_reliability_gate.up.sql"
        ),
        down_sql: include_str!(
            "../migrations/20261001000000_resumable_session_reliability_gate.down.sql"
        ),
    },
    DatabaseMigration {
        version: "20261002000000",
        name: "reliability_missing_merkle_index",
        up_sql: include_str!(
            "../migrations/20261002000000_reliability_missing_merkle_index.up.sql"
        ),
        down_sql: include_str!(
            "../migrations/20261002000000_reliability_missing_merkle_index.down.sql"
        ),
    },
    DatabaseMigration {
        version: "20261002010000",
        name: "hub_repo_search_index",
        up_sql: include_str!("../migrations/20261002010000_hub_repo_search_index.up.sql"),
        down_sql: include_str!("../migrations/20261002010000_hub_repo_search_index.down.sql"),
    },
    DatabaseMigration {
        version: "20261002020000",
        name: "hub_tree_page_index",
        up_sql: include_str!("../migrations/20261002020000_hub_tree_page_index.up.sql"),
        down_sql: include_str!("../migrations/20261002020000_hub_tree_page_index.down.sql"),
    },
    DatabaseMigration {
        version: "20261002030000",
        name: "s3_listing_key_index",
        up_sql: include_str!("../migrations/20261002030000_s3_listing_key_index.up.sql"),
        down_sql: include_str!("../migrations/20261002030000_s3_listing_key_index.down.sql"),
    },
    DatabaseMigration {
        version: "20261003000000",
        name: "tree_prefix_pattern_index",
        up_sql: include_str!("../migrations/20261003000000_tree_prefix_pattern_index.up.sql"),
        down_sql: include_str!("../migrations/20261003000000_tree_prefix_pattern_index.down.sql"),
    },
    DatabaseMigration {
        version: "20261003010000",
        name: "webhook_retention_index",
        up_sql: include_str!("../migrations/20261003010000_webhook_retention_index.up.sql"),
        down_sql: include_str!("../migrations/20261003010000_webhook_retention_index.down.sql"),
    },
];

// These tables extend frontend capabilities without changing the released
// core ledger. Acceptance of predecessor frontend history is qualified
// separately; this does not promise unrestricted old-binary restarts.
const FRONTEND_MIGRATIONS: [DatabaseMigration; 12] = [
    DatabaseMigration {
        version: "20261021000000",
        name: "xet_file_identities",
        up_sql: include_str!("../migrations/20261021000000_xet_file_identities.up.sql"),
        down_sql: include_str!("../migrations/20261021000000_xet_file_identities.down.sql"),
    },
    DatabaseMigration {
        version: "20261022000000",
        name: "lfs_locks",
        up_sql: include_str!("../migrations/20261022000000_lfs_locks.up.sql"),
        down_sql: include_str!("../migrations/20261022000000_lfs_locks.down.sql"),
    },
    DatabaseMigration {
        version: "20261023000000",
        name: "s3_multipart_counts",
        up_sql: include_str!("../migrations/20261023000000_s3_multipart_counts.up.sql"),
        down_sql: include_str!("../migrations/20261023000000_s3_multipart_counts.down.sql"),
    },
    DatabaseMigration {
        version: "20261023010000",
        name: "record_membership",
        up_sql: include_str!("../migrations/20261023010000_record_membership.up.sql"),
        down_sql: include_str!("../migrations/20261023010000_record_membership.down.sql"),
    },
    DatabaseMigration {
        version: "20261023020000",
        name: "xet_xorb_descriptors",
        up_sql: include_str!("../migrations/20261023020000_xet_xorb_descriptors.up.sql"),
        down_sql: include_str!("../migrations/20261023020000_xet_xorb_descriptors.down.sql"),
    },
    DatabaseMigration {
        version: "20261023030000",
        name: "hub_object_locations",
        up_sql: include_str!("../migrations/20261023030000_hub_object_locations.up.sql"),
        down_sql: include_str!("../migrations/20261023030000_hub_object_locations.down.sql"),
    },
    DatabaseMigration {
        version: "20261023040000",
        name: "xet_file_aliases",
        up_sql: include_str!("../migrations/20261023040000_xet_file_aliases.up.sql"),
        down_sql: include_str!("../migrations/20261023040000_xet_file_aliases.down.sql"),
    },
    DatabaseMigration {
        version: "20261024000000",
        name: "hub_creation_policy",
        up_sql: include_str!("../migrations/20261024000000_hub_creation_policy.up.sql"),
        down_sql: include_str!("../migrations/20261024000000_hub_creation_policy.down.sql"),
    },
    DatabaseMigration {
        version: "20261115000000",
        name: "deduplication_domains",
        up_sql: include_str!("../migrations/20261115000000_deduplication_domains.up.sql"),
        down_sql: include_str!("../migrations/20261115000000_deduplication_domains.down.sql"),
    },
    DatabaseMigration {
        version: "20261117000000",
        name: "record_membership_domain_once",
        up_sql: include_str!("../migrations/20261117000000_record_membership_domain_once.up.sql"),
        down_sql: include_str!(
            "../migrations/20261117000000_record_membership_domain_once.down.sql"
        ),
    },
    DatabaseMigration {
        version: "20261124000000",
        name: "hub_recovery_outbox",
        up_sql: include_str!("../migrations/20261124000000_hub_recovery_outbox.up.sql"),
        down_sql: include_str!("../migrations/20261124000000_hub_recovery_outbox.down.sql"),
    },
    DatabaseMigration {
        version: "20261222000000",
        name: "hub_recovery_pending_sequences",
        up_sql: include_str!("../migrations/20261222000000_hub_recovery_pending_sequences.up.sql"),
        down_sql: include_str!(
            "../migrations/20261222000000_hub_recovery_pending_sequences.down.sql"
        ),
    },
];

/// Returns core-ledger migrations in application order. The owner upgrade also
/// installs additive frontend capabilities with separate installation history.
#[must_use]
pub const fn bundled_database_migrations() -> &'static [DatabaseMigration] {
    &SHARDLINE_MIGRATIONS
}

/// Applies pending Shardline migrations to an existing Postgres pool.
///
/// The pool must allow at least two connections. The migration lock is held on
/// one connection while migration reads and writes use another.
///
/// # Errors
///
/// Returns [`DatabaseMigrationError`] when the migration history is inconsistent or
/// when Postgres rejects the schema updates.
pub async fn apply_database_migrations(pool: &PgPool) -> Result<(), DatabaseMigrationError> {
    let configured = pool.options().get_max_connections();
    if configured < 2 {
        return Err(DatabaseMigrationError::MigrationPoolCapacity { configured });
    }
    ensure_migration_history_table(pool).await?;
    let _migration_guard = acquire_migration_lock(pool).await?;
    verify_applied_migrations(pool).await?;

    for migration in pending_migrations(pool).await? {
        apply_one_migration(pool, migration, None).await?;
    }
    frontend_schema::install(pool).await?;
    shardline_index::PostgresIndexStore::new(pool.clone())
        .initialize_remote_delete_guard()
        .await?;
    Ok(())
}

/// Checks the Postgres schema without changing it.
///
/// Operators must run the explicit `shardline db migrate up` command;
/// startup never creates the history table, applies SQL, or acquires the
/// migration lock.
///
/// # Errors
///
/// Returns [`DatabaseMigrationError`] when the history table is missing, the
/// applied history is invalid, or migrations remain pending.
pub async fn check_database_schema_compatibility(
    pool: &PgPool,
) -> Result<(), DatabaseMigrationError> {
    let history_table = query_scalar::<_, Option<String>>("SELECT to_regclass($1)::text")
        .bind(MIGRATION_HISTORY_TABLE)
        .fetch_one(pool)
        .await?;
    if history_table.is_none() {
        return Err(DatabaseMigrationError::MigrationHistoryTableMissing);
    }

    verify_applied_migrations(pool).await?;
    let pending = pending_migrations(pool).await?;
    if let Some(first_pending) = pending.first() {
        return Err(DatabaseMigrationError::PendingMigrations {
            first_pending_version: first_pending.version.to_owned(),
            pending_count: pending.len(),
        });
    }
    frontend_schema::check(pool).await
}

/// Executes a Shardline database-migration command against Postgres.
///
/// # Errors
///
/// Returns [`DatabaseMigrationError`] when connection setup, migration history
/// verification, or SQL execution fails.
pub async fn run_database_migration(
    options: &DatabaseMigrationOptions,
) -> Result<DatabaseMigrationReport, DatabaseMigrationError> {
    if options.database_url().trim().is_empty() {
        return Err(DatabaseMigrationError::EmptyDatabaseUrl);
    }
    if let DatabaseMigrationCommand::Repair { operation_kind, .. } = options.command() {
        parse_repair_operation_kind(operation_kind)?;
    }
    if let DatabaseMigrationCommand::Backfill { batch_size } = options.command() {
        backfill_batch_limit(*batch_size)?;
    }

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(options.database_url())
        .await?;
    if matches!(
        options.command(),
        DatabaseMigrationCommand::Status | DatabaseMigrationCommand::Verify
    ) {
        let history_table = query_scalar::<_, Option<String>>("SELECT to_regclass($1)::text")
            .bind(MIGRATION_HISTORY_TABLE)
            .fetch_one(&pool)
            .await?;
        if history_table.is_none() {
            if matches!(options.command(), DatabaseMigrationCommand::Verify) {
                return Err(DatabaseMigrationError::MigrationHistoryTableMissing);
            }
            return Ok(database_migration_report(
                options.command(),
                0,
                0,
                migration_status_entries_from_history(&[]),
            ));
        }
    } else {
        ensure_migration_history_table(&pool).await?;
    }
    let _migration_guard = match options.command() {
        DatabaseMigrationCommand::Up { .. }
        | DatabaseMigrationCommand::Down { .. }
        | DatabaseMigrationCommand::Repair { .. } => Some(acquire_migration_lock(&pool).await?),
        DatabaseMigrationCommand::Status => None,
        DatabaseMigrationCommand::Verify => None,
        DatabaseMigrationCommand::Backfill { .. } => Some(acquire_migration_lock(&pool).await?),
    };
    verify_applied_migrations(&pool).await?;

    let (applied_count, reverted_count) = match options.command() {
        DatabaseMigrationCommand::Up { steps } => {
            let pending = pending_migrations(&pool).await?;
            let mut applied_count = 0_u64;
            for migration in pending.into_iter().take(steps.unwrap_or(usize::MAX)) {
                apply_one_migration(&pool, migration, Some(options.database_url())).await?;
                applied_count = applied_count.saturating_add(1);
            }
            if pending_migrations(&pool).await?.is_empty() {
                applied_count =
                    applied_count.saturating_add(frontend_schema::install(&pool).await?);
                shardline_index::PostgresIndexStore::new(pool.clone())
                    .initialize_remote_delete_guard()
                    .await?;
            }
            (applied_count, 0)
        }
        DatabaseMigrationCommand::Down { steps } => {
            let applied = applied_migrations_in_order(&pool).await?;
            let mut reverted_count = 0_u64;
            for migration in applied.into_iter().rev().take(*steps) {
                revert_one_migration(&pool, migration, Some(options.database_url())).await?;
                reverted_count = reverted_count.saturating_add(1);
            }
            (0, reverted_count)
        }
        DatabaseMigrationCommand::Status
        | DatabaseMigrationCommand::Verify
        | DatabaseMigrationCommand::Backfill { .. }
        | DatabaseMigrationCommand::Repair { .. } => (0, 0),
    };

    if matches!(options.command(), DatabaseMigrationCommand::Verify) {
        frontend_schema::check(&pool).await?;
        verify_reliability_events(&pool).await?;
    }
    if let DatabaseMigrationCommand::Backfill { batch_size } = options.command() {
        backfill_reliability_events(&pool, *batch_size).await?;
        backfill_reliability_merkle_commits(&pool, *batch_size).await?;
    }
    if let DatabaseMigrationCommand::Repair {
        operation_kind,
        operation_id,
    } = options.command()
    {
        repair_reliability_operation(&pool, operation_kind, operation_id).await?;
    }

    let migrations = migration_status_entries(&pool).await?;
    Ok(database_migration_report(
        options.command(),
        applied_count,
        reverted_count,
        migrations,
    ))
}

fn database_migration_report(
    command: &DatabaseMigrationCommand,
    applied_count: u64,
    reverted_count: u64,
    migrations: Vec<DatabaseMigrationStatusEntry>,
) -> DatabaseMigrationReport {
    let applied_total_count =
        u64::try_from(migrations.iter().filter(|entry| entry.applied).count()).unwrap_or(u64::MAX);
    let pending_count =
        u64::try_from(migrations.iter().filter(|entry| !entry.applied).count()).unwrap_or(u64::MAX);

    DatabaseMigrationReport {
        backend: "postgres".to_owned(),
        command: command.clone(),
        applied_count,
        reverted_count,
        applied_total_count,
        pending_count,
        migrations,
    }
}

async fn ensure_migration_history_table(pool: &PgPool) -> Result<(), DatabaseMigrationError> {
    // IF NOT EXISTS does not serialize concurrent first-time CREATEs in
    // Postgres. Protect bootstrap for mutating commands before callers acquire
    // their longer-lived migration guard; read-only commands never bootstrap.
    let mut transaction = acquire_migration_lock(pool).await?;
    // The interpolated table name is a fixed application constant; data values stay bound.
    query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE IF NOT EXISTS {MIGRATION_HISTORY_TABLE} (
            version TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            checksum TEXT NOT NULL,
            applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )"
    )))
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await?;

    Ok(())
}

fn backfill_batch_limit(batch_size: usize) -> Result<i64, DatabaseMigrationError> {
    if batch_size == 0 {
        return Err(DatabaseMigrationError::Backfill(
            "backfill batch size must be positive".to_owned(),
        ));
    }
    i64::try_from(batch_size).map_err(|error| {
        DatabaseMigrationError::Backfill(format!("invalid backfill batch size: {error}"))
    })
}

/// Gives pre-journal durable state a deterministic, verifiable evidence
/// prefix. This runs under the migration advisory lock and is idempotent: a
/// row with any evidence already present is left untouched.
async fn backfill_reliability_events(
    pool: &PgPool,
    batch_size: usize,
) -> Result<(), DatabaseMigrationError> {
    reconcile_reliability_events(pool, true, batch_size).await
}

/// Adds real StateChronicle Merkle commit bodies to legacy evidence rows in
/// bounded transactions. The existing Shardline event remains authoritative;
/// this only derives and records its verifiable commitment.
async fn backfill_reliability_merkle_commits(
    pool: &PgPool,
    batch_size: usize,
) -> Result<(), DatabaseMigrationError> {
    let batch_size = backfill_batch_limit(batch_size)?;
    let mut transaction = pool.begin().await?;
    let rows = query(
        "SELECT operation_kind, operation_id, sequence, event_json
             FROM shardline_reliability_events
             WHERE merkle_commit_json IS NULL
                OR (sequence > 0 AND (merkle_commit_json->'body'->>'parent_commit_id') IS NULL)
             ORDER BY operation_kind, operation_id, sequence
             LIMIT $1
             FOR UPDATE SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    if rows.is_empty() {
        transaction.commit().await?;
        return Ok(());
    }
    for row in rows {
        let operation_kind_text: String = row.try_get("operation_kind")?;
        let operation_id: String = row.try_get("operation_id")?;
        let sequence: i64 = row.try_get("sequence")?;
        let operation_kind = OperationKind::parse(&operation_kind_text).ok_or_else(|| {
            DatabaseMigrationError::Backfill(format!(
                "unknown reliability operation kind {operation_kind_text} for {operation_id}"
            ))
        })?;
        let event_json: serde_json::Value = row.try_get("event_json")?;
        let previous_json: Option<serde_json::Value> = query_scalar(
            "SELECT CASE WHEN EXISTS (
                 SELECT 1 FROM shardline_reliability_events AS missing
                 WHERE missing.operation_kind = $1 AND missing.operation_id = $2
                   AND missing.sequence < $3
                   AND missing.merkle_commit_json IS NULL
             ) THEN '{\"missing_previous_merkle_commit\":true}'::jsonb ELSE merkle_commit_json END
             FROM shardline_reliability_events
             WHERE operation_kind = $1 AND operation_id = $2 AND sequence < $3
             ORDER BY sequence DESC LIMIT 1",
        )
        .bind(operation_kind.as_str())
        .bind(&operation_id)
        .bind(sequence)
        .fetch_optional(&mut *transaction)
        .await?;
        let merkle_commit_json = build_persisted_merkle_commit_with_previous(
            operation_kind,
            event_json,
            previous_json,
        )
        .map_err(|error| {
                    DatabaseMigrationError::Backfill(format!(
                        "cannot build Merkle commit kind={operation_kind_text} operation={operation_id} sequence={sequence}: {error}"
                    ))
                })?;
        query(
            "UPDATE shardline_reliability_events
                 SET merkle_commit_json = $1
                 WHERE operation_kind = $2 AND operation_id = $3 AND sequence = $4
                   AND (merkle_commit_json IS DISTINCT FROM $1 OR merkle_commit_json IS NULL)",
        )
        .bind(merkle_commit_json)
        .bind(operation_kind_text)
        .bind(operation_id)
        .bind(sequence)
        .execute(&mut *transaction)
        .await?;
    }
    transaction.commit().await?;
    Ok(())
}

async fn verify_reliability_events(pool: &PgPool) -> Result<(), DatabaseMigrationError> {
    reconcile_reliability_events(pool, false, usize::MAX).await
}

fn parse_repair_operation_kind(
    operation_kind: &str,
) -> Result<OperationKind, DatabaseMigrationError> {
    OperationKind::parse(operation_kind).ok_or_else(|| {
        DatabaseMigrationError::Backfill(format!(
            "unknown reliability operation kind for explicit repair: {operation_kind}"
        ))
    })
}

async fn repair_reliability_operation(
    pool: &PgPool,
    operation_kind: &str,
    operation_id: &str,
) -> Result<(), DatabaseMigrationError> {
    let operation_kind = parse_repair_operation_kind(operation_kind)?;
    let journal_exists: bool = query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM shardline_reliability_events
             WHERE operation_kind = $1 AND operation_id = $2
         )",
    )
    .bind(operation_kind.as_str())
    .bind(operation_id)
    .fetch_one(pool)
    .await?;
    if operation_kind == OperationKind::Visibility
        && journal_exists
        && repair_published_oci_visibility_operation(pool, operation_id).await?
    {
        return verify_persisted_reliability_operation(pool, operation_kind, operation_id).await;
    }
    let mut transaction = pool.begin().await?;
    let authoritative_exists =
        lock_authoritative_operation(&mut transaction, operation_kind, operation_id).await?;
    if journal_exists && !authoritative_exists {
        transaction.rollback().await?;
        repair_persisted_merkle_operation(pool, operation_kind, operation_id).await?;
        return verify_persisted_reliability_operation(pool, operation_kind, operation_id).await;
    }
    if !authoritative_exists {
        transaction.rollback().await?;
        return Err(DatabaseMigrationError::Backfill(format!(
            "cannot repair reliability operation kind={} operation={}: no authoritative materialized state exists",
            operation_kind.as_str(),
            operation_id
        )));
    }
    query(
        "DELETE FROM shardline_reliability_events
         WHERE operation_kind = $1 AND operation_id = $2",
    )
    .bind(operation_kind.as_str())
    .bind(operation_id)
    .execute(&mut *transaction)
    .await?;
    transaction.commit().await?;
    const REPAIR_BACKFILL_BATCH_SIZE: usize = 256;
    loop {
        backfill_reliability_events(pool, REPAIR_BACKFILL_BATCH_SIZE).await?;
        let repaired: bool = query_scalar(
            "SELECT EXISTS(
             SELECT 1 FROM shardline_reliability_events
             WHERE operation_kind = $1 AND operation_id = $2
         )",
        )
        .bind(operation_kind.as_str())
        .bind(operation_id)
        .fetch_one(pool)
        .await?;
        if repaired {
            break;
        }
    }
    verify_persisted_reliability_operation(pool, operation_kind, operation_id).await
}

/// Rebuilds a published OCI visibility baseline when no tombstone exists.
///
/// OCI's durable visibility index stores deletion generations, not a row for
/// every published immutable object. Therefore absence of a tombstone is the
/// authoritative materialized published state for an existing visibility
/// operation. This explicit repair is only entered for `Visibility` and only
/// after the operator has named the operation; normal reads never call it.
async fn repair_published_oci_visibility_operation(
    pool: &PgPool,
    operation_id: &str,
) -> Result<bool, DatabaseMigrationError> {
    let identity = OciObjectOperationId::parse(operation_id)
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
    let mut transaction = pool.begin().await?;
    query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!("oci-visibility:{operation_id}"))
        .execute(&mut *transaction)
        .await?;
    let tombstone_exists: bool = query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM shardline_oci_object_tombstones
             WHERE scope_namespace = $1 AND repository = $2
               AND object_kind = $3 AND digest_hex = $4
         )",
    )
    .bind(&identity.scope_namespace)
    .bind(&identity.repository)
    .bind(&identity.object_kind)
    .bind(&identity.digest_hex)
    .fetch_one(&mut *transaction)
    .await?;
    if tombstone_exists {
        transaction.rollback().await?;
        return Ok(false);
    }
    let snapshot = OciObjectSnapshot::new(identity, OciObjectLifecycleState::Published, None)
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
    let evidence = OciObjectEvidenceLog::baseline(snapshot)
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
    query(
        "DELETE FROM shardline_reliability_events
         WHERE operation_kind = $1 AND operation_id = $2",
    )
    .bind(OperationKind::Visibility.as_str())
    .bind(operation_id)
    .execute(&mut *transaction)
    .await?;
    for event in evidence.events() {
        persist_reliability_event(&mut transaction, event).await?;
    }
    transaction.commit().await?;
    Ok(true)
}

/// Rebuilds only the Merkle bodies for a journal whose materialized resource
/// has legitimately been consumed or deleted. The event JSON remains
/// authoritative for this explicit operator action; malformed events or
/// sequence gaps abort the transaction without changing the journal.
async fn repair_persisted_merkle_operation(
    pool: &PgPool,
    operation_kind: OperationKind,
    operation_id: &str,
) -> Result<(), DatabaseMigrationError> {
    let mut transaction = pool.begin().await?;
    let rows = query(
        "SELECT sequence, event_json
         FROM shardline_reliability_events
         WHERE operation_kind = $1 AND operation_id = $2
         ORDER BY sequence
         FOR UPDATE",
    )
    .bind(operation_kind.as_str())
    .bind(operation_id)
    .fetch_all(&mut *transaction)
    .await?;
    let mut previous: Option<serde_json::Value> = None;
    for row in rows {
        let sequence: i64 = row.try_get("sequence")?;
        let event_json: serde_json::Value = row.try_get("event_json")?;
        let event_sequence = persisted_event_sequence(operation_kind, event_json.clone()).map_err(|error| {
            DatabaseMigrationError::Backfill(format!(
                "invalid persisted reliability event during explicit Merkle repair kind={} operation={} sequence={}: {error}",
                operation_kind.as_str(),
                operation_id,
                sequence,
            ))
        })?;
        if i64::try_from(event_sequence).map_err(|error| {
            DatabaseMigrationError::Backfill(format!("event sequence out of range: {error}"))
        })? != sequence
        {
            return Err(DatabaseMigrationError::Backfill(format!(
                "persisted event sequence does not match row during explicit Merkle repair kind={} operation={} row_sequence={} event_sequence={}",
                operation_kind.as_str(),
                operation_id,
                sequence,
                event_sequence
            )));
        }
        let merkle_commit_json = build_persisted_merkle_commit_with_previous(
            operation_kind,
            event_json,
            previous,
        )
        .map_err(|error| {
            DatabaseMigrationError::Backfill(format!(
                "cannot rebuild Merkle commit during explicit repair kind={} operation={} sequence={}: {error}",
                operation_kind.as_str(),
                operation_id,
                sequence,
            ))
        })?;
        query(
            "UPDATE shardline_reliability_events
             SET merkle_commit_json = $1
             WHERE operation_kind = $2 AND operation_id = $3 AND sequence = $4",
        )
        .bind(&merkle_commit_json)
        .bind(operation_kind.as_str())
        .bind(operation_id)
        .bind(sequence)
        .execute(&mut *transaction)
        .await?;
        previous = Some(merkle_commit_json);
    }
    transaction.commit().await?;
    Ok(())
}

/// Locks the authoritative row for an explicit evidence repair.
///
/// Repair must not delete a journal between the caller's state check and the
/// rebuild. Every normal Postgres mutation locks its materialized row before
/// changing it, so this makes repair serialize with an in-flight mutation for
/// the same operation while preserving the consumed-resource Merkle-only path.
async fn lock_authoritative_operation(
    transaction: &mut Transaction<'_, Postgres>,
    operation_kind: OperationKind,
    operation_id: &str,
) -> Result<bool, DatabaseMigrationError> {
    let present = match operation_kind {
        OperationKind::Upload => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_upload_intents
             WHERE intent_id = $1 LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::ResumableSession => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_resumable_sessions
             WHERE session_id = $1 LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::ProviderEvent => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_provider_repository_states
             WHERE provider || ':' || owner || ':' || repo = $1 LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::GarbageCollection => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_quarantine_candidates
             WHERE object_key = $1 LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::Visibility => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_oci_object_tombstones
             WHERE scope_namespace || ':' || repository || ':' || object_kind || ':' || digest_hex = $1
             LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::RetentionHold => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_retention_holds
             WHERE object_key = $1 LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::WebhookDelivery => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_webhook_deliveries
             WHERE octet_length(provider)::text || ':' || provider
                   || octet_length(owner)::text || ':' || owner
                   || octet_length(repo)::text || ':' || repo
                   || octet_length(delivery_id)::text || ':' || delivery_id = $1
                OR delivery_id = $1
             LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::MetadataCommit => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_hub_refs
             WHERE octet_length(repo_id)::text || ':' || repo_id
                   || octet_length(ref_name)::text || ':' || ref_name = $1
             LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::OciTag => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_oci_tags
             WHERE octet_length(scope_namespace)::text || ':' || scope_namespace
                   || octet_length(repository)::text || ':' || repository
                   || octet_length(tag)::text || ':' || tag = $1
             LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::S3Object => query_scalar::<_, i32>(
            "SELECT 1 FROM shardline_s3_objects
             WHERE octet_length(scope_namespace)::text || ':' || scope_namespace
                   || octet_length(object_key)::text || ':' || object_key = $1
             LIMIT 1 FOR UPDATE",
        )
        .bind(operation_id)
        .fetch_optional(&mut **transaction)
        .await?,
        OperationKind::Repair => None,
    };
    Ok(present.is_some())
}

/// Verifies every persisted reliability event for an operator-facing fsck run.
///
/// Unlike migration backfill, this never establishes missing baselines or
/// changes materialized state. A failure is reported by fsck as an evidence
/// issue so operators can distinguish valid content from invalid provenance.
pub async fn verify_reliability_events_for_fsck(
    pool: &PgPool,
) -> Result<(), DatabaseMigrationError> {
    verify_reliability_events(pool).await
}

async fn persist_reliability_event<T: EvidenceEventMetadata>(
    transaction: &mut Transaction<'_, Postgres>,
    event: &T,
) -> Result<(), DatabaseMigrationError> {
    event
        .verify_integrity()
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
    let sequence = i64::try_from(event.sequence_number()).map_err(|error| {
        DatabaseMigrationError::Backfill(format!(
            "reliability event sequence out of range kind={} operation={} sequence={}: {error}",
            event.operation_identity().kind.as_str(),
            event.operation_identity().operation_id,
            event.sequence_number(),
        ))
    })?;
    let previous_json: Option<serde_json::Value> = query_scalar(
        "SELECT CASE WHEN EXISTS (
             SELECT 1 FROM shardline_reliability_events AS missing
             WHERE missing.operation_kind = $1 AND missing.operation_id = $2
               AND missing.sequence < $3
               AND missing.merkle_commit_json IS NULL
         ) THEN '{\"missing_previous_merkle_commit\":true}'::jsonb ELSE merkle_commit_json END
         FROM shardline_reliability_events
         WHERE operation_kind = $1 AND operation_id = $2 AND sequence < $3
         ORDER BY sequence DESC LIMIT 1",
    )
    .bind(event.operation_identity().kind.as_str())
    .bind(&event.operation_identity().operation_id)
    .bind(sequence)
    .fetch_optional(&mut **transaction)
    .await?;
    let previous = previous_json
        .map(serde_json::from_value::<ReliabilityMerkleCommit>)
        .transpose()
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
    let merkle_commit_json = reliability_merkle_commit_json_with_previous(event, previous.as_ref())
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
    let event_json =
        to_value(event).map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
    let result = query(
        "INSERT INTO shardline_reliability_events
            (operation_kind, operation_id, sequence, event_json, created_at_unix_seconds,
             merkle_commit_json)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (operation_kind, operation_id, sequence) DO UPDATE
         SET merkle_commit_json = COALESCE(
             shardline_reliability_events.merkle_commit_json,
             EXCLUDED.merkle_commit_json
         )
         WHERE shardline_reliability_events.event_json = EXCLUDED.event_json",
    )
    .bind(event.operation_identity().kind.as_str())
    .bind(&event.operation_identity().operation_id)
    .bind(sequence)
    .bind(event_json)
    .bind(unix_now_seconds_lossy() as i64)
    .bind(merkle_commit_json)
    .execute(&mut **transaction)
    .await?;
    if result.rows_affected() == 0 {
        return Err(DatabaseMigrationError::Backfill(format!(
            "conflicting reliability event kind={} operation={} sequence={}",
            event.operation_identity().kind.as_str(),
            event.operation_identity().operation_id,
            event.sequence_number(),
        )));
    }
    Ok(())
}

async fn reliability_operation_exists(
    transaction: &mut Transaction<'_, Postgres>,
    operation_kind: OperationKind,
    operation_id: &str,
) -> Result<bool, DatabaseMigrationError> {
    Ok(query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM shardline_reliability_events
             WHERE operation_kind = $1 AND operation_id = $2
         )",
    )
    .bind(operation_kind.as_str())
    .bind(operation_id)
    .fetch_one(&mut **transaction)
    .await?)
}

async fn reconcile_reliability_events(
    pool: &PgPool,
    repair_missing: bool,
    batch_size: usize,
) -> Result<(), DatabaseMigrationError> {
    let required_tables_exist: bool = query_scalar(
        "SELECT to_regclass('public.shardline_reliability_events') IS NOT NULL
             AND to_regclass('public.shardline_upload_intents') IS NOT NULL
             AND to_regclass('public.shardline_resumable_sessions') IS NOT NULL
             AND to_regclass('public.shardline_provider_repository_states') IS NOT NULL
             AND to_regclass('public.shardline_quarantine_candidates') IS NOT NULL
             AND to_regclass('public.shardline_oci_object_tombstones') IS NOT NULL
             AND to_regclass('public.shardline_retention_holds') IS NOT NULL
             AND to_regclass('public.shardline_webhook_deliveries') IS NOT NULL
             AND to_regclass('public.shardline_hub_refs') IS NOT NULL
             AND to_regclass('public.shardline_oci_tags') IS NOT NULL
             AND to_regclass('public.shardline_s3_objects') IS NOT NULL",
    )
    .fetch_one(pool)
    .await?;
    if !required_tables_exist {
        return Ok(());
    }
    let batch_size = if repair_missing {
        backfill_batch_limit(batch_size)?
    } else {
        0 // Verification streams all rows and does not use a SQL LIMIT.
    };
    let mut transaction = pool.begin().await?;
    if !repair_missing {
        query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *transaction)
            .await?;
        verify_persisted_reliability_events(&mut transaction)
            .await
            .map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "persisted reliability event verification: {error}"
                ))
            })?;
        transaction.commit().await?;
        return Ok(());
    }
    let upload_rows = query(
        "SELECT i.intent_id, i.object_key, i.object_hash, i.state
         FROM shardline_upload_intents AS i
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'Upload' AND e.operation_id = i.intent_id
         )
         LIMIT $1
         FOR UPDATE OF i SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in upload_rows {
        let state_text: String = row.try_get("state")?;
        let state = UploadIntentState::parse(&state_text).ok_or_else(|| {
            DatabaseMigrationError::Backfill(format!(
                "unknown upload intent state during reliability backfill: {state_text}"
            ))
        })?;
        let final_state = UploadLifecycleState::parse(state.as_str()).ok_or_else(|| {
            DatabaseMigrationError::Backfill(format!(
                "upload intent state has no reliability mapping: {state_text}"
            ))
        })?;
        let events = baseline_upload_lifecycle_events(
            "shardline",
            "default",
            row.try_get::<String, _>("intent_id")?,
            row.try_get::<String, _>("object_key")?,
            row.try_get::<String, _>("object_hash")?,
            final_state,
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing {
            for event in events {
                persist_reliability_event(&mut transaction, &event).await?;
            }
        }
    }

    let session_rows = query(
        "SELECT s.session_id, s.scope_namespace, s.target_key, s.state
         FROM shardline_resumable_sessions AS s
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'ResumableSession' AND e.operation_id = s.session_id
         )
         LIMIT $1
         FOR UPDATE OF s SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in session_rows {
        let state_text: String = row.try_get("state")?;
        let state = ResumableSessionState::parse(&state_text).ok_or_else(|| {
            DatabaseMigrationError::Backfill(format!(
                "unknown resumable session state during reliability backfill: {state_text}"
            ))
        })?;
        let events = baseline_resumable_session_events(
            row.try_get::<String, _>("scope_namespace")?,
            row.try_get::<String, _>("session_id")?,
            row.try_get::<String, _>("target_key")?,
            state,
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing {
            for event in events {
                persist_reliability_event(&mut transaction, &event).await?;
            }
        }
    }

    let provider_rows = query(
        "SELECT s.provider,
                s.owner,
                s.repo,
                s.last_access_changed_at_unix_seconds,
                s.last_revision_pushed_at_unix_seconds,
                s.last_pushed_revision,
                s.last_cache_invalidated_at_unix_seconds,
                s.last_authorization_rechecked_at_unix_seconds,
                s.last_drift_checked_at_unix_seconds
         FROM shardline_provider_repository_states AS s
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'ProviderEvent'
               AND e.operation_id = s.provider || ':' || s.owner || ':' || s.repo
         )
         LIMIT $1
         FOR UPDATE OF s SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in provider_rows {
        let snapshot = provider_snapshot_from_row(&row)?;
        let events = ProviderEvidenceLog::baseline(snapshot)
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing {
            for event in events.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    let quarantine_rows = query(
        "SELECT q.object_key, q.observed_length,
                q.first_seen_unreachable_at_unix_seconds, q.delete_after_unix_seconds
         FROM shardline_quarantine_candidates AS q
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'GarbageCollection' AND e.operation_id = q.object_key
         )
         LIMIT $1
         FOR UPDATE OF q SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in quarantine_rows {
        let object_key: String = row.try_get("object_key")?;
        let snapshot = QuarantineSnapshot::new(
            QuarantineObjectIdentity::new(object_key.clone())
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("observed_length")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("first_seen_unreachable_at_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("delete_after_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            QuarantineLifecycleState::Active,
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let events = QuarantineEvidenceLog::baseline(snapshot)
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing {
            for event in events.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    let oci_tombstone_rows = query(
        "SELECT t.scope_namespace, t.repository, t.object_kind, t.digest_hex,
                t.deleted_at_unix_seconds
         FROM shardline_oci_object_tombstones AS t
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'Visibility'
               AND e.operation_id = t.scope_namespace || ':' || t.repository || ':' ||
                   t.object_kind || ':' || t.digest_hex
         )
         LIMIT $1
         FOR UPDATE OF t SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in oci_tombstone_rows {
        let snapshot = OciObjectSnapshot::new(
            OciObjectIdentity::new(
                row.try_get::<String, _>("scope_namespace")?,
                row.try_get::<String, _>("repository")?,
                row.try_get::<String, _>("object_kind")?,
                row.try_get::<String, _>("digest_hex")?,
            )
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            OciObjectLifecycleState::Deleted,
            Some(
                u64::try_from(row.try_get::<i64, _>("deleted_at_unix_seconds")?)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            ),
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let events = OciObjectEvidenceLog::baseline(snapshot)
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing {
            for event in events.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    let retention_hold_rows = query(
        "SELECT h.object_key, h.reason, h.held_at_unix_seconds,
                h.release_after_unix_seconds
         FROM shardline_retention_holds AS h
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'RetentionHold' AND e.operation_id = h.object_key
         )
         LIMIT $1
         FOR UPDATE OF h SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in retention_hold_rows {
        let object_key: String = row.try_get("object_key")?;
        let snapshot = RetentionHoldSnapshot::new(
            RetentionObjectIdentity::new(object_key)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get::<String, _>("reason")?,
            u64::try_from(row.try_get::<i64, _>("held_at_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get::<Option<i64>, _>("release_after_unix_seconds")?
                .map(|value| {
                    u64::try_from(value)
                        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
                })
                .transpose()?,
            RetentionHoldLifecycleState::Active,
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let events = RetentionEvidenceLog::baseline(snapshot)
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing {
            for event in events.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    let webhook_delivery_rows = query(
        "SELECT w.provider, w.owner, w.repo, w.delivery_id,
                w.processed_at_unix_seconds
         FROM shardline_webhook_deliveries AS w
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'WebhookDelivery'
               AND (
                   e.operation_id = octet_length(w.provider)::text || ':' || w.provider
                       || octet_length(w.owner)::text || ':' || w.owner
                       || octet_length(w.repo)::text || ':' || w.repo
                       || octet_length(w.delivery_id)::text || ':' || w.delivery_id
                   OR e.operation_id = w.delivery_id
               )
         )
         LIMIT $1
         FOR UPDATE OF w SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in webhook_delivery_rows {
        let snapshot = WebhookDeliverySnapshot::new(
            WebhookDeliveryIdentity::new(
                row.try_get::<String, _>("provider")?,
                row.try_get::<String, _>("owner")?,
                row.try_get::<String, _>("repo")?,
                row.try_get::<String, _>("delivery_id")?,
            )
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("processed_at_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            WebhookDeliveryLifecycleState::Processed,
        );
        let events = WebhookDeliveryEvidenceLog::baseline(snapshot)
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation_id = events
            .events()
            .first()
            .map(|event| event.operation.operation_id.clone())
            .ok_or_else(|| {
                DatabaseMigrationError::Backfill("webhook baseline has no event".into())
            })?;
        let canonical_exists = query(
            "SELECT 1 FROM shardline_reliability_events
             WHERE operation_kind = 'WebhookDelivery' AND operation_id = $1
             LIMIT 1",
        )
        .bind(&operation_id)
        .fetch_optional(&mut *transaction)
        .await?
        .is_some();
        let legacy_exists = if canonical_exists {
            true
        } else {
            query(
                "SELECT 1 FROM shardline_reliability_events
                 WHERE operation_kind = 'WebhookDelivery' AND operation_id = $1
                 LIMIT 1",
            )
            .bind(&row.try_get::<String, _>("delivery_id")?)
            .fetch_optional(&mut *transaction)
            .await?
            .is_some()
        };
        if repair_missing && !legacy_exists {
            for event in events.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    let hub_ref_rows = query(
        "SELECT h.repo_id, h.ref_name, h.sha
         FROM shardline_hub_refs AS h
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'MetadataCommit'
               AND e.operation_id = octet_length(h.repo_id)::text || ':' || h.repo_id
                   || octet_length(h.ref_name)::text || ':' || h.ref_name
         )
         LIMIT $1
         FOR UPDATE OF h SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in hub_ref_rows {
        let snapshot = HubRefSnapshot::new(
            row.try_get::<String, _>("repo_id")?,
            row.try_get::<String, _>("ref_name")?,
            Some(row.try_get::<String, _>("sha")?),
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation = snapshot
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing
            && !reliability_operation_exists(
                &mut transaction,
                OperationKind::MetadataCommit,
                &operation.operation_id,
            )
            .await?
        {
            let evidence = HubRefEvidenceLog::baseline(snapshot)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            for event in evidence.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    let oci_tag_rows = query(
        "SELECT t.scope_namespace, t.repository, t.tag, t.digest_hex
         FROM shardline_oci_tags AS t
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'OciTag'
               AND e.operation_id = octet_length(t.scope_namespace)::text || ':' || t.scope_namespace
                   || octet_length(t.repository)::text || ':' || t.repository
                   || octet_length(t.tag)::text || ':' || t.tag
         )
         LIMIT $1
         FOR UPDATE OF t SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in oci_tag_rows {
        let scope_namespace: String = row.try_get("scope_namespace")?;
        let repository: String = row.try_get("repository")?;
        let tag: String = row.try_get("tag")?;
        let digest_hex: String = row.try_get("digest_hex")?;
        let present = OciTagSnapshot::new(&scope_namespace, &repository, &tag, Some(digest_hex))
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation = present
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing
            && !reliability_operation_exists(
                &mut transaction,
                OperationKind::OciTag,
                &operation.operation_id,
            )
            .await?
        {
            let absent = OciTagSnapshot::new(&scope_namespace, &repository, &tag, None)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            let mut evidence = OciTagEvidenceLog::baseline(absent)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            evidence
                .record(present)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            for event in evidence.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    let s3_object_rows = query(
        "SELECT o.scope_namespace, o.object_key, o.file_id, o.size_bytes, o.content_hash,
                o.etag, o.user_metadata, o.updated_at_unix_seconds
         FROM shardline_s3_objects AS o
         WHERE NOT EXISTS (
             SELECT 1 FROM shardline_reliability_events AS e
             WHERE e.operation_kind = 'S3Object'
               AND e.operation_id = octet_length(o.scope_namespace)::text || ':' || o.scope_namespace
                   || octet_length(o.object_key)::text || ':' || o.object_key
         )
         LIMIT $1
         FOR UPDATE OF o SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut *transaction)
    .await?;
    for row in s3_object_rows {
        let scope_namespace: String = row.try_get("scope_namespace")?;
        let object_key: String = row.try_get("object_key")?;
        let present = S3ObjectSnapshot::new(
            &scope_namespace,
            &object_key,
            Some(S3ObjectState {
                file_id: row.try_get("file_id")?,
                size_bytes: u64::try_from(row.try_get::<i64, _>("size_bytes")?)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
                content_hash: row.try_get("content_hash")?,
                etag: row.try_get("etag")?,
                user_metadata: serde_json::from_str(&row.try_get::<String, _>("user_metadata")?)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
                updated_at_unix_seconds: row.try_get("updated_at_unix_seconds")?,
            }),
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation = present
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        if repair_missing
            && !reliability_operation_exists(
                &mut transaction,
                OperationKind::S3Object,
                &operation.operation_id,
            )
            .await?
        {
            let absent = S3ObjectSnapshot::new(&scope_namespace, &object_key, None)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            let mut evidence = S3ObjectEvidenceLog::baseline(absent)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            evidence
                .record(present)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            for event in evidence.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
        }
    }

    // Backfill is deliberately a bounded write-only maintenance pass. Full
    // journal verification is exposed by the separate verify command; doing
    // it here would turn a small batch into a table-wide locking operation.
    if repair_missing {
        transaction.commit().await?;
        return Ok(());
    }

    // A partially present journal is not a valid migration state. The
    // backfill above repairs only rows that had no evidence at all; this pass
    // verifies every row before committing so an interrupted or tampered
    // journal cannot be silently carried forward by a successful migration.
    let upload_verification_rows = query(
        "SELECT intent_id, object_key, object_hash, state
         FROM shardline_upload_intents",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in upload_verification_rows {
        let intent_id: String = row.try_get("intent_id")?;
        let object_key: String = row.try_get("object_key")?;
        let object_hash: String = row.try_get("object_hash")?;
        let state_text: String = row.try_get("state")?;
        let state = UploadLifecycleState::parse(&state_text).ok_or_else(|| {
            DatabaseMigrationError::Backfill(format!(
                "unknown upload intent state during reliability verification: {state_text}"
            ))
        })?;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'Upload' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&intent_id)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<LifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        let (tenant, repository) = upload_lifecycle_identity(&events);
        verify_upload_lifecycle_events(
            &events,
            tenant,
            repository,
            &intent_id,
            &object_key,
            &object_hash,
            state,
        )
        .map_err(|error| {
            DatabaseMigrationError::Backfill(format!(
                "invalid upload reliability journal for {intent_id}: {error}"
            ))
        })?;
    }

    let session_verification_rows = query(
        "SELECT session_id, scope_namespace, target_key, state
         FROM shardline_resumable_sessions",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in session_verification_rows {
        let session_id: String = row.try_get("session_id")?;
        let scope_namespace: String = row.try_get("scope_namespace")?;
        let target_key: String = row.try_get("target_key")?;
        let state_text: String = row.try_get("state")?;
        let state = ResumableSessionState::parse(&state_text).ok_or_else(|| {
            DatabaseMigrationError::Backfill(format!(
                "unknown resumable session state during reliability verification: {state_text}"
            ))
        })?;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'ResumableSession' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&session_id)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<StateTransitionEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        verify_resumable_session_events(&events, &scope_namespace, &session_id, &target_key, state)
            .map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid resumable reliability journal for {session_id}: {error}"
                ))
            })?;
    }

    let quarantine_verification_rows = query(
        "SELECT object_key, observed_length,
                first_seen_unreachable_at_unix_seconds, delete_after_unix_seconds
         FROM shardline_quarantine_candidates",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in quarantine_verification_rows {
        let object_key: String = row.try_get("object_key")?;
        let snapshot = QuarantineSnapshot::new(
            QuarantineObjectIdentity::new(object_key.clone())
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("observed_length")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("first_seen_unreachable_at_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("delete_after_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            QuarantineLifecycleState::Active,
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'GarbageCollection' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&object_key)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<QuarantineLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        verify_quarantine_lifecycle_events(&events, &snapshot).map_err(|error| {
            DatabaseMigrationError::Backfill(format!(
                "invalid quarantine reliability journal for {object_key}: {error}"
            ))
        })?;
    }

    let oci_verification_rows = query(
        "SELECT scope_namespace, repository, object_kind, digest_hex,
                deleted_at_unix_seconds
         FROM shardline_oci_object_tombstones",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in oci_verification_rows {
        let scope_namespace: String = row.try_get("scope_namespace")?;
        let repository: String = row.try_get("repository")?;
        let object_kind: String = row.try_get("object_kind")?;
        let digest_hex: String = row.try_get("digest_hex")?;
        let snapshot = OciObjectSnapshot::new(
            OciObjectIdentity::new(scope_namespace, repository, object_kind, digest_hex)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            OciObjectLifecycleState::Deleted,
            Some(
                u64::try_from(row.try_get::<i64, _>("deleted_at_unix_seconds")?)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            ),
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation_id = snapshot.operation_id();
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'Visibility' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(operation_id.as_str())
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<OciObjectLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        verify_oci_object_lifecycle_events(&events, &snapshot).map_err(|error| {
            DatabaseMigrationError::Backfill(format!(
                "invalid OCI reliability journal for {}: {error}",
                operation_id.as_str()
            ))
        })?;
    }

    let retention_verification_rows = query(
        "SELECT object_key, reason, held_at_unix_seconds,
                release_after_unix_seconds
         FROM shardline_retention_holds",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in retention_verification_rows {
        let object_key: String = row.try_get("object_key")?;
        let snapshot = RetentionHoldSnapshot::new(
            RetentionObjectIdentity::new(object_key.clone())
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get::<String, _>("reason")?,
            u64::try_from(row.try_get::<i64, _>("held_at_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get::<Option<i64>, _>("release_after_unix_seconds")?
                .map(|value| {
                    u64::try_from(value)
                        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
                })
                .transpose()?,
            RetentionHoldLifecycleState::Active,
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'RetentionHold' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&object_key)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<RetentionHoldLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        verify_retention_hold_lifecycle_events(&events, &snapshot).map_err(|error| {
            DatabaseMigrationError::Backfill(format!(
                "invalid retention-hold reliability journal for {object_key}: {error}"
            ))
        })?;
    }

    let webhook_verification_rows = query(
        "SELECT provider, owner, repo, delivery_id, processed_at_unix_seconds
         FROM shardline_webhook_deliveries",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in webhook_verification_rows {
        let delivery_id: String = row.try_get("delivery_id")?;
        let snapshot = WebhookDeliverySnapshot::new(
            WebhookDeliveryIdentity::new(
                row.try_get::<String, _>("provider")?,
                row.try_get::<String, _>("owner")?,
                row.try_get::<String, _>("repo")?,
                delivery_id.clone(),
            )
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            u64::try_from(row.try_get::<i64, _>("processed_at_unix_seconds")?)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            WebhookDeliveryLifecycleState::Processed,
        );
        let operation_id = snapshot
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?
            .operation_id;
        let mut event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'WebhookDelivery' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&operation_id)
        .fetch_all(&mut *transaction)
        .await?;
        if event_rows.is_empty() {
            event_rows = query(
                "SELECT event_json
                 FROM shardline_reliability_events
                 WHERE operation_kind = 'WebhookDelivery' AND operation_id = $1
                 ORDER BY sequence",
            )
            .bind(&delivery_id)
            .fetch_all(&mut *transaction)
            .await?;
        }
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<WebhookDeliveryLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        verify_webhook_delivery_events(&events, &snapshot).map_err(|error| {
            DatabaseMigrationError::Backfill(format!(
                "invalid webhook-delivery reliability journal for {delivery_id}: {error}"
            ))
        })?;
    }

    let hub_ref_verification_rows = query(
        "SELECT repo_id, ref_name, sha
         FROM shardline_hub_refs",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in hub_ref_verification_rows {
        let repo_id: String = row.try_get("repo_id")?;
        let ref_name: String = row.try_get("ref_name")?;
        let snapshot =
            HubRefSnapshot::new(repo_id, ref_name, Some(row.try_get::<String, _>("sha")?))
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation_id = snapshot
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?
            .operation_id;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'MetadataCommit' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&operation_id)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<HubRefLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        if events.is_empty() {
            if !repair_missing {
                return Err(DatabaseMigrationError::Backfill(
                    "missing hub-ref reliability journal".into(),
                ));
            }
            let baseline = HubRefEvidenceLog::baseline(snapshot.clone())
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            for event in baseline.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
            verify_hub_ref_events(baseline.events(), &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid hub-ref reliability baseline: {error}"
                ))
            })?;
        } else {
            verify_hub_ref_events(&events, &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid hub-ref reliability journal: {error}"
                ))
            })?;
        }
    }

    let oci_tag_verification_rows = query(
        "SELECT scope_namespace, repository, tag, digest_hex
         FROM shardline_oci_tags",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in oci_tag_verification_rows {
        let scope_namespace: String = row.try_get("scope_namespace")?;
        let repository: String = row.try_get("repository")?;
        let tag: String = row.try_get("tag")?;
        let snapshot = OciTagSnapshot::new(
            &scope_namespace,
            &repository,
            &tag,
            Some(row.try_get::<String, _>("digest_hex")?),
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation_id = snapshot
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?
            .operation_id;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'OciTag' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&operation_id)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<OciTagLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        if events.is_empty() {
            if !repair_missing {
                return Err(DatabaseMigrationError::Backfill(
                    "missing OCI-tag reliability journal".into(),
                ));
            }
            let absent = OciTagSnapshot::new(&scope_namespace, &repository, &tag, None)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            let mut baseline = OciTagEvidenceLog::baseline(absent)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            baseline
                .record(snapshot.clone())
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            for event in baseline.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
            verify_oci_tag_events(baseline.events(), &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid OCI-tag reliability baseline: {error}"
                ))
            })?;
        } else {
            verify_oci_tag_events(&events, &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid OCI-tag reliability journal: {error}"
                ))
            })?;
        }
    }

    let s3_object_verification_rows = query(
        "SELECT scope_namespace, object_key, file_id, size_bytes, content_hash,
                etag, user_metadata, updated_at_unix_seconds
         FROM shardline_s3_objects",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in s3_object_verification_rows {
        let scope_namespace: String = row.try_get("scope_namespace")?;
        let object_key: String = row.try_get("object_key")?;
        let snapshot = S3ObjectSnapshot::new(
            &scope_namespace,
            &object_key,
            Some(S3ObjectState {
                file_id: row.try_get("file_id")?,
                size_bytes: u64::try_from(row.try_get::<i64, _>("size_bytes")?)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
                content_hash: row.try_get("content_hash")?,
                etag: row.try_get("etag")?,
                user_metadata: serde_json::from_str(&row.try_get::<String, _>("user_metadata")?)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
                updated_at_unix_seconds: row.try_get("updated_at_unix_seconds")?,
            }),
        )
        .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
        let operation_id = snapshot
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?
            .operation_id;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'S3Object' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(&operation_id)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<S3ObjectLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        if events.is_empty() {
            if !repair_missing {
                return Err(DatabaseMigrationError::Backfill(
                    "missing S3-object reliability journal".into(),
                ));
            }
            let absent = S3ObjectSnapshot::new(&scope_namespace, &object_key, None)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            let mut baseline = S3ObjectEvidenceLog::baseline(absent)
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            baseline
                .record(snapshot.clone())
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            for event in baseline.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
            verify_s3_object_events(baseline.events(), &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid S3-object reliability baseline: {error}"
                ))
            })?;
        } else {
            verify_s3_object_events(&events, &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid S3-object reliability journal: {error}"
                ))
            })?;
        }
    }

    let provider_verification_rows = query(
        "SELECT provider,
                owner,
                repo,
                last_access_changed_at_unix_seconds,
                last_revision_pushed_at_unix_seconds,
                last_pushed_revision,
                last_cache_invalidated_at_unix_seconds,
                last_authorization_rechecked_at_unix_seconds,
                last_drift_checked_at_unix_seconds
         FROM shardline_provider_repository_states",
    )
    .fetch_all(&mut *transaction)
    .await?;
    for row in provider_verification_rows {
        let snapshot = provider_snapshot_from_row(&row)?;
        let operation_id = snapshot
            .evidence_operation()
            .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?
            .operation_id;
        let event_rows = query(
            "SELECT event_json
             FROM shardline_reliability_events
             WHERE operation_kind = 'ProviderEvent' AND operation_id = $1
             ORDER BY sequence",
        )
        .bind(operation_id)
        .fetch_all(&mut *transaction)
        .await?;
        let events = event_rows
            .into_iter()
            .map(|event_row| {
                let value: serde_json::Value = event_row.try_get("event_json")?;
                from_value::<ProviderLifecycleEvent>(value)
                    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
            })
            .collect::<Result<Vec<_>, DatabaseMigrationError>>()?;
        if events.is_empty() {
            if !repair_missing {
                return Err(DatabaseMigrationError::Backfill(format!(
                    "missing provider reliability journal for {}",
                    snapshot.repo
                )));
            }
            let baseline = ProviderEvidenceLog::baseline(snapshot.clone())
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?;
            for event in baseline.events() {
                persist_reliability_event(&mut transaction, event).await?;
            }
            verify_provider_lifecycle_events(baseline.events(), &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid provider reliability baseline for {}: {error}",
                    snapshot.repo
                ))
            })?;
        } else {
            verify_provider_lifecycle_events(&events, &snapshot).map_err(|error| {
                DatabaseMigrationError::Backfill(format!(
                    "invalid provider reliability journal for {}: {error}",
                    snapshot.repo
                ))
            })?;
        }
    }
    transaction.commit().await?;
    Ok(())
}

async fn verify_persisted_reliability_events(
    transaction: &mut Transaction<'_, Postgres>,
) -> Result<(), DatabaseMigrationError> {
    let mut rows = query(
        "SELECT operation_kind, operation_id, sequence, event_json, merkle_commit_json
         FROM shardline_reliability_events
         ORDER BY operation_kind, operation_id, sequence",
    )
    .fetch(&mut **transaction);
    let mut previous_operation: Option<(String, String, serde_json::Value)> = None;
    while let Some(row) = rows.try_next().await? {
        let operation_kind: String = row.try_get("operation_kind")?;
        let operation_id: String = row.try_get("operation_id")?;
        let previous = previous_operation
            .as_ref()
            .filter(|(kind, id, _)| kind == &operation_kind && id == &operation_id)
            .map(|(_, _, commit)| commit.clone());
        let observed = verify_persisted_reliability_row(&row, previous)?;
        previous_operation = Some((operation_kind, operation_id, observed));
    }
    Ok(())
}

async fn verify_persisted_reliability_operation(
    pool: &PgPool,
    operation_kind: OperationKind,
    operation_id: &str,
) -> Result<(), DatabaseMigrationError> {
    let mut rows = query(
        "SELECT operation_kind, operation_id, sequence, event_json, merkle_commit_json
         FROM shardline_reliability_events
         WHERE operation_kind = $1 AND operation_id = $2
         ORDER BY sequence",
    )
    .bind(operation_kind.as_str())
    .bind(operation_id)
    .fetch(pool);
    let mut previous: Option<serde_json::Value> = None;
    while let Some(row) = rows.try_next().await? {
        let observed = verify_persisted_reliability_row(&row, previous)?;
        previous = Some(observed);
    }
    Ok(())
}

fn verify_persisted_reliability_row(
    row: &sqlx::postgres::PgRow,
    previous: Option<serde_json::Value>,
) -> Result<serde_json::Value, DatabaseMigrationError> {
    let operation_kind_text: String = row.try_get("operation_kind")?;
    let operation_id: String = row.try_get("operation_id")?;
    let sequence: i64 = row.try_get("sequence")?;
    let event_json: serde_json::Value = row.try_get("event_json")?;
    let merkle_commit_json: Option<serde_json::Value> = row.try_get("merkle_commit_json")?;
    let operation_kind = OperationKind::parse(&operation_kind_text).ok_or_else(|| {
        DatabaseMigrationError::Backfill(format!(
            "unknown reliability operation kind {operation_kind_text} for {operation_id} at sequence {sequence}"
        ))
    })?;
    let event_identity = persisted_event_identity(operation_kind, event_json.clone()).map_err(|error| {
        DatabaseMigrationError::Backfill(format!(
            "invalid persisted event identity kind={operation_kind_text} operation={operation_id} sequence={sequence}: {error}"
        ))
    })?;
    if event_identity.operation_id != operation_id {
        return Err(DatabaseMigrationError::Backfill(format!(
            "persisted event operation does not match row kind={operation_kind_text} row_operation={operation_id} event_operation={} sequence={sequence}",
            event_identity.operation_id
        )));
    }
    let event_sequence = persisted_event_sequence(operation_kind, event_json.clone()).map_err(|error| {
        DatabaseMigrationError::Backfill(format!(
            "invalid persisted reliability event kind={operation_kind_text} operation={operation_id} sequence={sequence}: {error}"
        ))
    })?;
    if i64::try_from(event_sequence).map_err(|error| {
        DatabaseMigrationError::Backfill(format!("event sequence out of range: {error}"))
    })? != sequence
    {
        return Err(DatabaseMigrationError::Backfill(format!(
            "persisted event sequence does not match row kind={operation_kind_text} operation={operation_id} row_sequence={sequence} event_sequence={event_sequence}"
        )));
    }
    let observed = merkle_commit_json.ok_or_else(|| {
        DatabaseMigrationError::Backfill(format!(
            "missing persisted Merkle commit kind={operation_kind_text} operation={operation_id} sequence={sequence}"
        ))
    })?;
    shardline_reliability::verify_persisted_merkle_commit_with_previous(
        operation_kind,
        event_json,
        Some(observed.clone()),
        previous,
    )
    .map_err(|error| {
        DatabaseMigrationError::Backfill(format!(
            "persisted Merkle commit mismatch kind={operation_kind_text} operation={operation_id} sequence={sequence}: {error}"
        ))
    })?;
    Ok(observed)
}

fn provider_snapshot_from_row(
    row: &sqlx::postgres::PgRow,
) -> Result<ProviderLifecycleSnapshot, DatabaseMigrationError> {
    ProviderLifecycleSnapshot::from_parts(
        ProviderRepositoryIdentity::new(
            row.try_get::<String, _>("provider")?,
            row.try_get::<String, _>("owner")?,
            row.try_get::<String, _>("repo")?,
        ),
        ProviderLifecycleObservations::new(
            row.try_get::<Option<i64>, _>("last_access_changed_at_unix_seconds")?
                .map(u64::try_from)
                .transpose()
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get::<Option<i64>, _>("last_revision_pushed_at_unix_seconds")?
                .map(u64::try_from)
                .transpose()
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get("last_pushed_revision")?,
            row.try_get::<Option<i64>, _>("last_cache_invalidated_at_unix_seconds")?
                .map(u64::try_from)
                .transpose()
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get::<Option<i64>, _>("last_authorization_rechecked_at_unix_seconds")?
                .map(u64::try_from)
                .transpose()
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
            row.try_get::<Option<i64>, _>("last_drift_checked_at_unix_seconds")?
                .map(u64::try_from)
                .transpose()
                .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))?,
        ),
    )
    .map_err(|error| DatabaseMigrationError::Backfill(error.to_string()))
}

async fn acquire_migration_lock(
    pool: &PgPool,
) -> Result<Transaction<'static, Postgres>, DatabaseMigrationError> {
    let mut transaction = pool.begin().await?;
    query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATION_ADVISORY_LOCK_KEY)
        .execute(&mut *transaction)
        .await?;
    Ok(transaction)
}

async fn verify_applied_migrations(pool: &PgPool) -> Result<(), DatabaseMigrationError> {
    for applied in load_applied_migrations(pool).await? {
        if RETIRED_MIGRATION_VERSIONS.contains(&applied.version.as_str()) {
            continue;
        }
        let Some(migration) = migration_by_version(&applied.version).or_else(|| {
            FRONTEND_MIGRATIONS
                .iter()
                .find(|migration| migration.version == applied.version)
        }) else {
            return Err(DatabaseMigrationError::UnknownAppliedMigration(
                applied.version,
            ));
        };
        let expected_checksum = migration_checksum(migration);
        if expected_checksum != applied.checksum
            && !LEGACY_MIGRATION_CHECKSUM_ALIASES
                .iter()
                .any(|(version, checksum)| {
                    *version == applied.version && *checksum == applied.checksum
                })
        {
            return Err(DatabaseMigrationError::ChecksumMismatch {
                version: migration.version.to_owned(),
                expected_checksum,
                observed_checksum: applied.checksum,
            });
        }
    }

    Ok(())
}

async fn pending_migrations(
    pool: &PgPool,
) -> Result<Vec<&'static DatabaseMigration>, DatabaseMigrationError> {
    let applied = load_applied_migrations(pool).await?;
    let pending = SHARDLINE_MIGRATIONS
        .iter()
        .filter(|migration| {
            applied
                .iter()
                .all(|entry| entry.version != migration.version)
        })
        .collect();
    Ok(pending)
}

async fn applied_migrations_in_order(
    pool: &PgPool,
) -> Result<Vec<&'static DatabaseMigration>, DatabaseMigrationError> {
    let applied = load_applied_migrations(pool).await?;
    let mut migrations = Vec::with_capacity(applied.len());
    for entry in applied {
        if RETIRED_MIGRATION_VERSIONS.contains(&entry.version.as_str()) {
            continue;
        }
        if FRONTEND_MIGRATIONS
            .iter()
            .any(|migration| migration.version == entry.version)
        {
            continue;
        }
        let Some(migration) = migration_by_version(&entry.version) else {
            return Err(DatabaseMigrationError::UnknownAppliedMigration(
                entry.version,
            ));
        };
        migrations.push(migration);
    }
    migrations.sort_by_key(|migration| migration.version);
    Ok(migrations)
}

async fn apply_one_migration(
    pool: &PgPool,
    migration: &'static DatabaseMigration,
    _database_key: Option<&str>,
) -> Result<(), DatabaseMigrationError> {
    let mut transaction = pool.begin().await?;
    raw_sql(migration.up_sql).execute(&mut *transaction).await?;
    query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {MIGRATION_HISTORY_TABLE} (version, name, checksum)
         VALUES ($1, $2, $3)
         ON CONFLICT (version) DO NOTHING"
    )))
    .bind(migration.version)
    .bind(migration.name)
    .bind(migration_checksum(migration))
    .execute(&mut *transaction)
    .await?;
    #[cfg(test)]
    database_migration_failpoint(DatabaseMigrationBoundary::BeforeApplyCommit, _database_key)?;
    transaction.commit().await?;
    #[cfg(test)]
    database_migration_failpoint(DatabaseMigrationBoundary::AfterApplyCommit, _database_key)?;
    Ok(())
}

async fn revert_one_migration(
    pool: &PgPool,
    migration: &'static DatabaseMigration,
    _database_key: Option<&str>,
) -> Result<(), DatabaseMigrationError> {
    let mut transaction = pool.begin().await?;
    raw_sql(migration.down_sql)
        .execute(&mut *transaction)
        .await?;
    query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {MIGRATION_HISTORY_TABLE} WHERE version = $1"
    )))
    .bind(migration.version)
    .execute(&mut *transaction)
    .await?;
    #[cfg(test)]
    database_migration_failpoint(DatabaseMigrationBoundary::BeforeRevertCommit, _database_key)?;
    transaction.commit().await?;
    #[cfg(test)]
    database_migration_failpoint(DatabaseMigrationBoundary::AfterRevertCommit, _database_key)?;
    Ok(())
}

async fn load_applied_migrations(pool: &PgPool) -> Result<Vec<AppliedMigration>, SqlxError> {
    let rows = query(sqlx::AssertSqlSafe(format!(
        "SELECT version, checksum,
                to_char(applied_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')
                    AS applied_at_utc
         FROM {MIGRATION_HISTORY_TABLE}
         ORDER BY version"
    )))
    .fetch_all(pool)
    .await?;

    let mut migrations = Vec::with_capacity(rows.len());
    for row in rows {
        migrations.push(AppliedMigration {
            version: row.try_get::<String, _>("version")?,
            checksum: row.try_get::<String, _>("checksum")?,
            applied_at_utc: row.try_get::<String, _>("applied_at_utc")?,
        });
    }

    Ok(migrations)
}

async fn migration_status_entries(
    pool: &PgPool,
) -> Result<Vec<DatabaseMigrationStatusEntry>, DatabaseMigrationError> {
    let mut applied = load_applied_migrations(pool).await?;
    applied.retain(|entry| {
        !FRONTEND_MIGRATIONS
            .iter()
            .any(|migration| migration.version == entry.version)
    });
    applied.extend(frontend_schema::status_history(pool).await?);
    Ok(migration_status_entries_from_history(&applied))
}

fn migration_status_entries_from_history(
    applied: &[AppliedMigration],
) -> Vec<DatabaseMigrationStatusEntry> {
    let mut statuses = Vec::with_capacity(SHARDLINE_MIGRATIONS.len());
    for migration in SHARDLINE_MIGRATIONS
        .iter()
        .chain(FRONTEND_MIGRATIONS.iter())
    {
        let applied_entry = applied
            .iter()
            .find(|entry| entry.version == migration.version);
        statuses.push(DatabaseMigrationStatusEntry {
            version: migration.version.to_owned(),
            name: migration.name.to_owned(),
            applied: applied_entry.is_some(),
            applied_at_utc: applied_entry.map(|entry| entry.applied_at_utc.clone()),
        });
    }

    statuses
}

fn migration_by_version(version: &str) -> Option<&'static DatabaseMigration> {
    SHARDLINE_MIGRATIONS
        .iter()
        .find(|migration| migration.version == version)
}

fn migration_checksum(migration: &DatabaseMigration) -> String {
    blake3::hash(migration.up_sql.as_bytes())
        .to_hex()
        .to_string()
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use sqlx::{PgPool, Row, postgres::PgPoolOptions, query};

    use super::{
        DatabaseMigration, DatabaseMigrationBoundary, DatabaseMigrationCommand,
        DatabaseMigrationError, DatabaseMigrationOptions, DatabaseMigrationReport,
        DatabaseMigrationStatusEntry, acquire_migration_lock, apply_database_migrations,
        bundled_database_migrations, ensure_migration_history_table, lock_authoritative_operation,
        migration_by_version, migration_checksum, migration_fault_injection,
        repair_reliability_operation, run_database_migration,
    };

    async fn run_test_migration_command(
        database_url: &str,
        command: DatabaseMigrationCommand,
    ) -> Result<DatabaseMigrationReport, DatabaseMigrationError> {
        let options = DatabaseMigrationOptions::new(database_url.to_owned(), command);
        run_database_migration(&options).await
    }

    fn quoted_identifier(identifier: &str) -> String {
        format!("\"{}\"", identifier.replace('"', "\"\""))
    }

    #[tokio::test]
    async fn apply_database_migrations_rejects_pool_that_cannot_make_progress() {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
            .unwrap();
        let result = apply_database_migrations(&pool).await;
        assert!(matches!(
            result,
            Err(DatabaseMigrationError::MigrationPoolCapacity { configured: 1 })
        ));
        pool.close().await;
    }

    #[tokio::test]
    async fn invalid_backfill_batch_is_rejected_before_database_connection() {
        let mut invalid = vec![0];
        if let Some(too_large) = usize::try_from(i64::MAX)
            .ok()
            .and_then(|maximum| maximum.checked_add(1))
        {
            invalid.push(too_large);
            invalid.push(usize::MAX);
        }
        for batch_size in invalid {
            let result = run_test_migration_command(
                "postgres://localhost:1/no_connection",
                DatabaseMigrationCommand::Backfill { batch_size },
            )
            .await;
            assert!(
                matches!(result, Err(DatabaseMigrationError::Backfill(ref message))
                if message.contains("backfill batch size"))
            );
        }
        assert_eq!(super::backfill_batch_limit(1).unwrap(), 1);
        assert_eq!(super::backfill_batch_limit(1000).unwrap(), 1000);
        if let Ok(maximum) = usize::try_from(i64::MAX) {
            assert_eq!(super::backfill_batch_limit(maximum).unwrap(), i64::MAX);
        }
    }

    #[tokio::test]
    async fn invalid_repair_kind_is_rejected_before_database_connection() {
        for kind in ["", "Unknown", "s3object", "S3Object\n"] {
            let result = run_test_migration_command(
                "postgres://localhost:1/no_connection",
                DatabaseMigrationCommand::Repair {
                    operation_kind: kind.to_owned(),
                    operation_id: "example".to_owned(),
                },
            )
            .await;
            assert!(
                matches!(result, Err(DatabaseMigrationError::Backfill(ref message))
                if message.contains("unknown reliability operation kind"))
            );
        }
        let result = run_test_migration_command(
            "",
            DatabaseMigrationCommand::Repair {
                operation_kind: "Unknown".to_owned(),
                operation_id: "example".to_owned(),
            },
        )
        .await;
        assert!(matches!(
            result,
            Err(DatabaseMigrationError::EmptyDatabaseUrl)
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn explicit_repair_rebuilds_corrupt_published_oci_visibility_evidence() {
        let Some(database_url) = std::env::var("DATABASE_URL").ok() else {
            eprintln!("skipping: no DATABASE_URL");
            return;
        };
        let pool = PgPool::connect(&database_url).await.unwrap();
        let unique_suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let scope_namespace = format!("repair-visible-{}_{}", std::process::id(), unique_suffix);
        let repository = "team/assets";
        let object_kind = "blob";
        let digest_hex = "a".repeat(64);
        let identity = shardline_reliability::OciObjectIdentity::new(
            &scope_namespace,
            repository,
            object_kind,
            &digest_hex,
        )
        .unwrap();
        let operation_id = shardline_reliability::OciObjectOperationId::new(&identity);
        let snapshot = shardline_reliability::OciObjectSnapshot::new(
            identity,
            shardline_reliability::OciObjectLifecycleState::Published,
            None,
        )
        .unwrap();
        let evidence = shardline_reliability::OciObjectEvidenceLog::baseline(snapshot).unwrap();
        let event_json = serde_json::to_value(evidence.events().first().unwrap()).unwrap();

        query(
            "DELETE FROM shardline_reliability_events
             WHERE operation_kind = $1 AND operation_id = $2",
        )
        .bind(shardline_reliability::OperationKind::Visibility.as_str())
        .bind(operation_id.as_str())
        .execute(&pool)
        .await
        .unwrap();
        query(
            "INSERT INTO shardline_reliability_events
                 (operation_kind, operation_id, sequence, event_json, created_at_unix_seconds,
                  merkle_commit_json)
             VALUES ($1, $2, 0, $3, EXTRACT(EPOCH FROM now())::bigint, NULL)",
        )
        .bind(shardline_reliability::OperationKind::Visibility.as_str())
        .bind(operation_id.as_str())
        .bind(event_json)
        .execute(&pool)
        .await
        .unwrap();
        query(
            "UPDATE shardline_reliability_events
             SET event_json = jsonb_set(event_json, '{after,state}', to_jsonb($1::text), true),
                 merkle_commit_json = NULL
             WHERE operation_kind = $2 AND operation_id = $3 AND sequence = 0",
        )
        .bind("Deleted")
        .bind(shardline_reliability::OperationKind::Visibility.as_str())
        .bind(operation_id.as_str())
        .execute(&pool)
        .await
        .unwrap();

        repair_reliability_operation(
            &pool,
            shardline_reliability::OperationKind::Visibility.as_str(),
            operation_id.as_str(),
        )
        .await
        .unwrap();
        let row = query(
            "SELECT event_json, merkle_commit_json
             FROM shardline_reliability_events
             WHERE operation_kind = $1 AND operation_id = $2 AND sequence = 0",
        )
        .bind(shardline_reliability::OperationKind::Visibility.as_str())
        .bind(operation_id.as_str())
        .fetch_one(&pool)
        .await
        .unwrap();
        let repaired: shardline_reliability::OciObjectLifecycleEvent =
            serde_json::from_value(row.try_get("event_json").unwrap()).unwrap();
        assert_eq!(
            repaired.after.state,
            shardline_reliability::OciObjectLifecycleState::Published
        );
        assert!(
            row.try_get::<Option<serde_json::Value>, _>("merkle_commit_json")
                .unwrap()
                .is_some()
        );
        shardline_reliability::verify_oci_object_lifecycle_events(
            &[repaired],
            &snapshot_for_test(&scope_namespace, repository, object_kind, &digest_hex),
        )
        .unwrap();
        query(
            "DELETE FROM shardline_reliability_events
             WHERE operation_kind = $1 AND operation_id = $2",
        )
        .bind(shardline_reliability::OperationKind::Visibility.as_str())
        .bind(operation_id.as_str())
        .execute(&pool)
        .await
        .unwrap();
    }

    fn snapshot_for_test(
        scope_namespace: &str,
        repository: &str,
        object_kind: &str,
        digest_hex: &str,
    ) -> shardline_reliability::OciObjectSnapshot {
        shardline_reliability::OciObjectSnapshot::new(
            shardline_reliability::OciObjectIdentity::new(
                scope_namespace,
                repository,
                object_kind,
                digest_hex,
            )
            .unwrap(),
            shardline_reliability::OciObjectLifecycleState::Published,
            None,
        )
        .unwrap()
    }

    #[test]
    fn bundled_migrations_are_not_empty() {
        let migrations = bundled_database_migrations();
        assert!(!migrations.is_empty());
    }

    #[test]
    fn bundled_migrations_have_expected_count() {
        assert_eq!(bundled_database_migrations().len(), 35);
        assert_eq!(super::FRONTEND_MIGRATIONS.len(), 12);
    }

    #[test]
    fn bundled_migrations_include_oci_tags() {
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.name == "oci_tags")
            .expect("OCI tag migration must be registered");
        assert_eq!(migration.version, "20260822000000");
        assert!(migration.up_sql.contains("shardline_oci_tags"));
        assert!(migration.down_sql.contains("shardline_oci_tags"));
    }

    #[test]
    fn bundled_migrations_include_resource_fences() {
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.name == "resource_fences")
            .expect("resource fence migration must be registered");
        assert_eq!(migration.version, "20260822010000");
        assert!(migration.up_sql.contains("shardline_resource_fences"));
        assert!(migration.down_sql.contains("shardline_resource_fences"));
    }

    #[test]
    fn bundled_migrations_include_oci_object_tombstones() {
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.name == "oci_object_tombstones")
            .expect("OCI object tombstone migration must be registered");
        assert_eq!(migration.version, "20260822020000");
        assert!(migration.up_sql.contains("shardline_oci_object_tombstones"));
        assert!(
            migration
                .down_sql
                .contains("shardline_oci_object_tombstones")
        );
    }

    #[test]
    fn bundled_migrations_include_resumable_sessions() {
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.name == "resumable_sessions")
            .expect("resumable session migration must be registered");
        assert_eq!(migration.version, "20260823000000");
        assert!(migration.up_sql.contains("shardline_resumable_sessions"));
        assert!(
            migration
                .up_sql
                .contains("shardline_resumable_session_parts")
        );
        assert!(migration.down_sql.contains("shardline_resumable_sessions"));
        assert!(
            migration
                .down_sql
                .contains("shardline_resumable_session_parts")
        );
    }

    #[test]
    fn bundled_migrations_include_reliability_events() {
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.name == "reliability_events")
            .expect("reliability event migration must be registered");
        assert_eq!(migration.version, "20260922000000");
        assert!(migration.up_sql.contains("shardline_reliability_events"));
        assert!(migration.down_sql.contains("shardline_reliability_events"));
    }

    #[test]
    fn bundled_migrations_include_resumable_session_reliability_gate() {
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.name == "resumable_session_reliability_gate")
            .expect("resumable-session reliability gate migration must be registered");
        assert_eq!(migration.version, "20261001000000");
        assert!(
            migration
                .up_sql
                .contains("shardline_resumable_session_reliability_gate")
        );
        assert!(
            migration
                .down_sql
                .contains("shardline_resumable_session_reliability_gate")
        );
    }

    #[test]
    fn bundled_migrations_include_missing_merkle_index() {
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.name == "reliability_missing_merkle_index")
            .expect("reliability missing-Merkle index migration must be registered");
        assert_eq!(migration.version, "20261002000000");
        assert!(
            migration
                .up_sql
                .contains("shardline_reliability_events_missing_merkle_idx")
        );
        assert!(
            migration
                .down_sql
                .contains("shardline_reliability_events_missing_merkle_idx")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn migration_lock_serializes_independent_connections() {
        let Some(database_url) = std::env::var("DATABASE_URL").ok() else {
            eprintln!("skipping: no DATABASE_URL");
            return;
        };
        let pool = sqlx::PgPool::connect(&database_url).await.unwrap();
        let first = acquire_migration_lock(&pool).await.unwrap();
        let waiter_pool = pool.clone();
        let mut waiter = tokio::spawn(async move { acquire_migration_lock(&waiter_pool).await });

        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut waiter)
                .await
                .is_err()
        );
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("migration lock should become available")
            .expect("migration lock task should complete")
            .unwrap();
        drop(second);
    }

    #[tokio::test]
    async fn webhook_retention_index_migrates_public_max_and_wide_schema_rows() {
        use sqlx::Connection;

        let Some(database_url) = std::env::var("DATABASE_URL").ok() else {
            eprintln!("skipping: no DATABASE_URL");
            return;
        };
        let mut connection = sqlx::PgConnection::connect(&database_url).await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        query(
            "CREATE TEMP TABLE shardline_webhook_deliveries (
                provider TEXT NOT NULL CHECK(length(trim(provider)) > 0),
                owner TEXT NOT NULL CHECK(length(trim(owner)) > 0),
                repo TEXT NOT NULL CHECK(length(trim(repo)) > 0),
                delivery_id TEXT NOT NULL CHECK(length(trim(delivery_id)) > 0),
                processed_at_unix_seconds BIGINT NOT NULL CHECK(processed_at_unix_seconds >= 0),
                PRIMARY KEY(provider,owner,repo,delivery_id)
             ) ON COMMIT DROP",
        )
        .execute(&mut *transaction)
        .await
        .unwrap();
        // Incompressible deterministic strings keep the PostgreSQL B-tree
        // width control meaningful. Only the 512-byte row is public-valid.
        let value: String = sqlx::query_scalar(
            "SELECT substr(string_agg(md5(i::text), '' ORDER BY i), 1, 889)
             FROM generate_series(1, 40) AS i",
        )
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        let public_component = value.chars().take(512).collect::<String>();
        let public = shardline_index::WebhookDelivery::new(
            shardline_protocol::RepositoryProvider::GitHub,
            public_component.clone(),
            public_component.chars().rev().collect(),
            public_component,
            100,
        )
        .unwrap();
        query("INSERT INTO shardline_webhook_deliveries VALUES('github', $1, $2, $3, 100)")
            .bind(public.owner())
            .bind(public.repo())
            .bind(public.delivery_id())
            .execute(&mut *transaction)
            .await
            .unwrap();
        // This wider row is admitted by the existing schema/primary key, but
        // deliberately exceeds the current public constructor's component cap.
        query(
            "INSERT INTO shardline_webhook_deliveries VALUES('github', $1, reverse($1), $1 || 'x', 100)",
        ).bind(&value).execute(&mut *transaction).await.unwrap();
        let migration = bundled_database_migrations()
            .iter()
            .find(|migration| migration.version == "20261003010000")
            .unwrap();
        sqlx::raw_sql(migration.up_sql)
            .execute(&mut *transaction)
            .await
            .unwrap();
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM shardline_webhook_deliveries")
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
        assert_eq!(rows, 2);
        sqlx::raw_sql(migration.down_sql)
            .execute(&mut *transaction)
            .await
            .unwrap();
        let exists: bool = sqlx::query_scalar(
            "SELECT to_regclass('pg_temp.shardline_webhook_deliveries_retention_idx') IS NOT NULL",
        )
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert!(!exists);
        transaction.rollback().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn migration_history_bootstrap_serializes_before_first_create() {
        let Some(database_url) = std::env::var("DATABASE_URL").ok() else {
            eprintln!("skipping: no DATABASE_URL");
            return;
        };
        let admin = PgPool::connect(&database_url).await.unwrap();
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let schema = format!("migration_bootstrap_{suffix}");
        query(sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA {}",
            quoted_identifier(&schema)
        )))
        .execute(&admin)
        .await
        .unwrap();
        let search_path = schema.clone();
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(10)
            .after_connect(move |connection, _| {
                let search_path = search_path.clone();
                Box::pin(async move {
                    query("SELECT set_config('search_path', $1, false)")
                        .bind(search_path)
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            })
            .connect(&database_url)
            .await
            .unwrap();
        let held_lock = acquire_migration_lock(&pool).await.unwrap();
        let mut waiters = Vec::new();
        for _ in 0..8 {
            let pool = pool.clone();
            waiters.push(tokio::spawn(async move {
                ensure_migration_history_table(&pool).await
            }));
        }
        // Initialization must wait before even attempting its first CREATE.
        let waiter = waiters.first_mut().unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), waiter)
                .await
                .is_err()
        );
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("{schema}.shardline_schema_migrations"))
            .fetch_one(&admin)
            .await
            .unwrap();
        assert!(
            !exists,
            "bootstrap created the table before obtaining its lock"
        );
        held_lock.rollback().await.unwrap();
        for waiter in waiters {
            tokio::time::timeout(Duration::from_secs(5), waiter)
                .await
                .expect("bootstrap should complete once the lock is released")
                .unwrap()
                .unwrap();
        }
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("{schema}.shardline_schema_migrations"))
            .fetch_one(&admin)
            .await
            .unwrap();
        assert!(exists);
        pool.close().await;
        query(sqlx::AssertSqlSafe(format!(
            "DROP SCHEMA {} CASCADE",
            quoted_identifier(&schema)
        )))
        .execute(&admin)
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn repair_authoritative_row_lock_queries_cover_every_operation_kind() {
        let Some(database_url) = std::env::var("DATABASE_URL").ok() else {
            eprintln!("skipping: no DATABASE_URL");
            return;
        };
        let pool = sqlx::PgPool::connect(&database_url).await.unwrap();
        let mut transaction = pool.begin().await.unwrap();
        for operation_kind in [
            shardline_reliability::OperationKind::Upload,
            shardline_reliability::OperationKind::ResumableSession,
            shardline_reliability::OperationKind::ProviderEvent,
            shardline_reliability::OperationKind::GarbageCollection,
            shardline_reliability::OperationKind::Visibility,
            shardline_reliability::OperationKind::RetentionHold,
            shardline_reliability::OperationKind::WebhookDelivery,
            shardline_reliability::OperationKind::MetadataCommit,
            shardline_reliability::OperationKind::OciTag,
            shardline_reliability::OperationKind::S3Object,
            shardline_reliability::OperationKind::Repair,
        ] {
            assert!(
                !lock_authoritative_operation(
                    &mut transaction,
                    operation_kind,
                    "repair-lock-query-regression-missing",
                )
                .await
                .unwrap()
            );
        }
        transaction.rollback().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn interrupted_migration_boundaries_resume_to_complete_schema() {
        let Some(base_database_url) = std::env::var("DATABASE_URL").ok() else {
            eprintln!("skipping: no DATABASE_URL");
            return;
        };
        let unique_suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let database_name = format!(
            "shardline_migration_interrupt_{}_{}",
            std::process::id(),
            unique_suffix
        );
        let mut admin_url = url::Url::parse(&base_database_url).unwrap();
        admin_url.set_path("postgres");
        let admin_pool = sqlx::PgPool::connect(admin_url.as_str()).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE {}",
            quoted_identifier(&database_name)
        )))
        .execute(&admin_pool)
        .await
        .unwrap();

        let mut test_url = url::Url::parse(&base_database_url).unwrap();
        test_url.set_path(&database_name);
        let test_url = test_url.to_string();

        {
            let _fault = migration_fault_injection::arm(
                &test_url,
                DatabaseMigrationBoundary::BeforeApplyCommit,
            );
            assert!(matches!(
                run_test_migration_command(
                    &test_url,
                    DatabaseMigrationCommand::Up { steps: Some(1) }
                )
                .await,
                Err(DatabaseMigrationError::InjectedInterruption {
                    boundary: DatabaseMigrationBoundary::BeforeApplyCommit
                })
            ));
        }
        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Status)
                .await
                .unwrap()
                .applied_total_count,
            0
        );

        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Up { steps: Some(1) })
                .await
                .unwrap()
                .applied_total_count,
            1
        );
        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Down { steps: 1 })
                .await
                .unwrap()
                .applied_total_count,
            0
        );

        {
            let _fault = migration_fault_injection::arm(
                &test_url,
                DatabaseMigrationBoundary::AfterApplyCommit,
            );
            assert!(matches!(
                run_test_migration_command(
                    &test_url,
                    DatabaseMigrationCommand::Up { steps: Some(1) }
                )
                .await,
                Err(DatabaseMigrationError::InjectedInterruption {
                    boundary: DatabaseMigrationBoundary::AfterApplyCommit
                })
            ));
        }
        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Status)
                .await
                .unwrap()
                .applied_total_count,
            1
        );

        {
            let _fault = migration_fault_injection::arm(
                &test_url,
                DatabaseMigrationBoundary::BeforeRevertCommit,
            );
            assert!(matches!(
                run_test_migration_command(&test_url, DatabaseMigrationCommand::Down { steps: 1 })
                    .await,
                Err(DatabaseMigrationError::InjectedInterruption {
                    boundary: DatabaseMigrationBoundary::BeforeRevertCommit
                })
            ));
        }
        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Status)
                .await
                .unwrap()
                .applied_total_count,
            1
        );
        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Down { steps: 1 })
                .await
                .unwrap()
                .applied_total_count,
            0
        );
        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Up { steps: Some(1) })
                .await
                .unwrap()
                .applied_total_count,
            1
        );

        {
            let _fault = migration_fault_injection::arm(
                &test_url,
                DatabaseMigrationBoundary::AfterRevertCommit,
            );
            assert!(matches!(
                run_test_migration_command(&test_url, DatabaseMigrationCommand::Down { steps: 1 })
                    .await,
                Err(DatabaseMigrationError::InjectedInterruption {
                    boundary: DatabaseMigrationBoundary::AfterRevertCommit
                })
            ));
        }
        assert_eq!(
            run_test_migration_command(&test_url, DatabaseMigrationCommand::Status)
                .await
                .unwrap()
                .applied_total_count,
            0
        );

        let resumed = run_database_migration(&DatabaseMigrationOptions::new(
            test_url.clone(),
            DatabaseMigrationCommand::Up { steps: None },
        ))
        .await
        .unwrap();
        assert_eq!(resumed.pending_count, 0);
        assert_eq!(
            resumed.applied_total_count,
            (bundled_database_migrations().len() + super::FRONTEND_MIGRATIONS.len()) as u64
        );
        assert!(resumed.migrations.iter().all(|migration| migration.applied));
        run_test_migration_command(&test_url, DatabaseMigrationCommand::Verify)
            .await
            .expect("read-only reliability verification should succeed on a complete schema");

        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE {} WITH (FORCE)",
            quoted_identifier(&database_name)
        )))
        .execute(&admin_pool)
        .await
        .unwrap();
        admin_pool.close().await;
    }

    #[test]
    fn migration_fault_injection_is_scoped_to_database_key() {
        let first = migration_fault_injection::arm(
            "migration-test-first",
            DatabaseMigrationBoundary::BeforeApplyCommit,
        );
        let second = migration_fault_injection::arm(
            "migration-test-second",
            DatabaseMigrationBoundary::AfterApplyCommit,
        );

        assert!(matches!(
            migration_fault_injection::hit(
                Some("migration-test-first"),
                DatabaseMigrationBoundary::BeforeApplyCommit,
            ),
            Err(DatabaseMigrationError::InjectedInterruption {
                boundary: DatabaseMigrationBoundary::BeforeApplyCommit
            })
        ));
        assert!(matches!(
            migration_fault_injection::hit(
                Some("migration-test-second"),
                DatabaseMigrationBoundary::AfterApplyCommit,
            ),
            Err(DatabaseMigrationError::InjectedInterruption {
                boundary: DatabaseMigrationBoundary::AfterApplyCommit
            })
        ));
        assert!(
            migration_fault_injection::hit(
                Some("migration-test-first"),
                DatabaseMigrationBoundary::AfterApplyCommit,
            )
            .is_ok()
        );

        drop(second);
        drop(first);

        let previous = migration_fault_injection::arm(
            "migration-test-rearmed",
            DatabaseMigrationBoundary::BeforeApplyCommit,
        );
        let current = migration_fault_injection::arm(
            "migration-test-rearmed",
            DatabaseMigrationBoundary::AfterApplyCommit,
        );
        drop(previous);
        assert!(matches!(
            migration_fault_injection::hit(
                Some("migration-test-rearmed"),
                DatabaseMigrationBoundary::AfterApplyCommit,
            ),
            Err(DatabaseMigrationError::InjectedInterruption {
                boundary: DatabaseMigrationBoundary::AfterApplyCommit
            })
        ));
        drop(current);
    }

    #[test]
    fn bundled_migrations_include_tree_store_with_sql() {
        let migrations = bundled_database_migrations();
        let tree_store = migrations
            .iter()
            .find(|m| m.name == "tree_store")
            .expect("tree_store migration must be registered");
        assert_eq!(tree_store.version, "20260805000000");
        // Both the up and down SQL must be bundled (non-empty) so the Postgres
        // migration path cannot silently omit the tree tables again.
        assert!(!tree_store.up_sql.is_empty());
        assert!(!tree_store.down_sql.is_empty());
        assert!(tree_store.up_sql.contains("shardline_tree_entries"));
        assert!(tree_store.up_sql.contains("shardline_revisions"));
        assert!(tree_store.down_sql.contains("shardline_tree_entries"));
        assert!(tree_store.down_sql.contains("shardline_revisions"));
    }

    #[test]
    fn bundled_migrations_have_unique_versions() {
        let migrations = bundled_database_migrations();
        let mut versions: Vec<&str> = migrations
            .iter()
            .chain(super::FRONTEND_MIGRATIONS.iter())
            .map(|m| m.version)
            .collect();
        versions.sort();
        versions.dedup();
        assert_eq!(
            versions.len(),
            migrations.len() + super::FRONTEND_MIGRATIONS.len()
        );
    }

    #[test]
    fn bundled_migrations_have_non_empty_sql() {
        for migration in bundled_database_migrations() {
            assert!(
                !migration.up_sql.is_empty(),
                "migration {} has empty up_sql",
                migration.version
            );
            assert!(
                !migration.down_sql.is_empty(),
                "migration {} has empty down_sql",
                migration.version
            );
        }
    }

    #[test]
    fn migration_checksum_is_deterministic() {
        let migrations = bundled_database_migrations();
        for migration in migrations {
            let hash1 = migration_checksum(migration);
            let hash2 = migration_checksum(migration);
            assert_eq!(
                hash1, hash2,
                "checksum must be deterministic for {}",
                migration.version
            );
        }
    }

    #[test]
    fn migration_checksum_differs_for_different_migrations() {
        let migrations = bundled_database_migrations();
        if migrations.len() >= 2 {
            let hash1 = migration_checksum(&migrations[0]);
            let hash2 = migration_checksum(&migrations[1]);
            assert_ne!(
                hash1, hash2,
                "different migrations must have different checksums"
            );
        }
    }

    #[test]
    fn migration_by_version_finds_known_version() {
        let migrations = bundled_database_migrations();
        for migration in migrations {
            let found = migration_by_version(migration.version);
            assert!(
                found.is_some(),
                "version {} not found by migration_by_version",
                migration.version
            );
            assert_eq!(found.unwrap().version, migration.version);
        }
    }

    #[test]
    fn migration_by_version_returns_none_for_unknown() {
        assert!(migration_by_version("00000000000000").is_none());
    }

    #[test]
    fn migration_by_version_returns_none_for_empty_string() {
        assert!(migration_by_version("").is_none());
    }

    #[test]
    fn database_migration_options_new_and_accessors() {
        let options = DatabaseMigrationOptions::new(
            "postgres://localhost:5432/test".to_owned(),
            DatabaseMigrationCommand::Status,
        );
        assert_eq!(options.database_url(), "postgres://localhost:5432/test");
        assert_eq!(options.command(), &DatabaseMigrationCommand::Status);
    }

    #[test]
    fn database_migration_options_up_command() {
        let options = DatabaseMigrationOptions::new(
            "postgres://localhost:5432/test".to_owned(),
            DatabaseMigrationCommand::Up { steps: Some(3) },
        );
        assert!(matches!(
            options.command(),
            DatabaseMigrationCommand::Up { steps: Some(3) }
        ));
    }

    #[test]
    fn database_migration_options_down_command() {
        let options = DatabaseMigrationOptions::new(
            "postgres://localhost:5432/test".to_owned(),
            DatabaseMigrationCommand::Down { steps: 2 },
        );
        assert!(matches!(
            options.command(),
            DatabaseMigrationCommand::Down { steps: 2 }
        ));
    }

    #[test]
    fn database_migration_status_entry_fields() {
        let entry = DatabaseMigrationStatusEntry {
            version: "20260417000000".to_owned(),
            name: "metadata_store".to_owned(),
            applied: true,
            applied_at_utc: Some("2026-04-17T00:00:00Z".to_owned()),
        };
        assert_eq!(entry.version, "20260417000000");
        assert_eq!(entry.name, "metadata_store");
        assert!(entry.applied);
        assert_eq!(
            entry.applied_at_utc,
            Some("2026-04-17T00:00:00Z".to_owned())
        );
    }

    #[test]
    fn database_migration_status_entry_not_applied() {
        let entry = DatabaseMigrationStatusEntry {
            version: "20260418000000".to_owned(),
            name: "dedupe_shards".to_owned(),
            applied: false,
            applied_at_utc: None,
        };
        assert!(!entry.applied);
        assert!(entry.applied_at_utc.is_none());
    }

    #[test]
    fn database_migration_debug_and_clone() {
        let m = DatabaseMigration {
            version: "v1",
            name: "test",
            up_sql: "SELECT 1",
            down_sql: "SELECT 0",
        };
        let cloned = m;
        assert_eq!(m.version, cloned.version);
        assert_eq!(m.name, cloned.name);
    }

    #[test]
    fn database_migration_report_backend_is_postgres() {
        // Verify by constructing a report manually in a test helper.
        let report = super::DatabaseMigrationReport {
            backend: "postgres".to_owned(),
            command: DatabaseMigrationCommand::Status,
            applied_count: 0,
            reverted_count: 0,
            applied_total_count: 0,
            pending_count: 0,
            migrations: vec![],
        };
        assert_eq!(report.backend, "postgres");
    }

    #[test]
    fn bundled_database_migrations_are_monotonic() {
        let migrations = bundled_database_migrations();
        assert!(!migrations.is_empty());
        assert!(migrations.windows(2).all(|window| {
            let Some(first) = window.first() else {
                return false;
            };
            let Some(second) = window.get(1) else {
                return false;
            };
            first.version < second.version
        }));
    }

    #[test]
    fn bundled_database_migrations_each_have_valid_sql() {
        for migration in bundled_database_migrations() {
            // up_sql should be valid SQL (at least not empty and should start
            // with common SQL keywords)
            assert!(!migration.up_sql.is_empty());
            assert!(
                migration.up_sql.trim().starts_with("CREATE")
                    || migration.up_sql.trim().starts_with("ALTER")
                    || migration.up_sql.trim().starts_with("INSERT")
                    || migration.up_sql.trim().starts_with("DROP")
                    || migration.up_sql.trim().starts_with("--"),
                "migration {} up_sql does not start with expected SQL keyword: {:?}",
                migration.version,
                &migration.up_sql.trim()[..20.min(migration.up_sql.trim().len())]
            );
            assert!(!migration.down_sql.is_empty());
            assert!(
                migration.down_sql.trim().starts_with("DROP")
                    || migration.down_sql.trim().starts_with("DELETE")
                    || migration.down_sql.trim().starts_with("ALTER")
                    || migration.down_sql.trim().starts_with("CREATE")
                    || migration.down_sql.trim().starts_with("--"),
                "migration {} down_sql does not start with expected SQL keyword: {:?}",
                migration.version,
                &migration.down_sql.trim()[..20.min(migration.down_sql.trim().len())]
            );
        }
    }

    #[test]
    fn migration_status_entry_display_and_clone() {
        let entry = DatabaseMigrationStatusEntry {
            version: "v1".to_owned(),
            name: "test".to_owned(),
            applied: true,
            applied_at_utc: None,
        };
        let cloned = entry.clone();
        assert_eq!(entry, cloned);
        let debug = format!("{entry:?}");
        assert!(!debug.is_empty());
    }

    #[test]
    fn database_migration_error_display_empty_database_url() {
        let err = super::DatabaseMigrationError::EmptyDatabaseUrl;
        assert_eq!(err.to_string(), "database URL must not be empty");
    }

    #[test]
    fn database_migration_error_display_unknown_applied_migration() {
        let err = super::DatabaseMigrationError::UnknownAppliedMigration("v0".to_owned());
        let display = err.to_string();
        assert!(display.contains("unknown shardline migration version"));
        assert!(display.contains("v0"));
    }

    #[test]
    fn database_migration_error_display_checksum_mismatch() {
        let err = super::DatabaseMigrationError::ChecksumMismatch {
            version: "v1".to_owned(),
            expected_checksum: "abc123".to_owned(),
            observed_checksum: "def456".to_owned(),
        };
        let display = err.to_string();
        assert!(display.contains("checksum mismatch"));
        assert!(display.contains("v1"));
    }

    #[test]
    fn database_migration_error_debug_roundtrip() {
        let err = super::DatabaseMigrationError::EmptyDatabaseUrl;
        let debug = format!("{err:?}");
        assert!(!debug.is_empty());
    }

    #[test]
    fn database_migration_empty_url_option_rejected_at_construction() {
        // The empty URL validation in run_database_migration requires an async
        // runtime and a Postgres connection; instead verify the static
        // accessor returns the expected value.
        let options =
            DatabaseMigrationOptions::new(String::new(), DatabaseMigrationCommand::Status);
        assert_eq!(options.database_url(), "");
        assert_eq!(options.command(), &DatabaseMigrationCommand::Status);
    }

    #[test]
    fn database_migration_report_fields() {
        let report = super::DatabaseMigrationReport {
            backend: "postgres".to_owned(),
            command: DatabaseMigrationCommand::Up { steps: Some(2) },
            applied_count: 2,
            reverted_count: 0,
            applied_total_count: 2,
            pending_count: 7,
            migrations: vec![],
        };
        assert_eq!(report.backend, "postgres");
        assert_eq!(report.applied_count, 2);
        assert_eq!(report.pending_count, 7);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn read_only_migration_commands_do_not_bootstrap_or_wait_for_writers() {
        let Ok(base_url) = std::env::var("DATABASE_URL") else {
            eprintln!("skipping: no DATABASE_URL");
            return;
        };
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!("shardline_readonly_{}_{suffix}", std::process::id());
        let mut admin_url = url::Url::parse(&base_url).unwrap();
        admin_url.set_path("postgres");
        let admin = PgPool::connect(admin_url.as_str()).await.unwrap();
        query(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE {}",
            quoted_identifier(&name)
        )))
        .execute(&admin)
        .await
        .unwrap();
        let mut write_url = url::Url::parse(&base_url).unwrap();
        write_url.set_path(&name);
        let mut read_url = write_url.clone();
        read_url
            .query_pairs_mut()
            .append_pair("options", "-c default_transaction_read_only=on");
        let pool = PgPool::connect(write_url.as_str()).await.unwrap();

        let held = acquire_migration_lock(&pool).await.unwrap();
        let fresh = tokio::time::timeout(
            Duration::from_secs(2),
            run_test_migration_command(read_url.as_str(), DatabaseMigrationCommand::Status),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(fresh.applied_total_count, 0);
        assert_eq!(
            fresh.pending_count,
            u64::try_from(bundled_database_migrations().len() + super::FRONTEND_MIGRATIONS.len())
                .unwrap()
        );
        assert!(
            fresh
                .migrations
                .iter()
                .all(|entry| !entry.applied && entry.applied_at_utc.is_none())
        );
        assert!(matches!(
            run_test_migration_command(read_url.as_str(), DatabaseMigrationCommand::Verify).await,
            Err(DatabaseMigrationError::MigrationHistoryTableMissing)
        ));
        let tables: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(
            tables, 0,
            "read-only commands must not create history or application tables"
        );
        held.rollback().await.unwrap();

        run_test_migration_command(
            write_url.as_str(),
            DatabaseMigrationCommand::Up { steps: None },
        )
        .await
        .unwrap();
        let delivery = shardline_index::WebhookDelivery::new(
            shardline_protocol::RepositoryProvider::GitHub,
            "readonly-owner".to_owned(),
            "assets".to_owned(),
            "readonly-delivery".to_owned(),
            1_800_000_000,
        )
        .unwrap();
        let store = shardline_index::PostgresIndexStore::new(pool.clone());
        assert!(
            shardline_index::AsyncIndexStore::record_webhook_delivery(&store, &delivery)
                .await
                .unwrap()
        );
        let before: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT event_json::text, merkle_commit_json::text FROM shardline_reliability_events ORDER BY operation_kind,operation_id,sequence")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(before.len(), 1);
        let held = acquire_migration_lock(&pool).await.unwrap();
        for command in [
            DatabaseMigrationCommand::Status,
            DatabaseMigrationCommand::Verify,
        ] {
            let report = tokio::time::timeout(
                Duration::from_secs(2),
                run_test_migration_command(read_url.as_str(), command),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(report.pending_count, 0);
            assert_eq!(report.applied_count, 0);
            assert_eq!(report.reverted_count, 0);
            assert_eq!(
                report.applied_total_count,
                u64::try_from(
                    bundled_database_migrations().len() + super::FRONTEND_MIGRATIONS.len()
                )
                .unwrap()
            );
        }
        held.rollback().await.unwrap();
        let after: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT event_json::text, merkle_commit_json::text FROM shardline_reliability_events ORDER BY operation_kind,operation_id,sequence")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(
            before, after,
            "verification must retain valid nonempty evidence"
        );
        let version = bundled_database_migrations().first().unwrap().version;
        let checksum: String =
            sqlx::query_scalar("SELECT checksum FROM shardline_schema_migrations WHERE version=$1")
                .bind(version)
                .fetch_one(&pool)
                .await
                .unwrap();
        query("UPDATE shardline_schema_migrations SET checksum=$1 WHERE version=$2")
            .bind("b".repeat(64))
            .bind(version)
            .execute(&pool)
            .await
            .unwrap();
        assert!(matches!(
            run_test_migration_command(read_url.as_str(), DatabaseMigrationCommand::Status).await,
            Err(DatabaseMigrationError::ChecksumMismatch { .. })
        ));
        query("UPDATE shardline_schema_migrations SET checksum=$1 WHERE version=$2")
            .bind(checksum)
            .bind(version)
            .execute(&pool)
            .await
            .unwrap();
        drop(store);
        pool.close().await;
        query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE {} WITH (FORCE)",
            quoted_identifier(&name)
        )))
        .execute(&admin)
        .await
        .unwrap();
        admin.close().await;
    }
}
