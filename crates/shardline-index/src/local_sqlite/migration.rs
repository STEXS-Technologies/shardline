#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LocalSqliteMigration {
    pub(crate) version: &'static str,
    pub(crate) name: &'static str,
    pub(crate) up_sql: &'static str,
    pub(crate) down_sql: &'static str,
}

pub(crate) const LOCAL_SQLITE_MIGRATIONS: [LocalSqliteMigration; 34] = [
    LocalSqliteMigration {
        version: "20260417000000",
        name: "metadata_store",
        up_sql: include_str!("../../migrations/20260417000000_metadata_store.up.sql"),
        down_sql: include_str!("../../migrations/20260417000000_metadata_store.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260417010000",
        name: "retention_holds",
        up_sql: include_str!("../../migrations/20260417010000_retention_holds.up.sql"),
        down_sql: include_str!("../../migrations/20260417010000_retention_holds.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260418000000",
        name: "dedupe_shards",
        up_sql: include_str!("../../migrations/20260418000000_dedupe_shards.up.sql"),
        down_sql: include_str!("../../migrations/20260418000000_dedupe_shards.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260418010000",
        name: "webhook_deliveries",
        up_sql: include_str!("../../migrations/20260418010000_webhook_deliveries.up.sql"),
        down_sql: include_str!("../../migrations/20260418010000_webhook_deliveries.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260418020000",
        name: "provider_repository_states",
        up_sql: include_str!("../../migrations/20260418020000_provider_repository_states.up.sql"),
        down_sql: include_str!(
            "../../migrations/20260418020000_provider_repository_states.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20260418110000",
        name: "provider_repository_reconciliation",
        up_sql: include_str!(
            "../../migrations/20260418110000_provider_repository_reconciliation.up.sql"
        ),
        down_sql: include_str!(
            "../../migrations/20260418110000_provider_repository_reconciliation.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20260629000000",
        name: "hub_api",
        up_sql: include_str!("../../migrations/20260629000000_hub_api.up.sql"),
        down_sql: include_str!("../../migrations/20260629000000_hub_api.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260630000000",
        name: "hub_inline_content",
        up_sql: include_str!("../../migrations/20260630000000_hub_inline_content.up.sql"),
        down_sql: include_str!("../../migrations/20260630000000_hub_inline_content.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260630000001",
        name: "hub_webhooks",
        up_sql: include_str!("../../migrations/20260630000001_hub_webhooks.up.sql"),
        down_sql: include_str!("../../migrations/20260630000001_hub_webhooks.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260630000002",
        name: "hub_refs",
        up_sql: include_str!("../../migrations/20260630000002_hub_refs.up.sql"),
        down_sql: include_str!("../../migrations/20260630000002_hub_refs.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260630000003",
        name: "drop_inline_content",
        up_sql: include_str!("../../migrations/20260630000003_drop_inline_content.up.sql"),
        down_sql: include_str!("../../migrations/20260630000003_drop_inline_content.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260630000004",
        name: "drop_lfs_objects",
        up_sql: include_str!("../../migrations/20260630000004_drop_lfs_objects.up.sql"),
        down_sql: include_str!("../../migrations/20260630000004_drop_lfs_objects.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260720000000",
        name: "fix_indexes",
        up_sql: include_str!("../../migrations/20260720000000_fix_indexes.up.sql"),
        down_sql: include_str!("../../migrations/20260720000000_fix_indexes.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260721000000",
        name: "upload_intents",
        up_sql: include_str!("../../migrations/20260721000000_upload_intents.up.sql"),
        down_sql: include_str!("../../migrations/20260721000000_upload_intents.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260805000000",
        name: "tree_store",
        up_sql: include_str!("../../migrations/20260805000000_tree_store.up.sql"),
        down_sql: include_str!("../../migrations/20260805000000_tree_store.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260813000000",
        name: "s3_object_index",
        up_sql: include_str!("../../migrations/20260813000000_s3_object_index.up.sql"),
        down_sql: include_str!("../../migrations/20260813000000_s3_object_index.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260814000000",
        name: "s3_object_etag_metadata",
        up_sql: include_str!("../../migrations/20260814000000_s3_object_etag_metadata.up.sql"),
        down_sql: include_str!("../../migrations/20260814000000_s3_object_etag_metadata.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260822000000",
        name: "oci_tags",
        up_sql: include_str!("../../migrations/20260822000000_oci_tags.up.sql"),
        down_sql: include_str!("../../migrations/20260822000000_oci_tags.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260822010000",
        name: "resource_fences",
        up_sql: include_str!("../../migrations/20260822010000_resource_fences.up.sql"),
        down_sql: include_str!("../../migrations/20260822010000_resource_fences.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260822020000",
        name: "oci_object_tombstones",
        up_sql: include_str!("../../migrations/20260822020000_oci_object_tombstones.up.sql"),
        down_sql: include_str!("../../migrations/20260822020000_oci_object_tombstones.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260823000000",
        name: "resumable_sessions",
        up_sql: include_str!("../../migrations/20260823000000_resumable_sessions.up.sql"),
        down_sql: include_str!("../../migrations/20260823000000_resumable_sessions.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260922000000",
        name: "reliability_events",
        up_sql: include_str!("../../migrations/20260922000000_reliability_events.up.sql"),
        down_sql: include_str!("../../migrations/20260922000000_reliability_events.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260924000000",
        name: "resumable_state_digest",
        up_sql: include_str!("../../migrations/20260924000000_resumable_state_digest.up.sql"),
        down_sql: include_str!("../../migrations/20260924000000_resumable_state_digest.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260926000000",
        name: "reliability_write_gates",
        up_sql: include_str!("../../migrations/20260926000000_reliability_write_gates.up.sql"),
        down_sql: include_str!("../../migrations/20260926000000_reliability_write_gates.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260927000000",
        name: "reliability_events_schema_compat",
        up_sql: include_str!(
            "../../migrations/20260927000000_reliability_events_schema_compat.up.sql"
        ),
        down_sql: include_str!(
            "../../migrations/20260927000000_reliability_events_schema_compat.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20260928000000",
        name: "reliability_delete_gates",
        up_sql: include_str!("../../migrations/20260928000000_reliability_delete_gates.up.sql"),
        down_sql: include_str!("../../migrations/20260928000000_reliability_delete_gates.down.sql"),
    },
    LocalSqliteMigration {
        version: "20260929000000",
        name: "reliability_write_gate_state_match",
        up_sql: include_str!(
            "../../migrations/20260929000000_reliability_write_gate_state_match.up.sql"
        ),
        down_sql: include_str!(
            "../../migrations/20260929000000_reliability_write_gate_state_match.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20260930000000",
        name: "reliability_merkle_commits",
        up_sql: include_str!("../../migrations/20260930000000_reliability_merkle_commits.up.sql"),
        down_sql: include_str!(
            "../../migrations/20260930000000_reliability_merkle_commits.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20261002000000",
        name: "reliability_missing_merkle_index",
        up_sql: include_str!(
            "../../migrations/20261002000000_reliability_missing_merkle_index.up.sql"
        ),
        down_sql: include_str!(
            "../../migrations/20261002000000_reliability_missing_merkle_index.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20261002010000",
        name: "hub_repo_search_index",
        up_sql: include_str!("../../migrations/20261002010000_hub_repo_search_index.up.sql"),
        down_sql: include_str!("../../migrations/20261002010000_hub_repo_search_index.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261002020000",
        name: "hub_tree_page_index",
        up_sql: include_str!("../../migrations/20261002020000_hub_tree_page_index.up.sql"),
        down_sql: include_str!("../../migrations/20261002020000_hub_tree_page_index.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261002030000",
        name: "s3_listing_key_index",
        up_sql: include_str!("../../migrations/20261002030000_s3_listing_key_index.up.sql"),
        down_sql: include_str!("../../migrations/20261002030000_s3_listing_key_index.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261003000000",
        name: "tree_prefix_pattern_index",
        up_sql: include_str!("../../migrations/20261003000000_tree_prefix_pattern_index.up.sql"),
        down_sql: include_str!(
            "../../migrations/20261003000000_tree_prefix_pattern_index.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20261003010000",
        name: "webhook_retention_index",
        up_sql: include_str!("../../migrations/20261003010000_webhook_retention_index.up.sql"),
        down_sql: include_str!("../../migrations/20261003010000_webhook_retention_index.down.sql"),
    },
];

// Additive frontend state has separate installation history, leaving the
// released core ledger unchanged. Predecessor frontend-history acceptance is
// qualified separately and does not promise unrestricted old-binary restarts.
pub(super) const FRONTEND_MIGRATIONS: [LocalSqliteMigration; 12] = [
    LocalSqliteMigration {
        version: "20261021000000",
        name: "xet_file_identities",
        up_sql: include_str!("../../migrations/20261021000000_xet_file_identities.up.sql"),
        down_sql: include_str!("../../migrations/20261021000000_xet_file_identities.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261022000000",
        name: "lfs_locks",
        up_sql: include_str!("../../migrations/20261022000000_lfs_locks.up.sql"),
        down_sql: include_str!("../../migrations/20261022000000_lfs_locks.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261023000000",
        name: "s3_multipart_counts",
        up_sql: include_str!("../../migrations/20261023000000_s3_multipart_counts.up.sql"),
        down_sql: include_str!("../../migrations/20261023000000_s3_multipart_counts.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261023010000",
        name: "record_membership",
        up_sql: include_str!("../../migrations/20261023010000_record_membership.up.sql"),
        down_sql: include_str!("../../migrations/20261023010000_record_membership.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261023020000",
        name: "xet_xorb_descriptors",
        up_sql: include_str!("../../migrations/20261023020000_xet_xorb_descriptors.up.sql"),
        down_sql: include_str!("../../migrations/20261023020000_xet_xorb_descriptors.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261023030000",
        name: "hub_object_locations",
        up_sql: include_str!("../../migrations/20261023030000_hub_object_locations.up.sql"),
        down_sql: include_str!("../../migrations/20261023030000_hub_object_locations.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261023040000",
        name: "xet_file_aliases",
        up_sql: include_str!("../../migrations/20261023040000_xet_file_aliases.up.sql"),
        down_sql: include_str!("../../migrations/20261023040000_xet_file_aliases.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261024000000",
        name: "hub_creation_policy",
        up_sql: include_str!("../../migrations/20261024000000_hub_creation_policy.up.sql"),
        down_sql: include_str!("../../migrations/20261024000000_hub_creation_policy.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261115000000",
        name: "deduplication_domains",
        up_sql: include_str!("../../migrations/20261115000000_deduplication_domains.up.sql"),
        down_sql: include_str!("../../migrations/20261115000000_deduplication_domains.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261117000000",
        name: "record_membership_domain_once",
        up_sql: include_str!(
            "../../migrations/20261117000000_record_membership_domain_once.up.sql"
        ),
        down_sql: include_str!(
            "../../migrations/20261117000000_record_membership_domain_once.down.sql"
        ),
    },
    LocalSqliteMigration {
        version: "20261124000000",
        name: "hub_recovery_outbox",
        up_sql: include_str!("../../migrations/20261124000000_hub_recovery_outbox.up.sql"),
        down_sql: include_str!("../../migrations/20261124000000_hub_recovery_outbox.down.sql"),
    },
    LocalSqliteMigration {
        version: "20261222000000",
        name: "hub_recovery_pending_sequences",
        up_sql: include_str!(
            "../../migrations/20261222000000_hub_recovery_pending_sequences.up.sql"
        ),
        down_sql: include_str!(
            "../../migrations/20261222000000_hub_recovery_pending_sequences.down.sql"
        ),
    },
];
