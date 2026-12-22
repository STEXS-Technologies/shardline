-- The archive worker finds pending repositories by comparing sequence
-- watermarks. Index exactly those rows; the earlier outbox index was unused.
CREATE INDEX IF NOT EXISTS shardline_hub_recovery_pending_sequences_idx
    ON shardline_hub_recovery_sequences (repo_id)
    WHERE last_sequence > last_archived_sequence;
DROP INDEX IF EXISTS shardline_hub_recovery_pending_idx;
