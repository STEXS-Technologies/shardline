CREATE INDEX IF NOT EXISTS shardline_hub_recovery_pending_idx
    ON shardline_hub_recovery_outbox (repo_id, domain_sequence)
    WHERE archived_at_unix_seconds IS NULL;
DROP INDEX IF EXISTS shardline_hub_recovery_pending_sequences_idx;
