//! Private scratch database for offline Hub metadata inspection.
use super::{HubRecoveryError, HubRefStateCheckpointReadPin, verify_archive};
use rusqlite::{Connection, OptionalExtension, params};
use shardline_reliability::{
    HubArchiveTrustedKeys, HubRefBatchArchiveEvent, HubRefStateCheckpointV1,
};

/// A single repository's replayed metadata. The database exists only for the
/// lifetime of this handle. No live database, policy or serving path is attached.
pub struct HubMetadataReplay {
    db: Connection,
    pub(super) remaining: usize,
}

fn storage(error: impl std::fmt::Display) -> HubRecoveryError {
    HubRecoveryError::Storage(error.to_string())
}

/// Replay signed ref batches and their trees into a fresh in-memory SQLite
/// database. The caller limits both receipt count and combined receipt and
/// manifest bytes. The latter is an input budget, not an RSS limit.
///
/// The first observed prior value of each ref is a signed baseline. This
/// cannot prove pre-shadow history, payload availability or policy coverage.
/// No database is exposed until all checks succeed.
///
/// # Errors
/// Rejects broken history, inconsistent prior values, conflicting trees,
/// missing live trees, checkpoint disagreement and exhausted budgets.
pub async fn replay_hub_metadata<S: shardline_storage::AsyncObjectStore>(
    store: &S,
    pin: &HubRefStateCheckpointReadPin,
    trusted_keys: &HubArchiveTrustedKeys,
    max_receipts: usize,
    max_input_bytes: usize,
) -> Result<HubMetadataReplay, HubRecoveryError>
where
    S::Error: 'static,
{
    let mut replay = HubMetadataReplay::new(max_input_bytes)?;
    let checkpoint =
        verify_archive(store, pin, trusted_keys, max_receipts, Some(&mut replay)).await?;
    replay.check_heads(&checkpoint.state)?;
    Ok(replay)
}

impl HubMetadataReplay {
    fn new(remaining: usize) -> Result<Self, HubRecoveryError> {
        let db = Connection::open_in_memory().map_err(storage)?;
        db.execute_batch(
            "CREATE TABLE heads (name TEXT PRIMARY KEY, sha TEXT) WITHOUT ROWID;
            CREATE TABLE trees (sha TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;",
        )
        .map_err(storage)?;
        Ok(Self { db, remaining })
    }

    pub(super) fn charge(&mut self, size: usize) -> Result<(), HubRecoveryError> {
        self.remaining = self
            .remaining
            .checked_sub(size)
            .ok_or(HubRecoveryError::RecordTooLarge)?;
        Ok(())
    }

    pub(super) fn tree(&mut self, sha: &str, bytes: &[u8]) -> Result<(), HubRecoveryError> {
        self.charge(bytes.len())?;
        let updated = self
            .db
            .execute(
                "INSERT INTO trees VALUES (?1,?2)
            ON CONFLICT(sha) DO UPDATE SET body=excluded.body WHERE trees.body=excluded.body",
                params![sha, bytes],
            )
            .map_err(storage)?;
        if updated != 1 {
            return Err(HubRecoveryError::IntegrityMismatch);
        }
        Ok(())
    }

    pub(super) fn apply(
        &mut self,
        event: &HubRefBatchArchiveEvent,
    ) -> Result<(), HubRecoveryError> {
        // Keep tombstones so a later recreate must name an absent prior head.
        let tx = self.db.transaction().map_err(storage)?;
        for (old, new) in event.before.refs.iter().zip(&event.after.refs) {
            let updated = tx
                .execute(
                    "INSERT INTO heads VALUES (?1,?2)
                ON CONFLICT(name) DO UPDATE SET sha=excluded.sha WHERE heads.sha IS ?3",
                    params![old.ref_name, new.head_sha, old.head_sha],
                )
                .map_err(storage)?;
            if updated != 1 {
                return Err(HubRecoveryError::IntegrityMismatch);
            }
        }
        tx.commit().map_err(storage)
    }

    fn check_heads(&self, state: &HubRefStateCheckpointV1) -> Result<(), HubRecoveryError> {
        let mut query = self
            .db
            .prepare(
                "SELECT heads.name, heads.sha, trees.sha IS NOT NULL
            FROM heads LEFT JOIN trees USING (sha) WHERE heads.sha IS NOT NULL ORDER BY heads.name",
            )
            .map_err(storage)?;
        let mut rows = query.query([]).map_err(storage)?;
        for head in &state.refs {
            let row = rows
                .next()
                .map_err(storage)?
                .ok_or(HubRecoveryError::IntegrityMismatch)?;
            if row.get::<_, String>(0).map_err(storage)? != head.ref_name
                || row.get::<_, Option<String>>(1).map_err(storage)? != head.head_sha
            {
                return Err(HubRecoveryError::IntegrityMismatch);
            }
            if !row.get::<_, bool>(2).map_err(storage)? {
                return Err(HubRecoveryError::MissingObject);
            }
        }
        if rows.next().map_err(storage)?.is_some() {
            return Err(HubRecoveryError::IntegrityMismatch);
        }
        Ok(())
    }

    /// Looks up a replayed head by its canonical name.
    /// # Errors
    /// Returns a storage error on a SQLite read failure.
    pub fn head(&self, name: &str) -> Result<Option<String>, HubRecoveryError> {
        self.db
            .query_row(
                "SELECT sha FROM heads WHERE name=?1 AND sha IS NOT NULL",
                [name],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage)
    }

    /// Reads the verified tree for a revision, including historical revisions.
    /// # Errors
    /// Returns an error if the scratch database or stored manifest cannot be read.
    pub fn revision(
        &self,
        sha: &str,
    ) -> Result<Option<crate::HubTreeVersionManifestV1>, HubRecoveryError> {
        let bytes: Option<Vec<u8>> = self
            .db
            .query_row("SELECT body FROM trees WHERE sha=?1", [sha], |row| {
                row.get(0)
            })
            .optional()
            .map_err(storage)?;
        bytes
            .map(|body| {
                crate::HubTreeVersionManifestV1::decode(&body)
                    .map_err(|_invalid| HubRecoveryError::IntegrityMismatch)
            })
            .transpose()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::hub::HubRefChange;
    use crate::hub_recovery::build_hub_ref_batch_event;

    fn change(name: &str, old: Option<&str>, new: Option<&str>) -> HubRefChange {
        HubRefChange {
            ref_name: name.into(),
            expected_sha: old.map(str::to_owned),
            new_sha: new.map(str::to_owned),
            message: String::new(),
        }
    }

    #[test]
    fn replay_rolls_back_entire_batch_and_remembers_deletions() {
        let mut db = HubMetadataReplay::new(1024).unwrap();
        let event = |seq, changes: &[HubRefChange]| {
            build_hub_ref_batch_event("deployment", "team/repo", seq, "transaction", changes, &[])
        };
        db.apply(
            &event(
                1,
                &[
                    change("a", None, Some("first")),
                    change("b", Some("base"), None),
                ],
            )
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            db.apply(
                &event(
                    2,
                    &[
                        change("a", Some("first"), Some("second")),
                        change("b", Some("base"), Some("third"))
                    ]
                )
                .unwrap()
            ),
            Err(HubRecoveryError::IntegrityMismatch)
        ));
        assert_eq!(db.head("a").unwrap().as_deref(), Some("first"));
        assert_eq!(db.head("b").unwrap(), None);
        db.apply(&event(2, &[change("b", None, Some("third"))]).unwrap())
            .unwrap();
        assert_eq!(db.head("b").unwrap().as_deref(), Some("third"));
    }

    #[test]
    fn replay_checks_all_heads_and_rejects_conflicting_tree_bytes() {
        let mut db = HubMetadataReplay::new(12).unwrap();
        let event = build_hub_ref_batch_event(
            "deployment",
            "team/repo",
            1,
            "transaction",
            &[change("main", None, Some("first"))],
            &[],
        )
        .unwrap();
        db.apply(&event).unwrap();
        let mut state = HubRefStateCheckpointV1 {
            deployment_id: "deployment".into(),
            repository_id: "team/repo".into(),
            refs: event.after.refs,
            committed_sequence: 1,
            archived_sequence: 1,
            last_archived_receipt_digest: Some("a".repeat(64)),
        };
        assert!(matches!(
            db.check_heads(&state),
            Err(HubRecoveryError::MissingObject)
        ));
        db.tree("first", b"tree").unwrap();
        db.tree("first", b"tree").unwrap();
        assert!(matches!(
            db.tree("first", b"diff"),
            Err(HubRecoveryError::IntegrityMismatch)
        ));
        assert!(matches!(
            db.tree("first", b"tree"),
            Err(HubRecoveryError::RecordTooLarge)
        ));
        db.check_heads(&state).unwrap();
        state.refs.clear();
        assert!(matches!(
            db.check_heads(&state),
            Err(HubRecoveryError::IntegrityMismatch)
        ));
    }
}
