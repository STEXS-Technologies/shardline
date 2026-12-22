use crate::store::escape_like;

use std::path::Path;

mod creation;
mod object_location;
mod recovery_outbox;
mod ref_batch;

use rusqlite::{Connection, params};
use shardline_protocol::{SecretString, unix_now_seconds_lossy};

use crate::{
    hub::{
        EMPTY_HUB_REVISION, HUB_TREE_READ_CEILING, HubFileEntry, HubRef, HubRefBatchOutcome,
        HubRefChange, HubRefCreateOutcome, HubRefPublicationMode, HubRefUpdateOutcome, HubRepo,
        HubRepoSearchOptions, HubRepoType, HubRevision, HubStore, HubTreePage, HubTreePageEntry,
        HubTreePageOptions, HubWebhook, HubWebhookCreateOutcome, canonical_ref_name,
        hub_tree_requires_recovery,
    },
    hub_recovery::{MAX_DELETED_REFS_PER_EVENT, recorded_ref_change},
    local_sqlite::{
        LocalIndexStore, LocalIndexStoreError, current_hub_ref_evidence, hub_ref_snapshot,
        i64_to_u64, persist_reliability_event, retry_sqlite_busy, u64_to_i64,
        verify_hub_ref_evidence, verify_hub_ref_evidence_batch,
    },
};
use shardline_reliability::{SnapshotEvidence, verify_and_append_snapshot_transition};

fn sqlite_store_error(error: &LocalIndexStoreError) -> rusqlite::Error {
    rusqlite::Error::InvalidParameterName(error.to_string())
}

/// Opens a Hub SQLite connection with the shared busy timeout.
///
/// Connections are opened per operation. Ref mutations keep their bounded
/// transaction retries at the call site so publication and evidence stay atomic.
fn open_hub_connection(root: &Path) -> Result<Connection, LocalIndexStoreError> {
    let connection = LocalIndexStore::open(root.to_path_buf()).open_connection()?;
    connection.busy_timeout(std::time::Duration::from_secs(30))?;
    Ok(connection)
}

fn verify_hub_repo_heads(root: &Path, repos: &[HubRepo]) -> Result<(), LocalIndexStoreError> {
    if repos.is_empty() {
        return Ok(());
    }
    retry_sqlite_busy(|| {
        let mut conn = open_hub_connection(root)?;
        let tx = conn.transaction()?;
        let refs = repos
            .iter()
            .map(|repo| {
                (
                    repo.repo_id.clone(),
                    "main".to_owned(),
                    Some(repo.default_branch.clone()),
                )
            })
            .collect::<Vec<_>>();
        verify_hub_ref_evidence_batch(&tx, &refs)?;
        tx.commit()?;
        Ok(())
    })
}

/// Ensures the hub SQLite tables exist in the given root directory.
/// Creates the database file and tables if they don't exist.
///
/// # Errors
///
/// Returns an error if the database connection or table creation fails.
pub fn ensure_hub_tables(root: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    let _store = LocalIndexStore::new(root.to_path_buf())?;
    Ok(())
}

const fn repo_type_to_str(t: HubRepoType) -> &'static str {
    t.as_str()
}

fn decode_repo(row: &rusqlite::Row<'_>) -> rusqlite::Result<HubRepo> {
    let rt_str: String = row.get(1)?;
    let repo_type = HubRepoType::parse_str(&rt_str)
        .ok_or_else(|| rusqlite::Error::InvalidParameterName(rt_str.clone()))?;
    Ok(HubRepo {
        repo_id: row.get(0)?,
        repo_type,
        private: row.get::<_, i64>(2)? != 0,
        default_branch: row.get(3)?,
        created_at_unix_seconds: i64_to_u64(row.get::<_, i64>(4)?)
            .map_err(|error| sqlite_store_error(&error))?,
        updated_at_unix_seconds: i64_to_u64(row.get::<_, i64>(5)?)
            .map_err(|error| sqlite_store_error(&error))?,
    })
}

fn decode_revision(row: &rusqlite::Row<'_>) -> rusqlite::Result<HubRevision> {
    Ok(HubRevision {
        repo_id: row.get(0)?,
        ref_name: row.get(1)?,
        sha: row.get(2)?,
        parent_sha: row.get(3)?,
        message: row.get(4)?,
        created_at_unix_seconds: i64_to_u64(row.get::<_, i64>(5)?)
            .map_err(|error| sqlite_store_error(&error))?,
    })
}

fn decode_webhook(row: &rusqlite::Row<'_>) -> rusqlite::Result<HubWebhook> {
    let events_str: String = row.get(3)?;
    let active: i64 = row.get(5)?;
    Ok(HubWebhook {
        id: row.get(0)?,
        repo_id: row.get(1)?,
        url: row.get(2)?,
        events: events_str.split(',').map(ToOwned::to_owned).collect(),
        secret: row.get::<_, Option<String>>(4)?.map(SecretString::new),
        active: active != 0,
        created_at_unix_seconds: i64_to_u64(row.get::<_, i64>(6)?)
            .map_err(|error| sqlite_store_error(&error))?,
    })
}

impl HubStore for LocalIndexStore {
    fn object_location(
        &self,
        scope: &shardline_protocol::RepositoryScope,
        kind: crate::hub::HubObjectKind,
        object_id: &str,
    ) -> Result<Option<crate::hub::HubObjectLocation>, Self::Error> {
        object_location::lookup(self, scope, kind, object_id)
    }
    fn remember_object_location(
        &self,
        scope: &shardline_protocol::RepositoryScope,
        kind: crate::hub::HubObjectKind,
        object_id: &str,
    ) -> Result<(), Self::Error> {
        object_location::remember(self, scope, kind, object_id)
    }
    fn lookup_xet_file_identity(
        &self,
        scope: &shardline_protocol::RepositoryScope,
        sha256: &str,
    ) -> Result<Option<crate::XetFileIdentity>, Self::Error> {
        crate::LocalRecordStore::open(self.root().to_owned()).xet_file_identity(scope, sha256)
    }
    fn supports_atomic_ref_updates(&self) -> bool {
        true
    }
    fn change_refs_atomically(
        &self,
        repo_id: &str,
        changes: &[crate::hub::HubRefChange],
    ) -> Result<crate::hub::HubRefBatchOutcome, Self::Error> {
        ref_batch::apply(self, repo_id, changes)
    }
    fn change_refs_atomically_with_manifests(
        &self,
        repo_id: &str,
        changes: &[HubRefChange],
        manifests: &[shardline_reliability::HubRefBatchManifestReferenceV1],
    ) -> Result<crate::hub::HubRefBatchOutcome, Self::Error> {
        ref_batch::apply_with_manifests(self, repo_id, changes, manifests)
    }
    fn change_refs_atomically_with_prepared_revisions(
        &self,
        repo_id: &str,
        changes: &[HubRefChange],
        revisions: &[HubRevision],
        manifests: &[shardline_reliability::HubRefBatchManifestReferenceV1],
    ) -> Result<crate::hub::HubRefBatchOutcome, Self::Error> {
        ref_batch::apply_with_prepared_revisions(self, repo_id, changes, revisions, manifests)
    }
    type Error = LocalIndexStoreError;

    fn create_repo(
        &self,
        repo_type: HubRepoType,
        name: &str,
        private: bool,
    ) -> Result<HubRepo, Self::Error> {
        creation::create(self, repo_type, name, private, false, None)
    }

    fn create_repo_authorized(
        &self,
        repo_type: HubRepoType,
        name: &str,
        private: bool,
        actor: Option<&crate::hub::HubCreationActor>,
    ) -> Result<crate::hub::HubCreationOutcome, Self::Error> {
        use crate::hub::HubCreationOutcome;
        match creation::create(self, repo_type, name, private, true, actor) {
            Ok(repo) => Ok(HubCreationOutcome::Created(repo)),
            Err(LocalIndexStoreError::Sqlite(rusqlite::Error::SqliteFailure(
                error,
                Some(message),
            ))) if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER => {
                match message.as_str() {
                    "shardline_hub_creation_denied" => Ok(HubCreationOutcome::Denied),
                    "shardline_hub_creation_quota" => Ok(HubCreationOutcome::QuotaExceeded),
                    "shardline_hub_creation_rate" => Ok(HubCreationOutcome::RateLimited),
                    _ => Err(LocalIndexStoreError::Sqlite(
                        rusqlite::Error::SqliteFailure(error, Some(message)),
                    )),
                }
            }
            Err(error) => Err(error),
        }
    }

    fn get_repo(&self, repo_id: &str) -> Result<Option<HubRepo>, Self::Error> {
        let root = self.root().to_owned();
        let repo_id = repo_id.to_owned();
        retry_sqlite_busy(|| {
            let mut conn = open_hub_connection(&root)?;
            let tx = conn.transaction()?;
            let result = tx
            .query_row(
                "SELECT repo_id, repo_type, private, default_branch, created_at_unix_seconds, updated_at_unix_seconds
                 FROM shardline_hub_repos WHERE repo_id = ?1",
                params![repo_id],
                decode_repo,
            )
            .optional()?;
            if let Some(repo) = &result {
                verify_hub_ref_evidence(
                    &tx,
                    &repo.repo_id,
                    "main",
                    Some(repo.default_branch.clone()),
                )?;
            }
            tx.commit()?;
            Ok(result)
        })
    }

    fn list_repos(&self) -> Result<Vec<HubRepo>, Self::Error> {
        let conn = open_hub_connection(self.root())?;
        let mut stmt = conn.prepare(
            "SELECT repo_id, repo_type, private, default_branch, created_at_unix_seconds, updated_at_unix_seconds
             FROM shardline_hub_repos ORDER BY repo_id",
        )?;
        let rows = stmt.query_map([], decode_repo)?;
        let mut repos = Vec::new();
        for row in rows {
            repos.push(row?);
        }
        verify_hub_repo_heads(self.root(), &repos)?;
        Ok(repos)
    }

    fn search_repos(
        &self,
        repo_type: Option<HubRepoType>,
        name_prefix: &str,
        limit: usize,
    ) -> Result<Vec<HubRepo>, Self::Error> {
        self.search_repos_with_options(
            repo_type,
            name_prefix,
            limit,
            &HubRepoSearchOptions::default(),
        )
    }

    fn search_repos_with_options(
        &self,
        repo_type: Option<HubRepoType>,
        name_prefix: &str,
        limit: usize,
        options: &HubRepoSearchOptions,
    ) -> Result<Vec<HubRepo>, Self::Error> {
        let conn = open_hub_connection(self.root())?;
        let pattern = format!("{}%", escape_like(name_prefix));
        let upper = crate::hub::prefix_successor(name_prefix);
        let upper_predicate = if upper.is_some() {
            "repo_id < ?7"
        } else {
            "?7 IS NULL"
        };
        let type_predicate = if repo_type.is_some() {
            "repo_type = ?2"
        } else {
            "?2 IS NULL"
        };
        let sql = format!(
            "SELECT repo_id, repo_type, private, default_branch, created_at_unix_seconds, updated_at_unix_seconds
             FROM shardline_hub_repos
             WHERE repo_id >= ?6 AND {upper_predicate}
               AND repo_id LIKE ?1 ESCAPE '\\'
               AND {type_predicate}
               AND (?3 IS NULL OR private = 0 OR repo_id = ?3)
               AND (?4 IS NULL OR substr(repo_id, 1, length(?4) + 1) = ?4 || '/')
             ORDER BY {} LIMIT ?5", options.order.sql(),
        );
        let mut statement = conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![
                pattern,
                repo_type.map(HubRepoType::as_str),
                options.caller_repo_id,
                options.author,
                i64::try_from(limit).unwrap_or(i64::MAX),
                name_prefix,
                upper
            ],
            decode_repo,
        )?;
        let repos = rows.collect::<Result<Vec<_>, _>>()?;
        verify_hub_repo_heads(self.root(), &repos)?;
        Ok(repos)
    }

    fn create_revision(
        &self,
        repo_id: &str,
        parent_sha: Option<&str>,
        new_sha: &str,
        ref_name: &str,
        message: &str,
    ) -> Result<HubRevision, Self::Error> {
        match self.publish_hub_revision(
            repo_id,
            parent_sha,
            new_sha,
            ref_name,
            message,
            HubRefPublicationMode::Upsert,
        )? {
            HubRefCreateOutcome::Created(revision) => Ok(revision),
            HubRefCreateOutcome::AlreadyExists | HubRefCreateOutcome::Unsupported => {
                Err(rusqlite::Error::QueryReturnedNoRows.into())
            }
        }
    }
    fn publish_prepared_revision(
        &self,
        revision: &HubRevision,
    ) -> Result<HubRefUpdateOutcome, Self::Error> {
        self.publish_prepared_revision_with_manifests(revision, &[])
    }
    fn publish_prepared_revision_with_manifests(
        &self,
        revision: &HubRevision,
        manifests: &[shardline_reliability::HubRefBatchManifestReferenceV1],
    ) -> Result<HubRefUpdateOutcome, Self::Error> {
        self.publish_hub_revision_at(
            &revision.repo_id,
            revision.parent_sha.as_deref(),
            &revision.sha,
            &revision.ref_name,
            revision.message.as_deref().unwrap_or(""),
            HubRefPublicationMode::UpdateOnly,
            Some(revision),
            manifests,
        )
        .map(HubRefCreateOutcome::into_update)
    }

    fn update_revision_if_current(
        &self,
        repo_id: &str,
        expected_sha: &str,
        new_sha: &str,
        ref_name: &str,
        message: &str,
    ) -> Result<HubRefUpdateOutcome, Self::Error> {
        self.publish_hub_revision(
            repo_id,
            Some(expected_sha),
            new_sha,
            ref_name,
            message,
            HubRefPublicationMode::UpdateOnly,
        )
        .map(HubRefCreateOutcome::into_update)
    }

    fn create_revision_if_absent(
        &self,
        repo_id: &str,
        parent_sha: Option<&str>,
        new_sha: &str,
        ref_name: &str,
        message: &str,
    ) -> Result<HubRefCreateOutcome, Self::Error> {
        self.publish_hub_revision(
            repo_id,
            parent_sha,
            new_sha,
            ref_name,
            message,
            HubRefPublicationMode::CreateOnly,
        )
    }

    fn list_refs(&self, repo_id: &str) -> Result<Vec<HubRef>, Self::Error> {
        Ok(self
            .list_refs_bounded(repo_id, usize::MAX)?
            .unwrap_or_default())
    }

    fn list_refs_bounded(
        &self,
        repo_id: &str,
        limit: usize,
    ) -> Result<Option<Vec<HubRef>>, Self::Error> {
        let query_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        let root = self.root().to_owned();
        retry_sqlite_busy(|| {
            let mut conn = open_hub_connection(&root)?;
            let tx = conn.transaction()?;
            let refs = {
                let mut stmt = tx.prepare(
                "SELECT repo_id, ref_name, sha FROM shardline_hub_refs WHERE repo_id = ?1 ORDER BY ref_name LIMIT ?2",
            )?;
                let rows = stmt.query_map(params![repo_id, query_limit], |row| {
                    Ok(HubRef {
                        repo_id: row.get(0)?,
                        ref_name: row.get(1)?,
                        sha: row.get(2)?,
                    })
                })?;
                rows.collect::<Result<Vec<_>, _>>()?
            };
            if refs.len() > limit {
                return Ok(None);
            }
            let evidence_refs = refs
                .iter()
                .map(|reference| {
                    (
                        reference.repo_id.clone(),
                        reference.ref_name.clone(),
                        Some(reference.sha.clone()),
                    )
                })
                .collect::<Vec<_>>();
            verify_hub_ref_evidence_batch(&tx, &evidence_refs)
                .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
            tx.commit()?;
            Ok(Some(refs))
        })
    }

    fn delete_ref(
        &self,
        repo_id: &str,
        ref_name: &str,
        expected_sha: &str,
    ) -> Result<(), Self::Error> {
        let ref_name = canonical_ref_name(ref_name);
        if ref_name == "main" || ref_name == "HEAD" {
            return Err(rusqlite::Error::InvalidParameterName(
                "default branch cannot be deleted".to_owned(),
            )
            .into());
        }
        let change = HubRefChange {
            ref_name: ref_name.to_owned(),
            expected_sha: Some(expected_sha.to_owned()),
            new_sha: None,
            message: String::new(),
        };
        match ref_batch::apply(self, repo_id, &[change])? {
            HubRefBatchOutcome::Applied => Ok(()),
            HubRefBatchOutcome::Conflict => Err(rusqlite::Error::QueryReturnedNoRows.into()),
            HubRefBatchOutcome::Unsupported => Err(rusqlite::Error::InvalidParameterName(
                "atomic ref deletion is unsupported".to_owned(),
            )
            .into()),
        }
    }

    fn list_revisions(&self, repo_id: &str) -> Result<Vec<HubRevision>, Self::Error> {
        Ok(self
            .list_revisions_bounded(repo_id, usize::MAX)?
            .unwrap_or_default())
    }

    fn get_revision(&self, repo_id: &str, sha: &str) -> Result<Option<HubRevision>, Self::Error> {
        let conn = open_hub_connection(self.root())?;
        conn.query_row(
            "SELECT repo_id, ref_name, sha, parent_sha, message, created_at_unix_seconds
             FROM shardline_hub_revisions WHERE repo_id = ?1 AND sha = ?2",
            params![repo_id, sha],
            decode_revision,
        )
        .optional()
        .map_err(Into::into)
    }

    fn list_revisions_bounded(
        &self,
        repo_id: &str,
        limit: usize,
    ) -> Result<Option<Vec<HubRevision>>, Self::Error> {
        let query_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        let conn = open_hub_connection(self.root())?;
        let mut stmt = conn.prepare(
            "SELECT repo_id, ref_name, sha, parent_sha, message, created_at_unix_seconds
             FROM shardline_hub_revisions WHERE repo_id = ?1 ORDER BY created_at_unix_seconds DESC, rowid DESC LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![repo_id, query_limit], decode_revision)?;
        let mut revisions = Vec::new();
        for row in rows {
            revisions.push(row?);
        }
        Ok((revisions.len() <= limit).then_some(revisions))
    }

    fn resolve_revision(
        &self,
        repo_id: &str,
        revision: &str,
    ) -> Result<Option<String>, Self::Error> {
        let root = self.root().to_owned();
        let repo_id = repo_id.to_owned();
        let revision = revision.to_owned();
        retry_sqlite_busy(|| {
            let mut conn = open_hub_connection(&root)?;
            let tx = conn.transaction()?;

            if revision.is_empty() || revision == "main" {
                let head: Option<String> = tx
                    .query_row(
                        "SELECT default_branch FROM shardline_hub_repos WHERE repo_id = ?1",
                        params![repo_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if let Some(head) = &head {
                    verify_hub_ref_evidence(&tx, &repo_id, "main", Some(head.clone()))?;
                }
                tx.commit()?;
                return Ok(head);
            }

            // Direct SHA match
            let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM shardline_hub_revisions WHERE repo_id = ?1 AND sha = ?2)",
            params![repo_id, revision],
            |row| row.get(0),
        )?;
            if exists {
                tx.commit()?;
                return Ok(Some(revision.clone()));
            }

            // Active ref-name match
            let ref_name = canonical_ref_name(&revision);
            let sha: Option<String> = tx
                .query_row(
                    "SELECT sha FROM shardline_hub_refs WHERE repo_id = ?1 AND ref_name = ?2",
                    params![repo_id, ref_name],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(current_sha) = &sha {
                verify_hub_ref_evidence(&tx, &repo_id, ref_name, Some(current_sha.clone()))?;
            }
            tx.commit()?;
            Ok(sha)
        })
    }

    fn store_files(&self, commit_sha: &str, files: &[HubFileEntry]) -> Result<(), Self::Error> {
        if hub_tree_requires_recovery(commit_sha)
            || (commit_sha == EMPTY_HUB_REVISION && !files.is_empty())
        {
            return Err(LocalIndexStoreError::HubTreeRecoveryRequired(
                commit_sha.to_owned(),
            ));
        }
        if commit_sha == EMPTY_HUB_REVISION || files.is_empty() {
            return Ok(());
        }
        let root = self.root().to_owned();
        let commit_sha = commit_sha.to_owned();
        let files = files.to_owned();
        retry_sqlite_busy(|| {
            let mut conn = open_hub_connection(&root)?;
            let tx = conn.transaction()?;
            {
                let mut stmt = tx.prepare(
                    "INSERT INTO shardline_hub_file_entries (commit_sha, path, size, sha, is_lfs)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT (commit_sha, path) DO UPDATE SET
                         size = excluded.size,
                         sha = excluded.sha,
                         is_lfs = excluded.is_lfs
                     WHERE shardline_hub_file_entries.size IS NOT excluded.size
                        OR shardline_hub_file_entries.sha IS NOT excluded.sha
                        OR shardline_hub_file_entries.is_lfs IS NOT excluded.is_lfs",
                )?;
                for file in &files {
                    stmt.execute(params![
                        commit_sha,
                        file.path,
                        u64_to_i64(file.size)?,
                        file.sha,
                        file.is_lfs as i64,
                    ])?;
                }
            }
            tx.commit()?;
            Ok(())
        })
    }

    fn get_files(&self, commit_sha: &str) -> Result<Vec<HubFileEntry>, Self::Error> {
        self.get_files_bounded(commit_sha, HUB_TREE_READ_CEILING)?
            .ok_or_else(|| {
                rusqlite::Error::InvalidParameterName(
                    "Hub tree exceeds the 100000-entry metadata read ceiling".to_owned(),
                )
                .into()
            })
    }

    fn get_files_bounded(
        &self,
        commit_sha: &str,
        limit: usize,
    ) -> Result<Option<Vec<HubFileEntry>>, Self::Error> {
        let query_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        if commit_sha == EMPTY_HUB_REVISION {
            return Ok(Some(Vec::new()));
        }
        if hub_tree_requires_recovery(commit_sha) {
            return Err(LocalIndexStoreError::HubTreeRecoveryRequired(
                commit_sha.to_owned(),
            ));
        }
        let conn = open_hub_connection(self.root())?;
        let mut stmt = conn.prepare(
            "SELECT path, size, sha, is_lfs FROM shardline_hub_file_entries
             WHERE commit_sha = ?1 ORDER BY path LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![commit_sha, query_limit], |row| {
            Ok(HubFileEntry {
                path: row.get(0)?,
                size: i64_to_u64(row.get::<_, i64>(1)?).map_err(|e| sqlite_store_error(&e))?,
                sha: row.get(2)?,
                is_lfs: row.get::<_, i64>(3)? != 0,
            })
        })?;
        let mut entries = Vec::new();
        for row in rows {
            entries.push(row?);
        }
        Ok((entries.len() <= limit).then_some(entries))
    }

    fn get_tree_page(
        &self,
        commit_sha: &str,
        options: &HubTreePageOptions,
    ) -> Result<Option<HubTreePage>, Self::Error> {
        if commit_sha == EMPTY_HUB_REVISION {
            return Ok(Some(HubTreePage::from_entries(
                Vec::new(),
                options.page_limit(),
            )));
        }
        if hub_tree_requires_recovery(commit_sha) {
            return Err(LocalIndexStoreError::HubTreeRecoveryRequired(
                commit_sha.to_owned(),
            ));
        }
        let mut connection = open_hub_connection(self.root())?;
        let transaction = connection.transaction()?;
        let count: i64 = transaction.query_row(
            "SELECT count(*) FROM (SELECT 1 FROM shardline_hub_file_entries WHERE commit_sha=?1 LIMIT 100001)",
            params![commit_sha], |row| row.get(0))?;
        if count > i64::try_from(HUB_TREE_READ_CEILING).unwrap_or(i64::MAX) {
            return Ok(None);
        }
        let prefix = options.prefix();
        let upper = (!options.path.is_empty()).then(|| format!("{}0", options.path));
        let query_limit = i64::try_from(options.page_limit().saturating_add(1)).unwrap_or(i64::MAX);
        let mut entries = Vec::new();
        let prefix_start =
            i64::try_from(prefix.chars().count().saturating_add(1)).unwrap_or(i64::MAX);
        let sql = if options.recursive {
            "WITH RECURSIVE filtered AS (
                   SELECT substr(path,?4) AS relative,size,sha,is_lfs
                   FROM shardline_hub_file_entries WHERE commit_sha=?1 AND path>=?2
                   AND (?3 IS NULL OR path<?3) AND path<>?2),
                 directories(path,rest) AS (
                   SELECT substr(relative,1,instr(relative,'/')-1),substr(relative,instr(relative,'/')+1)
                   FROM filtered WHERE instr(relative,'/')>0
                   UNION
                   SELECT path||'/'||substr(rest,1,instr(rest,'/')-1),substr(rest,instr(rest,'/')+1)
                   FROM directories WHERE instr(rest,'/')>0),
                 entries AS (
                   SELECT DISTINCT 0 AS kind,path,NULL AS size,NULL AS sha,NULL AS is_lfs FROM directories
                   UNION ALL SELECT 1,relative,size,sha,is_lfs FROM filtered)
                 SELECT kind,path,size,sha,is_lfs FROM entries
                 WHERE ?5 IS NULL OR (path>?5 AND EXISTS(SELECT 1 FROM entries WHERE path=?5))
                 ORDER BY path LIMIT ?6"
        } else {
            "WITH filtered AS (SELECT substr(path,?4) AS relative,size,sha,is_lfs
                   FROM shardline_hub_file_entries WHERE commit_sha=?1 AND path>=?2 AND (?3 IS NULL OR path<?3)),
                 entries AS (SELECT DISTINCT 0 AS kind,substr(relative,1,instr(relative,'/')-1) AS path,
                   NULL AS size,NULL AS sha,NULL AS is_lfs FROM filtered WHERE instr(relative,'/')>0
                   UNION ALL SELECT 1,relative,size,sha,is_lfs FROM filtered WHERE instr(relative,'/')=0),
                 cursor_kind AS (SELECT min(kind) AS kind FROM entries WHERE path=?5)
                 SELECT kind,path,size,sha,is_lfs FROM entries
                 WHERE ?5 IS NULL OR kind>(SELECT kind FROM cursor_kind)
                    OR (kind=(SELECT kind FROM cursor_kind) AND path>?5)
                 ORDER BY kind,path LIMIT ?6"
        };
        {
            let mut statement = transaction.prepare(sql)?;
            let rows = statement.query_map(
                params![
                    commit_sha,
                    prefix,
                    upper,
                    prefix_start,
                    options.cursor,
                    query_limit
                ],
                |row| {
                    let path: String = row.get(1)?;
                    if row.get::<_, i64>(0)? == 0 {
                        Ok(HubTreePageEntry::Directory { path })
                    } else {
                        Ok(HubTreePageEntry::File(HubFileEntry {
                            path,
                            size: i64_to_u64(row.get(2)?)
                                .map_err(|error| sqlite_store_error(&error))?,
                            sha: row.get(3)?,
                            is_lfs: row.get::<_, i64>(4)? != 0,
                        }))
                    }
                },
            )?;
            for row in rows {
                entries.push(row?);
            }
        }
        transaction.commit()?;
        Ok(Some(HubTreePage::from_entries(
            entries,
            options.page_limit(),
        )))
    }

    fn delete_repo(&self, repo_id: &str) -> Result<(), Self::Error> {
        let root = self.root().to_owned();
        let repo_id = repo_id.to_owned();
        retry_sqlite_busy(|| {
            let mut conn = open_hub_connection(&root)?;
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let refs = {
                let mut statement =
                    tx.prepare("SELECT ref_name, sha FROM shardline_hub_refs WHERE repo_id = ?1")?;
                statement
                    .query_map(params![repo_id], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<Result<Vec<_>, _>>()?
            };
            let mut deleted = Vec::with_capacity(refs.len());
            for (ref_name, sha) in refs {
                deleted.extend(recorded_ref_change(&ref_name, Some(sha), None));
                let operation = hub_ref_snapshot(&repo_id, &ref_name, None)?
                    .evidence_operation()
                    .map_err(|error| rusqlite::Error::InvalidParameterName(error.to_string()))?;
                tx.execute(
                    "DELETE FROM shardline_reliability_events
                     WHERE operation_kind = 'MetadataCommit' AND operation_id = ?1",
                    params![operation.operation_id],
                )?;
            }
            for batch in deleted.chunks(MAX_DELETED_REFS_PER_EVENT) {
                recovery_outbox::append_ref_batch(&tx, &repo_id, batch, &[])?;
            }
            tx.execute(
                "DELETE FROM shardline_hub_file_entries WHERE commit_sha IN (SELECT sha FROM shardline_hub_revisions WHERE repo_id = ?1) AND LENGTH(commit_sha) <> 16 AND NOT EXISTS (SELECT 1 FROM shardline_hub_revisions other WHERE other.sha = shardline_hub_file_entries.commit_sha AND other.repo_id <> ?1)",
                params![repo_id],
            )?;
            tx.execute(
                "DELETE FROM shardline_hub_refs WHERE repo_id = ?1",
                params![repo_id],
            )?;
            tx.execute(
                "DELETE FROM shardline_hub_revisions WHERE repo_id = ?1",
                params![repo_id],
            )?;
            tx.execute(
                "DELETE FROM shardline_hub_webhooks WHERE repo_id = ?1",
                params![repo_id],
            )?;
            tx.execute(
                "DELETE FROM shardline_hub_repos WHERE repo_id = ?1",
                params![repo_id],
            )?;
            tx.commit()?;
            Ok(())
        })
    }

    fn create_webhook_bounded(
        &self,
        repo_id: &str,
        url: &str,
        events: &[String],
        secret: Option<&str>,
        limit: usize,
    ) -> Result<HubWebhookCreateOutcome, Self::Error> {
        let now = unix_now_seconds_lossy();
        let query_limit = i64::try_from(limit).unwrap_or(i64::MAX);
        retry_sqlite_busy(|| {
            let mut conn = open_hub_connection(self.root())?;
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let repo_exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM shardline_hub_repos WHERE repo_id = ?1)",
                params![repo_id],
                |row| row.get(0),
            )?;
            if !repo_exists {
                return Err(rusqlite::Error::QueryReturnedNoRows.into());
            }
            let duplicate: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM shardline_hub_webhooks WHERE repo_id = ?1 AND url = ?2)",
                params![repo_id, url], |row| row.get(0),
            )?;
            if duplicate {
                return Ok(HubWebhookCreateOutcome::Duplicate);
            }
            let count: i64 = tx.query_row(
                "SELECT count(*) FROM (SELECT 1 FROM shardline_hub_webhooks WHERE repo_id = ?1 LIMIT ?2)",
                params![repo_id, query_limit], |row| row.get(0),
            )?;
            if i64_to_u64(count)? >= u64::try_from(limit).unwrap_or(u64::MAX) {
                return Ok(HubWebhookCreateOutcome::LimitReached);
            }
            let webhook = insert_hub_webhook(&tx, repo_id, url, events, secret, now)?;
            tx.commit()?;
            Ok(HubWebhookCreateOutcome::Created(webhook))
        })
    }

    fn create_webhook(
        &self,
        repo_id: &str,
        url: &str,
        events: &[String],
        secret: Option<&str>,
    ) -> Result<HubWebhook, Self::Error> {
        self.create_webhook_at(repo_id, url, events, secret, unix_now_seconds_lossy())
    }

    fn list_webhooks(&self, repo_id: &str) -> Result<Vec<HubWebhook>, Self::Error> {
        let conn = open_hub_connection(self.root())?;
        let mut stmt = conn.prepare(
            "SELECT id, repo_id, url, events, secret, active, created_at_unix_seconds
             FROM shardline_hub_webhooks WHERE repo_id = ?1",
        )?;
        let rows = stmt.query_map(params![repo_id], decode_webhook)?;
        let mut webhooks = Vec::new();
        for row in rows {
            webhooks.push(row?);
        }
        Ok(webhooks)
    }

    fn delete_webhook(&self, repo_id: &str, webhook_id: &str) -> Result<(), Self::Error> {
        let conn = open_hub_connection(self.root())?;
        conn.execute(
            "DELETE FROM shardline_hub_webhooks WHERE repo_id = ?1 AND id = ?2",
            params![repo_id, webhook_id],
        )?;
        Ok(())
    }

    fn update_webhook_secret(
        &self,
        repo_id: &str,
        webhook_id: &str,
        secret: Option<&str>,
    ) -> Result<(), Self::Error> {
        let conn = open_hub_connection(self.root())?;
        conn.execute(
            "UPDATE shardline_hub_webhooks SET secret = ?1 WHERE repo_id = ?2 AND id = ?3",
            params![secret, repo_id, webhook_id],
        )?;
        Ok(())
    }

    fn compare_and_swap_webhook_secret(
        &self,
        repo_id: &str,
        webhook_id: &str,
        expected_secret: &str,
        secret: Option<&str>,
    ) -> Result<Option<bool>, Self::Error> {
        let conn = open_hub_connection(self.root())?;
        let changed = conn.execute(
            "UPDATE shardline_hub_webhooks SET secret=?1 WHERE repo_id=?2 AND id=?3 AND secret=?4 COLLATE BINARY",
            params![secret, repo_id, webhook_id, expected_secret],
        )?;
        Ok(Some(changed == 1))
    }

    fn webhooks_for_event(
        &self,
        repo_id: &str,
        event: &str,
    ) -> Result<Vec<HubWebhook>, Self::Error> {
        let conn = open_hub_connection(self.root())?;
        let mut stmt = conn.prepare(
            "SELECT id, repo_id, url, events, secret, active, created_at_unix_seconds
             FROM shardline_hub_webhooks
             WHERE repo_id = ?1 AND active = 1 AND (',' || events || ',') LIKE ('%,' || ?2 || ',%')",
        )?;
        let escaped_event = escape_like(event);
        let rows = stmt.query_map(params![repo_id, escaped_event], decode_webhook)?;
        let mut webhooks = Vec::new();
        for row in rows {
            webhooks.push(row?);
        }
        Ok(webhooks)
    }
}

use rusqlite::OptionalExtension;

fn insert_hub_webhook(
    conn: &Connection,
    repo_id: &str,
    url: &str,
    events: &[String],
    secret: Option<&str>,
    now: u64,
) -> Result<HubWebhook, LocalIndexStoreError> {
    let events_str = events.join(",");
    // IDs share a global primary key. Generate independent opaque values in
    // the insertion rather than deriving uniqueness from a repository's
    // mutable row count or the wall clock.
    let id: String = conn.query_row(
            "INSERT INTO shardline_hub_webhooks (id, repo_id, url, events, secret, active, created_at_unix_seconds)
             VALUES ('wh-' || lower(hex(randomblob(16))), ?1, ?2, ?3, ?4, 1, ?5)
             RETURNING id",
            params![repo_id, url, events_str, secret, u64_to_i64(now)?],
            |row| row.get(0),
        )?;
    Ok(HubWebhook {
        id,
        repo_id: repo_id.to_owned(),
        url: url.to_owned(),
        events: events.to_vec(),
        secret: secret.map(SecretString::from_secret),
        active: true,
        created_at_unix_seconds: now,
    })
}

impl LocalIndexStore {
    fn create_webhook_at(
        &self,
        repo_id: &str,
        url: &str,
        events: &[String],
        secret: Option<&str>,
        now: u64,
    ) -> Result<HubWebhook, LocalIndexStoreError> {
        let conn = open_hub_connection(self.root())?;
        insert_hub_webhook(&conn, repo_id, url, events, secret, now)
    }
    fn publish_hub_revision(
        &self,
        repo_id: &str,
        parent_sha: Option<&str>,
        new_sha: &str,
        ref_name: &str,
        message: &str,
        mode: HubRefPublicationMode,
    ) -> Result<HubRefCreateOutcome, LocalIndexStoreError> {
        self.publish_hub_revision_at(
            repo_id,
            parent_sha,
            new_sha,
            ref_name,
            message,
            mode,
            None,
            &[],
        )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "shared transactional legacy and prepared publication"
    )]
    fn publish_hub_revision_at(
        &self,
        repo_id: &str,
        parent_sha: Option<&str>,
        new_sha: &str,
        ref_name: &str,
        message: &str,
        mode: HubRefPublicationMode,
        prepared: Option<&HubRevision>,
        manifest_refs: &[shardline_reliability::HubRefBatchManifestReferenceV1],
    ) -> Result<HubRefCreateOutcome, LocalIndexStoreError> {
        let ref_name = canonical_ref_name(ref_name);
        let root = self.root().to_owned();
        let repo_id = repo_id.to_owned();
        let parent_sha = parent_sha.map(ToOwned::to_owned);
        let new_sha = new_sha.to_owned();
        let ref_name = ref_name.to_owned();
        let message = message.to_owned();
        let manifest_refs = manifest_refs.to_vec();
        retry_sqlite_busy(|| {
            let mut conn = open_hub_connection(&root)?;
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let current_ref: Option<String> = tx
                .query_row(
                    "SELECT sha FROM shardline_hub_refs WHERE repo_id = ?1 AND ref_name = ?2",
                    params![repo_id, ref_name],
                    |row| row.get(0),
                )
                .optional()?;

            if mode.conflicts_with(current_ref.as_deref(), parent_sha.as_deref()) {
                return Ok(HubRefCreateOutcome::AlreadyExists);
            }

            // Optimistic concurrency check
            if let Some(parent) = parent_sha.as_deref() {
                match current_ref.as_deref() {
                    Some(current) if current != parent => {
                        return Err(rusqlite::Error::QueryReturnedNoRows.into());
                    }
                    None => {
                        let parent_exists: bool = tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM shardline_hub_revisions WHERE repo_id = ?1 AND sha = ?2)",
                        params![repo_id, parent],
                        |row| row.get(0),
                    )?;
                        if !parent_exists {
                            return Err(rusqlite::Error::QueryReturnedNoRows.into());
                        }
                    }
                    _ => {}
                }
            }

            let published_at = unix_now_seconds_lossy();
            let now = prepared.map_or(published_at, |r| r.created_at_unix_seconds);

            if ref_name == "main" {
                tx.execute(
                "UPDATE shardline_hub_repos SET default_branch = ?1, updated_at_unix_seconds = ?2
                 WHERE repo_id = ?3",
                params![new_sha, u64_to_i64(published_at)?, repo_id],
            )?;
            }

            // Insert revision
            tx.execute(
            "INSERT INTO shardline_hub_revisions (repo_id, ref_name, sha, parent_sha, message, created_at_unix_seconds)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(repo_id, sha) DO NOTHING",
            params![repo_id, ref_name, new_sha, parent_sha, message, u64_to_i64(now)?],
        )?;
            tx.execute(
                "INSERT INTO shardline_hub_refs (repo_id, ref_name, sha) VALUES (?1, ?2, ?3)
             ON CONFLICT(repo_id, ref_name) DO UPDATE SET sha = excluded.sha",
                params![repo_id, ref_name, new_sha],
            )?;
            let before = hub_ref_snapshot(&repo_id, &ref_name, current_ref.clone())?;
            let after = hub_ref_snapshot(&repo_id, &ref_name, Some(new_sha.clone()))?;
            let recorded =
                recorded_ref_change(&ref_name, current_ref.clone(), Some(new_sha.clone()));
            let (stored_evidence, evidence_was_missing) =
                current_hub_ref_evidence(&tx, &repo_id, &ref_name, current_ref)?;
            let evidence = verify_and_append_snapshot_transition(stored_evidence, before, after)?.0;
            if evidence_was_missing {
                for event in evidence.events() {
                    persist_reliability_event(&tx, event)?;
                }
            } else if let Some(event) = evidence.events().last() {
                persist_reliability_event(&tx, event)?;
            }
            recovery_outbox::append_ref_batch(&tx, &repo_id, recorded.as_slice(), &manifest_refs)?;

            let revision = tx.query_row(
                "SELECT repo_id, ref_name, sha, parent_sha, message, created_at_unix_seconds
                 FROM shardline_hub_revisions WHERE repo_id = ?1 AND sha = ?2",
                params![repo_id, new_sha],
                decode_revision,
            )?;
            if prepared.is_some_and(|expected| !revision.matches_prepared(expected)) {
                return Err(rusqlite::Error::InvalidParameterName(
                    "conflicting prepared revision metadata".to_owned(),
                )
                .into());
            }
            tx.commit()?;
            Ok(HubRefCreateOutcome::Created(revision))
        })
    }
}
#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::indexing_slicing,
        clippy::panic,
        clippy::unwrap_in_result,
        clippy::arithmetic_side_effects,
        clippy::option_if_let_else,
        clippy::unreachable,
        clippy::shadow_unrelated,
        clippy::let_underscore_must_use
    )]
    use super::*;
    use crate::hub::{BoxedHubStore, HubRepoType};
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    struct FailArchiveMarkOnce<'store>(&'store LocalIndexStore);

    #[async_trait::async_trait]
    impl crate::HubRecoveryOutboxStore for FailArchiveMarkOnce<'_> {
        async fn set_hub_recovery_mode(
            &self,
            mode: crate::HubRecoveryMode,
            deployment_id: Option<&str>,
        ) -> Result<(), crate::HubRecoveryError> {
            self.0.set_hub_recovery_mode(mode, deployment_id).await
        }

        async fn next_pending_hub_ref_event(
            &self,
            repository_id: &str,
        ) -> Result<Option<crate::HubRecoveryOutboxItem>, crate::HubRecoveryError> {
            self.0.next_pending_hub_ref_event(repository_id).await
        }

        async fn mark_hub_ref_event_archived(
            &self,
            _item: &crate::HubRecoveryOutboxItem,
            _archive: &crate::HubRecoveryArchiveObject,
        ) -> Result<(), crate::HubRecoveryError> {
            Err(crate::HubRecoveryError::Outbox(
                "injected crash before archive mark".into(),
            ))
        }
    }

    #[test]
    fn atomic_ref_batch_contract() {
        let (_storage, store) = make_store();
        crate::hub::ref_batch_tests::contract(&store);
    }

    #[test]
    fn hub_shadow_outbox_is_off_by_default_and_appends_with_ref_batch() {
        use crate::hub::{HubRefBatchOutcome, HubRefChange};

        let (_storage, store) = make_store();
        let repo = "outbox/atomic";
        store.create_repo(HubRepoType::Model, repo, false).unwrap();
        store
            .create_revision(repo, None, "base", "main", "Initial")
            .unwrap();
        store
            .create_revision(repo, Some("base"), "stable", "stable", "Stable")
            .unwrap();
        let connection = open_hub_connection(store.root()).unwrap();
        let off_result = store.change_refs_atomically(
            repo,
            &[HubRefChange {
                ref_name: "main".into(),
                expected_sha: Some("base".into()),
                new_sha: Some("off-update".into()),
                message: "Off update".into(),
            }],
        );
        assert_eq!(off_result.unwrap(), HubRefBatchOutcome::Applied);
        let off_count: i64 = connection
            .query_row(
                "SELECT count(*) FROM shardline_hub_recovery_outbox",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(off_count, 0);
        connection
            .execute(
                "UPDATE shardline_hub_recovery_config SET mode = 'shadow', deployment_id = 'deploy-a' WHERE singleton_id = 1",
                [],
            )
            .unwrap();
        assert_eq!(
            store.change_refs_atomically(repo, &[]).unwrap(),
            HubRefBatchOutcome::Applied
        );
        let no_op_changes = [
            HubRefChange {
                ref_name: "main".into(),
                expected_sha: Some("off-update".into()),
                new_sha: Some("off-update".into()),
                message: "No-op main".into(),
            },
            HubRefChange {
                ref_name: "stable".into(),
                expected_sha: Some("stable".into()),
                new_sha: Some("stable".into()),
                message: "No-op stable".into(),
            },
        ];
        assert_eq!(
            store.change_refs_atomically(repo, &no_op_changes).unwrap(),
            HubRefBatchOutcome::Applied
        );
        let no_op_outbox_count: i64 = connection
            .query_row(
                "SELECT count(*) FROM shardline_hub_recovery_outbox",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let no_op_sequence_count: i64 = connection
            .query_row(
                "SELECT count(*) FROM shardline_hub_recovery_sequences",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!((no_op_outbox_count, no_op_sequence_count), (0, 0));
        let changes = [
            HubRefChange {
                ref_name: "feature".into(),
                expected_sha: None,
                new_sha: Some("feature-head".into()),
                message: "Feature".into(),
            },
            HubRefChange {
                ref_name: "main".into(),
                expected_sha: Some("off-update".into()),
                new_sha: Some("shadow-update".into()),
                message: "Main".into(),
            },
            HubRefChange {
                ref_name: "stable".into(),
                expected_sha: Some("stable".into()),
                new_sha: Some("stable".into()),
                message: "No-op stable".into(),
            },
        ];
        assert_eq!(
            store.change_refs_atomically(repo, &changes).unwrap(),
            HubRefBatchOutcome::Applied
        );
        let outbox: (i64, String, String) = connection
            .query_row(
                "SELECT domain_sequence, transaction_id, event_json FROM shardline_hub_recovery_outbox WHERE repo_id = ?1",
                [repo],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(outbox.0, 1);
        let event: shardline_reliability::HubRefBatchArchiveEvent =
            serde_json::from_str(&outbox.2).unwrap();
        assert_eq!(event.after.refs.len(), 2);
        assert_eq!(event.after.refs[0].ref_name, "feature");
        assert_eq!(event.after.refs[1].ref_name, "main");
        assert_eq!(event.after.deployment_id, "deploy-a");
        assert_eq!(event.operation.operation_id, outbox.1);
        event.verify_integrity().unwrap();
    }

    #[tokio::test]
    async fn prepared_ref_batch_preserves_revision_metadata_and_duplicate_sha_refs() {
        use crate::hub::{HubRefBatchOutcome, HubRefChange, HubRevision};
        use crate::{HubRecoveryMode, HubRecoveryOutboxStore};
        use shardline_reliability::HubRefBatchManifestReferenceV1;

        let (_storage, store) = make_store();
        let repo = "prepared-batch/repo";
        let deployment = "prepared-batch-deploy";
        store.create_repo(HubRepoType::Model, repo, false).unwrap();
        store
            .create_revision(repo, None, "base", "main", "Initial")
            .unwrap();
        store
            .set_hub_recovery_mode(HubRecoveryMode::Shadow, Some(deployment))
            .await
            .unwrap();

        let sha = "a".repeat(40);
        let revision = HubRevision {
            repo_id: repo.to_owned(),
            ref_name: "main".to_owned(),
            sha: sha.clone(),
            parent_sha: Some("base".to_owned()),
            message: Some("prepared batch".to_owned()),
            created_at_unix_seconds: 1234,
        };
        let digest = "b".repeat(64);
        let manifest = HubRefBatchManifestReferenceV1::new(
            deployment.to_owned(),
            repo.to_owned(),
            sha.clone(),
            digest.clone(),
            format!(
                "recovery/v1/{}/{}/versions/bb/{digest}",
                crate::hub_recovery::stable_id_segment(deployment),
                crate::hub_recovery::stable_id_segment(repo),
            ),
        )
        .unwrap();
        let changes = [
            HubRefChange {
                ref_name: "main".into(),
                expected_sha: Some("base".into()),
                new_sha: Some(sha.clone()),
                message: "prepared batch".into(),
            },
            HubRefChange {
                ref_name: "refs/heads/feature".into(),
                expected_sha: None,
                new_sha: Some(sha.clone()),
                message: "prepared batch".into(),
            },
        ];
        assert_eq!(
            store
                .change_refs_atomically_with_prepared_revisions(
                    repo,
                    &changes,
                    std::slice::from_ref(&revision),
                    std::slice::from_ref(&manifest),
                )
                .unwrap(),
            HubRefBatchOutcome::Applied
        );
        let stored = store.get_revision(repo, &sha).unwrap().unwrap();
        assert!(stored.matches_prepared(&revision));
        let refs = store.list_refs_bounded(repo, 10).unwrap().unwrap();
        assert_eq!(refs.len(), 2);
        let connection = open_hub_connection(store.root()).unwrap();
        let event_json: String = connection
            .query_row(
                "SELECT event_json FROM shardline_hub_recovery_outbox
                 WHERE repo_id = ?1 AND domain_sequence = 1",
                [repo],
                |row| row.get(0),
            )
            .unwrap();
        let event: shardline_reliability::HubRefBatchArchiveEvent =
            serde_json::from_str(&event_json).unwrap();
        assert_eq!(event.after.refs.len(), 2);
        assert_eq!(event.after.manifest_refs, [manifest]);

        let conflicting = HubRevision {
            created_at_unix_seconds: revision.created_at_unix_seconds + 1,
            ..revision
        };
        assert!(
            store
                .change_refs_atomically_with_prepared_revisions(
                    repo,
                    &[HubRefChange {
                        ref_name: "stable".into(),
                        expected_sha: None,
                        new_sha: Some(sha),
                        message: "prepared batch".into(),
                    }],
                    &[conflicting],
                    &[],
                )
                .is_err()
        );
        let sequence: i64 = connection
            .query_row(
                "SELECT last_sequence FROM shardline_hub_recovery_sequences WHERE repo_id = ?1",
                [repo],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(sequence, 1);
    }

    #[tokio::test]
    async fn hub_shadow_archive_consumer_verifies_object_before_advancing() {
        use crate::hub::{HubRefBatchOutcome, HubRefChange};
        use crate::{
            HubRecoveryMode, HubRecoveryOutboxStore, archive_next_hub_ref_event,
            put_hub_ref_state_checkpoint, read_hub_ref_archive_record,
            read_hub_ref_archive_record_with_previous, read_hub_ref_state_checkpoint,
        };
        use ed25519_dalek::SigningKey;
        use shardline_reliability::{
            HubArchiveSigner, HubRefBatchArchiveAnchor, HubRefBatchArchiveCheckpointPin,
        };
        use shardline_storage::LocalObjectStore;
        use std::num::NonZeroUsize;

        let (_storage, store) = make_store();
        let repo = format!("r{}", "x".repeat(1023));
        let deployment = "d".repeat(256);
        store.create_repo(HubRepoType::Model, &repo, false).unwrap();
        store
            .create_revision(&repo, None, "base", "main", "Initial")
            .unwrap();
        store
            .set_hub_recovery_mode(HubRecoveryMode::Shadow, Some(&deployment))
            .await
            .unwrap();
        assert_eq!(
            store.hub_recovery_mode().await.unwrap(),
            (HubRecoveryMode::Shadow, Some(deployment.clone()))
        );
        assert_eq!(
            store
                .change_refs_atomically(
                    &repo,
                    &[HubRefChange {
                        ref_name: "main".into(),
                        expected_sha: Some("base".into()),
                        new_sha: Some("next".into()),
                        message: "Next".into(),
                    }],
                )
                .unwrap(),
            HubRefBatchOutcome::Applied
        );
        let archive = LocalObjectStore::new(_storage.path().join("recovery-archive")).unwrap();
        assert_eq!(
            store
                .pending_hub_ref_repositories_after(None, NonZeroUsize::new(1).unwrap())
                .await
                .unwrap(),
            vec![repo.clone()]
        );
        assert_eq!(
            store
                .hub_repositories_after(None, NonZeroUsize::new(1).unwrap())
                .await
                .unwrap(),
            vec![repo.clone()]
        );
        let one = NonZeroUsize::new(1).unwrap();
        let pending = store
            .pending_hub_ref_backlog_after(None, one)
            .await
            .unwrap();
        assert_eq!(
            pending,
            vec![crate::HubRefArchiveBacklog {
                repository_id: repo.clone(),
                last_sequence: 1,
                last_archived_sequence: 0,
            }]
        );
        assert!(
            store
                .pending_hub_ref_backlog_after(Some(&repo), one)
                .await
                .unwrap()
                .is_empty()
        );
        let oversized = NonZeroUsize::new(crate::MAX_PENDING_REPOSITORY_PAGE + 1).unwrap();
        assert!(matches!(
            store.pending_hub_ref_backlog_after(None, oversized).await,
            Err(crate::HubRecoveryError::PageLimitExceeded)
        ));
        let unarchived_source = store.hub_ref_checkpoint_source(&repo).await.unwrap();
        assert_eq!(
            unarchived_source.deployment_id.as_deref(),
            Some(deployment.as_str())
        );
        assert_eq!(unarchived_source.committed_sequence, 1);
        assert_eq!(unarchived_source.archived_sequence, 0);
        assert_eq!(unarchived_source.last_archived_receipt_digest, None);
        assert_eq!(unarchived_source.refs[0].head_sha.as_deref(), Some("next"));
        let signer = HubArchiveSigner::new(SigningKey::from_bytes(&[23; 32]), "test-key").unwrap();
        let failing_mark = FailArchiveMarkOnce(&store);
        assert!(
            archive_next_hub_ref_event(&failing_mark, &archive, &repo, &signer)
                .await
                .is_err()
        );
        assert!(
            store
                .next_pending_hub_ref_event(&repo)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            put_hub_ref_state_checkpoint(&store, &archive, &repo, &signer)
                .await
                .is_err()
        );
        // Retry reuses the immutable object written before the injected crash.
        let object = archive_next_hub_ref_event(&store, &archive, &repo, &signer)
            .await
            .unwrap()
            .unwrap();
        let trusted_keys = signer.trusted_keys();
        let record = read_hub_ref_archive_record(&archive, &object, trusted_keys)
            .await
            .unwrap();
        assert_eq!(record.event.after.refs[0].head_sha.as_deref(), Some("next"));
        let archived_source = store.hub_ref_checkpoint_source(&repo).await.unwrap();
        assert_eq!(archived_source.committed_sequence, 1);
        assert_eq!(archived_source.archived_sequence, 1);
        assert_eq!(
            archived_source.last_archived_receipt_digest.as_deref(),
            Some(object.checksum_blake3())
        );
        let corruption_connection = open_hub_connection(store.root()).unwrap();
        let archived_at: i64 = corruption_connection
            .query_row(
                "SELECT archived_at_unix_seconds FROM shardline_hub_recovery_outbox
                 WHERE repo_id = ?1 AND domain_sequence = 1",
                [&repo],
                |row| row.get(0),
            )
            .unwrap();
        corruption_connection
            .execute(
                "UPDATE shardline_hub_recovery_outbox
                 SET archive_digest = NULL, archived_at_unix_seconds = NULL
                 WHERE repo_id = ?1 AND domain_sequence = 1",
                [&repo],
            )
            .unwrap();
        assert!(store.hub_ref_checkpoint_source(&repo).await.is_err());
        corruption_connection
            .execute(
                "UPDATE shardline_hub_recovery_outbox
                 SET archive_digest = ?1, archived_at_unix_seconds = ?2
                 WHERE repo_id = ?3 AND domain_sequence = 1",
                rusqlite::params![object.checksum_blake3(), archived_at, &repo],
            )
            .unwrap();
        let pin = HubRefBatchArchiveCheckpointPin::new(
            record.event.after.deployment_id.clone(),
            record.event.after.provider_id.clone(),
            record.event.after.tenant_id.clone(),
            record.event.after.repository_id.clone(),
            record.event.sequence,
            object.checksum_blake3().to_owned(),
        )
        .unwrap();
        let anchor = HubRefBatchArchiveAnchor::from_pinned_record(
            &record,
            trusted_keys,
            &pin,
            object.checksum_blake3(),
        )
        .unwrap();
        let checkpoint = put_hub_ref_state_checkpoint(&store, &archive, &repo, &signer)
            .await
            .unwrap();
        assert_eq!(checkpoint.state().archived_sequence, 1);
        assert_eq!(
            checkpoint.state().last_archived_receipt_digest.as_deref(),
            Some(object.checksum_blake3())
        );
        let checkpoint_record =
            read_hub_ref_state_checkpoint(&archive, checkpoint.read_pin(), trusted_keys)
                .await
                .unwrap();
        assert_eq!(checkpoint_record.state, *checkpoint.state());
        assert!(
            store
                .next_pending_hub_ref_event(&repo)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .change_refs_atomically(
                    &repo,
                    &[HubRefChange {
                        ref_name: "main".into(),
                        expected_sha: Some("next".into()),
                        new_sha: Some("chained".into()),
                        message: "Chained publication".into(),
                    }],
                )
                .unwrap(),
            HubRefBatchOutcome::Applied
        );
        let chained_object = archive_next_hub_ref_event(&store, &archive, &repo, &signer)
            .await
            .unwrap()
            .unwrap();
        let chained_record = read_hub_ref_archive_record_with_previous(
            &archive,
            &chained_object,
            trusted_keys,
            &anchor,
        )
        .await
        .unwrap();
        assert_eq!(chained_record.event.sequence, 2);
        assert_eq!(
            chained_record.event.after.refs[0].head_sha.as_deref(),
            Some("chained")
        );
        let chained_pin = HubRefBatchArchiveCheckpointPin::new(
            chained_record.event.after.deployment_id.clone(),
            chained_record.event.after.provider_id.clone(),
            chained_record.event.after.tenant_id.clone(),
            chained_record.event.after.repository_id.clone(),
            chained_record.event.sequence,
            chained_object.checksum_blake3().to_owned(),
        )
        .unwrap();
        let chained_anchor = HubRefBatchArchiveAnchor::from_pinned_record(
            &chained_record,
            trusted_keys,
            &chained_pin,
            chained_object.checksum_blake3(),
        )
        .unwrap();
        assert_eq!(
            store
                .change_refs_atomically(
                    &repo,
                    &[HubRefChange {
                        ref_name: "main".into(),
                        expected_sha: Some("chained".into()),
                        new_sha: Some("third".into()),
                        message: "Third publication".into(),
                    }],
                )
                .unwrap(),
            HubRefBatchOutcome::Applied
        );
        let chained_path = archive.path_for_key(chained_object.key());
        let chained_bytes = std::fs::read(&chained_path).unwrap();
        std::fs::remove_file(&chained_path).unwrap();
        assert!(
            archive_next_hub_ref_event(&store, &archive, &repo, &signer)
                .await
                .is_err()
        );
        assert!(
            store
                .next_pending_hub_ref_event(&repo)
                .await
                .unwrap()
                .is_some()
        );
        std::fs::write(&chained_path, chained_bytes).unwrap();
        let third_object = archive_next_hub_ref_event(&store, &archive, &repo, &signer)
            .await
            .unwrap()
            .unwrap();
        let third_record = read_hub_ref_archive_record_with_previous(
            &archive,
            &third_object,
            trusted_keys,
            &chained_anchor,
        )
        .await
        .unwrap();
        assert_eq!(third_record.event.sequence, 3);
        assert_eq!(
            third_record.event.after.refs[0].head_sha.as_deref(),
            Some("third")
        );
        assert!(
            store
                .next_pending_hub_ref_event(&repo)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .pending_hub_ref_repositories_after(None, NonZeroUsize::new(1).unwrap())
                .await
                .unwrap()
                .is_empty()
        );
        let final_checkpoint = put_hub_ref_state_checkpoint(&store, &archive, &repo, &signer)
            .await
            .unwrap();
        // A pinned earlier history must ignore later receipts and checkpoint objects.
        crate::verify_hub_ref_checkpoint_archive(&archive, checkpoint.read_pin(), trusted_keys, 1)
            .await
            .unwrap();
        assert!(
            crate::verify_hub_ref_checkpoint_archive(
                &archive,
                final_checkpoint.read_pin(),
                trusted_keys,
                2
            )
            .await
            .is_err()
        );
        crate::verify_hub_ref_checkpoint_archive(
            &archive,
            final_checkpoint.read_pin(),
            trusted_keys,
            3,
        )
        .await
        .unwrap();
        let duplicate =
            crate::hub_recovery::hub_ref_archive_key(&deployment, &repo, 2, &"a".repeat(64))
                .unwrap();
        let duplicate_path = archive.path_for_key(&duplicate);
        std::fs::write(&duplicate_path, b"ambiguous").unwrap();
        assert!(
            crate::verify_hub_ref_checkpoint_archive(
                &archive,
                final_checkpoint.read_pin(),
                trusted_keys,
                3
            )
            .await
            .is_err()
        );
        std::fs::remove_file(duplicate_path).unwrap();
        let digests = [
            object.checksum_blake3(),
            chained_object.checksum_blake3(),
            third_object.checksum_blake3(),
        ];
        let verify = |inventory| {
            crate::verify_hub_ref_checkpoint_history(
                &archive,
                final_checkpoint.read_pin(),
                trusted_keys,
                inventory,
            )
        };
        assert_eq!(
            verify(digests.as_slice().iter().copied())
                .await
                .unwrap()
                .state,
            *final_checkpoint.state()
        );
        let reversed = [digests[1], digests[0], digests[2]];
        let extra = [digests[0], digests[1], digests[2], digests[2]];
        let wrong_terminal = [digests[0], digests[1], digests[0]];
        for invalid in [
            &digests[..2],
            &reversed[..],
            &extra[..],
            &wrong_terminal[..],
        ] {
            assert!(verify(invalid.iter().copied()).await.is_err());
        }
        let connection = open_hub_connection(store.root()).unwrap();
        connection
            .execute(
                "UPDATE shardline_hub_recovery_sequences SET last_sequence = 4 WHERE repo_id = ?1",
                [&repo],
            )
            .unwrap();
        assert!(store.next_pending_hub_ref_event(&repo).await.is_err());
        std::fs::write(archive.path_for_key(object.key()), b"corrupted archive").unwrap();
        // Terminal verification still succeeds when only an earlier receipt is damaged.
        read_hub_ref_state_checkpoint(&archive, final_checkpoint.read_pin(), trusted_keys)
            .await
            .unwrap();
        assert!(verify(digests.iter().copied()).await.is_err());
        assert!(
            read_hub_ref_archive_record(&archive, &object, trusted_keys)
                .await
                .is_err()
        );
        store
            .set_hub_recovery_mode(HubRecoveryMode::Off, None)
            .await
            .unwrap();
        assert!(
            store
                .set_hub_recovery_mode(HubRecoveryMode::Shadow, Some("deploy-archive"))
                .await
                .is_err()
        );
    }

    async fn shadow_fixture(
        repo: &str,
    ) -> (
        shardline_test_support::TempStorage,
        LocalIndexStore,
        shardline_storage::LocalObjectStore,
    ) {
        use crate::{HubRecoveryMode, HubRecoveryOutboxStore};

        let (storage, store) = make_store();
        store.create_repo(HubRepoType::Model, repo, false).unwrap();
        store
            .create_revision(repo, None, "base", "main", "Initial")
            .unwrap();
        store
            .set_hub_recovery_mode(HubRecoveryMode::Shadow, Some("deploy"))
            .await
            .unwrap();
        let archive =
            shardline_storage::LocalObjectStore::new(storage.path().join("archive")).unwrap();
        (storage, store, archive)
    }

    fn move_main(store: &LocalIndexStore, repo: &str, old: &str, new: &str) {
        use crate::hub::{HubRefBatchOutcome, HubRefChange};

        assert_eq!(
            store
                .change_refs_atomically(
                    repo,
                    &[HubRefChange {
                        ref_name: "main".into(),
                        expected_sha: Some(old.into()),
                        new_sha: Some(new.into()),
                        message: "Move main".into(),
                    }],
                )
                .unwrap(),
            HubRefBatchOutcome::Applied
        );
    }

    fn archive_signer(key_id: &str, seed: u8) -> shardline_reliability::HubArchiveSigner {
        shardline_reliability::HubArchiveSigner::new(
            ed25519_dalek::SigningKey::from_bytes(&[seed; 32]),
            key_id,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn rotated_signer_extends_history_only_when_it_trusts_the_retired_key() {
        use crate::{
            archive_next_hub_ref_event, put_hub_ref_state_checkpoint,
            verify_hub_ref_checkpoint_archive,
        };

        let repo = "rotation/repo";
        let (_storage, store, archive) = shadow_fixture(repo).await;
        let retired = archive_signer("k1", 1);
        move_main(&store, repo, "base", "one");
        archive_next_hub_ref_event(&store, &archive, repo, &retired)
            .await
            .unwrap()
            .unwrap();
        move_main(&store, repo, "one", "two");

        let mut current = archive_signer("k2", 2);
        assert!(
            archive_next_hub_ref_event(&store, &archive, repo, &current)
                .await
                .is_err()
        );
        current
            .trust_key("k1", retired.signing_key().verifying_key())
            .unwrap();
        archive_next_hub_ref_event(&store, &archive, repo, &current)
            .await
            .unwrap()
            .unwrap();
        let checkpoint = put_hub_ref_state_checkpoint(&store, &archive, repo, &current)
            .await
            .unwrap();
        assert_eq!(checkpoint.read_pin().archived_sequence(), 2);
        verify_hub_ref_checkpoint_archive(
            &archive,
            checkpoint.read_pin(),
            current.trusted_keys(),
            2,
        )
        .await
        .unwrap();
        assert!(
            verify_hub_ref_checkpoint_archive(
                &archive,
                checkpoint.read_pin(),
                archive_signer("k2", 2).trusted_keys(),
                2,
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn retry_under_another_key_leaves_a_verifiable_duplicate_receipt() {
        use crate::{
            archive_next_hub_ref_event, put_hub_ref_archive_record, put_hub_ref_state_checkpoint,
            verify_hub_ref_checkpoint_archive,
        };

        let repo = "duplicate/repo";
        let (_storage, store, archive) = shadow_fixture(repo).await;
        let retired = archive_signer("k1", 1);
        let mut current = archive_signer("k2", 2);
        current
            .trust_key("k1", retired.signing_key().verifying_key())
            .unwrap();
        for (old, new) in [("base", "one"), ("one", "two")] {
            move_main(&store, repo, old, new);
            // The receipt reaches the archive but its SQL mark is lost.
            assert!(
                archive_next_hub_ref_event(&FailArchiveMarkOnce(&store), &archive, repo, &retired)
                    .await
                    .is_err()
            );
            // The retry trusts the old signer but signs its own copy. Only the
            // first receipt has a predecessor the retired signer can read.
            let retry = if new == "one" { &retired } else { &current };
            archive_next_hub_ref_event(&store, &archive, repo, retry)
                .await
                .unwrap()
                .unwrap();
        }
        let checkpoint = put_hub_ref_state_checkpoint(&store, &archive, repo, &current)
            .await
            .unwrap();
        let verify = |limit| {
            verify_hub_ref_checkpoint_archive(
                &archive,
                checkpoint.read_pin(),
                current.trusted_keys(),
                limit,
            )
        };
        verify(3).await.unwrap();
        // The bound covers retained candidates, not only sequence numbers.
        assert!(matches!(
            verify(2).await,
            Err(crate::HubRecoveryError::RecordTooLarge)
        ));

        // An authentic receipt for a different event is still a conflict.
        let conflicting = crate::hub_recovery::build_hub_ref_batch_event(
            "deploy",
            repo,
            1,
            &crate::hub_recovery::hub_ref_transaction_id(repo, 1),
            &[crate::hub::HubRefChange {
                ref_name: "main".into(),
                expected_sha: Some("base".into()),
                new_sha: Some("forged".into()),
                message: String::new(),
            }],
            &[],
        )
        .unwrap();
        put_hub_ref_archive_record(&archive, conflicting, &current)
            .await
            .unwrap();
        assert!(matches!(
            verify(10).await,
            Err(crate::HubRecoveryError::IntegrityMismatch | crate::HubRecoveryError::Evidence(_))
        ));
    }

    #[tokio::test]
    async fn hub_shadow_records_the_complete_ref_lifecycle() {
        let (_storage, store) = make_store();
        crate::hub_recovery::lifecycle_tests::contract(&store).await;
        let connection = open_hub_connection(store.root()).unwrap();
        let (rows, latest): (i64, i64) = connection
            .query_row(
                "SELECT count(*), max(domain_sequence) FROM shardline_hub_recovery_outbox",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((rows, latest), (1, 17), "only the chain anchor remains");
        let plan: String = connection
            .query_row(
                "EXPLAIN QUERY PLAN SELECT repo_id FROM shardline_hub_recovery_sequences
                 WHERE last_sequence > last_archived_sequence ORDER BY repo_id LIMIT 16",
                [],
                |row| row.get(3),
            )
            .unwrap();
        assert!(
            plan.contains("shardline_hub_recovery_pending_sequences_idx"),
            "{plan}"
        );
    }

    #[tokio::test]
    async fn prepared_revision_and_manifest_reference_commit_atomically() {
        use crate::{HubRecoveryMode, HubRecoveryOutboxStore};
        use shardline_reliability::HubRefBatchManifestReferenceV1;

        let (_storage, store) = make_store();
        let repo = "outbox/prepared-manifest";
        store.create_repo(HubRepoType::Model, repo, false).unwrap();
        store
            .create_revision(repo, None, "base", "main", "Initial")
            .unwrap();
        let prepared = HubRevision {
            repo_id: repo.to_owned(),
            ref_name: "main".to_owned(),
            sha: "b".repeat(40),
            parent_sha: Some("base".to_owned()),
            message: Some("prepared publication".to_owned()),
            created_at_unix_seconds: 1234,
        };
        let digest = "a".repeat(64);
        let manifest = HubRefBatchManifestReferenceV1::new(
            "deploy-manifest".to_owned(),
            repo.to_owned(),
            prepared.sha.clone(),
            digest.clone(),
            format!(
                "recovery/v1/{}/{}/versions/aa/{digest}",
                crate::hub_recovery::stable_id_segment("deploy-manifest"),
                crate::hub_recovery::stable_id_segment(repo),
            ),
        )
        .unwrap();

        // A route cannot publish a manifest ref while the authoritative mode is OFF.
        assert!(
            store
                .publish_prepared_revision_with_manifests(
                    &prepared,
                    std::slice::from_ref(&manifest)
                )
                .is_err()
        );
        let connection = open_hub_connection(store.root()).unwrap();
        let head: String = connection
            .query_row(
                "SELECT sha FROM shardline_hub_refs WHERE repo_id = ?1 AND ref_name = 'main'",
                [repo],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(head, "base");

        store
            .set_hub_recovery_mode(HubRecoveryMode::Shadow, Some("deploy-manifest"))
            .await
            .unwrap();
        assert!(matches!(
            store
                .publish_prepared_revision_with_manifests(
                    &prepared,
                    std::slice::from_ref(&manifest)
                )
                .unwrap(),
            HubRefUpdateOutcome::Updated(_)
        ));
        let revision = store.get_revision(repo, &prepared.sha).unwrap().unwrap();
        assert!(revision.matches_prepared(&prepared));
        let pending = store
            .next_pending_hub_ref_event(repo)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.event.after.manifest_refs, vec![manifest]);
        assert_eq!(
            pending.event.after.refs[0].head_sha.as_deref(),
            Some(prepared.sha.as_str())
        );
    }

    #[test]
    fn hub_shadow_outbox_failure_rolls_back_ref_publication() {
        use crate::hub::HubRefChange;

        let (_storage, store) = make_store();
        let repo = "outbox/rollback";
        store.create_repo(HubRepoType::Model, repo, false).unwrap();
        store
            .create_revision(repo, None, "base", "main", "Initial")
            .unwrap();
        let connection = open_hub_connection(store.root()).unwrap();
        connection
            .execute(
                "UPDATE shardline_hub_recovery_config SET mode = 'shadow', deployment_id = 'deploy-rollback' WHERE singleton_id = 1",
                [],
            )
            .unwrap();
        connection
            .execute_batch(
                "CREATE TRIGGER reject_recovery_event BEFORE INSERT ON shardline_hub_recovery_outbox
                 BEGIN SELECT RAISE(ABORT, 'injected outbox failure'); END;",
            )
            .unwrap();
        let result = store.change_refs_atomically(
            repo,
            &[HubRefChange {
                ref_name: "main".into(),
                expected_sha: Some("base".into()),
                new_sha: Some("must-not-publish".into()),
                message: "Rejected by outbox".into(),
            }],
        );
        assert!(result.is_err());
        assert_eq!(
            store.resolve_revision(repo, "main").unwrap().as_deref(),
            Some("base")
        );
        let sequence_count: i64 = connection
            .query_row(
                "SELECT count(*) FROM shardline_hub_recovery_sequences WHERE repo_id = ?1",
                [repo],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(sequence_count, 0);
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("local sqlite metadata operation failed")
        );
    }

    #[test]
    fn atomic_ref_batch_storage_failure_rolls_back_evidence_and_refs() {
        use crate::hub::{HubRefBatchOutcome, HubRefChange};
        let (_storage, store) = make_store();
        let repo = "atomic/failure";
        store.create_repo(HubRepoType::Model, repo, false).unwrap();
        store
            .create_revision(repo, None, "old", "main", "Initial")
            .unwrap();
        let connection = open_hub_connection(store.root()).unwrap();
        let before: i64 = connection
            .query_row(
                "SELECT count(*) FROM shardline_reliability_events",
                [],
                |row| row.get(0),
            )
            .unwrap();
        connection.execute_batch("CREATE TRIGGER atomic_ref_failure BEFORE INSERT ON shardline_hub_refs WHEN NEW.ref_name = 'reject' BEGIN SELECT RAISE(ABORT, 'injected ref failure'); END;").unwrap();
        let changes = [
            HubRefChange {
                ref_name: "main".into(),
                expected_sha: Some("old".into()),
                new_sha: Some("next".into()),
                message: "Next".into(),
            },
            HubRefChange {
                ref_name: "reject".into(),
                expected_sha: None,
                new_sha: Some("new".into()),
                message: "New".into(),
            },
        ];
        let result = store.change_refs_atomically(repo, &changes);
        connection
            .execute_batch("DROP TRIGGER atomic_ref_failure")
            .unwrap();
        assert!(result.is_err());
        let after: i64 = connection
            .query_row(
                "SELECT count(*) FROM shardline_reliability_events",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(before, after);
        assert_eq!(
            store.resolve_revision(repo, "main").unwrap().as_deref(),
            Some("old")
        );
        assert_eq!(store.get_repo(repo).unwrap().unwrap().default_branch, "old");
        assert!(store.get_revision(repo, "next").unwrap().is_none());
        assert!(store.resolve_revision(repo, "reject").unwrap().is_none());
        assert_eq!(
            store.change_refs_atomically(repo, &changes).unwrap(),
            HubRefBatchOutcome::Applied
        );
        assert_eq!(store.list_refs(repo).unwrap().len(), 2);
        // Boxed stores must forward the batch primitive, rather than the
        // compatibility default for third-party stores.
        let boxed = BoxedHubStore::from_store(store);
        assert_eq!(
            boxed.change_refs_atomically(repo, &[]).unwrap(),
            HubRefBatchOutcome::Applied
        );
    }

    fn make_store() -> (shardline_test_support::TempStorage, LocalIndexStore) {
        let ts = shardline_test_support::TempStorage::new();
        let root = ts.path();

        // Manually create database and apply hub migrations.
        // We cannot use LocalIndexStore::new() on macOS because it uses
        // SQLITE_OPEN_NOFOLLOW and /var/folders/... contains symlinks.
        let db_path = root.join("metadata.sqlite3");
        let conn = Connection::open(&db_path).expect("open sqlite");
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS shardline_hub_repos (
                repo_id TEXT PRIMARY KEY,
                repo_type TEXT NOT NULL CHECK (repo_type IN ('model', 'dataset', 'space')),
                private INTEGER NOT NULL DEFAULT 0 CHECK (private IN (0, 1)),
                default_branch TEXT NOT NULL,
                created_at_unix_seconds INTEGER NOT NULL CHECK (created_at_unix_seconds >= 0),
                updated_at_unix_seconds INTEGER NOT NULL CHECK (updated_at_unix_seconds >= 0)
            );
            CREATE TABLE IF NOT EXISTS shardline_hub_revisions (
                repo_id TEXT NOT NULL,
                ref_name TEXT NOT NULL,
                sha TEXT NOT NULL,
                parent_sha TEXT,
                message TEXT,
                created_at_unix_seconds INTEGER NOT NULL CHECK (created_at_unix_seconds >= 0),
                PRIMARY KEY (repo_id, sha),
                FOREIGN KEY (repo_id) REFERENCES shardline_hub_repos(repo_id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS shardline_hub_revisions_repo_ref_idx
                ON shardline_hub_revisions (repo_id, ref_name);
            CREATE TABLE IF NOT EXISTS shardline_hub_refs (
                repo_id TEXT NOT NULL,
                ref_name TEXT NOT NULL,
                sha TEXT NOT NULL,
                PRIMARY KEY (repo_id, ref_name),
                FOREIGN KEY (repo_id) REFERENCES shardline_hub_repos(repo_id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS shardline_hub_file_entries (
                commit_sha TEXT NOT NULL,
                path TEXT NOT NULL,
                size INTEGER NOT NULL CHECK (size >= 0),
                sha TEXT NOT NULL,
                is_lfs INTEGER NOT NULL DEFAULT 0 CHECK (is_lfs IN (0, 1)),
                PRIMARY KEY (commit_sha, path)
            );
            CREATE TABLE IF NOT EXISTS shardline_hub_webhooks (
                id TEXT PRIMARY KEY,
                repo_id TEXT NOT NULL,
                url TEXT NOT NULL,
                events TEXT NOT NULL DEFAULT 'push',
                secret TEXT,
                active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
                created_at_unix_seconds INTEGER NOT NULL CHECK (created_at_unix_seconds >= 0),
                FOREIGN KEY (repo_id) REFERENCES shardline_hub_repos(repo_id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS shardline_hub_webhooks_repo_idx ON shardline_hub_webhooks (repo_id);",
        )
        .expect("create hub tables");
        drop(conn);
        ensure_hub_tables(root).expect("create reliability evidence table");

        let store = LocalIndexStore::open(root.to_path_buf());
        (ts, store)
    }

    #[test]
    fn create_and_get_repo() {
        let (_ts, store) = make_store();

        let repo = store
            .create_repo(HubRepoType::Model, "org/model", false)
            .expect("create_repo");

        assert_eq!(repo.repo_id, "org/model");
        assert_eq!(repo.repo_type, HubRepoType::Model);
        assert!(!repo.private);

        let fetched = store.get_repo("org/model").expect("get_repo");
        assert!(fetched.is_some());
        let fetched = fetched.unwrap();
        assert_eq!(fetched.repo_id, "org/model");
        assert_eq!(fetched.repo_type, HubRepoType::Model);
    }

    #[test]
    fn list_refs_rejects_tampered_metadata_commit_evidence() {
        let (ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "tamper-test", false)
            .expect("create repo");

        let connection = Connection::open(ts.path().join("metadata.sqlite3")).expect("open");
        connection
            .execute(
                "UPDATE shardline_reliability_events
                 SET event_json = '{\"tampered\":true}'
                 WHERE operation_kind = 'MetadataCommit'",
                [],
            )
            .expect("tamper evidence");

        assert!(store.list_refs("tamper-test").is_err());
        assert!(store.get_repo("tamper-test").is_err());
        assert!(store.list_repos().is_err());
        assert!(store.search_repos(None, "tamper-test", 10).is_err());
    }

    #[test]
    fn resolve_revision_rejects_tampered_metadata_commit_evidence() {
        let (ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "resolve-tamper-test", false)
            .expect("create repo");

        let connection = Connection::open(ts.path().join("metadata.sqlite3")).expect("open");
        connection
            .execute(
                "UPDATE shardline_reliability_events
                 SET event_json = '{\"tampered\":true}'
                 WHERE operation_kind = 'MetadataCommit'",
                [],
            )
            .expect("tamper evidence");

        assert!(
            store
                .resolve_revision("resolve-tamper-test", "main")
                .is_err()
        );
    }

    #[test]
    fn resolve_revision_rejects_missing_metadata_commit_baseline() {
        let (ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "resolve-repair-test", false)
            .expect("create repo");

        let connection = Connection::open(ts.path().join("metadata.sqlite3")).expect("open");
        connection
            .execute(
                "DELETE FROM shardline_reliability_events
                 WHERE operation_kind = 'MetadataCommit'",
                [],
            )
            .expect("remove evidence");
        drop(connection);

        assert!(
            store
                .resolve_revision("resolve-repair-test", "main")
                .is_err()
        );

        let repaired = Connection::open(ts.path().join("metadata.sqlite3")).expect("open");
        let count: i64 = repaired
            .query_row(
                "SELECT COUNT(*) FROM shardline_reliability_events
                 WHERE operation_kind = 'MetadataCommit'",
                [],
                |row| row.get(0),
            )
            .expect("count evidence");
        assert_eq!(count, 0);
    }

    #[test]
    fn list_refs_rejects_missing_metadata_commit_baseline() {
        let (ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "list-repair-test", false)
            .expect("create repo");

        let connection = Connection::open(ts.path().join("metadata.sqlite3")).expect("open");
        connection
            .execute(
                "DELETE FROM shardline_reliability_events
                 WHERE operation_kind = 'MetadataCommit'",
                [],
            )
            .expect("remove evidence");
        drop(connection);

        assert!(store.list_refs("list-repair-test").is_err());
        assert!(store.list_repos().is_err());
        assert!(store.search_repos(None, "list-repair-test", 10).is_err());

        let repaired = Connection::open(ts.path().join("metadata.sqlite3")).expect("open");
        let count: i64 = repaired
            .query_row(
                "SELECT COUNT(*) FROM shardline_reliability_events
                 WHERE operation_kind = 'MetadataCommit'",
                [],
                |row| row.get(0),
            )
            .expect("count evidence");
        assert_eq!(count, 0);
    }

    #[test]
    fn get_repo_returns_none_for_missing() {
        let (_ts, store) = make_store();
        let result = store.get_repo("nope/nope").expect("get_repo");
        assert!(result.is_none());
    }

    #[test]
    fn list_repos_is_empty_initially() {
        let (_ts, store) = make_store();
        let repos = store.list_repos().expect("list_repos");
        assert!(repos.is_empty());
    }

    #[test]
    fn list_repos_returns_all_in_alphabetical_order() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Space, "z/space", false)
            .unwrap();
        store
            .create_repo(HubRepoType::Model, "a/model", false)
            .unwrap();
        store
            .create_repo(HubRepoType::Dataset, "m/dataset", false)
            .unwrap();

        let repos = store.list_repos().expect("list_repos");
        assert_eq!(repos.len(), 3);
        assert_eq!(repos[0].repo_id, "a/model");
        assert_eq!(repos[1].repo_id, "m/dataset");
        assert_eq!(repos[2].repo_id, "z/space");
    }

    #[test]
    fn search_repos_by_name_prefix() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model-a", false)
            .unwrap();
        store
            .create_repo(HubRepoType::Model, "org/model-b", false)
            .unwrap();
        store
            .create_repo(HubRepoType::Dataset, "org/dataset", false)
            .unwrap();
        store
            .create_repo(HubRepoType::Model, "other/model", false)
            .unwrap();

        let results = store.search_repos(None, "org/", 10).unwrap();
        assert_eq!(results.len(), 3);
        assert!(results.iter().all(|r| r.repo_id.starts_with("org/")));
    }

    #[test]
    fn search_repos_by_type_filter() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "a/model", false)
            .unwrap();
        store
            .create_repo(HubRepoType::Dataset, "b/dataset", false)
            .unwrap();
        store
            .create_repo(HubRepoType::Model, "c/model", false)
            .unwrap();

        let results = store
            .search_repos(Some(HubRepoType::Model), "", 10)
            .unwrap();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|r| r.repo_type == HubRepoType::Model));
    }

    #[test]
    fn search_repos_respects_limit() {
        let (_ts, store) = make_store();
        for i in 0..10 {
            store
                .create_repo(HubRepoType::Model, &format!("repo-{i:02}"), false)
                .unwrap();
        }

        let results = store.search_repos(None, "repo-", 3).unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].repo_id, "repo-00");
        assert_eq!(results[2].repo_id, "repo-02");
    }

    #[test]
    fn create_repo_duplicate_fails() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();
        let result = store.create_repo(HubRepoType::Dataset, "org/model", true);
        assert!(result.is_err());
    }

    #[test]
    fn create_repo_stores_private_flag() {
        let (_ts, store) = make_store();
        let repo = store
            .create_repo(HubRepoType::Dataset, "org/private", true)
            .unwrap();
        assert!(repo.private);

        let fetched = store.get_repo("org/private").unwrap().unwrap();
        assert!(fetched.private);
    }

    #[test]
    fn create_repo_all_repo_types() {
        let (_ts, store) = make_store();

        let model = store.create_repo(HubRepoType::Model, "m1", false).unwrap();
        assert_eq!(model.repo_type, HubRepoType::Model);

        let ds = store
            .create_repo(HubRepoType::Dataset, "d1", false)
            .unwrap();
        assert_eq!(ds.repo_type, HubRepoType::Dataset);

        let space = store.create_repo(HubRepoType::Space, "s1", false).unwrap();
        assert_eq!(space.repo_type, HubRepoType::Space);
    }

    #[test]
    fn create_revision_initial_no_parent() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let rev = store
            .create_revision("org/model", None, "abc123", "main", "initial commit")
            .expect("create_revision");

        assert_eq!(rev.sha, "abc123");
        assert_eq!(rev.ref_name, "main");
        assert!(rev.parent_sha.is_none());
        assert_eq!(rev.message.as_deref(), Some("initial commit"));
        let boxed = BoxedHubStore::from_store(store);
        let loaded = boxed.get_revision("org/model", "abc123").unwrap().unwrap();
        assert_eq!(
            (
                loaded.repo_id,
                loaded.sha,
                loaded.parent_sha,
                loaded.message,
                loaded.created_at_unix_seconds
            ),
            (
                rev.repo_id,
                rev.sha,
                rev.parent_sha,
                rev.message,
                rev.created_at_unix_seconds
            )
        );
        assert!(
            boxed
                .get_revision("other/model", "abc123")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn create_revision_with_parent_succeeds() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";
        let rev2 = store
            .create_revision(
                "org/model",
                Some(initial_sha),
                "def456",
                "main",
                "second commit",
            )
            .expect("create_revision with parent");

        assert_eq!(rev2.parent_sha.as_deref(), Some(initial_sha));
        assert_eq!(rev2.sha, "def456");
    }

    #[test]
    fn create_revision_wrong_parent_fails() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let result = store.create_revision(
            "org/model",
            Some("wrong_sha"),
            "def456",
            "main",
            "should fail",
        );
        assert!(result.is_err());
    }

    #[test]
    fn create_revision_on_nonexistent_repo_fails() {
        let (_ts, store) = make_store();
        let result = store.create_revision("nope", None, "abc", "main", "msg");
        assert!(result.is_err());
    }

    #[test]
    fn list_revisions_returns_all_revisions() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();
        let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";

        store
            .create_revision("org/model", Some(initial_sha), "aaa", "main", "first")
            .unwrap();
        store
            .create_revision("org/model", Some("aaa"), "bbb", "main", "second")
            .unwrap();
        store
            .create_revision("org/model", Some("bbb"), "ccc", "dev", "third")
            .unwrap();

        let revs = store.list_revisions("org/model").expect("list_revisions");
        assert_eq!(revs.len(), 4); // 1 initial + 3 added
        // All SHAs present
        let shas: Vec<&str> = revs.iter().map(|r| r.sha.as_str()).collect();
        assert!(shas.contains(&"aaa"));
        assert!(shas.contains(&"bbb"));
        assert!(shas.contains(&"ccc"));
        assert!(shas.contains(&initial_sha));
    }

    #[test]
    fn resolve_revision_main_returns_default_branch() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let sha = store
            .resolve_revision("org/model", "main")
            .expect("resolve main");
        assert!(sha.is_some());
        // default_branch is the initial empty tree sha
        assert_eq!(sha.unwrap(), "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3");
    }

    #[test]
    fn resolve_revision_empty_string_returns_head() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let sha = store
            .resolve_revision("org/model", "")
            .expect("resolve empty");
        assert!(sha.is_some());
    }

    #[test]
    fn delete_ref_removes_only_the_active_ref_and_preserves_commit_history() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();
        let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";
        store
            .create_revision(
                "org/model",
                Some(initial_sha),
                "feature-sha",
                "feature",
                "feature commit",
            )
            .unwrap();
        let connection = open_hub_connection(store.root()).unwrap();
        connection
            .execute(
                "UPDATE shardline_hub_recovery_config SET mode = 'shadow', deployment_id = 'delete-test-deployment' WHERE singleton_id = 1",
                [],
            )
            .unwrap();

        assert_eq!(
            store
                .resolve_revision("org/model", "refs/heads/feature")
                .unwrap(),
            Some("feature-sha".to_owned())
        );
        assert!(
            store
                .list_refs("org/model")
                .unwrap()
                .iter()
                .any(|reference| reference.ref_name == "feature")
        );

        store
            .delete_ref("org/model", "refs/heads/feature", "feature-sha")
            .unwrap();

        let event_json: String = connection
            .query_row(
                "SELECT event_json FROM shardline_hub_recovery_outbox WHERE repo_id = ?1 AND domain_sequence = 1",
                ["org/model"],
                |row| row.get(0),
            )
            .unwrap();
        let event: shardline_reliability::HubRefBatchArchiveEvent =
            serde_json::from_str(&event_json).unwrap();
        assert_eq!(
            event.before.refs[0].head_sha.as_deref(),
            Some("feature-sha")
        );
        assert_eq!(event.after.refs[0].head_sha, None);
        assert!(
            store
                .delete_ref("org/model", "feature", "feature-sha")
                .is_err()
        );
        let last_sequence: i64 = connection
            .query_row(
                "SELECT last_sequence FROM shardline_hub_recovery_sequences WHERE repo_id = ?1",
                ["org/model"],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            last_sequence, 1,
            "stale delete must not allocate a sequence"
        );

        assert_eq!(
            store.resolve_revision("org/model", "feature").unwrap(),
            None,
            "deleted branch must no longer resolve"
        );
        assert_eq!(
            store.resolve_revision("org/model", "feature-sha").unwrap(),
            Some("feature-sha".to_owned()),
            "ref deletion must retain immutable commit history"
        );
        assert!(
            !store
                .list_refs("org/model")
                .unwrap()
                .iter()
                .any(|reference| reference.ref_name == "feature")
        );
    }

    #[test]
    fn delete_ref_rejects_stale_and_default_branch_requests() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();
        let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";
        store
            .create_revision(
                "org/model",
                Some(initial_sha),
                "feature-sha",
                "feature",
                "feature commit",
            )
            .unwrap();

        assert!(
            store
                .delete_ref("org/model", "feature", "stale-sha")
                .is_err()
        );
        assert_eq!(
            store.resolve_revision("org/model", "feature").unwrap(),
            Some("feature-sha".to_owned()),
            "stale deletion must not alter the branch"
        );
        assert!(
            store
                .delete_ref("org/model", "refs/heads/main", initial_sha)
                .is_err()
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn generated_ref_operations_preserve_active_ref_and_history_invariants(
            operations in prop::collection::vec((0u8..4, 0u8..8), 1..32),
        ) {
            let (_ts, store) = make_store();
            let repo_id = "org/generated-ref-operations";
            let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";
            store.create_repo(HubRepoType::Model, repo_id, false).unwrap();

            let mut expected_refs = BTreeMap::from([("main".to_owned(), initial_sha.to_owned())]);
            let mut known_branches = BTreeMap::new();

            for (step, (operation, branch_id)) in operations.iter().copied().enumerate() {
                let branch = format!("feature-{branch_id}");
                match operation {
                    // Create or advance a branch. Recreating a deleted branch is
                    // valid because its parent remains immutable history.
                    0 => {
                        let parent = expected_refs
                            .get(&branch)
                            .map(String::as_str)
                            .unwrap_or(initial_sha);
                        let sha = format!("generated-{branch_id}-{step}");
                        store
                            .create_revision(
                                repo_id,
                                Some(parent),
                                &sha,
                                &format!("refs/heads/{branch}"),
                                "generated property-test commit",
                            )
                            .unwrap();
                        expected_refs.insert(branch.clone(), sha.clone());
                        known_branches.insert(branch.clone(), sha);
                    }
                    // A compare-and-delete with the current target removes only
                    // the active ref and retains the commit for SHA resolution.
                    1 => {
                        if let Some(current_sha) = expected_refs.get(&branch).cloned() {
                            store
                                .delete_ref(repo_id, &format!("refs/heads/{branch}"), &current_sha)
                                .unwrap();
                            expected_refs.remove(&branch);
                            prop_assert_eq!(
                                store.resolve_revision(repo_id, &branch).unwrap(),
                                None,
                            );
                            prop_assert_eq!(
                                store.resolve_revision(repo_id, &current_sha).unwrap(),
                                Some(current_sha),
                            );
                        }
                    }
                    // Stale compare-and-delete requests must have no effect.
                    2 => {
                        let stale_sha = format!("stale-{step}");
                        prop_assert!(
                            store
                                .delete_ref(repo_id, &branch, &stale_sha)
                                .is_err(),
                        );
                    }
                    // The default branch is protected regardless of its target.
                    _ => {
                        let main_sha = expected_refs.get("main").unwrap();
                        prop_assert!(store.delete_ref(repo_id, "main", main_sha).is_err());
                    }
                }

                let actual_refs = store
                    .list_refs(repo_id)
                    .unwrap()
                    .into_iter()
                    .map(|reference| (reference.ref_name, reference.sha))
                    .collect::<BTreeMap<_, _>>();
                prop_assert_eq!(&actual_refs, &expected_refs);

                for (known_branch, known_sha) in &known_branches {
                    prop_assert_eq!(
                        store.resolve_revision(repo_id, known_sha).unwrap(),
                        Some(known_sha.clone()),
                    );
                    prop_assert_eq!(
                        store.resolve_revision(repo_id, known_branch).unwrap(),
                        expected_refs.get(known_branch).cloned(),
                    );
                }
            }
        }
    }

    #[test]
    fn resolve_revision_by_sha() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();
        store
            .create_revision("org/model", None, "abc123", "main", "commit")
            .unwrap();

        let sha = store
            .resolve_revision("org/model", "abc123")
            .expect("resolve sha");
        assert_eq!(sha.as_deref(), Some("abc123"));
    }

    #[test]
    fn resolve_revision_by_ref_name() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();
        store
            .create_revision("org/model", None, "abc123", "feature", "commit")
            .unwrap();

        let sha = store
            .resolve_revision("org/model", "feature")
            .expect("resolve ref");
        assert_eq!(sha.as_deref(), Some("abc123"));
    }

    #[test]
    fn resolve_revision_nonexistent_returns_none() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let sha = store
            .resolve_revision("org/model", "nonexistent")
            .expect("resolve");
        assert!(sha.is_none());
    }

    #[test]
    fn store_and_get_files() {
        let (_ts, store) = make_store();

        let files = vec![
            HubFileEntry {
                path: "a.txt".into(),
                size: 100,
                sha: "sha_a".into(),
                is_lfs: false,
            },
            HubFileEntry {
                path: "b.bin".into(),
                size: 2048,
                sha: "sha_b".into(),
                is_lfs: true,
            },
            HubFileEntry {
                path: "c/d.txt".into(),
                size: 50,
                sha: "sha_c".into(),
                is_lfs: false,
            },
        ];

        store.store_files("commit1", &files).expect("store_files");
        let retrieved = store.get_files("commit1").expect("get_files");

        assert_eq!(retrieved.len(), 3);
        // Sorted by path
        assert_eq!(retrieved[0].path, "a.txt");
        assert_eq!(retrieved[0].size, 100);
        assert!(!retrieved[0].is_lfs);
        assert_eq!(retrieved[1].path, "b.bin");
        assert!(retrieved[1].is_lfs);
        assert_eq!(retrieved[2].path, "c/d.txt");
    }

    #[test]
    fn store_files_empty() {
        let (_ts, store) = make_store();
        store
            .store_files("empty_commit", &[])
            .expect("store_files empty");
        let files = store.get_files("empty_commit").expect("get_files");
        assert!(files.is_empty());
    }

    #[test]
    fn store_files_overwrites_existing() {
        let (_ts, store) = make_store();

        let v1 = vec![HubFileEntry {
            path: "f.txt".into(),
            size: 10,
            sha: "old".into(),
            is_lfs: false,
        }];
        let v2 = vec![HubFileEntry {
            path: "f.txt".into(),
            size: 20,
            sha: "new".into(),
            is_lfs: true,
        }];

        store.store_files("c1", &v1).unwrap();
        store.store_files("c1", &v2).unwrap();

        let files = store.get_files("c1").unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].sha, "new");
        assert_eq!(files[0].size, 20);
        assert!(files[0].is_lfs);
    }

    #[test]
    fn replaying_identical_files_does_not_replace_sqlite_rows() {
        let (ts, store) = make_store();
        let files = vec![HubFileEntry {
            path: "f.txt".into(),
            size: 10,
            sha: "same-sha".into(),
            is_lfs: false,
        }];
        store.store_files("c-replay", &files).unwrap();
        store
            .store_files(
                "c-replay",
                &[HubFileEntry {
                    path: "sentinel.txt".into(),
                    size: 1,
                    sha: "sentinel".into(),
                    is_lfs: false,
                }],
            )
            .unwrap();

        let row_id = |path: &str| {
            Connection::open(ts.path().join("metadata.sqlite3"))
                .unwrap()
                .query_row(
                    "SELECT rowid FROM shardline_hub_file_entries
                     WHERE commit_sha = ?1 AND path = ?2",
                    params!["c-replay", path],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap()
        };
        let before = row_id("f.txt");
        store.store_files("c-replay", &files).unwrap();
        let after = row_id("f.txt");

        assert_eq!(
            before, after,
            "identical replay must not delete/reinsert row"
        );
        assert_eq!(store.get_files("c-replay").unwrap().len(), 2);
    }

    // === Full lifecycle: create repo → commit → files ===

    #[test]
    fn full_lifecycle_single_commit() {
        let (_ts, store) = make_store();

        // Create repo
        let repo = store
            .create_repo(HubRepoType::Model, "org/llm", false)
            .unwrap();
        assert_eq!(repo.repo_id, "org/llm");

        // Initial commit (already created by create_repo)
        let revs = store.list_revisions("org/llm").unwrap();
        assert_eq!(revs.len(), 1);
        let initial_sha = revs[0].sha.clone();

        // The shared initial tree must stay empty
        let files = vec![
            HubFileEntry {
                path: "README.md".into(),
                size: 256,
                sha: "sha_readme".into(),
                is_lfs: false,
            },
            HubFileEntry {
                path: "model.bin".into(),
                size: 5_000_000,
                sha: "sha_model".into(),
                is_lfs: true,
            },
        ];
        assert!(store.store_files(&initial_sha, &files).is_err());

        // Second commit
        let new_sha = "abc123def456";
        store
            .create_revision("org/llm", Some(&initial_sha), new_sha, "main", "add model")
            .unwrap();

        store.store_files(new_sha, &files).unwrap();
        assert_eq!(store.get_files(new_sha).unwrap(), files);

        // Verify HEAD updated
        let repo = store.get_repo("org/llm").unwrap().unwrap();
        assert_eq!(repo.default_branch, new_sha);

        // Verify both revisions exist
        let revs = store.list_revisions("org/llm").unwrap();
        assert_eq!(revs.len(), 2);
    }

    #[test]
    fn full_lifecycle_multi_branch() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Dataset, "org/data", false)
            .unwrap();
        let _initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";

        // main branch commit
        store
            .create_revision(
                "org/data",
                Some("4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3"),
                "main_sha",
                "main",
                "init",
            )
            .unwrap();

        // feature branch from main commit
        store
            .create_revision(
                "org/data",
                Some("main_sha"),
                "feat_sha",
                "feature",
                "feature work",
            )
            .unwrap();

        // Both revisions exist (1 initial + 2 commits)
        let revs = store.list_revisions("org/data").unwrap();
        assert_eq!(revs.len(), 3);

        // Resolve feature branch
        let sha = store.resolve_revision("org/data", "feature").unwrap();
        assert_eq!(sha.as_deref(), Some("feat_sha"));

        // Resolve main branch by SHA
        let sha = store.resolve_revision("org/data", "main_sha").unwrap();
        assert_eq!(sha.as_deref(), Some("main_sha"));
    }

    // === BoxedHubStore type-erased wrapper tests ===

    #[test]
    fn boxed_hub_store_create_and_get_repo() {
        let (_ts, store) = make_store();
        let boxed = BoxedHubStore::from_store(store);

        let repo = boxed
            .create_repo(HubRepoType::Space, "org/space", true)
            .expect("create_repo via boxed");
        assert_eq!(repo.repo_id, "org/space");
        assert!(repo.private);

        let fetched = boxed.get_repo("org/space").expect("get_repo via boxed");
        assert!(fetched.is_some());
        assert_eq!(fetched.unwrap().repo_id, "org/space");
    }

    #[test]
    fn boxed_hub_store_revision_and_files() {
        let (_ts, store) = make_store();
        let boxed = BoxedHubStore::from_store(store);

        boxed
            .create_repo(HubRepoType::Model, "org/m", false)
            .unwrap();
        let _initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";

        // Create revision via boxed
        let rev = boxed
            .create_revision("org/m", None, "rev1", "main", "first")
            .unwrap();
        assert_eq!(rev.sha, "rev1");

        // Store files via boxed
        let files = vec![HubFileEntry {
            path: "test.py".into(),
            size: 42,
            sha: "sha_py".into(),
            is_lfs: false,
        }];
        boxed.store_files("rev1", &files).unwrap();

        let retrieved = boxed.get_files("rev1").unwrap();
        assert_eq!(retrieved.len(), 1);
        assert_eq!(retrieved[0].path, "test.py");
    }

    #[test]
    fn boxed_hub_store_list_repos_and_revisions() {
        let (_ts, store) = make_store();
        let boxed = BoxedHubStore::from_store(store);

        assert!(boxed.list_repos().unwrap().is_empty());

        boxed.create_repo(HubRepoType::Model, "a", false).unwrap();
        boxed.create_repo(HubRepoType::Dataset, "b", false).unwrap();

        let repos = boxed.list_repos().unwrap();
        assert_eq!(repos.len(), 2);

        let revs = boxed.list_revisions("a").unwrap();
        assert_eq!(revs.len(), 1); // Initial revision from create_repo
    }

    #[test]
    fn boxed_hub_store_resolve_revision() {
        let (_ts, store) = make_store();
        let boxed = BoxedHubStore::from_store(store);

        boxed
            .create_repo(HubRepoType::Model, "org/m", false)
            .unwrap();

        let sha = boxed.resolve_revision("org/m", "main").unwrap();
        assert!(sha.is_some());
    }

    // === Edge cases ===

    #[test]
    fn empty_commit_sha_no_files() {
        let (_ts, store) = make_store();
        let files = store.get_files("nonexistent_sha").unwrap();
        assert!(files.is_empty());
    }

    #[test]
    fn sequential_commits_on_single_branch() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/m", false)
            .unwrap();

        // create_repo inserts initial revision with SHA = empty tree
        // Create first commit on main
        store
            .create_revision(
                "org/m",
                Some("4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3"),
                "main_sha",
                "main",
                "main commit",
            )
            .unwrap();

        // Create second commit on main (linear chain)
        store
            .create_revision(
                "org/m",
                Some("main_sha"),
                "second_sha",
                "main",
                "second commit",
            )
            .unwrap();

        // Create third commit on main from second
        store
            .create_revision(
                "org/m",
                Some("second_sha"),
                "third_sha",
                "main",
                "third commit",
            )
            .unwrap();

        let revs = store.list_revisions("org/m").unwrap();
        assert_eq!(revs.len(), 4); // 1 initial + 3 commits

        // HEAD should be at third_sha
        let repo = store.get_repo("org/m").unwrap().unwrap();
        assert_eq!(repo.default_branch, "third_sha");
    }

    #[test]
    fn optimistic_concurrency_rejects_stale_parent() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/m", false)
            .unwrap();
        let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";

        // First commit succeeds
        store
            .create_revision("org/m", Some(initial_sha), "sha1", "main", "first")
            .unwrap();

        // Second commit with stale parent (initial_sha) should fail
        let result =
            store.create_revision("org/m", Some(initial_sha), "sha_stale", "main", "stale");
        assert!(result.is_err());
    }

    // === Webhook CRUD tests ===

    #[test]
    fn hub_webhook_crud() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        // Create webhook
        let wh = store
            .create_webhook(
                "org/model",
                "https://example.com/hook",
                &["push".into(), "tag".into()],
                Some("s3cret"),
            )
            .expect("create_webhook");
        assert_eq!(wh.repo_id, "org/model");
        assert_eq!(wh.url, "https://example.com/hook");
        assert_eq!(wh.events, vec!["push", "tag"]);
        assert_eq!(
            wh.secret.as_ref().map(SecretString::expose_secret),
            Some("s3cret")
        );
        assert!(wh.active);

        // List webhooks — one entry
        let webhooks = store.list_webhooks("org/model").expect("list_webhooks");
        assert_eq!(webhooks.len(), 1);
        assert_eq!(webhooks[0].id, wh.id);

        // Create a second webhook
        let wh2 = store
            .create_webhook(
                "org/model",
                "https://example.com/hook2",
                &["push".into()],
                None,
            )
            .expect("create_webhook 2");
        let webhooks = store.list_webhooks("org/model").expect("list_webhooks");
        assert_eq!(webhooks.len(), 2);

        // Delete first webhook
        store
            .delete_webhook("org/model", &wh.id)
            .expect("delete_webhook");
        let webhooks = store
            .list_webhooks("org/model")
            .expect("list_webhooks after delete");
        assert_eq!(webhooks.len(), 1);
        assert_eq!(webhooks[0].id, wh2.id);

        // Deleting again is idempotent (no rows affected, but no error)
        store
            .delete_webhook("org/model", &wh.id)
            .expect("delete_webhook idempotent");
    }

    #[test]
    fn hub_webhook_for_event_filters_by_event() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        store
            .create_webhook(
                "org/model",
                "https://example.com/push",
                &["push".into()],
                None,
            )
            .unwrap();
        store
            .create_webhook(
                "org/model",
                "https://example.com/tag",
                &["tag".into()],
                None,
            )
            .unwrap();
        store
            .create_webhook(
                "org/model",
                "https://example.com/both",
                &["push".into(), "tag".into()],
                None,
            )
            .unwrap();

        let push_hooks = store.webhooks_for_event("org/model", "push").unwrap();
        assert_eq!(push_hooks.len(), 2);
        let tag_hooks = store.webhooks_for_event("org/model", "tag").unwrap();
        assert_eq!(tag_hooks.len(), 2);
        let create_hooks = store.webhooks_for_event("org/model", "create").unwrap();
        assert!(create_hooks.is_empty());
    }

    // === Focused webhook CRUD tests ===

    #[test]
    fn create_webhook_happy_path_returns_active_webhook() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let wh = store
            .create_webhook(
                "org/model",
                "https://example.com/hook",
                &["push".into()],
                Some("secret123"),
            )
            .unwrap();

        assert_eq!(wh.repo_id, "org/model");
        assert_eq!(wh.url, "https://example.com/hook");
        assert_eq!(wh.events, vec!["push"]);
        assert_eq!(
            wh.secret.as_ref().map(SecretString::expose_secret),
            Some("secret123")
        );
        assert!(wh.active);
        assert!(!wh.id.is_empty());
    }

    #[test]
    fn create_webhook_duplicate_url_succeeds_no_unique_constraint() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        // Creating two webhooks with the same URL should succeed (no unique constraint).
        let wh1 = store
            .create_webhook(
                "org/model",
                "https://example.com/hook",
                &["push".into()],
                None,
            )
            .unwrap();
        let wh2 = store
            .create_webhook(
                "org/model",
                "https://example.com/hook",
                &["push".into()],
                None,
            )
            .unwrap();

        // Both should have unique IDs.
        assert_ne!(wh1.id, wh2.id, "webhook IDs must be unique");
        assert_eq!(wh1.url, wh2.url);
    }

    #[test]
    fn delete_webhook_happy_path() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        let wh = store
            .create_webhook(
                "org/model",
                "https://example.com/hook",
                &["push".into()],
                None,
            )
            .unwrap();
        assert_eq!(store.list_webhooks("org/model").unwrap().len(), 1);

        store.delete_webhook("org/model", &wh.id).unwrap();
        assert_eq!(
            store.list_webhooks("org/model").unwrap().len(),
            0,
            "webhook should be gone after delete"
        );
    }

    #[test]
    fn delete_webhook_nonexistent_is_idempotent() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        // Deleting a webhook that was never created should not error.
        store
            .delete_webhook("org/model", "wh-nonexistent")
            .expect("delete of nonexistent webhook should be idempotent");
    }

    #[test]
    fn webhooks_for_event_filters_correctly() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        // push-only
        store
            .create_webhook(
                "org/model",
                "https://example.com/push",
                &["push".into()],
                None,
            )
            .unwrap();
        // tag-only
        store
            .create_webhook(
                "org/model",
                "https://example.com/tag",
                &["tag".into()],
                None,
            )
            .unwrap();
        // push and tag
        store
            .create_webhook(
                "org/model",
                "https://example.com/both",
                &["push".into(), "tag".into()],
                None,
            )
            .unwrap();

        // "push" event: push-only + both = 2
        let push_hooks = store.webhooks_for_event("org/model", "push").unwrap();
        assert_eq!(push_hooks.len(), 2);
        let push_urls: Vec<&str> = push_hooks.iter().map(|w| w.url.as_str()).collect();
        assert!(push_urls.contains(&"https://example.com/push"));
        assert!(push_urls.contains(&"https://example.com/both"));

        // "tag" event: tag-only + both = 2
        let tag_hooks = store.webhooks_for_event("org/model", "tag").unwrap();
        assert_eq!(tag_hooks.len(), 2);

        // "create" event: none match = 0
        let create_hooks = store.webhooks_for_event("org/model", "create").unwrap();
        assert!(create_hooks.is_empty());
    }

    // === Inline content roundtrip test ===

    #[test]
    fn hub_file_entries_roundtrip_with_inline_content() {
        let (_ts, store) = make_store();

        let files = vec![
            HubFileEntry {
                path: "README.md".into(),
                size: 13,
                sha: "sha_readme".into(),
                is_lfs: false,
            },
            HubFileEntry {
                path: "small.txt".into(),
                size: 5,
                sha: "sha_small".into(),
                is_lfs: false,
            },
            HubFileEntry {
                path: "binary.bin".into(),
                size: 3,
                sha: "sha_bin".into(),
                is_lfs: false,
            },
        ];

        store
            .store_files("commit_inline", &files)
            .expect("store_files");
        let retrieved = store.get_files("commit_inline").expect("get_files");

        assert_eq!(retrieved.len(), 3);
        // Files are sorted by path: README.md, binary.bin, small.txt
        assert_eq!(retrieved[0].path, "README.md");
        assert_eq!(retrieved[1].path, "binary.bin");
        assert_eq!(retrieved[2].path, "small.txt");
    }

    // === Hub commit and revisions focused test ===

    #[test]
    fn create_revision_concurrent_push_rejected() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();
        let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";

        // Two threads both try to commit with the same parent.
        // With SQLite full-mutex they serialize, so exactly one should succeed.
        let store2 = LocalIndexStore::open(_ts.path().to_path_buf());

        let mut handles = Vec::new();
        for i in 0..2 {
            let s = if i == 0 {
                LocalIndexStore::open(_ts.path().to_path_buf())
            } else {
                store2.clone()
            };
            let sha = format!("sha_{i}");
            handles.push(std::thread::spawn(move || {
                s.create_revision(
                    "org/model",
                    Some(initial_sha),
                    &sha,
                    "main",
                    &format!("commit {i}"),
                )
            }));
        }

        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();

        let successes = results.iter().filter(|r| r.is_ok()).count();
        let failures = results.iter().filter(|r| r.is_err()).count();
        assert_eq!(successes, 1, "exactly one concurrent push should succeed");
        assert_eq!(failures, 1, "the other concurrent push should fail");
    }

    #[test]
    fn create_revision_null_parent_succeeds() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        // Push with parent_sha=None simulates creating a new branch from nothing.
        let rev = store
            .create_revision("org/model", None, "new_branch_sha", "feature", "new branch")
            .expect("null parent should succeed");

        assert_eq!(rev.sha, "new_branch_sha");
        assert_eq!(rev.ref_name, "feature");
        assert!(rev.parent_sha.is_none());
    }

    #[test]
    fn empty_store_files_preserves_existing_entries() {
        use crate::hub::HubStore;

        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        // Store a valid file first as baseline
        let valid_files = vec![HubFileEntry {
            path: "existing.txt".into(),
            size: 10,
            sha: "sha_existing".into(),
            is_lfs: false,
        }];
        store.store_files("commit_rollback", &valid_files).unwrap();

        // Verify it exists
        let files = store.get_files("commit_rollback").unwrap();
        assert_eq!(files.len(), 1);

        // An empty input appends no entries and must not replace the stored tree.
        store
            .store_files("commit_rollback", &[])
            .expect("empty store should succeed");
        let files = store.get_files("commit_rollback").unwrap();
        assert_eq!(
            files.len(),
            1,
            "existing files should persist after separate store_files"
        );
    }

    #[test]
    fn delete_repo_cascades_correctly() {
        let (_ts, store) = make_store();
        store
            .create_repo(HubRepoType::Model, "org/model", false)
            .unwrap();

        // The shared initial tree must reject nonempty entries
        let initial_sha = "4b825dc642cb6eb9a060e54bf899d69f8f5ce8e3";
        let files = vec![HubFileEntry {
            path: "README.md".into(),
            size: 100,
            sha: "sha_readme".into(),
            is_lfs: false,
        }];
        assert!(store.store_files(initial_sha, &files).is_err());

        // Create a second commit with files
        store
            .create_revision(
                "org/model",
                Some(initial_sha),
                "sha2",
                "main",
                "second commit",
            )
            .unwrap();
        let files2 = vec![HubFileEntry {
            path: "model.bin".into(),
            size: 1024,
            sha: "sha_model".into(),
            is_lfs: true,
        }];
        store.store_files("sha2", &files2).unwrap();

        // Create a webhook
        let _wh = store
            .create_webhook(
                "org/model",
                "https://example.com/hook",
                &["push".into()],
                None,
            )
            .unwrap();

        // Verify everything exists before delete
        assert!(store.get_repo("org/model").unwrap().is_some());
        assert_eq!(store.list_revisions("org/model").unwrap().len(), 2);
        assert!(store.get_files(initial_sha).unwrap().is_empty());
        assert_eq!(store.get_files("sha2").unwrap().len(), 1);
        assert_eq!(store.list_webhooks("org/model").unwrap().len(), 1);

        // Delete the repo
        store.delete_repo("org/model").unwrap();

        // Verify everything is gone
        assert!(
            store.get_repo("org/model").unwrap().is_none(),
            "repo should be deleted"
        );
        assert!(
            store.list_revisions("org/model").unwrap().is_empty(),
            "revisions should be cascade-deleted"
        );
        assert!(
            store.get_files(initial_sha).unwrap().is_empty(),
            "file entries for initial commit should be gone"
        );
        assert!(
            store.get_files("sha2").unwrap().is_empty(),
            "file entries for second commit should be gone"
        );
        assert!(
            store.list_webhooks("org/model").unwrap().is_empty(),
            "webhooks should be cascade-deleted"
        );
    }

    #[test]
    fn hub_commit_and_revisions() {
        let (_ts, store) = make_store();

        // Create repo
        store
            .create_repo(HubRepoType::Model, "org/llm", false)
            .unwrap();

        // Repo starts with one initial revision
        let revs = store.list_revisions("org/llm").unwrap();
        assert_eq!(revs.len(), 1);
        let initial_sha = revs[0].sha.clone();
        assert_eq!(revs[0].ref_name, "main");
        assert!(revs[0].parent_sha.is_none());

        // Commit a file
        let commit_sha = "aabb11223344";
        store
            .create_revision(
                "org/llm",
                Some(&initial_sha),
                commit_sha,
                "main",
                "add model weights",
            )
            .unwrap();

        let files = vec![HubFileEntry {
            path: "model.safetensors".into(),
            size: 1024,
            sha: "sha_weights".into(),
            is_lfs: true,
        }];
        store.store_files(commit_sha, &files).unwrap();

        // Verify HEAD updated
        let repo = store.get_repo("org/llm").unwrap().unwrap();
        assert_eq!(repo.default_branch, commit_sha);

        // Verify SHA appears in revisions list
        let revs = store.list_revisions("org/llm").unwrap();
        assert_eq!(revs.len(), 2);
        assert!(revs.iter().map(|r| r.sha.as_str()).any(|x| x == commit_sha));

        // Resolve revision by SHA
        let resolved = store.resolve_revision("org/llm", commit_sha).unwrap();
        assert_eq!(resolved.as_deref(), Some(commit_sha));

        // Verify files are retrievable
        let files = store.get_files(commit_sha).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, "model.safetensors");
    }
    #[test]
    fn strict_updates_reject_absent_deleted_and_moved_refs_without_revision_writes() {
        let temp = tempfile::tempdir().unwrap();
        let store = LocalIndexStore::new(temp.path().to_owned()).unwrap();
        let repo = "owner/strict";
        store.create_repo(HubRepoType::Model, repo, true).unwrap();
        store
            .create_revision(repo, Some(EMPTY_HUB_REVISION), "old", "selected", "old")
            .unwrap();
        let before = store.list_revisions(repo).unwrap().len();
        assert!(matches!(
            store
                .update_revision_if_current(repo, "old", "missing-new", "missing", "missing")
                .unwrap(),
            HubRefUpdateOutcome::Conflict
        ));
        assert_eq!(store.list_revisions(repo).unwrap().len(), before);
        store.delete_ref(repo, "selected", "old").unwrap();
        assert!(matches!(
            store
                .update_revision_if_current(repo, "old", "deleted-new", "selected", "deleted")
                .unwrap(),
            HubRefUpdateOutcome::Conflict
        ));
        assert!(
            !store
                .list_refs(repo)
                .unwrap()
                .iter()
                .any(|r| r.ref_name == "selected")
        );
        assert_eq!(store.list_revisions(repo).unwrap().len(), before);
        // Historical-parent branch creation remains intentional and supported.
        store
            .create_revision(repo, Some("old"), "moved", "selected", "branch")
            .unwrap();
        let before = store.list_revisions(repo).unwrap().len();
        assert!(matches!(
            store
                .update_revision_if_current(
                    repo,
                    "old",
                    "stale-new",
                    "refs/heads/selected",
                    "stale"
                )
                .unwrap(),
            HubRefUpdateOutcome::Conflict
        ));
        assert_eq!(store.list_revisions(repo).unwrap().len(), before);
        assert!(matches!(
            store
                .update_revision_if_current(repo, "moved", "new", "refs/heads/selected", "update")
                .unwrap(),
            HubRefUpdateOutcome::Updated(_)
        ));
        assert!(
            store
                .list_refs(repo)
                .unwrap()
                .iter()
                .any(|r| r.ref_name == "selected" && r.sha == "new")
        );
    }
    #[test]
    fn webhook_ids_are_unique_across_repositories_at_the_same_second() {
        let (_temp, store) = make_store();
        for repo in ["owner/first", "owner/second"] {
            store.create_repo(HubRepoType::Model, repo, true).unwrap();
        }
        let first = store
            .create_webhook_at(
                "owner/first",
                "https://example.com/first",
                &["push".into()],
                None,
                123,
            )
            .unwrap();
        let second = store
            .create_webhook_at(
                "owner/second",
                "https://example.com/second",
                &["push".into()],
                None,
                123,
            )
            .unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(first.created_at_unix_seconds, 123);
        assert_eq!(second.created_at_unix_seconds, 123);
        assert_eq!(store.list_webhooks("owner/first").unwrap().len(), 1);
        assert_eq!(store.list_webhooks("owner/second").unwrap().len(), 1);
        // A webhook ID from another repository cannot mutate this binding.
        store.delete_webhook("owner/second", &first.id).unwrap();
        assert_eq!(store.list_webhooks("owner/first").unwrap().len(), 1);
        assert_eq!(store.list_webhooks("owner/second").unwrap().len(), 1);
    }

    #[test]
    fn webhook_ids_survive_delete_and_recreate_at_the_same_second() {
        let (_temp, store) = make_store();
        let repo = "owner/churn";
        store.create_repo(HubRepoType::Model, repo, true).unwrap();
        let first = store
            .create_webhook_at(
                repo,
                "https://example.com/first",
                &["push".into()],
                None,
                123,
            )
            .unwrap();
        let second = store
            .create_webhook_at(
                repo,
                "https://example.com/second",
                &["push".into()],
                None,
                123,
            )
            .unwrap();
        store.delete_webhook(repo, &first.id).unwrap();
        let third = store
            .create_webhook_at(
                repo,
                "https://example.com/third",
                &["push".into()],
                None,
                123,
            )
            .unwrap();
        assert_ne!(third.id, first.id);
        assert_ne!(third.id, second.id);
        store.delete_webhook(repo, &first.id).unwrap();
        assert_eq!(store.list_webhooks(repo).unwrap().len(), 2);
    }

    #[test]
    fn webhook_ids_are_unique_for_concurrent_creations_at_the_same_second() {
        let (_temp, store) = make_store();
        let repo = "owner/concurrent";
        store.create_repo(HubRepoType::Model, repo, true).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        // Spawn every worker before joining: lazy iteration would wait on the
        // first thread while the remaining barrier participants never start.
        #[allow(clippy::needless_collect)]
        let workers: Vec<_> = (0..8)
            .map(|index| {
                let store = store.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    store.create_webhook_at(
                        repo,
                        &format!("https://example.com/{index}"),
                        &["push".into()],
                        None,
                        123,
                    )
                })
            })
            .collect();
        let ids: std::collections::BTreeSet<_> = workers
            .into_iter()
            .map(|worker| worker.join().unwrap().unwrap().id)
            .collect();
        assert_eq!(ids.len(), 8);
        assert_eq!(store.list_webhooks(repo).unwrap().len(), 8);
    }

    #[test]
    fn webhook_creation_preserves_legacy_ids_and_timestamp_failure_is_typed() {
        let (_temp, store) = make_store();
        let repo = "owner/legacy";
        store.create_repo(HubRepoType::Model, repo, true).unwrap();
        let conn = open_hub_connection(store.root()).unwrap();
        conn.execute("INSERT INTO shardline_hub_webhooks (id,repo_id,url,events,active,created_at_unix_seconds) VALUES ('wh-123-0',?1,'https://example.com/legacy','push',1,123)",params![repo]).unwrap();
        let new = store
            .create_webhook_at(repo, "https://example.com/new", &["push".into()], None, 123)
            .unwrap();
        assert_ne!(new.id, "wh-123-0");
        store
            .update_webhook_secret(repo, "wh-123-0", Some("new-secret"))
            .unwrap();
        let hooks = store.list_webhooks(repo).unwrap();
        assert_eq!(hooks.len(), 2);
        assert!(hooks.iter().any(|hook| hook.id == "wh-123-0"
            && hook.secret.as_ref().map(SecretString::expose_secret) == Some("new-secret")));
        assert!(
            store
                .create_webhook_at(
                    repo,
                    "https://example.com/invalid-time",
                    &["push".into()],
                    None,
                    u64::MAX
                )
                .is_err()
        );
        assert_eq!(store.list_webhooks(repo).unwrap().len(), 2);
        store.delete_webhook(repo, "wh-123-0").unwrap();
        assert_eq!(store.list_webhooks(repo).unwrap().len(), 1);
    }
    #[test]
    fn sqlite_atomic_webhook_registration_handles_boundary_and_concurrency() {
        let (_temp, store) = make_store();
        crate::hub::assert_atomic_webhook_registration(&store);
    }
    #[test]
    fn sqlite_atomic_webhook_secret_upgrade_preserves_rotations() {
        let (_temp, store) = make_store();
        crate::hub::assert_atomic_webhook_secret_upgrade(&store);
    }
}
