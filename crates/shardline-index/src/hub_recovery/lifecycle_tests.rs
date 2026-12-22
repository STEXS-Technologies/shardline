//! Shared SHADOW contract: every ref transition records its actual prior head.
#![allow(clippy::indexing_slicing, clippy::unwrap_used)]
use std::collections::BTreeMap;

use shardline_reliability::{HubArchiveSigner, HubRefBatchArchiveEvent};
use shardline_storage::LocalObjectStore;

use ed25519_dalek::SigningKey;

use super::*;
use crate::hub::{EMPTY_HUB_REVISION, HubRepoType, HubStore};

/// Requires every event to state the head left by the previous one.
fn assert_continuous(events: &[HubRefBatchArchiveEvent]) {
    let mut heads = BTreeMap::<&str, Option<&str>>::new();
    for event in events {
        for (before, after) in event.before.refs.iter().zip(&event.after.refs) {
            let known = heads.insert(&after.ref_name, after.head_sha.as_deref());
            assert_eq!(known.flatten(), before.head_sha.as_deref());
        }
    }
}

pub(crate) async fn contract<S>(store: &S)
where
    S: HubStore + HubRecoveryOutboxStore,
    S::Error: std::fmt::Debug,
{
    let repo = "lifecycle/contract";
    let directory = tempfile::tempdir().unwrap();
    let archive = LocalObjectStore::new(directory.path().to_path_buf()).unwrap();
    let signer = HubArchiveSigner::new(SigningKey::from_bytes(&[1; 32]), "k1").unwrap();
    store
        .set_hub_recovery_mode(HubRecoveryMode::Shadow, Some("deploy"))
        .await
        .unwrap();

    for _ in 0..2 {
        store.create_repo(HubRepoType::Model, repo, false).unwrap();
        // A branch at an existing commit has that commit as its parent but has
        // no prior head, including after an earlier branch was deleted.
        for _ in 0..2 {
            store
                .create_revision(
                    repo,
                    Some(EMPTY_HUB_REVISION),
                    EMPTY_HUB_REVISION,
                    "feature",
                    "Branch",
                )
                .unwrap();
            store
                .delete_ref(repo, "feature", EMPTY_HUB_REVISION)
                .unwrap();
        }
        // Publishing an unchanged head is not a transition.
        store
            .create_revision(
                repo,
                Some(EMPTY_HUB_REVISION),
                EMPTY_HUB_REVISION,
                "main",
                "Unchanged",
            )
            .unwrap();
        store
            .create_revision(repo, Some(EMPTY_HUB_REVISION), "one", "main", "Commit")
            .unwrap();
        store
            .create_revision(repo, Some("one"), "one", "stable", "Branch")
            .unwrap();
        store.delete_repo(repo).unwrap();
        // Deleting an absent repository is not a transition.
        store.delete_repo(repo).unwrap();
    }
    store.create_repo(HubRepoType::Model, repo, false).unwrap();

    let mut events = Vec::new();
    while let Some(object) = archive_next_hub_ref_event(store, &archive, repo, &signer)
        .await
        .unwrap()
    {
        events.push(object.event);
    }
    // Create, two branch create/delete pairs, commit, branch, delete.
    assert_eq!(events.len(), 2 * 8 + 1);
    assert_continuous(&events);
    assert!(
        events[7]
            .after
            .refs
            .iter()
            .map(|head| (head.ref_name.as_str(), head.head_sha.as_deref()))
            .eq([("main", None), ("stable", None)])
    );

    let checkpoint = put_hub_ref_state_checkpoint(store, &archive, repo, &signer)
        .await
        .unwrap();
    // Replay accepts the whole history; this fixture archives no trees.
    assert!(matches!(
        replay_hub_metadata(
            &archive,
            checkpoint.read_pin(),
            signer.trusted_keys(),
            events.len(),
            1 << 20,
        )
        .await,
        Err(HubRecoveryError::MissingObject)
    ));
}
