//! Hub recovery archives signed before a dependency upgrade stay readable.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use ed25519_dalek::SigningKey;
use serde::Deserialize;
use shardline_reliability::{
    HubArchiveTrustedKeys, HubRefBatchArchiveCheckpointPin, HubRefBatchArchiveRecordV1,
    HubRefStateCheckpointRecordV1,
};

const KEY_ID: &str = "hub-archive-fixture-key";
/// Stands in for the archive digest that a deployment retains separately.
const PINNED: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// Exact stored bytes, kept as text so a reordered field is a difference too.
#[derive(Deserialize)]
struct Fixture {
    genesis: String,
    next: String,
    checkpoint: String,
}

#[test]
fn frozen_archive_bytes_verify_and_are_reproduced_exactly() {
    let fixture: Fixture =
        serde_json::from_str(include_str!("fixtures/hub-archive-v1.json")).unwrap();
    let key = SigningKey::from_bytes(&[11; 32]);
    let trusted = HubArchiveTrustedKeys::new(KEY_ID, key.verifying_key()).unwrap();

    let genesis = HubRefBatchArchiveRecordV1::decode(fixture.genesis.as_bytes(), &trusted).unwrap();
    let state = &genesis.event.after;
    let pin = HubRefBatchArchiveCheckpointPin::new(
        state.deployment_id.clone(),
        state.provider_id.clone(),
        state.tenant_id.clone(),
        state.repository_id.clone(),
        genesis.event.sequence,
        PINNED,
    )
    .unwrap();
    let (_, anchor) = HubRefBatchArchiveRecordV1::decode_pinned_anchor(
        fixture.genesis.as_bytes(),
        &trusted,
        &pin,
        PINNED,
    )
    .unwrap();
    let (next, _) = HubRefBatchArchiveRecordV1::decode_with_previous(
        fixture.next.as_bytes(),
        &trusted,
        &anchor,
    )
    .unwrap();
    let checkpoint =
        HubRefStateCheckpointRecordV1::decode(fixture.checkpoint.as_bytes(), &trusted).unwrap();

    // Signing the same evidence again must not change a stored byte. Receipts
    // are addressed by digest, so any difference would fork the archive.
    let same_genesis =
        HubRefBatchArchiveRecordV1::sign_with_key_id(genesis.event.clone(), &key, KEY_ID).unwrap();
    assert_eq!(
        same_genesis.canonical_bytes(&trusted).unwrap(),
        fixture.genesis.as_bytes()
    );
    let same_next = HubRefBatchArchiveRecordV1::sign_with_previous_with_key_id(
        next.event, &key, KEY_ID, &anchor,
    )
    .unwrap();
    assert_eq!(
        same_next
            .canonical_bytes_with_previous(&trusted, &anchor)
            .unwrap(),
        fixture.next.as_bytes()
    );
    let same_checkpoint =
        HubRefStateCheckpointRecordV1::sign_with_key_id(checkpoint.state, &key, KEY_ID).unwrap();
    assert_eq!(
        same_checkpoint.canonical_bytes(&trusted).unwrap(),
        fixture.checkpoint.as_bytes()
    );

    let forged = fixture
        .genesis
        .replacen("refs/heads/main", "refs/heads/evil", 1);
    assert_ne!(forged, fixture.genesis);
    assert!(HubRefBatchArchiveRecordV1::decode(forged.as_bytes(), &trusted).is_err());
}
