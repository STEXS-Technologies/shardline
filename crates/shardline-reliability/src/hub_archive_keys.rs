//! Verification keys trusted for one Hub recovery archive.

use std::collections::BTreeMap;

use ed25519_dalek::{SigningKey, VerifyingKey};
use statechronicle::domain::{commit::Commit, signed::Signed};

use crate::{ReliabilityError, validate_hub_ref_archive_key_id};

/// Public keys accepted for signed Hub archive records, selected by key ID.
///
/// Rotation adds a signing key with a new ID while retaining the public keys
/// of every earlier signer whose records remain in the archive. A record's key
/// ID only selects a candidate key; its signature must still verify under it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HubArchiveTrustedKeys(BTreeMap<String, VerifyingKey>);

impl HubArchiveTrustedKeys {
    /// Trusts one key under its stable ID.
    ///
    /// # Errors
    /// Returns an error when the key ID is invalid.
    pub fn new(key_id: &str, key: VerifyingKey) -> Result<Self, ReliabilityError> {
        let mut keys = Self(BTreeMap::new());
        keys.trust(key_id, key)?;
        Ok(keys)
    }

    /// Additionally trusts a key, normally one retired by rotation.
    ///
    /// # Errors
    /// Returns an error when the key ID is invalid or already names another key.
    pub fn trust(&mut self, key_id: &str, key: VerifyingKey) -> Result<(), ReliabilityError> {
        validate_hub_ref_archive_key_id(key_id)?;
        if self.0.get(key_id).is_some_and(|existing| *existing != key) {
            return Err(ReliabilityError::Merkle(format!(
                "Hub archive key ID {key_id:?} already identifies a different key"
            )));
        }
        self.0.insert(key_id.to_owned(), key);
        Ok(())
    }

    pub(crate) fn verify(&self, commit: &Signed<Commit>) -> Result<(), ReliabilityError> {
        let key = self.key(commit.signature.key_id.as_str())?;
        statechronicle::commit::sign::verify_commit(commit, key)
            .map_err(|error| ReliabilityError::Merkle(error.to_string()))
    }

    fn key(&self, key_id: &str) -> Result<&VerifyingKey, ReliabilityError> {
        self.0.get(key_id).ok_or_else(|| {
            ReliabilityError::Merkle(format!("Hub archive key ID {key_id:?} is not trusted"))
        })
    }
}

/// The active archive signer together with every key it can verify.
///
/// The signer's own public key is always trusted, so a record it writes can be
/// read back and extended.
#[derive(Clone)]
pub struct HubArchiveSigner {
    signing_key: SigningKey,
    key_id: String,
    trusted_keys: HubArchiveTrustedKeys,
}

impl HubArchiveSigner {
    /// Constructs a signer that trusts only its own key.
    ///
    /// # Errors
    /// Returns an error when the key ID is invalid.
    pub fn new(signing_key: SigningKey, key_id: &str) -> Result<Self, ReliabilityError> {
        Ok(Self {
            trusted_keys: HubArchiveTrustedKeys::new(key_id, signing_key.verifying_key())?,
            signing_key,
            key_id: key_id.to_owned(),
        })
    }

    /// Accepts records from another signer, such as one used before or after a
    /// rotation.
    ///
    /// # Errors
    /// Returns an error when the key ID is invalid or already names another key.
    pub fn trust_key(&mut self, key_id: &str, key: VerifyingKey) -> Result<(), ReliabilityError> {
        self.trusted_keys.trust(key_id, key)
    }

    /// Returns the key ID recorded on new signatures.
    #[must_use]
    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    /// Returns the active signing key.
    #[must_use]
    pub const fn signing_key(&self) -> &SigningKey {
        &self.signing_key
    }

    /// Returns every key accepted when reading the archive.
    #[must_use]
    pub const fn trusted_keys(&self) -> &HubArchiveTrustedKeys {
        &self.trusted_keys
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn key_ids_are_validated_and_cannot_be_rebound() {
        let first = SigningKey::from_bytes(&[1; 32]);
        let second = SigningKey::from_bytes(&[2; 32]).verifying_key();
        assert!(HubArchiveSigner::new(first.clone(), "").is_err());
        let mut signer = HubArchiveSigner::new(first.clone(), "k1").unwrap();
        assert!(signer.trust_key("k1", second).is_err());
        assert!(signer.trust_key("", second).is_err());
        signer.trust_key("k1", first.verifying_key()).unwrap();
        signer.trust_key("k0", second).unwrap();
        assert_eq!(*signer.trusted_keys().key("k0").unwrap(), second);
        assert!(signer.trusted_keys().key("k2").is_err());
    }
}
