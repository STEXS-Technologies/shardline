//! Pushes from shallow clones.
//!
//! The client lists its shallow boundaries before the ref commands. A boundary
//! the server already has needs nothing further. One that arrives in the pack
//! has parents nobody supplied, so refs built on it cannot be published.
use std::collections::{HashMap, HashSet};

use super::super::super::pack::{GitObject, ObjectType};
use crate::error::HubApiError;

/// Matches the number of ref commands one request may carry.
const MAX_BOUNDARIES: usize = 10_000;

/// Splits leading `shallow <oid>` lines from the ref commands after them.
pub(super) fn split_boundaries(mut body: &[u8]) -> Result<(Vec<String>, &[u8]), HubApiError> {
    let invalid = || HubApiError::BadRequest("malformed receive-pack shallow line".to_owned());
    let mut boundaries = Vec::new();
    while let Some((header, payload)) = body.split_at_checked(4) {
        if !payload.starts_with(b"shallow ") || !header.iter().all(u8::is_ascii_hexdigit) {
            break;
        }
        let header = std::str::from_utf8(header).map_err(|_error| invalid())?;
        let (line, remaining) = usize::from_str_radix(header, 16)
            .ok()
            .and_then(|length| length.checked_sub(4))
            .and_then(|length| payload.split_at_checked(length))
            .ok_or_else(invalid)?;
        let line = line.strip_suffix(b"\n").unwrap_or(line);
        let oid = line
            .strip_prefix(b"shallow ")
            .filter(|oid| oid.len() == 40 && oid.iter().all(u8::is_ascii_hexdigit))
            .and_then(|oid| std::str::from_utf8(oid).ok())
            .ok_or_else(invalid)?;
        if boundaries.len() >= MAX_BOUNDARIES {
            return Err(invalid());
        }
        boundaries.push(oid.to_ascii_lowercase());
        body = remaining;
    }
    Ok((boundaries, body))
}

/// Returns every commit whose history reaches a boundary unknown to the server.
///
/// `objects` holds the pushed objects and the repository's existing history.
/// Clients list all their boundaries, including ones unrelated to this push.
pub(super) fn incomplete_commits(
    boundaries: Vec<String>,
    known: &HashSet<String>,
    objects: &[GitObject],
) -> HashSet<String> {
    let mut pending: Vec<_> = boundaries
        .into_iter()
        .filter(|boundary| !known.contains(boundary))
        .collect();
    if pending.is_empty() {
        return HashSet::new();
    }
    let mut children: HashMap<&[u8], Vec<String>> = HashMap::new();
    for object in objects {
        if object.object_type == ObjectType::Commit {
            for parent in parents(&object.data) {
                let child = hex::encode(object.sha1());
                children.entry(parent).or_default().push(child);
            }
        }
    }
    let mut incomplete = HashSet::new();
    while let Some(commit) = pending.pop() {
        if let Some(descendants) = children.remove(commit.as_bytes()) {
            pending.extend(descendants);
        }
        incomplete.insert(commit);
    }
    incomplete
}

/// Reads parents as bytes: a commit's other headers need not be UTF-8.
fn parents(commit: &[u8]) -> impl Iterator<Item = &[u8]> {
    commit
        .split(|byte| *byte == b'\n')
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.strip_prefix(b"parent "))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::super::atomic_tests::push;
    use super::*;
    use crate::git::{
        pack::{create_blob_object, create_commit_object, create_tree_object, generate_pack},
        pktline::encode_line,
    };
    use crate::routes::HubState;

    const REPO: &str = "atomic/http";
    const ZERO: &str = "0000000000000000000000000000000000000000";

    fn commit(content: &[u8], parent: Option<&[u8; 20]>) -> (String, [u8; 20], Vec<GitObject>) {
        let blob = create_blob_object(content);
        let tree = create_tree_object(&[(0o100644, "file.txt", &blob.sha1())]);
        let commit = create_commit_object(&tree.sha1(), parent, "Test <t@example.com>", "Change");
        let sha = commit.sha1();
        (hex::encode(sha), sha, vec![blob, tree, commit])
    }

    async fn push_shallow(
        state: &HubState,
        boundaries: &[&str],
        commands: &[(&str, &str, &str)],
        capability: &str,
        objects: &[GitObject],
    ) -> String {
        let mut request = String::new();
        for boundary in boundaries {
            // Git sends these lines without a trailing newline.
            request.push_str(&encode_line(&format!("shallow {boundary}")).unwrap());
        }
        for (index, (old, new, name)) in commands.iter().enumerate() {
            let capabilities = if index == 0 {
                format!("\0report-status{capability}")
            } else {
                String::new()
            };
            let line = format!("{old} {new} {name}{capabilities}\n");
            request.push_str(&encode_line(&line).unwrap());
        }
        request.push_str("0000");
        let mut request = request.into_bytes();
        request.extend_from_slice(&generate_pack(objects).unwrap());
        push(state, request).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shallow_pushes_publish_only_refs_with_complete_history() {
        for capability in ["", " atomic"] {
            let (_directory, state) = crate::git::smart_http::tests::make_hub_state();
            state
                .store
                .create_repo(shardline_index::hub::HubRepoType::Model, REPO, false)
                .unwrap();
            let head = |name: &str| state.store.resolve_revision(REPO, name).unwrap();

            let (base, base_id, objects) = commit(b"base", None);
            let created = (ZERO, base.as_str(), "refs/heads/work");
            push_shallow(&state, &[], &[created], capability, &objects).await;

            // The clone stops at `base`, which the server has. The client also
            // lists a boundary that has nothing to do with this push.
            let (next, _, objects) = commit(b"next", Some(&base_id));
            let unrelated = "e".repeat(40);
            let update = (base.as_str(), next.as_str(), "refs/heads/work");
            let boundaries = [base.as_str(), unrelated.as_str()];
            let report = push_shallow(&state, &boundaries, &[update], capability, &objects).await;
            assert!(report.contains("ok refs/heads/work"), "{report}");
            assert_eq!(head("work").as_deref(), Some(next.as_str()));

            // Here the boundary itself is pushed, so its parent is missing.
            let (root, root_id, mut objects) = commit(b"root", Some(&[7; 20]));
            let (tip, _, more) = commit(b"tip", Some(&root_id));
            objects.extend(more);
            let (whole, _, more) = commit(b"whole", None);
            objects.extend(more);
            let commands = [
                (ZERO, tip.as_str(), "refs/heads/cut"),
                (ZERO, whole.as_str(), "refs/heads/whole"),
            ];
            let report = push_shallow(&state, &[&root], &commands, capability, &objects).await;
            let refused = "ng refs/heads/cut shallow update not allowed";
            assert!(report.contains(refused), "{report}");
            assert_eq!(head("cut"), None);
            // Atomic pushes publish every ref or none.
            assert_eq!(head("whole").is_some(), capability.is_empty(), "{report}");
        }
    }

    #[test]
    fn malformed_boundaries_are_rejected_and_commands_are_left_untouched() {
        let oid = "A".repeat(40);
        let line = encode_line(&format!("shallow {oid}\n")).unwrap();
        let body = format!("{line}0000PACK");
        let (boundaries, rest) = split_boundaries(body.as_bytes()).unwrap();
        assert_eq!((boundaries, rest), (vec!["a".repeat(40)], &b"0000PACK"[..]));
        assert_eq!(split_boundaries(b"").unwrap().1, b"");
        for line in ["shallow abc", "shallow ", &format!("shallow {oid} extra")] {
            let body = encode_line(line).unwrap();
            assert!(split_boundaries(body.as_bytes()).is_err(), "{line}");
        }
        assert!(split_boundaries(b"0001shallow ").is_err());
        assert!(split_boundaries(b"ffffshallow ").is_err());
    }
}
