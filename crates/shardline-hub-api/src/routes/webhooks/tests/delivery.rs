//! Which publications notify `push` hooks, observed at a real HTTP receiver.
//!
//! The receiver is the client's HTTP proxy, so hooks keep a public address and
//! pass every delivery check without leaving the machine.
use super::super::*;
use crate::git::{
    pack::{create_blob_object, create_commit_object, create_tree_object, generate_pack},
    pktline,
};
use axum::{body::Body, http::Request};
use shardline_index::hub::HubRepoType;
use tokio::sync::mpsc;
use tower::ServiceExt;

const REPO: &str = "hooks/repo";
const ZERO: &str = "0000000000000000000000000000000000000000";
const WAIT: std::time::Duration = std::time::Duration::from_secs(20);

/// State with one `push` hook, plus the revisions its receiver is sent.
async fn hooked_state(
    respond: bool,
) -> (
    tempfile::TempDir,
    HubState,
    mpsc::UnboundedReceiver<WebhookEventPayload>,
) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let app = axum::Router::new().fallback(move |body: bytes::Bytes| {
        let sender = sender.clone();
        async move {
            sender.send(serde_json::from_slice(&body).unwrap()).unwrap();
            if !respond {
                std::future::pending::<()>().await;
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let (directory, mut state) = crate::git::smart_http::tests::make_hub_state();
    state.http_client = Some(
        reqwest::Client::builder()
            .proxy(reqwest::Proxy::http(proxy).unwrap())
            .build()
            .unwrap(),
    );
    state
        .store
        .create_repo(HubRepoType::Model, REPO, false)
        .unwrap();
    state
        .store
        .create_webhook(REPO, "http://8.8.8.8/hook", &["push".to_owned()], None)
        .unwrap();
    (directory, state, receiver)
}

async fn post(state: &HubState, uri: &str, content_type: &str, body: Vec<u8>) -> String {
    let response = crate::hub_routes(state.clone(), true)
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", content_type)
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let body = String::from_utf8(bytes.to_vec()).unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn push(state: &HubState, atomic: bool, commands: &[(&str, &str, &str)], pack: &[u8]) {
    let mut request = Vec::new();
    for (index, (old, new, name)) in commands.iter().enumerate() {
        let capabilities = match (index, atomic) {
            (0, true) => "\0report-status atomic",
            (0, false) => "\0report-status",
            _ => "",
        };
        let line = format!("{old} {new} {name}{capabilities}\n");
        request.extend_from_slice(pktline::encode_line(&line).unwrap().as_bytes());
    }
    request.extend_from_slice(b"0000");
    request.extend_from_slice(pack);
    let uri = format!("/models/{REPO}/git-receive-pack");
    let report = post(
        state,
        &uri,
        "application/x-git-receive-pack-request",
        request,
    )
    .await;
    assert!(!report.contains("unpack failed"), "{report}");
}

fn commit(content: &[u8]) -> (String, Vec<u8>) {
    let blob = create_blob_object(content);
    let tree = create_tree_object(&[(0o100644, "file.txt", &blob.sha1())]);
    let commit = create_commit_object(&tree.sha1(), None, "Test <test@example.com>", "Push");
    let head = hex::encode(commit.sha1());
    (head, generate_pack(&[blob, tree, commit]).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn git_push_notifies_push_hooks_once_per_published_revision() {
    for atomic in [false, true] {
        let (_directory, state, mut received) = hooked_state(true).await;
        let (first, pack) = commit(b"first");
        // Two refs at one commit are one new revision; the rejected update of
        // a ref that does not exist publishes nothing.
        push(
            &state,
            atomic,
            &[
                (ZERO, &first, "refs/heads/one"),
                (ZERO, &first, "refs/heads/two"),
            ],
            &pack,
        )
        .await;
        let (rejected, pack) = commit(b"rejected");
        push(
            &state,
            atomic,
            &[(&"f".repeat(40), &rejected, "refs/heads/absent")],
            &pack,
        )
        .await;
        push(&state, atomic, &[(&first, &first, "refs/heads/one")], &[]).await;
        push(&state, atomic, &[(&first, ZERO, "refs/heads/two")], &[]).await;
        let (last, pack) = commit(b"last");
        push(&state, atomic, &[(ZERO, &last, "refs/heads/three")], &pack).await;

        // Separate pushes may be delivered in either order.
        let mut revisions = Vec::new();
        for _ in 0..2 {
            let event = tokio::time::timeout(WAIT, received.recv())
                .await
                .expect("push hook is notified")
                .unwrap();
            assert_eq!((&*event.event, &*event.repository), ("push", REPO));
            revisions.push(event.revision);
        }
        revisions.sort();
        let mut expected = vec![first, last];
        expected.sort();
        assert_eq!(revisions, expected, "atomic: {atomic}");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(received.try_recv().is_err(), "atomic: {atomic}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_receivers_do_not_delay_commits() {
    let (_directory, state, mut received) = hooked_state(false).await;
    // More commits than delivery slots, none of which is ever released.
    for index in 0..20 {
        let body = format!(
            "{{\"header\":{{\"message\":\"c{index}\"}}}}\n\
             {{\"file\":{{\"path\":\"f{index}\",\"content\":\"eA==\"}}}}\n"
        );
        tokio::time::timeout(
            WAIT,
            post(
                &state,
                &format!("/api/models/{REPO}/commit/main"),
                "application/x-ndjson",
                body.into_bytes(),
            ),
        )
        .await
        .expect("commit does not wait for webhook receivers");
    }
    assert!(received.recv().await.is_some());
}
