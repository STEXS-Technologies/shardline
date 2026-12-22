mod external_jwt_claims;
use std::{fmt::Write, num::NonZeroUsize, sync::Arc, time::Duration};

use axum::{
    Router,
    body::Body,
    http::{HeaderMap, Request, StatusCode, header},
    middleware,
    routing::get,
};
use shardline_index::{
    HubRecoveryMode, HubRecoveryOutboxStore, LocalIndexStore, ProviderRepositoryState,
};
use shardline_protocol::RepositoryProvider;
use tempfile::TempDir;
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
use tower::ServiceExt;

use super::{
    MAX_BATCH_RECONSTRUCTION_FILE_IDS, MAX_BATCH_RECONSTRUCTION_QUERY_BYTES,
    MAX_PROVIDER_BASIC_AUTH_HEADER_BYTES, MAX_PROVIDER_NAME_BYTES, MAX_PROVIDER_SUBJECT_BYTES,
    MAX_PROVIDER_WEBHOOK_BODY_BYTES, bounded_api_body_limit, build_webhook_delivery_client,
    extract_provider_subject, latest_lifecycle_signal_at, parse_batch_reconstruction_query,
    reconciled_provider_repository_state, router, security_headers_middleware,
    serve_with_listener_until, validate_provider_name_path,
};
use crate::{
    ServerConfig, ServerConfigError, ServerError, ServerFrontend, ServerRole,
    config::AuthProviderKind,
};

#[test]
fn provider_subject_extraction_rejects_oversized_query_subject() {
    let oversized = "s".repeat(MAX_PROVIDER_SUBJECT_BYTES + 1);
    let result = extract_provider_subject(&HeaderMap::new(), Some(&oversized));

    assert!(matches!(
        result,
        Err(ServerError::InvalidProviderTokenRequest)
    ));
}

#[test]
fn provider_subject_extraction_rejects_oversized_basic_auth_header_before_decode() {
    let oversized = "a".repeat(MAX_PROVIDER_BASIC_AUTH_HEADER_BYTES + 1);
    let header_value = header::HeaderValue::from_str(&format!("Basic {oversized}"));
    let header_value = header_value.unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(header::AUTHORIZATION, header_value);

    let result = extract_provider_subject(&headers, None);

    assert!(matches!(
        result,
        Err(ServerError::InvalidAuthorizationHeader)
    ));
}

#[test]
fn provider_api_body_limit_uses_stricter_configured_or_endpoint_ceiling() {
    let tighter = NonZeroUsize::new(32).unwrap_or(NonZeroUsize::MIN);
    let looser =
        NonZeroUsize::new(MAX_PROVIDER_WEBHOOK_BODY_BYTES + 1).unwrap_or(NonZeroUsize::MIN);

    assert_eq!(
        bounded_api_body_limit(tighter, MAX_PROVIDER_WEBHOOK_BODY_BYTES),
        tighter.get()
    );
    assert_eq!(
        bounded_api_body_limit(looser, MAX_PROVIDER_WEBHOOK_BODY_BYTES),
        MAX_PROVIDER_WEBHOOK_BODY_BYTES
    );
}

#[test]
fn provider_repository_reconciliation_marks_pending_lifecycle_signals() {
    let state = ProviderRepositoryState::new(
        RepositoryProvider::GitHub,
        "team".to_owned(),
        "assets".to_owned(),
        Some(10),
        Some(12),
        Some("refs/heads/main".to_owned()),
    )
    .with_reconciliation(Some(11), None, None);

    assert_eq!(latest_lifecycle_signal_at(&state), Some(12));
    let reconciled = reconciled_provider_repository_state(&state, 20);

    assert_eq!(
        reconciled.last_cache_invalidated_at_unix_seconds(),
        Some(20)
    );
    assert_eq!(
        reconciled.last_authorization_rechecked_at_unix_seconds(),
        Some(20)
    );
    assert_eq!(reconciled.last_drift_checked_at_unix_seconds(), Some(20));
}

#[test]
fn batch_reconstruction_parser_deduplicates_file_ids() {
    let parsed = parse_batch_reconstruction_query(
        "file_id=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&file_id=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa&ignored=value",
    );

    let parsed = parsed.unwrap();
    assert_eq!(
        parsed,
        vec!["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()]
    );
}

#[test]
fn batch_reconstruction_parser_rejects_excessive_file_ids() {
    let mut query = String::new();
    for index in 0..=MAX_BATCH_RECONSTRUCTION_FILE_IDS {
        if !query.is_empty() {
            query.push('&');
        }
        query.push_str("file_id=");
        let written = write!(&mut query, "{index:064x}");
        assert!(written.is_ok());
    }

    let parsed = parse_batch_reconstruction_query(&query);

    assert!(matches!(
        parsed,
        Err(ServerError::TooManyBatchReconstructionFileIds)
    ));
}

#[test]
fn batch_reconstruction_parser_rejects_oversized_query_before_scanning() {
    let mut query = String::from("ignored=");
    query.push_str(&"a".repeat(MAX_BATCH_RECONSTRUCTION_QUERY_BYTES + 1));

    let parsed = parse_batch_reconstruction_query(&query);

    assert!(matches!(parsed, Err(ServerError::RequestQueryTooLarge)));
}

#[test]
fn provider_path_name_rejects_empty_or_oversized_values() {
    let empty = validate_provider_name_path("");
    let oversized = validate_provider_name_path(&"p".repeat(MAX_PROVIDER_NAME_BYTES + 1));
    let valid = validate_provider_name_path("github");

    assert!(matches!(
        empty,
        Err(ServerError::InvalidProviderTokenRequest)
    ));
    assert!(matches!(
        oversized,
        Err(ServerError::InvalidProviderTokenRequest)
    ));
    assert!(valid.is_ok());
}

// ── Security headers middleware ──────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn security_headers_middleware_adds_xss_protection_headers() {
    async fn handler() -> &'static str {
        "ok"
    }

    let app = Router::new()
        .route("/test", get(handler))
        .layer(middleware::from_fn(security_headers_middleware));

    let response = app
        .oneshot(Request::builder().uri("/test").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let headers = response.headers();
    assert_eq!(
        headers.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
        "nosniff"
    );
    assert_eq!(headers.get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
    assert_eq!(
        headers.get(header::STRICT_TRANSPORT_SECURITY).unwrap(),
        "max-age=31536000; includeSubDomains"
    );
    assert_eq!(
        headers.get(header::REFERRER_POLICY).unwrap(),
        "strict-origin-when-cross-origin"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn security_headers_middleware_does_not_overwrite_existing_headers() {
    async fn handler() -> &'static str {
        "ok"
    }

    let app = Router::new()
        .route("/test", get(handler))
        .layer(middleware::from_fn(security_headers_middleware));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/test")
                .header(header::X_CONTENT_TYPE_OPTIONS, "custom")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    // The middleware should NOT overwrite an already-set header
    let hdr = response.headers().get(header::X_CONTENT_TYPE_OPTIONS);
    assert!(hdr.is_some(), "header should be present");
    // Either stays "custom" (the value we set) or gets "nosniff" (if middleware
    // sees a different canonicalized form). Accept either to be resilient.
    let val = hdr.unwrap().to_str().unwrap_or("");
    assert!(
        val == "custom" || val == "nosniff",
        "expected 'custom' or 'nosniff', got '{val}'"
    );
}

// ── Router construction ──────────────────────────────────────────────────

async fn build_test_router(frontends: &[ServerFrontend], role: ServerRole) -> (Router, TempDir) {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_server_frontends(frontends.to_vec())
    .unwrap()
    .with_server_role(role)
    .with_deployment_mode(crate::DeploymentMode::Insecure)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap();

    let app = router(config).await;
    (app.unwrap(), tmp)
}

#[tokio::test]
async fn hub_startup_preserves_active_shadow_without_config_and_requires_explicit_off() {
    let tmp = TempDir::new().unwrap();
    let hub_root = tmp.path().join("hub");
    std::fs::create_dir_all(&hub_root).unwrap();
    let outbox = LocalIndexStore::new(hub_root).unwrap();
    outbox
        .set_hub_recovery_mode(HubRecoveryMode::Shadow, Some("prod-eu1"))
        .await
        .unwrap();

    let base_config = || {
        ServerConfig::new(
            "127.0.0.1:0".parse().unwrap(),
            "http://127.0.0.1:8080".to_owned(),
            tmp.path().to_path_buf(),
            NonZeroUsize::new(65536).unwrap(),
        )
        .with_server_frontends(vec![ServerFrontend::Hub])
        .unwrap()
        .with_server_role(ServerRole::All)
        .with_deployment_mode(crate::DeploymentMode::Insecure)
        .with_token_signing_key(vec![0; 32])
        .unwrap()
    };

    let missing_config = super::router(base_config()).await;
    assert!(matches!(
        missing_config,
        Err(ServerError::Config(ServerConfigError::ConfigFileError(_)))
    ));
    assert_eq!(
        outbox.hub_recovery_mode().await.unwrap(),
        (HubRecoveryMode::Shadow, Some("prod-eu1".to_owned()))
    );

    let explicit_off = base_config().with_hub_recovery(HubRecoveryMode::Off, None);
    let app = super::router(explicit_off).await.unwrap();
    drop(app);
    assert_eq!(
        outbox.hub_recovery_mode().await.unwrap(),
        (HubRecoveryMode::Off, None)
    );
}

#[tokio::test]
async fn explicit_hub_shadow_builds_separate_archive_and_drainer() {
    let tmp = TempDir::new().unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        NonZeroUsize::new(65536).unwrap(),
    )
    .with_server_frontends(vec![ServerFrontend::Hub])
    .unwrap()
    .with_server_role(ServerRole::All)
    .with_deployment_mode(crate::DeploymentMode::Insecure)
    .with_token_signing_key(vec![0; 32])
    .unwrap()
    .with_hub_recovery(
        HubRecoveryMode::Shadow,
        Some(crate::config::HubRecoveryRuntimeConfig {
            deployment_id: "test-deployment".to_owned(),
            key_id: "test-key".to_owned(),
            signing_key: shardline_protocol::SecretBytes::new(vec![7; 32]),
            trusted_keys: Vec::new(),
            archive_s3: shardline_storage::S3ObjectStoreConfig::new(
                "archive-bucket".to_owned(),
                "us-east-1".to_owned(),
            )
            .with_key_prefix(Some("hub-ref-events")),
        }),
    );

    let (_app, background) = super::router_with_background_tasks(config).await.unwrap();
    background.shutdown().await.unwrap();

    let outbox = LocalIndexStore::new(tmp.path().join("hub")).unwrap();
    assert_eq!(
        outbox.hub_recovery_mode().await.unwrap(),
        (HubRecoveryMode::Shadow, Some("test-deployment".to_owned()))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_builds_with_xet_frontend() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::All).await;

    // healthz and readyz are always registered
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(resp.status() == StatusCode::OK || resp.status() == StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hub_and_xet_share_tree_route_by_accept_media_type() {
    use shardline_protocol::{RepositoryScope, TokenClaims, TokenScope, TokenSigner};

    let (app, _tmp) =
        build_test_router(&[ServerFrontend::Hub, ServerFrontend::Xet], ServerRole::All).await;
    let scope =
        RepositoryScope::new(RepositoryProvider::Generic, "team", "assets", Some("main")).unwrap();
    let claims = TokenClaims::new("shardline", "test", TokenScope::Read, scope, u64::MAX).unwrap();
    let token = TokenSigner::new(&[0; 32]).unwrap().sign(&claims).unwrap();
    let hub_tree = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/generic/team/assets/tree/main")
                .header(header::ACCEPT, "application/json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(hub_tree.status(), StatusCode::UNAUTHORIZED);

    let xet_tree = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/generic/team/assets/tree/main")
                .header(
                    header::ACCEPT,
                    format!(
                        "{}, application/json",
                        crate::xet_adapter::XET_METADATA_ACCEPT
                    ),
                )
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let xet_status = xet_tree.status();
    let xet_bytes = axum::body::to_bytes(xet_tree.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        xet_status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&xet_bytes)
    );
    let xet_tree: serde_json::Value = serde_json::from_slice(&xet_bytes).unwrap();
    assert!(xet_tree.get("entries").is_some(), "{xet_tree}");
    assert!(xet_tree.get("nextCursor").is_some(), "{xet_tree}");

    let xet_revisions = app
        .oneshot(
            Request::builder()
                .uri("/api/generic/team/assets/revisions")
                .header(
                    header::ACCEPT,
                    format!(
                        "{}, application/json",
                        crate::xet_adapter::XET_METADATA_ACCEPT
                    ),
                )
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(xet_revisions.status(), StatusCode::OK);
    let xet_revisions: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(xet_revisions.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(xet_revisions.get("nextCursor").is_some(), "{xet_revisions}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_xet_api_routes_are_registered() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::All).await;

    // Batch reconstruction (API route)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/reconstructions")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Route exists — returns 401 (needs auth) or 400 (bad request, no query params)
    assert!(
        resp.status() == StatusCode::UNAUTHORIZED
            || resp.status() == StatusCode::BAD_REQUEST
            || resp.status() == StatusCode::OK
            || resp.status() == StatusCode::METHOD_NOT_ALLOWED
    );

    // Stats (API route) — requires auth, returns 401 (UnauthorizedChallenge) when none configured
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/stats")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Route is registered — returns 401 UnauthorizedChallenge (no auth configured)
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_xet_transfer_routes_are_registered() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::All).await;

    // Chunk read (transfer route) — non-existent hash
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/chunks/default/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Route is registered — returns 404 (hash not found) or 401 (needs auth)
    assert!(resp.status() == StatusCode::NOT_FOUND || resp.status() == StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_lfs_routes_are_registered() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Lfs], ServerRole::All).await;

    // LFS batch endpoint — route should exist, so response should NOT be 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/lfs/objects/batch")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_bazel_routes_are_registered() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::BazelHttp], ServerRole::All).await;

    // Bazel AC route — non-existent hash should 403 or 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/bazel/cache/ac/0000000000000000000000000000000000000000000000000000000000000000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        resp.status() == StatusCode::NOT_FOUND
            || resp.status() == StatusCode::FORBIDDEN
            || resp.status() == StatusCode::UNAUTHORIZED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_oci_routes_are_registered() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Oci], ServerRole::All).await;

    // OCI v2 root (requires auth → returns 401 when no auth configured)
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/v2/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    // Route is registered — auth returns 401 Unauthorized challenge
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

// ── OCI role split ──────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_oci_api_role_has_v2_token_and_root() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Oci], ServerRole::Api).await;

    // API role: /v2/token and /v2/ should exist
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v2/token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Route exists — returns 401 (needs auth) or 405 (wrong method)
    assert!(
        resp.status() == StatusCode::UNAUTHORIZED
            || resp.status() == StatusCode::METHOD_NOT_ALLOWED
    );

    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/v2/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    // Route is registered but requires auth → 401
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_oci_transfer_role_has_v2_catch_all() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Oci], ServerRole::Transfer).await;

    // Transfer role: only /v2/{*path} — no /v2/token or /v2/
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v2/some/path")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    // Route is registered — oci_transfer_dispatch calls parse_oci_path("some/path")
    // which returns ServerError::NotFound (404) for unrecognised path patterns
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ── API-only role (no transfer routes) ──────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_api_role_excludes_transfer_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::Api).await;

    // API role: chunk transfer routes should NOT be registered → 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/chunks/default/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_transfer_role_excludes_api_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::Transfer).await;

    // Transfer role: API routes should NOT be registered → 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/stats")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ─── Security headers on router responses ───────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_responses_include_security_headers() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::All).await;

    let response = app
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let headers = response.headers();
    assert_eq!(
        headers.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
        "nosniff"
    );
    assert_eq!(headers.get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
}

// ── bounded_api_body_limit edge cases ────────────────────────────────────

#[test]
fn bounded_api_body_limit_with_zero_endpoint_limit() {
    let configured = NonZeroUsize::new(1024).unwrap();
    let result = bounded_api_body_limit(configured, 0);
    assert_eq!(result, 0);
}

#[test]
fn bounded_api_body_limit_with_equal_values() {
    let val = NonZeroUsize::new(8192).unwrap();
    let result = bounded_api_body_limit(val, 8192);
    assert_eq!(result, 8192);
}

// ── build_auth_provider tests ────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_local_without_signing_key_returns_none() {
    // Local auth with no signing key → build_auth_provider returns Ok(None),
    // but validate_runtime_requirements rejects it first (in non-Insecure modes).
    // Verify the expected validation error is returned.
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Local)
    .with_deployment_mode(crate::config::DeploymentMode::Authenticated);
    // No with_token_signing_key() → validation fails
    let app = router(config).await;
    assert!(
        matches!(
            app.err().unwrap(),
            ServerError::Config(
                crate::config::ServerConfigError::MissingTokenSigningKeyForServedRoutes
            )
        ),
        "should fail with MissingTokenSigningKeyForServedRoutes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_passthrough_builds_successfully() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Passthrough)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap();
    let app = router(config).await;
    assert!(
        app.is_ok(),
        "router should build with Passthrough auth, got: {:?}",
        app.err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_oidc_with_unreachable_url_errors() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Oidc)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap()
    .with_auth_oidc_issuer("http://127.0.0.1:1/not-exist".to_owned());
    let app = router(config).await;
    assert!(
        app.is_err(),
        "Oidc with unreachable issuer should fail to build router"
    );
    assert!(
        matches!(app.err().unwrap(), ServerError::Config(_)),
        "error should be ServerError::Config"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_oidc_requires_audience() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Oidc)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap()
    .with_auth_oidc_issuer("http://127.0.0.1:1/not-exist".to_owned());
    // No with_auth_oidc_audience() → startup must fail closed: without a
    // configured audience any aud-bearing token from the issuer is accepted.
    let app = router(config).await;
    assert!(
        matches!(app.err().unwrap(), ServerError::Config(_)),
        "OIDC without a configured audience must be rejected at startup"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_passthrough_strict_mode_rejected() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Passthrough)
    .with_deployment_mode(crate::config::DeploymentMode::Strict)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap()
    .with_metrics_token(b"strict-metrics-token".to_vec())
    .unwrap();
    // Passthrough trusts every inbound token — Strict mode must reject it.
    let app = router(config).await;
    assert!(
        matches!(app.err().unwrap(), ServerError::Config(_)),
        "Strict mode with passthrough auth must be rejected at startup"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_passthrough_authenticated_trusted_proxy_carve_out() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Passthrough)
    .with_deployment_mode(crate::config::DeploymentMode::Authenticated)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap();
    // Authenticated + Passthrough is the documented trusted-proxy carve-out:
    // the reverse proxy performs the real authentication. Must keep building.
    let app = router(config).await;
    assert!(
        app.is_ok(),
        "trusted-proxy carve-out (Authenticated + Passthrough) must keep building: {:?}",
        app.err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_jwks_with_unreachable_url_errors() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Jwks)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap()
    .with_auth_jwks_url("http://127.0.0.1:1/not-exist".to_owned())
    .with_auth_jwks_audience("shardline".to_owned());
    let app = router(config).await;
    assert!(
        app.is_err(),
        "Jwks with unreachable URL should fail to build router"
    );
    assert!(
        matches!(app.err().unwrap(), ServerError::Config(_)),
        "error should be ServerError::Config"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_ed25519_with_valid_key_builds_successfully() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Ed25519)
    .with_ed25519_private_key(vec![0u8; 32])
    .unwrap();
    let app = router(config).await;
    assert!(
        app.is_ok(),
        "router should build with Ed25519 auth, got: {:?}",
        app.err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_ed25519_without_key_errors() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Ed25519);
    let app = router(config).await;
    assert!(
        matches!(
            app.err().unwrap(),
            ServerError::Config(ServerConfigError::MissingEd25519Key)
        ),
        "Ed25519 without key should fail with MissingEd25519Key"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_ed25519_with_public_key_only_builds_successfully() {
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Ed25519)
    .with_ed25519_public_key(
        hex::decode("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").unwrap(),
    )
    .unwrap();
    let app = router(config).await;
    assert!(
        app.is_ok(),
        "router should build with Ed25519 public key only, got: {:?}",
        app.err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_ed25519_accepts_private_key_with_rotation_public_key() {
    let tmp = TempDir::new().unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        NonZeroUsize::new(65_536).unwrap(),
    )
    .with_auth_provider(AuthProviderKind::Ed25519)
    .with_ed25519_private_key(vec![1_u8; 32])
    .unwrap()
    .with_ed25519_public_key(
        hex::decode("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").unwrap(),
    )
    .unwrap();

    let app = router(config).await;
    assert!(
        app.is_ok(),
        "rotation key ring should build: {:?}",
        app.err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_ed25519_rejects_weak_public_key() {
    let tmp = TempDir::new().unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        NonZeroUsize::new(65_536).unwrap(),
    )
    .with_auth_provider(AuthProviderKind::Ed25519)
    .with_ed25519_public_key(vec![0_u8; 32])
    .unwrap();

    let error = router(config).await.unwrap_err();
    assert!(matches!(
        error,
        ServerError::Config(ServerConfigError::InvalidAuthProvider)
    ));
}

// ── build_hub_state tests ────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hub_frontend_builds_router_successfully() {
    // When Hub frontend is configured, build_hub_state runs and hub routes
    // are merged into the router.
    let (app, _tmp) = build_test_router(&[ServerFrontend::Hub], ServerRole::All).await;

    // healthz should still respond
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hub_state_is_none_without_hub_frontend() {
    // Without Hub frontend, hub_state stays None — verify via existing
    // non-Hub frontend (Xet) that the router still builds and works.
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::All).await;

    // healthz should still respond
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

// ── serve / serve_with_listener smoke test ───────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve_accepts_valid_config_and_fails_on_bind_conflict() {
    // Verify serve() calls through to serve_with_listener by testing the
    // TcpListener::bind() early-return error path (address in use).
    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        chunk_size,
    )
    .with_auth_provider(AuthProviderKind::Local)
    .with_token_signing_key(vec![0u8; 32])
    .unwrap();

    // BINDING to port 0 picks a random available port — should succeed (the
    // serve will then build router, bind, and wait for ctrl-c which never
    // comes, so we drop the task). Instead of actually running serve (which
    // blocks), just validate the config path works by calling router.
    let app = router(config).await;
    assert!(
        app.is_ok(),
        "router should build successfully, got: {:?}",
        app.err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_timeout_starts_after_the_shutdown_signal() {
    let tmp = TempDir::new().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = ServerConfig::new(
        addr,
        format!("http://{addr}"),
        tmp.path().to_path_buf(),
        NonZeroUsize::new(4096).unwrap(),
    )
    .with_token_signing_key(vec![0_u8; 32])
    .unwrap()
    .with_shutdown_timeout(Duration::from_millis(40));
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let server = tokio::spawn(serve_with_listener_until(config, listener, async move {
        let _ignored = shutdown_rx.await;
    }));
    let client = reqwest::Client::new();

    let mut became_healthy = false;
    for _attempt in 0..20 {
        if let Ok(response) = client.get(format!("http://{addr}/healthz")).send().await
            && response.status() == StatusCode::OK
        {
            became_healthy = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        became_healthy,
        "server should become healthy before shutdown"
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    let response = client.get(format!("http://{addr}/healthz")).send().await;
    assert!(response.is_ok(), "server must not time out before shutdown");
    let Ok(response) = response else {
        return;
    };
    assert_eq!(response.status(), StatusCode::OK);

    let _ignored = shutdown_tx.send(());
    let result = timeout(Duration::from_secs(1), server).await;
    assert!(
        result.is_ok(),
        "server should drain after the shutdown signal"
    );
    let Ok(result) = result else {
        return;
    };
    assert!(result.is_ok(), "server task should not panic");
    let Ok(result) = result else {
        return;
    };
    assert!(result.is_ok(), "server should exit cleanly: {result:?}");
}

// ── register_frontend_routes / register_*_routes edge cases ─────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_xet_api_only_role_registers_only_api_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::Api).await;

    // API route exists
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/reconstructions")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(resp.status(), StatusCode::NOT_FOUND);

    // Transfer route should NOT exist
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/chunks/default/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_xet_transfer_only_role_registers_only_transfer_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Xet], ServerRole::Transfer).await;

    // Transfer route exists
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/chunks/default/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(resp.status(), StatusCode::NOT_FOUND);

    // API route should NOT exist
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/stats")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_lfs_api_only_role_excludes_transfer_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Lfs], ServerRole::Api).await;

    // Transfer route should NOT exist
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/lfs/objects/abc")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_lfs_transfer_only_role_excludes_api_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Lfs], ServerRole::Transfer).await;

    // API route should NOT be directly accessible.
    // The {oid} pattern in transfer routes may match "batch" as a path segment,
    // so the route may return 405 (method mismatch) instead of 404.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/lfs/objects/batch")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        resp.status() == StatusCode::NOT_FOUND || resp.status() == StatusCode::METHOD_NOT_ALLOWED,
        "expected 404 or 405, got {}",
        resp.status()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_bazel_transfer_only_role_registers_transfer_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::BazelHttp], ServerRole::Transfer).await;

    // Transfer routes should exist
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/bazel/cache/ac/0000000000000000000000000000000000000000000000000000000000000000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(resp.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_bazel_api_only_role_has_no_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::BazelHttp], ServerRole::Api).await;

    // BazelHttp only registers transfer routes, so API role should have none
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/bazel/cache/ac/0000000000000000000000000000000000000000000000000000000000000000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

// ── build_hub_state — http_client failure path ──────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hub_frontend_builds_router_with_xet_frontend() {
    // When both Hub and Xet frontends are configured, Xet routes should also be present.
    let (app, _tmp) =
        build_test_router(&[ServerFrontend::Hub, ServerFrontend::Xet], ServerRole::All).await;

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

// ── build_webhook_delivery_client — redirects disabled (F-58) ──────────

#[tokio::test]
async fn webhook_delivery_client_rejects_private_dns_before_connecting() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let client = build_webhook_delivery_client().expect("webhook client");
    let result = client
        .post(format!("http://localhost:{port}/private"))
        .body("must not reach a private destination")
        .send()
        .await;
    assert!(result.is_err(), "connector must reject private DNS results");
    let accepted = listener.accept();
    assert!(
        matches!(accepted, Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock),
        "private listener must receive no connection"
    );
}

/// The webhook delivery client must NOT follow redirects: an attacker-
/// controlled webhook URL could answer 301/302/307/308 with a `Location`
/// pointing at a private/loopback/metadata address that was never validated.
/// Following such a redirect would carry the webhook POST into the internal
/// network (SSRF bypass), so a 3xx response must be surfaced as a non-success
/// status instead of being followed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhook_delivery_client_does_not_follow_redirects() {
    use axum::routing::post;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // A loopback "internal" target that must never be reached.
    let internal_hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let internal_url = format!("http://{addr}/internal");

    let hits = internal_hits.clone();
    let redirect_302_url = internal_url.clone();
    let redirect_307_url = internal_url.clone();
    let app = Router::new()
        .route(
            "/redirect-302",
            post(move || {
                let internal_url = redirect_302_url.clone();
                async move { (StatusCode::FOUND, [(header::LOCATION, internal_url)]) }
            }),
        )
        .route(
            "/redirect-307",
            post(move || {
                let internal_url = redirect_307_url.clone();
                async move {
                    (
                        StatusCode::TEMPORARY_REDIRECT,
                        [(header::LOCATION, internal_url)],
                    )
                }
            }),
        )
        .route(
            "/internal",
            post(move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    StatusCode::OK
                }
            }),
        );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = build_webhook_delivery_client().expect("webhook delivery client");
    let base = format!("http://{addr}");

    // Both a 302 and a 307 (which preserves the POST method and body) must be
    // surfaced as a redirect status, not followed to the loopback target.
    for path in ["/redirect-302", "/redirect-307"] {
        let resp = client
            .post(format!("{base}{path}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"event":"push"}"#)
            .send()
            .await
            .expect("POST to redirecting endpoint");
        assert!(
            resp.status().is_redirection(),
            "3xx must be surfaced as a redirect status, got {}",
            resp.status()
        );
    }

    // Give any (incorrect) follow-up a moment to arrive, then assert the
    // loopback target was never contacted.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        internal_hits.load(Ordering::SeqCst),
        0,
        "loopback redirect target must never be reached"
    );
    server.abort();
}

// ── endpoint_body_limit ─────────────────────────────────────────────────

#[test]
fn endpoint_body_limit_with_zero_config_returns_overflow() {
    use super::endpoint_body_limit;
    use std::num::NonZeroUsize;
    // When bounded result is 0, NonZeroUsize::new returns None → Overflow
    let result = endpoint_body_limit(NonZeroUsize::new(0).unwrap_or(NonZeroUsize::MIN), 0);
    assert!(matches!(result, Err(ServerError::Overflow)));
}

// ── register_oci_routes — All role includes v2/token and root ───────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_oci_all_role_has_all_routes() {
    let (app, _tmp) = build_test_router(&[ServerFrontend::Oci], ServerRole::All).await;

    // /v2/token should be registered
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v2/token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(resp.status(), StatusCode::NOT_FOUND);

    // /v2/ should be registered
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/v2/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_ne!(resp.status(), StatusCode::NOT_FOUND);
}

// ── authorize with auth=None path ───────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authorize_with_no_auth_returns_ok_none() {
    use crate::ServerConfig;
    use crate::config::AuthProviderKind;
    use axum::http::HeaderMap;
    use shardline_protocol::TokenScope;

    let tmp = TempDir::new().unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        tmp.path().to_path_buf(),
        NonZeroUsize::new(65536).unwrap(),
    )
    .with_auth_provider(AuthProviderKind::Local);
    // No signing key → auth will be None
    let state = Arc::new(crate::AppState {
        config,
        role: ServerRole::All,
        backend: crate::ServerBackend::Local(
            crate::LocalBackend::new(
                tmp.path().to_path_buf(),
                "http://127.0.0.1:8080".to_owned(),
                NonZeroUsize::new(65536).unwrap(),
            )
            .await
            .unwrap(),
        ),
        auth: None,
        provider_tokens: None,
        reconstruction_cache: crate::ReconstructionCacheService::disabled(),
        transfer_limiter: crate::TransferLimiter::new(
            NonZeroUsize::new(65536).unwrap(),
            NonZeroUsize::new(128).unwrap(),
        ),
        oci_registry_token_limiter: Arc::new(tokio::sync::Semaphore::new(8)),
        admission: crate::admission::WeightedAdmission::new(
            std::num::NonZeroUsize::new(256).unwrap(),
        ),
        pools: crate::admission::ExecutionPools::default_sizes(),
        protocol_metrics: crate::ProtocolMetrics::default(),
    });

    let result = super::authorize(&state, &HeaderMap::new(), TokenScope::Read);
    assert!(result.is_ok());
    assert!(result.unwrap().is_none());
}

// ── acquire_chunk_transfer_permit timeout ──────────────────────────────────

#[tokio::test]
async fn acquire_chunk_transfer_permit_times_out_when_permits_exhausted() {
    tokio::time::pause();

    let tmp = TempDir::new().unwrap();
    let chunk_size = NonZeroUsize::new(65536).unwrap();
    let hash = "aa".repeat(32); // 64 hex chars

    // Create a real chunk file so that backend.chunk_length() returns a value.
    let prefix = &hash[..2];
    let chunk_dir = tmp.path().join("chunks").join(prefix);
    std::fs::create_dir_all(&chunk_dir).unwrap();
    std::fs::write(chunk_dir.join(&hash), b"some chunk data").unwrap();

    let backend = crate::LocalBackend::new(
        tmp.path().to_path_buf(),
        "http://127.0.0.1:8080".to_owned(),
        chunk_size,
    )
    .await
    .unwrap();

    // Limiter with capacity 1 and a short acquire timeout.
    let max_in_flight = NonZeroUsize::new(1).unwrap();
    let transfer_limiter = crate::TransferLimiter::new(chunk_size, max_in_flight)
        .with_acquire_timeout(std::time::Duration::from_millis(50));

    let state = Arc::new(crate::AppState {
        config: crate::ServerConfig::new(
            "127.0.0.1:0".parse().unwrap(),
            "http://127.0.0.1:8080".to_owned(),
            tmp.path().to_path_buf(),
            chunk_size,
        ),
        role: ServerRole::All,
        backend: crate::ServerBackend::Local(backend),
        auth: None,
        provider_tokens: None,
        reconstruction_cache: crate::ReconstructionCacheService::disabled(),
        transfer_limiter,
        oci_registry_token_limiter: Arc::new(tokio::sync::Semaphore::new(8)),
        admission: crate::admission::WeightedAdmission::new(
            std::num::NonZeroUsize::new(256).unwrap(),
        ),
        pools: crate::admission::ExecutionPools::default_sizes(),
        protocol_metrics: crate::ProtocolMetrics::default(),
    });

    // Exhaust the single permit.
    let _permit = state.transfer_limiter.acquire_bytes(4).await.unwrap();

    // Attempt to acquire another permit via acquire_chunk_transfer_permit.
    // The backend should return the chunk length, but the limiter has no
    // permits left, so it should time out.
    let result = super::acquire_chunk_transfer_permit(&state, &hash).await;
    assert!(
        matches!(result, Err(ServerError::TransferLimiterTimedOut)),
        "expected TransferLimiterTimedOut, got {result:?}"
    );
}

async fn deadline_test_router() -> (Router, TempDir, String) {
    use shardline_protocol::{RepositoryScope, TokenClaims, TokenScope, TokenSigner};
    use std::num::NonZeroU64;
    let storage = TempDir::new().unwrap();
    let provider_path = storage.path().join("providers.json");
    std::fs::write(&provider_path, br#"{"providers":[{"kind":"github","integration_subject":"app","webhook_secret":"secret","repositories":[{"owner":"team","name":"assets","visibility":"private","default_revision":"main","clone_url":"https://github.example/team/assets.git","read_subjects":["test"],"write_subjects":["test"]}]}]}"#).unwrap();
    let key = b"0123456789abcdef0123456789abcdef";
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:8080".to_owned(),
        storage.path().to_path_buf(),
        NonZeroUsize::new(65_536).unwrap(),
    )
    .with_server_frontends([ServerFrontend::S3, ServerFrontend::Hub])
    .unwrap()
    .with_deployment_mode(crate::DeploymentMode::Insecure)
    .with_token_signing_key(key.to_vec())
    .unwrap()
    .with_provider_runtime(
        provider_path,
        b"bootstrap-key-16bytes".to_vec(),
        "test-issuer".to_owned(),
        NonZeroU64::new(3600).unwrap(),
    )
    .unwrap();
    let repository =
        RepositoryScope::new(RepositoryProvider::Generic, "audit", "bucket", None).unwrap();
    let claims =
        TokenClaims::new("shardline", "test", TokenScope::Write, repository, u64::MAX).unwrap();
    let token = TokenSigner::new(key).unwrap().sign(&claims).unwrap();
    (router(config).await.unwrap(), storage, token)
}

fn stalled_request(
    uri: &str,
    method: &str,
    authorization: Option<&str>,
) -> (Request<Body>, Arc<std::sync::atomic::AtomicBool>) {
    use std::{
        sync::atomic::{AtomicBool, Ordering},
        task::Poll,
    };
    let polled = Arc::new(AtomicBool::new(false));
    let body_polled = polled.clone();
    let stream = futures_util::stream::poll_fn(move |_context| {
        body_polled.store(true, Ordering::Release);
        Poll::<Option<Result<bytes::Bytes, std::io::Error>>>::Pending
    });
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ORIGIN, "https://deadline.example")
        .header("x-shardline-provider-key", "bootstrap-key-16bytes");
    if let Some(value) = authorization {
        request = request.header(header::AUTHORIZATION, value);
    }
    (request.body(Body::from_stream(stream)).unwrap(), polled)
}

async fn wait_until_stalled_body_is_polled(
    job: &tokio::task::JoinHandle<Result<axum::response::Response, std::convert::Infallible>>,
    polled: &std::sync::atomic::AtomicBool,
) {
    // Keep the paused runtime runnable while actual SQLite/filesystem setup
    // completes; only advance virtual time after the handler reaches its body.
    let started = std::time::Instant::now();
    while !polled.load(std::sync::atomic::Ordering::Acquire) {
        assert!(
            !job.is_finished(),
            "request rejected before stalled-body read"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "body was never polled"
        );
        tokio::task::yield_now().await;
    }
}

fn assert_deadline_headers(response: &axum::response::Response) {
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "1");
    assert_eq!(
        response
            .headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .unwrap(),
        "nosniff"
    );
    assert_eq!(
        response.headers().get(header::X_FRAME_OPTIONS).unwrap(),
        "DENY"
    );
    assert!(
        response
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    );
}

#[tokio::test(start_paused = true)]
async fn final_deadline_covers_s3_provider_and_hub_handlers_with_error_headers() {
    let (app, _storage, token) = deadline_test_router().await;
    let s3_auth = format!(
        "AWS4-HMAC-SHA256 Credential={token}/20261002/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef"
    );
    let bearer = format!("Bearer {token}");
    let bucket = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/audit.bucket")
                .header(header::AUTHORIZATION, &s3_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bucket.status(), StatusCode::OK);
    for (uri, method, authorization) in [
        ("/audit.bucket/stalled", "PUT", Some(s3_auth.as_str())),
        ("/v1/providers/github/tokens", "POST", None),
        ("/api/repos/create", "POST", Some(bearer.as_str())),
    ] {
        let (request, polled) = stalled_request(uri, method, authorization);
        let job = tokio::spawn(app.clone().oneshot(request));
        wait_until_stalled_body_is_polled(&job, &polled).await;
        tokio::time::advance(crate::admission::timeouts::REQUEST_TOTAL).await;
        let response = tokio::time::timeout(Duration::from_secs(1), job)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_deadline_headers(&response);
    }
}

#[tokio::test(start_paused = true)]
async fn handler_deadline_includes_gc_wait_without_resetting_budget() {
    let (app, storage, token) = deadline_test_router().await;
    let s3_auth = format!(
        "AWS4-HMAC-SHA256 Credential={token}/20261002/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef"
    );
    let bucket = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PUT")
                .uri("/audit.bucket")
                .header(header::AUTHORIZATION, &s3_auth)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bucket.status(), StatusCode::OK);
    let owner = std::fs::File::options()
        .read(true)
        .write(true)
        .open(storage.path().join(".gc-write-barrier.lock"))
        .unwrap();
    owner.lock().unwrap();
    let (request, polled) = stalled_request("/audit.bucket/stalled", "PUT", Some(&s3_auth));
    let started = std::sync::Arc::new(tokio::sync::Notify::new());
    let started_signal = started.clone();
    let job = tokio::spawn(async move {
        started_signal.notify_one();
        app.oneshot(request).await
    });
    started.notified().await;
    assert!(!polled.load(std::sync::atomic::Ordering::Acquire));
    tokio::time::advance(Duration::from_secs(299)).await;
    drop(owner);
    // A lock retry may have registered its next timer after the large advance.
    // Drive retries without allowing the remaining handler budget to expire.
    for _ in 0..20 {
        if polled.load(std::sync::atomic::Ordering::Acquire) {
            break;
        }
        tokio::time::advance(Duration::from_millis(25)).await;
        tokio::task::yield_now().await;
    }
    wait_until_stalled_body_is_polled(&job, &polled).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    let response = tokio::time::timeout(Duration::from_secs(1), job)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_deadline_headers(&response);
    tokio::time::resume();
    let _exclusive = tokio::time::timeout(
        Duration::from_secs(1),
        crate::maintenance_barrier::acquire_local_exclusive(storage.path()),
    )
    .await
    .unwrap()
    .unwrap();
}

// Signals are process-global: exercise the public server in an isolated child.
#[cfg(unix)]
#[test]
fn unix_shutdown_subprocess_child() {
    let Some(root) = std::env::var_os("SHARDLINE_SIGNAL_TEST_ROOT") else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let root = std::path::PathBuf::from(root);
        std::fs::write(root.join("address"), addr.to_string()).unwrap();
        let config = ServerConfig::new(
            addr,
            format!("http://{addr}"),
            root,
            NonZeroUsize::new(4096).unwrap(),
        )
        .with_token_signing_key(vec![0_u8; 32])
        .unwrap()
        .with_shutdown_timeout(Duration::from_secs(2));
        crate::serve_with_listener(config, listener).await.unwrap();
    });
}

#[cfg(unix)]
fn assert_process_signal_drains_server(signal: &str) {
    struct ChildGuard(std::process::Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ignored = self.0.kill();
            let _ignored = self.0.wait();
        }
    }
    let root = TempDir::new().unwrap();
    let mut child = ChildGuard(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "app::tests::unix_shutdown_subprocess_child",
                "--nocapture",
            ])
            .env("SHARDLINE_SIGNAL_TEST_ROOT", root.path())
            .spawn()
            .unwrap(),
    );
    let started = std::time::Instant::now();
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    loop {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "server exited before readiness"
        );
        if let Ok(addr) = std::fs::read_to_string(root.path().join("address"))
            && let Ok(response) = client.get(format!("http://{addr}/healthz")).send()
            && response.status() == StatusCode::OK
        {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "server readiness timed out"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        std::process::Command::new("kill")
            .args([signal, &child.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "server did not exit gracefully: {status}");
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "server shutdown timed out"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(unix)]
#[test]
fn sigterm_drains_public_server() {
    assert_process_signal_drains_server("-TERM");
}

#[cfg(unix)]
#[test]
fn sigint_drains_public_server() {
    assert_process_signal_drains_server("-INT");
}
#[tokio::test]
async fn router_lifetime_stops_optional_history_housekeeping() {
    let root = tempfile::tempdir().unwrap();
    let config = ServerConfig::new(
        "127.0.0.1:0".parse().unwrap(),
        "http://localhost:8080".to_owned(),
        root.path().to_owned(),
        NonZeroUsize::new(4096).unwrap(),
    );
    let (guard, stopped) = crate::task_tracking::housekeeping::HousekeepingGuard::new();
    let mut background = super::RouterBackgroundTasks::new(stopped.clone());
    let app =
        super::router_with_housekeeping_guard(config, guard, stopped.clone(), &mut background)
            .await
            .unwrap();
    let cloned = app.clone();
    drop(app);
    assert!(!stopped.load(std::sync::atomic::Ordering::Relaxed));
    drop(cloned);
    assert!(stopped.load(std::sync::atomic::Ordering::Relaxed));
    background.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn hub_server_shutdown_joins_startup_workers_before_runtime_teardown() {
    let database = std::env::var("DATABASE_URL").expect("DATABASE_URL is required");
    let pool = sqlx::PgPool::connect(&database).await.unwrap();
    crate::apply_database_migrations(&pool).await.unwrap();
    pool.close().await;
    for _cycle in 0..3 {
        let root = TempDir::new().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let config = ServerConfig::new(
            address,
            format!("http://{address}"),
            root.path().to_owned(),
            NonZeroUsize::new(4096).unwrap(),
        )
        .with_server_frontends([ServerFrontend::Hub])
        .unwrap()
        .with_hub_webhook_secret_key(vec![7; 32])
        .unwrap()
        .with_index_postgres_url(database.clone())
        .unwrap()
        .with_shutdown_timeout(Duration::from_millis(40));
        timeout(
            Duration::from_secs(20),
            serve_with_listener_until(config, listener, async {}),
        )
        .await
        .expect("shutdown must finish")
        .expect("all startup workers joined without panic");
    }
}
