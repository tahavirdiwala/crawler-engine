// End-to-end test of auth + SSRF guard on the actual axum router.
// Skipped silently when CRAWLER_TEST_DATABASE_URL isn't set.

use crawler_engine::api::{router, ApiState};
use crawler_engine::metrics as app_metrics;
use crawler_engine::queue::memory::InMemoryQueue;
use crawler_engine::queue::JobQueue;
use crawler_engine::security::auth::AuthConfig;
use crawler_engine::storage::Store;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use tokio::net::TcpListener;

const TEST_DB_ENV: &str = "CRAWLER_TEST_DATABASE_URL";

/// Spawn the router on a random port. Returns base URL like "http://127.0.0.1:34567".
async fn spawn_app(token: Option<&str>, allow_private: bool) -> Option<String> {
    let url = std::env::var(TEST_DB_ENV).ok()?;
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect");
    let store = Store::new(pool.clone());
    store.migrate().await.expect("migrate");
    sqlx::query("TRUNCATE jobs, crawl_results")
        .execute(&pool)
        .await
        .expect("truncate");

    let queue: Arc<dyn JobQueue> = Arc::new(InMemoryQueue::new(16));
    let state = ApiState {
        queue,
        store,
        allow_private_targets: allow_private,
        metrics: app_metrics::install(),
    };
    let auth = AuthConfig::new(token.map(str::to_owned));
    let app = router(state, auth);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Some(format!("http://{addr}"))
}

#[tokio::test]
async fn healthz_is_public_even_with_auth() {
    let Some(base) = spawn_app(Some("secret-token"), false).await else {
        return;
    };
    let resp = reqwest::get(format!("{base}/healthz")).await.unwrap();
    assert_eq!(resp.status(), 200);
}

#[tokio::test]
async fn crawl_requires_bearer_when_token_set() {
    let Some(base) = spawn_app(Some("secret-token"), false).await else {
        return;
    };
    let client = reqwest::Client::new();

    // Missing auth → 401
    let r = client
        .post(format!("{base}/crawl"))
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // Wrong token → 401
    let r = client
        .post(format!("{base}/crawl"))
        .bearer_auth("wrong")
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // Correct token → 200 (queued)
    let r = client
        .post(format!("{base}/crawl"))
        .bearer_auth("secret-token")
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

#[tokio::test]
async fn crawl_is_open_when_no_token_configured() {
    let Some(base) = spawn_app(None, false).await else {
        return;
    };
    let r = reqwest::Client::new()
        .post(format!("{base}/crawl"))
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

#[tokio::test]
async fn ssrf_blocks_loopback_and_metadata_and_private() {
    let Some(base) = spawn_app(None, false).await else {
        return;
    };
    let client = reqwest::Client::new();

    for evil in [
        "http://127.0.0.1/admin",
        "http://localhost:5432/",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.5/internal",
        "http://192.168.1.1/router",
        "http://[::1]/",
        "file:///etc/passwd",
    ] {
        let r = client
            .post(format!("{base}/crawl"))
            .json(&json!({"url": evil}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 400, "should reject {evil}, got {}", r.status());
    }
}

#[tokio::test]
async fn ssrf_bypass_when_allow_private_true() {
    let Some(base) = spawn_app(None, true).await else {
        return;
    };
    // 127.0.0.1 is normally blocked; with allow_private it should reach the queue.
    let r = reqwest::Client::new()
        .post(format!("{base}/crawl"))
        .json(&json!({"url": "http://127.0.0.1/"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
}

#[tokio::test]
async fn auth_protects_jobs_list_and_get() {
    let Some(base) = spawn_app(Some("tok"), false).await else {
        return;
    };
    let client = reqwest::Client::new();

    // /jobs requires auth
    let r = client.get(format!("{base}/jobs")).send().await.unwrap();
    assert_eq!(r.status(), 401, "/jobs without auth → 401");

    let r = client
        .get(format!("{base}/jobs"))
        .bearer_auth("tok")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "/jobs with auth → 200 (empty array fine)");

    // /jobs/:id without auth → 401 (not 404 — auth runs before the handler)
    let fake_id = "00000000-0000-0000-0000-000000000000";
    let r = client
        .get(format!("{base}/jobs/{fake_id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    // With auth, a missing job returns 404 (this is the AppError::NotFound path)
    let r = client
        .get(format!("{base}/jobs/{fake_id}"))
        .bearer_auth("tok")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
}

#[tokio::test]
async fn auth_rejects_malformed_authorization_headers() {
    let Some(base) = spawn_app(Some("tok"), false).await else {
        return;
    };
    let client = reqwest::Client::new();

    let bad_headers = [
        ("authorization", "tok"),                 // no scheme
        ("authorization", "Token tok"),           // wrong scheme
        ("authorization", "BEARER tok"),          // wrong case (we're case-sensitive on "Bearer ")
        ("authorization", "bearer tok"),          // wrong case
        ("authorization", "Bearer "),             // empty token
        ("authorization", "Bearer  tok"),         // double space
        ("authorization", ""),                    // empty header
        ("x-not-the-right-header", "Bearer tok"), // wrong header
    ];

    for (name, value) in bad_headers {
        let r = client
            .post(format!("{base}/crawl"))
            .header(name, value)
            .json(&json!({"url": "https://example.com"}))
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.status(),
            401,
            "header {name}={value:?} should be rejected"
        );
    }
}

#[tokio::test]
async fn auth_rejects_token_that_is_a_prefix_or_suffix_of_real_token() {
    let Some(base) = spawn_app(Some("longsecret123"), false).await else {
        return;
    };
    let client = reqwest::Client::new();

    for fake in [
        "longsecret",
        "longsecret1",
        "longsecret123x",
        "ongsecret123",
    ] {
        let r = client
            .post(format!("{base}/crawl"))
            .bearer_auth(fake)
            .json(&json!({"url": "https://example.com"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 401, "prefix/suffix {fake:?} must not pass");
    }
}
