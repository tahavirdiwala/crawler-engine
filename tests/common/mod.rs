// Shared test helpers. Lives under tests/common/ so cargo doesn't treat it as
// its own test binary. Each integration test file does `mod common;` to use it.
#![allow(dead_code)]

use crawler_engine::api::{router, ApiState};
use crawler_engine::config::Settings;
use crawler_engine::domain::{Job, JobState};
use crawler_engine::queue::memory::InMemoryQueue;
use crawler_engine::queue::JobQueue;
use crawler_engine::rate_limiter::PerHostRateLimiter;
use crawler_engine::scraper_client::ScraperClient;
use crawler_engine::security::auth::AuthConfig;
use crawler_engine::storage::Store;
use crawler_engine::worker::{spawn_pool, Worker};
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub const TEST_DB_ENV: &str = "CRAWLER_TEST_DATABASE_URL";

pub fn test_db_url() -> Option<String> {
    std::env::var(TEST_DB_ENV).ok()
}

pub async fn setup_db() -> Option<(Store, sqlx::PgPool)> {
    let url = test_db_url()?;
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect(&url)
        .await
        .expect("connect");
    let store = Store::new(pool.clone());
    store.migrate().await.expect("migrate");
    sqlx::query("TRUNCATE jobs, crawl_results")
        .execute(&pool)
        .await
        .expect("truncate");
    Some((store, pool))
}

pub fn test_settings(scraper_base_url: String, max_attempts: u32) -> Settings {
    Settings {
        http_addr: "127.0.0.1:0".into(),
        database_url: test_db_url().unwrap_or_default(),
        scraper_base_url,
        worker_concurrency: 2,
        max_attempts,
        initial_backoff_ms: 20,
        max_backoff_ms: 100,
        per_host_rps: 1000, // don't let the rate limiter slow tests
        scraper_timeout_secs: 5,
        auth_token: None,
        allow_private_targets: true, // tests use http://127.0.0.1 wiremock URLs as scrape targets too
        queue_kind: crawler_engine::config::QueueKind::Memory,
        redis_url: None,
    }
}

/// Boot the full engine in-process: workers + axum router on a random port.
/// Returns (base_url, cancel_token). Drop the token to let everything exit.
pub async fn boot_engine(scraper_base_url: String, max_attempts: u32) -> Option<EngineHarness> {
    let (store, _pool) = setup_db().await?;
    let queue: Arc<dyn JobQueue> = Arc::new(InMemoryQueue::new(64));
    let scraper = ScraperClient::new(scraper_base_url.clone(), 5).unwrap();
    let limiter = PerHostRateLimiter::new(1000);
    let settings = test_settings(scraper_base_url, max_attempts);
    let cancel = CancellationToken::new();

    spawn_pool(
        Worker {
            queue: queue.clone(),
            store: store.clone(),
            scraper,
            limiter,
            settings: settings.clone(),
        },
        cancel.clone(),
    );

    let metrics_handle = crawler_engine::metrics::install();
    let app = router(
        ApiState {
            queue: queue.clone(),
            store: store.clone(),
            allow_private_targets: settings.allow_private_targets,
            metrics: metrics_handle,
        },
        AuthConfig::new(settings.auth_token.clone()),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel_for_serve = cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move { cancel_for_serve.cancelled().await })
            .await;
    });

    Some(EngineHarness {
        base_url: format!("http://{addr}"),
        store,
        queue,
        cancel,
    })
}

pub struct EngineHarness {
    pub base_url: String,
    pub store: Store,
    pub queue: Arc<dyn JobQueue>,
    pub cancel: CancellationToken,
}

impl Drop for EngineHarness {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

pub async fn poll_until_terminal(base_url: &str, job_id: &str, timeout: Duration) -> Job {
    let deadline = Instant::now() + timeout;
    let url = format!("{base_url}/jobs/{job_id}");
    loop {
        let resp = reqwest::get(&url).await.expect("GET /jobs/:id");
        let job: Job = resp.json().await.expect("decode job");
        match job.state {
            JobState::Succeeded | JobState::Failed => return job,
            _ => {}
        }
        if Instant::now() >= deadline {
            panic!(
                "job {job_id} did not reach terminal state in time; last state = {:?}",
                job.state
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub fn ok_scrape_response() -> serde_json::Value {
    serde_json::json!({
        "url": "https://example.com",
        "finalUrl": "https://example.com/",
        "status": 200,
        "data": {"title": "T"},
        "capturedRequests": null,
        "durationMs": 1
    })
}
