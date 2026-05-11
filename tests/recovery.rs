// Integration test for crash recovery against a real Postgres.
// Skipped silently when CRAWLER_TEST_DATABASE_URL isn't set.

mod common;

use chrono::Utc;
use crawler_engine::domain::{Job, JobState, ScrapePayload};
use crawler_engine::queue::memory::InMemoryQueue;
use crawler_engine::queue::JobQueue;
use crawler_engine::recovery::recover_orphaned_jobs;
use crawler_engine::storage::Store;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use uuid::Uuid;

const TEST_DB_ENV: &str = "CRAWLER_TEST_DATABASE_URL";

async fn setup() -> Option<Store> {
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
    Some(store)
}

fn make_job(url: &str, state: JobState, attempts: u32) -> Job {
    let now = Utc::now();
    Job {
        id: Uuid::new_v4(),
        url: url.into(),
        payload: ScrapePayload {
            url: url.into(),
            strategy: None,
            wait_for: None,
            scroll: false,
            captured_requests: vec![],
            headers: None,
        },
        state,
        attempts,
        last_error: None,
        result_id: None,
        created_at: now,
        updated_at: now,
    }
}

#[tokio::test]
async fn recovery_no_orphans_is_noop() {
    let Some(store) = setup().await else {
        eprintln!("skip: set {TEST_DB_ENV} to run");
        return;
    };
    let queue: Arc<dyn JobQueue> = Arc::new(InMemoryQueue::new(16));
    let stats = recover_orphaned_jobs(&store, &queue, 3).await.unwrap();
    assert_eq!(stats.total, 0);
    assert_eq!(stats.requeued, 0);
    assert_eq!(stats.abandoned, 0);
}

#[tokio::test]
async fn recovery_requeues_running_and_queued_jobs() {
    let Some(store) = setup().await else {
        eprintln!("skip: set {TEST_DB_ENV} to run");
        return;
    };

    // Simulate crash: a 'queued' job that was never popped, and a 'running' job
    // that a worker picked up but didn't finish.
    let q = make_job("https://q.test", JobState::Queued, 0);
    let r = make_job("https://r.test", JobState::Running, 1);
    let ok = make_job("https://ok.test", JobState::Succeeded, 1);
    store.insert_job(&q).await.unwrap();
    store.insert_job(&r).await.unwrap();
    // Have to use a more direct route to set succeeded since insert_job always inserts as queued
    store
        .update_job_state(
            {
                store.insert_job(&ok).await.unwrap();
                ok.id
            },
            JobState::Succeeded,
            1,
            None,
            None,
        )
        .await
        .unwrap();

    let queue: Arc<dyn JobQueue> = Arc::new(InMemoryQueue::new(16));
    // Need to set the running job to running state in DB (insert_job sets queued).
    store
        .update_job_state(r.id, JobState::Running, 1, None, None)
        .await
        .unwrap();

    let stats = recover_orphaned_jobs(&store, &queue, 3).await.unwrap();
    assert_eq!(stats.total, 2, "stats: {stats:?}");
    assert_eq!(stats.requeued, 2);
    assert_eq!(stats.abandoned, 0);

    // Both should be back in the in-memory queue.
    let popped_ids: Vec<Uuid> = vec![
        queue.pop().await.expect("first").id,
        queue.pop().await.expect("second").id,
    ];
    assert!(popped_ids.contains(&q.id));
    assert!(popped_ids.contains(&r.id));

    // DB rows for the recovered jobs are now back in 'queued'.
    let q_after = store.get_job(q.id).await.unwrap();
    let r_after = store.get_job(r.id).await.unwrap();
    assert_eq!(q_after.state, JobState::Queued);
    assert_eq!(r_after.state, JobState::Queued);

    // Untouched jobs stay untouched.
    let ok_after = store.get_job(ok.id).await.unwrap();
    assert_eq!(ok_after.state, JobState::Succeeded);
}

#[tokio::test]
async fn recovery_abandons_jobs_at_max_attempts() {
    let Some(store) = setup().await else {
        eprintln!("skip: set {TEST_DB_ENV} to run");
        return;
    };

    let exhausted = make_job("https://exhausted.test", JobState::Running, 3);
    store.insert_job(&exhausted).await.unwrap();
    store
        .update_job_state(exhausted.id, JobState::Running, 3, None, None)
        .await
        .unwrap();

    let queue: Arc<dyn JobQueue> = Arc::new(InMemoryQueue::new(16));
    let stats = recover_orphaned_jobs(&store, &queue, 3).await.unwrap();
    assert_eq!(stats.total, 1);
    assert_eq!(stats.requeued, 0);
    assert_eq!(stats.abandoned, 1);

    let after = store.get_job(exhausted.id).await.unwrap();
    assert_eq!(after.state, JobState::Failed);
    assert!(after
        .last_error
        .as_deref()
        .unwrap_or_default()
        .contains("recovery"));
}

/// Full E2E: insert an orphan row directly, run recovery, then start workers
/// and assert they process the recovered job to completion.
#[tokio::test]
async fn recovered_orphan_is_processed_by_worker() {
    use crawler_engine::queue::memory::InMemoryQueue;
    use crawler_engine::rate_limiter::PerHostRateLimiter;
    use crawler_engine::scraper_client::ScraperClient;
    use crawler_engine::worker::{spawn_pool, Worker};
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let Some((store, _pool)) = common::setup_db().await else {
        return;
    };

    // Mock scraper that always returns 200.
    let scraper_server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(200).set_body_json(common::ok_scrape_response()))
        .mount(&scraper_server)
        .await;

    // Seed the orphan: row in DB with state=running but no actual worker holding it.
    let orphan = make_job("https://example.com", JobState::Running, 1);
    store.insert_job(&orphan).await.unwrap();
    store
        .update_job_state(orphan.id, JobState::Running, 1, None, None)
        .await
        .unwrap();

    // Run recovery — should requeue.
    let queue: Arc<dyn JobQueue> = Arc::new(InMemoryQueue::new(16));
    let stats = recover_orphaned_jobs(&store, &queue, 3).await.unwrap();
    assert_eq!(stats.total, 1);
    assert_eq!(stats.requeued, 1);
    assert_eq!(stats.abandoned, 0);

    // Now start workers and watch them drain the queue.
    let scraper = ScraperClient::new(scraper_server.uri(), 5).unwrap();
    let limiter = PerHostRateLimiter::new(1000);
    let settings = common::test_settings(scraper_server.uri(), 3);
    let cancel = CancellationToken::new();
    spawn_pool(
        Worker {
            queue: queue.clone(),
            store: store.clone(),
            scraper,
            limiter,
            settings,
        },
        cancel.clone(),
    );

    // Poll directly via Store since we don't have an HTTP endpoint here.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let job = store.get_job(orphan.id).await.unwrap();
        if job.state == JobState::Succeeded || job.state == JobState::Failed {
            assert_eq!(job.state, JobState::Succeeded, "orphan should succeed");
            assert_eq!(job.attempts, 2, "1 from pre-crash + 1 from recovered run");
            assert!(job.result_id.is_some());
            cancel.cancel();
            return;
        }
        if std::time::Instant::now() >= deadline {
            cancel.cancel();
            panic!("orphan didn't reach terminal: state={:?}", job.state);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
