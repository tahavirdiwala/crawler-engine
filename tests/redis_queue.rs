// Integration tests for the Redis JobQueue impl.
// Skipped silently when CRAWLER_TEST_REDIS_URL isn't set.

use chrono::Utc;
use crawler_engine::domain::{Job, JobState, ScrapePayload};
use crawler_engine::queue::redis::RedisQueue;
use crawler_engine::queue::JobQueue;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const REDIS_ENV: &str = "CRAWLER_TEST_REDIS_URL";

fn redis_url() -> Option<String> {
    std::env::var(REDIS_ENV).ok()
}

async fn setup() -> Option<RedisQueue> {
    let url = redis_url()?;
    // Clean keys before each test.
    let client = redis::Client::open(url.as_str()).ok()?;
    let mut conn = client.get_multiplexed_async_connection().await.ok()?;
    use redis::AsyncCommands;
    let _: () = conn.del("crawler:ready").await.ok()?;
    let _: () = conn.del("crawler:delayed").await.ok()?;

    RedisQueue::connect(&url).await.ok()
}

fn make_job(url: &str) -> Job {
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
        state: JobState::Queued,
        attempts: 0,
        last_error: None,
        result_id: None,
        created_at: now,
        updated_at: now,
    }
}

#[tokio::test]
async fn push_then_pop_round_trips_job() {
    let Some(q) = setup().await else {
        return;
    };
    let job = make_job("https://a.test");
    let id = job.id;
    q.push(job).await.unwrap();
    let popped = q.pop().await.expect("pop returns job");
    assert_eq!(popped.id, id);
}

#[tokio::test]
async fn fifo_order_preserved() {
    let Some(q) = setup().await else {
        return;
    };
    let a = make_job("https://a.test");
    let b = make_job("https://b.test");
    let (a_id, b_id) = (a.id, b.id);
    q.push(a).await.unwrap();
    q.push(b).await.unwrap();
    assert_eq!(q.pop().await.unwrap().id, a_id);
    assert_eq!(q.pop().await.unwrap().id, b_id);
}

#[tokio::test]
async fn pop_times_out_when_empty() {
    let Some(q) = setup().await else {
        return;
    };
    let start = Instant::now();
    let r = q.pop().await;
    let elapsed = start.elapsed();
    assert!(r.is_none(), "empty queue should pop nothing");
    // BLPOP timeout is 1s; tolerate a generous range.
    assert!(
        elapsed >= Duration::from_millis(900) && elapsed <= Duration::from_millis(2_000),
        "expected ~1s blpop timeout, got {elapsed:?}"
    );
}

#[tokio::test]
async fn requeue_after_delays_visibility_and_mover_promotes() {
    let Some(q) = setup().await else {
        return;
    };
    // Start the mover so delayed items get promoted to ready.
    let cancel = CancellationToken::new();
    q.spawn_mover(cancel.clone());

    let job = make_job("https://delayed.test");
    let id = job.id;
    q.requeue_after(job, 300).await.unwrap();

    // Right away, ready list is empty.
    let immediate = tokio::time::timeout(Duration::from_millis(50), q.pop()).await;
    assert!(immediate.is_err() || immediate.unwrap().is_none());

    // After the delay + mover tick (~500ms), the job lands in ready.
    let start = Instant::now();
    let popped = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(j) = q.pop().await {
                return j;
            }
        }
    })
    .await
    .expect("job should appear after delay");
    let elapsed = start.elapsed();

    assert_eq!(popped.id, id);
    assert!(
        elapsed >= Duration::from_millis(200),
        "should respect ~300ms delay, got {elapsed:?}"
    );
    cancel.cancel();
}

#[tokio::test]
async fn two_consumers_each_get_distinct_items() {
    // Simulates two engines pulling from the same Redis queue. Each item must
    // be delivered to exactly one consumer (BLPOP guarantees this on the
    // Redis side). We avoid `tokio::select!` on the two pops because that
    // would cancel the losing BLPOP and could lose an item the server had
    // already handed off — instead we run two concurrent tasks, each polling
    // until the shared "remaining" counter hits zero.
    let Some(q1) = setup().await else {
        return;
    };
    let q2 = RedisQueue::connect(&redis_url().unwrap()).await.unwrap();

    let n = 10usize;
    let mut sent_ids = Vec::with_capacity(n);
    for i in 0..n {
        let j = make_job(&format!("https://j{i}.test"));
        sent_ids.push(j.id);
        q1.push(j).await.unwrap();
    }

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::sync::Mutex;

    let received: Arc<Mutex<Vec<Uuid>>> = Arc::new(Mutex::new(Vec::new()));
    let remaining = Arc::new(AtomicUsize::new(n));

    let drain = |q: RedisQueue| {
        let received = received.clone();
        let remaining = remaining.clone();
        async move {
            while remaining.load(Ordering::SeqCst) > 0 {
                if let Some(job) = q.pop().await {
                    received.lock().await.push(job.id);
                    remaining.fetch_sub(1, Ordering::SeqCst);
                }
            }
        }
    };

    let h1 = tokio::spawn(drain(q1.clone()));
    let h2 = tokio::spawn(drain(q2));
    let _ = tokio::time::timeout(Duration::from_secs(10), async {
        h1.await.unwrap();
        h2.await.unwrap();
    })
    .await
    .expect("workers should drain in time");

    let mut got = received.lock().await.clone();
    got.sort();
    let mut expected = sent_ids;
    expected.sort();
    assert_eq!(
        got, expected,
        "each pushed job must be popped exactly once across both consumers"
    );
}

#[tokio::test]
async fn pending_counts_both_ready_and_delayed() {
    let Some(q) = setup().await else {
        return;
    };

    q.push(make_job("https://a.test")).await.unwrap();
    q.requeue_after(make_job("https://b.test"), 10_000)
        .await
        .unwrap();

    let n = q.pending().await;
    assert_eq!(n, 2, "1 ready + 1 delayed");
}
