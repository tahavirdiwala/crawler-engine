use crate::config::Settings;
use crate::domain::{Job, JobState};
use crate::metrics as app_metrics;
use crate::queue::JobQueue;
use crate::rate_limiter::PerHostRateLimiter;
use crate::scraper_client::ScraperClient;
use crate::storage::Store;
use chrono::Utc;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Clone)]
pub struct Worker {
    pub queue: Arc<dyn JobQueue>,
    pub store: Store,
    pub scraper: ScraperClient,
    pub limiter: PerHostRateLimiter,
    pub settings: Settings,
}

pub fn spawn_pool(worker: Worker, cancel: CancellationToken) {
    for i in 0..worker.settings.worker_concurrency {
        let w = worker.clone();
        let c = cancel.clone();
        tokio::spawn(async move {
            info!(worker = i, "worker started");
            run(w, c).await;
            info!(worker = i, "worker stopped");
        });
    }
}

async fn run(w: Worker, cancel: CancellationToken) {
    // Poll-style loop. We do NOT select on cancel vs pop, because cancelling a
    // Redis BLPOP mid-flight could lose an item that the server already
    // popped but hadn't yet handed to our async runtime. Instead, pop returns
    // None after ~1s; we check cancel between iterations. Worst case shutdown
    // latency: ~1s per worker. Items lost to a crash are still recoverable
    // via Postgres-side state on the next boot.
    while !cancel.is_cancelled() {
        if let Some(job) = w.queue.pop().await {
            process(&w, job).await;
        }
    }
}

async fn process(w: &Worker, mut job: Job) {
    job.state = JobState::Running;
    job.attempts += 1;
    let _ = w
        .store
        .update_job_state(job.id, JobState::Running, job.attempts, None, None)
        .await;

    w.limiter.acquire(&job.url).await;

    match w.scraper.scrape(&job.payload).await {
        Ok(outcome) => {
            app_metrics::scrape_duration_seconds(outcome.duration_ms as f64 / 1000.0);
            match w.store.upsert_result(&outcome).await {
                Ok(result_id) => {
                    let _ = w
                        .store
                        .update_job_state(
                            job.id,
                            JobState::Succeeded,
                            job.attempts,
                            None,
                            Some(result_id),
                        )
                        .await;
                    let total_secs =
                        (Utc::now() - job.created_at).num_milliseconds() as f64 / 1000.0;
                    app_metrics::job_total_duration_seconds(total_secs);
                    app_metrics::succeeded();
                    info!(job_id = %job.id, url = %job.url, "scrape succeeded");
                }
                Err(e) => {
                    error!(job_id = %job.id, error = %e, "store result failed");
                    fail_or_retry(w, job, format!("store: {e}"), false).await;
                }
            }
        }
        Err(e) => {
            let transient = e.is_transient();
            warn!(job_id = %job.id, error = %e, transient, "scrape failed");
            fail_or_retry(w, job, e.to_string(), transient).await;
        }
    }
}

async fn fail_or_retry(w: &Worker, job: Job, err: String, transient: bool) {
    let exhausted = job.attempts >= w.settings.max_attempts;

    if transient && !exhausted {
        let delay = backoff_ms(
            job.attempts,
            w.settings.initial_backoff_ms,
            w.settings.max_backoff_ms,
        );
        let _ = w
            .store
            .update_job_state(job.id, JobState::Queued, job.attempts, Some(&err), None)
            .await;
        app_metrics::retried();
        if let Err(e) = w.queue.requeue_after(job, delay).await {
            error!(error = %e, "requeue failed");
        }
    } else {
        let _ = w
            .store
            .update_job_state(job.id, JobState::Failed, job.attempts, Some(&err), None)
            .await;
        let reason = if exhausted { "exhausted" } else { "terminal" };
        app_metrics::failed(reason);
    }
}

fn backoff_ms(attempt: u32, base: u64, max: u64) -> u64 {
    let exp = base.saturating_mul(2u64.saturating_pow(attempt.saturating_sub(1)));
    let capped = exp.min(max);
    let jitter_pct = (rand_u32() % 30) as u64;
    capped + (capped * jitter_pct / 100)
}

fn rand_u32() -> u32 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::backoff_ms;

    #[test]
    fn backoff_grows_exponentially_until_cap() {
        let base = 1_000;
        let max = 10_000;
        // attempt 1 → 1000, attempt 2 → 2000, attempt 3 → 4000, attempt 4 → 8000, attempt 5 → cap 10000
        // jitter is +0..30%
        for (attempt, expected_lo, expected_hi) in [
            (1, 1_000, 1_300),
            (2, 2_000, 2_600),
            (3, 4_000, 5_200),
            (4, 8_000, 10_400),
            (5, 10_000, 13_000),
        ] {
            let v = backoff_ms(attempt, base, max);
            assert!(
                v >= expected_lo && v <= expected_hi,
                "attempt {attempt}: expected {expected_lo}..={expected_hi}, got {v}"
            );
        }
    }

    #[test]
    fn backoff_caps_at_max_for_huge_attempts() {
        let v = backoff_ms(64, 1_000, 5_000);
        assert!((5_000..=6_500).contains(&v), "got {v}");
    }

    #[test]
    fn backoff_does_not_panic_on_extremes() {
        let _ = backoff_ms(u32::MAX, 1_000, 60_000);
        let _ = backoff_ms(0, 1_000, 60_000);
    }
}
