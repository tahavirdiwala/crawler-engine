//! Crash recovery — runs once at engine boot, before workers start pulling.
//!
//! Any job left in `queued` or `running` state from a previous incarnation is
//! orphaned: either we crashed before pushing to the in-memory queue, or a
//! worker died mid-scrape. We can't tell which, so we treat both the same.
//!
//! Decision per orphan:
//!   - `attempts < max_attempts`: reset to `queued`, push back into the queue.
//!     Worker will increment and try again; this may double-count the in-flight
//!     attempt but that's acceptable.
//!   - `attempts >= max_attempts`: was already on its last try. Mark `failed`
//!     so we don't run a job that's exceeded its retry budget.
//!
//! Single-engine assumption: with the in-memory queue there's only ever one
//! process recovering, so we don't need a distributed lock. When the queue
//! moves to Redis, recovery needs a lease.

use crate::domain::JobState;
use crate::error::AppResult;
use crate::queue::JobQueue;
use crate::storage::Store;
use std::sync::Arc;
use tracing::{info, warn};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct RecoveryStats {
    pub total: usize,
    pub requeued: usize,
    pub abandoned: usize,
}

pub async fn recover_orphaned_jobs(
    store: &Store,
    queue: &Arc<dyn JobQueue>,
    max_attempts: u32,
) -> AppResult<RecoveryStats> {
    let orphans = store.jobs_to_recover().await?;
    let mut stats = RecoveryStats {
        total: orphans.len(),
        ..Default::default()
    };

    if orphans.is_empty() {
        info!("recovery: no orphaned jobs");
        return Ok(stats);
    }

    info!(count = orphans.len(), "recovery: found orphaned jobs");

    for mut job in orphans {
        if job.attempts >= max_attempts {
            warn!(
                job_id = %job.id, url = %job.url, attempts = job.attempts,
                "recovery: abandoning — already at max attempts"
            );
            store
                .update_job_state(
                    job.id,
                    JobState::Failed,
                    job.attempts,
                    Some("recovery: process restarted with max attempts already reached"),
                    None,
                )
                .await?;
            stats.abandoned += 1;
            continue;
        }

        // Reset state in case it was 'running' so the API view is consistent
        // before the worker picks it up.
        store
            .update_job_state(job.id, JobState::Queued, job.attempts, None, None)
            .await?;
        job.state = JobState::Queued;

        if let Err(e) = queue.push(job).await {
            warn!(error = %e, "recovery: queue push failed (channel full?); will retry on next boot");
            // Don't fail the whole boot — leave it in `queued` state, future
            // recovery cycle will pick it up.
            continue;
        }
        stats.requeued += 1;
    }

    info!(
        total = stats.total,
        requeued = stats.requeued,
        abandoned = stats.abandoned,
        "recovery: done"
    );
    Ok(stats)
}
