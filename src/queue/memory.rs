use crate::domain::Job;
use crate::queue::JobQueue;
use async_trait::async_trait;
use dashmap::DashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;

pub struct InMemoryQueue {
    tx: mpsc::Sender<Job>,
    rx: Arc<Mutex<mpsc::Receiver<Job>>>,
    inflight: Arc<DashSet<Uuid>>,
}

impl InMemoryQueue {
    pub fn new(capacity: usize) -> Self {
        let (tx, rx) = mpsc::channel(capacity);
        Self {
            tx,
            rx: Arc::new(Mutex::new(rx)),
            inflight: Arc::new(DashSet::new()),
        }
    }
}

#[async_trait]
impl JobQueue for InMemoryQueue {
    async fn push(&self, job: Job) -> anyhow::Result<()> {
        self.inflight.insert(job.id);
        self.tx
            .send(job)
            .await
            .map_err(|e| anyhow::anyhow!("queue closed: {e}"))?;
        Ok(())
    }

    async fn pop(&self) -> Option<Job> {
        let mut rx = self.rx.lock().await;
        // Time out after 1s so callers can check a cancel token between pops
        // (matches RedisQueue::pop semantics).
        match tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
            Ok(Some(job)) => {
                self.inflight.remove(&job.id);
                Some(job)
            }
            Ok(None) => None, // channel closed
            Err(_) => None,   // 1s timeout, no item
        }
    }

    async fn requeue_after(&self, job: Job, delay_ms: u64) -> anyhow::Result<()> {
        let tx = self.tx.clone();
        let inflight = self.inflight.clone();
        inflight.insert(job.id);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            let _ = tx.send(job).await;
        });
        Ok(())
    }

    async fn pending(&self) -> usize {
        self.inflight.len()
    }

    async fn contains(&self, id: Uuid) -> bool {
        self.inflight.contains(&id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{JobState, ScrapePayload};
    use chrono::Utc;
    use std::time::Instant;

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
    async fn push_then_pop_returns_same_job() {
        let q = InMemoryQueue::new(10);
        let job = make_job("https://a.test");
        let id = job.id;
        q.push(job).await.unwrap();
        let popped = q.pop().await.unwrap();
        assert_eq!(popped.id, id);
    }

    #[tokio::test]
    async fn fifo_order() {
        let q = InMemoryQueue::new(10);
        let a = make_job("https://a.test");
        let b = make_job("https://b.test");
        let (a_id, b_id) = (a.id, b.id);
        q.push(a).await.unwrap();
        q.push(b).await.unwrap();
        assert_eq!(q.pop().await.unwrap().id, a_id);
        assert_eq!(q.pop().await.unwrap().id, b_id);
    }

    #[tokio::test]
    async fn requeue_after_respects_delay() {
        let q = InMemoryQueue::new(10);
        let job = make_job("https://a.test");
        let start = Instant::now();
        q.requeue_after(job, 200).await.unwrap();
        let _ = q.pop().await.unwrap();
        let elapsed = start.elapsed();
        assert!(
            elapsed >= std::time::Duration::from_millis(190),
            "popped too early: {elapsed:?}"
        );
    }
}
