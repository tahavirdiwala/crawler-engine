pub mod memory;
pub mod redis;

use crate::domain::Job;
use async_trait::async_trait;
use uuid::Uuid;

/// Queue abstraction. Swap implementations (in-memory now, Redis later)
/// without touching workers or the API layer.
#[async_trait]
pub trait JobQueue: Send + Sync + 'static {
    async fn push(&self, job: Job) -> anyhow::Result<()>;
    async fn pop(&self) -> Option<Job>;
    async fn requeue_after(&self, job: Job, delay_ms: u64) -> anyhow::Result<()>;
    #[allow(dead_code)]
    async fn pending(&self) -> usize;
    #[allow(dead_code)]
    async fn contains(&self, id: Uuid) -> bool;
}
