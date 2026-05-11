//! Redis-backed JobQueue.
//!
//! Data layout (all keys prefixed by `crawler:`):
//!   - `crawler:ready`   — LIST of JSON-encoded Jobs awaiting a worker (FIFO).
//!   - `crawler:delayed` — ZSET of JSON-encoded Jobs scored by unix-ms ready-at.
//!
//! Concurrency:
//!   - Multiple engines can pop concurrently. Each `BLPOP` returns exactly one
//!     element to exactly one caller.
//!   - A background "mover" task atomically promotes due delayed jobs to ready
//!     via a Lua script (so two engines don't double-promote the same item).
//!
//! Durability:
//!   - Survives engine restarts (data lives in Redis, not in process memory).
//!   - Does NOT survive Redis data loss. Pair with Postgres-side recovery for
//!     full durability — that already exists and works against any queue impl.

use crate::domain::Job;
use crate::queue::JobQueue;
use async_trait::async_trait;
use redis::aio::ConnectionManager;
use redis::AsyncCommands;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};
use uuid::Uuid;

const READY_KEY: &str = "crawler:ready";
const DELAYED_KEY: &str = "crawler:delayed";

/// Lua: promote any delayed job whose ready-at score <= now into the ready list.
/// Atomic w.r.t. other Redis clients. Returns the number promoted.
const MOVER_SCRIPT: &str = r"
local jobs = redis.call('ZRANGEBYSCORE', KEYS[1], 0, ARGV[1], 'LIMIT', 0, 100)
if #jobs == 0 then return 0 end
for _, job in ipairs(jobs) do
    redis.call('ZREM', KEYS[1], job)
    redis.call('RPUSH', KEYS[2], job)
end
return #jobs
";

#[derive(Clone)]
pub struct RedisQueue {
    conn: ConnectionManager,
}

impl RedisQueue {
    pub async fn connect(url: &str) -> anyhow::Result<Self> {
        let client = redis::Client::open(url)?;
        let conn = ConnectionManager::new(client).await?;
        Ok(Self { conn })
    }

    /// Start the delayed→ready mover. Runs until `cancel` fires.
    pub fn spawn_mover(&self, cancel: CancellationToken) {
        let mut conn = self.conn.clone();
        tokio::spawn(async move {
            let script = redis::Script::new(MOVER_SCRIPT);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                }
                let now_ms = unix_ms_now();
                let result: redis::RedisResult<i64> = script
                    .key(DELAYED_KEY)
                    .key(READY_KEY)
                    .arg(now_ms)
                    .invoke_async(&mut conn)
                    .await;
                match result {
                    Ok(0) => debug!("redis mover: tick (no due jobs at {now_ms})"),
                    Ok(n) => debug!("redis mover: promoted {n} delayed jobs"),
                    Err(e) => warn!(error = %e, "redis mover script failed"),
                }
            }
        });
    }
}

#[async_trait]
impl JobQueue for RedisQueue {
    async fn push(&self, job: Job) -> anyhow::Result<()> {
        let mut c = self.conn.clone();
        let encoded = serde_json::to_string(&job)?;
        let _: () = c.rpush(READY_KEY, encoded).await?;
        Ok(())
    }

    async fn pop(&self) -> Option<Job> {
        let mut c = self.conn.clone();
        // Block up to 1s. Returning every second lets workers check their cancel token.
        let result: redis::RedisResult<Option<(String, String)>> = c.blpop(READY_KEY, 1.0).await;
        match result {
            Ok(Some((_key, encoded))) => match serde_json::from_str::<Job>(&encoded) {
                Ok(job) => Some(job),
                Err(e) => {
                    error!(error = %e, encoded = %encoded, "redis pop: malformed job json, dropping");
                    None
                }
            },
            Ok(None) => None, // timeout, no item
            Err(e) => {
                warn!(error = %e, "redis blpop error");
                tokio::time::sleep(Duration::from_millis(200)).await;
                None
            }
        }
    }

    async fn requeue_after(&self, job: Job, delay_ms: u64) -> anyhow::Result<()> {
        let mut c = self.conn.clone();
        let encoded = serde_json::to_string(&job)?;
        let ready_at = unix_ms_now() + delay_ms as i64;
        let _: () = c.zadd(DELAYED_KEY, encoded, ready_at).await?;
        Ok(())
    }

    async fn pending(&self) -> usize {
        let mut c = self.conn.clone();
        let ready: i64 = c.llen(READY_KEY).await.unwrap_or(0);
        let delayed: i64 = c.zcard(DELAYED_KEY).await.unwrap_or(0);
        (ready + delayed) as usize
    }

    async fn contains(&self, _id: Uuid) -> bool {
        // Not supported on Redis without scanning the whole list/zset; recovery
        // doesn't need it and the API doesn't expose it. Return false.
        false
    }
}

fn unix_ms_now() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
