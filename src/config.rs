use serde::Deserialize;
use std::env;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub enum QueueKind {
    Memory,
    Redis,
}

impl std::str::FromStr for QueueKind {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "memory" | "mem" | "in-memory" => Ok(Self::Memory),
            "redis" => Ok(Self::Redis),
            other => Err(anyhow::anyhow!(
                "unknown QUEUE_KIND {other:?} (use 'memory' or 'redis')"
            )),
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct Settings {
    pub http_addr: String,
    pub database_url: String,
    pub scraper_base_url: String,
    pub worker_concurrency: usize,
    pub max_attempts: u32,
    pub initial_backoff_ms: u64,
    pub max_backoff_ms: u64,
    pub per_host_rps: u32,
    pub scraper_timeout_secs: u64,
    /// When set, all non-health endpoints require `Authorization: Bearer <token>`.
    pub auth_token: Option<String>,
    /// When true, SSRF guard is bypassed. Only enable for development against local targets.
    pub allow_private_targets: bool,
    pub queue_kind: QueueKind,
    /// Required when `queue_kind == Redis`.
    pub redis_url: Option<String>,
}

impl Settings {
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            http_addr: env::var("HTTP_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into()),
            database_url: env::var("DATABASE_URL")?,
            scraper_base_url: env::var("SCRAPER_BASE_URL")?,
            worker_concurrency: parse_or("WORKER_CONCURRENCY", 8)?,
            max_attempts: parse_or("MAX_ATTEMPTS", 4)?,
            initial_backoff_ms: parse_or("INITIAL_BACKOFF_MS", 1_000)?,
            max_backoff_ms: parse_or("MAX_BACKOFF_MS", 60_000)?,
            per_host_rps: parse_or("PER_HOST_RPS", 2)?,
            scraper_timeout_secs: parse_or("SCRAPER_TIMEOUT_SECS", 90)?,
            auth_token: env::var("AUTH_TOKEN").ok().filter(|s| !s.is_empty()),
            allow_private_targets: parse_or("ALLOW_PRIVATE_TARGETS", false)?,
            queue_kind: parse_or("QUEUE_KIND", QueueKind::Memory)?,
            redis_url: env::var("REDIS_URL").ok().filter(|s| !s.is_empty()),
        })
    }
}

fn parse_or<T: std::str::FromStr>(key: &str, default: T) -> anyhow::Result<T>
where
    T::Err: std::fmt::Display,
{
    match env::var(key) {
        Ok(v) => v.parse().map_err(|e| anyhow::anyhow!("{key}: {e}")),
        Err(_) => Ok(default),
    }
}
