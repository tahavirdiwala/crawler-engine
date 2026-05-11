pub mod api;
pub mod config;
pub mod domain;
pub mod error;
pub mod metrics;
pub mod queue;
pub mod rate_limiter;
pub mod recovery;
pub mod scraper_client;
pub mod security;
pub mod storage;
pub mod worker;

use crate::api::{router, ApiState};
use crate::config::{QueueKind, Settings};
use crate::queue::memory::InMemoryQueue;
use crate::queue::redis::RedisQueue;
use crate::queue::JobQueue;
use crate::rate_limiter::PerHostRateLimiter;
use crate::scraper_client::ScraperClient;
use crate::security::auth::AuthConfig;
use crate::storage::Store;
use crate::worker::{spawn_pool, Worker};
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::signal;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

pub async fn run() -> anyhow::Result<()> {
    let _ = load_dotenv();
    init_tracing();
    let metrics_handle = crate::metrics::install();

    let settings = Settings::from_env()?;
    info!(?settings.http_addr, "starting crawler-engine");

    let pool = PgPoolOptions::new()
        .max_connections((settings.worker_concurrency * 2 + 4) as u32)
        .connect(&settings.database_url)
        .await?;

    let store = Store::new(pool.clone());
    store.migrate().await?;

    let cancel = CancellationToken::new();

    let queue: Arc<dyn JobQueue> = match settings.queue_kind {
        QueueKind::Memory => {
            info!("queue: in-memory (single-process)");
            Arc::new(InMemoryQueue::new(10_000))
        }
        QueueKind::Redis => {
            let url = settings
                .redis_url
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("QUEUE_KIND=redis requires REDIS_URL"))?;
            info!(url = url, "queue: redis (multi-process)");
            let q = RedisQueue::connect(url).await?;
            q.spawn_mover(cancel.clone());
            Arc::new(q)
        }
    };

    let scraper = ScraperClient::new(
        settings.scraper_base_url.clone(),
        settings.scraper_timeout_secs,
    )?;
    let limiter = PerHostRateLimiter::new(settings.per_host_rps);

    // Recover orphaned jobs from a previous crash before workers start pulling.
    // With Redis (multi-process), use a Postgres advisory lock so only one engine
    // recovers at a time.
    if try_recovery_lock(&pool).await? {
        crate::recovery::recover_orphaned_jobs(&store, &queue, settings.max_attempts).await?;
        release_recovery_lock(&pool).await?;
    } else {
        warn!("recovery skipped: another engine instance holds the lock");
    }
    spawn_pool(
        Worker {
            queue: queue.clone(),
            store: store.clone(),
            scraper: scraper.clone(),
            limiter: limiter.clone(),
            settings: settings.clone(),
        },
        cancel.clone(),
    );

    if settings.auth_token.is_none() {
        tracing::warn!(
            "AUTH_TOKEN is not set — /crawl and /jobs endpoints are open to anyone reachable on the network"
        );
    }
    if settings.allow_private_targets {
        tracing::warn!(
            "ALLOW_PRIVATE_TARGETS=true — SSRF guard is OFF; do not expose this engine publicly"
        );
    }

    let app = router(
        ApiState {
            queue: queue.clone(),
            store: store.clone(),
            allow_private_targets: settings.allow_private_targets,
            metrics: metrics_handle,
        },
        AuthConfig::new(settings.auth_token.clone()),
    );

    let listener = TcpListener::bind(&settings.http_addr).await?;
    info!(addr = %settings.http_addr, "http listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(cancel.clone()))
        .await?;

    cancel.cancel();
    info!("bye");
    Ok(())
}

async fn shutdown_signal(cancel: CancellationToken) {
    let ctrl_c = async {
        signal::ctrl_c().await.ok();
    };
    #[cfg(unix)]
    let term = async {
        let mut s = signal::unix::signal(signal::unix::SignalKind::terminate()).unwrap();
        s.recv().await;
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = term => {},
    }
    info!("shutdown signal received");
    cancel.cancel();
}

fn init_tracing() {
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(fmt::layer().with_target(false))
        .init();
}

/// Arbitrary fixed ID for our recovery lock. Postgres advisory locks are keyed
/// by i64 and live for the session (or until released).
const RECOVERY_LOCK_KEY: i64 = 0x_C0DE_C2_C0DE_AB;

async fn try_recovery_lock(pool: &sqlx::PgPool) -> anyhow::Result<bool> {
    let row: (bool,) = sqlx::query_as("SELECT pg_try_advisory_lock($1)")
        .bind(RECOVERY_LOCK_KEY)
        .fetch_one(pool)
        .await?;
    Ok(row.0)
}

async fn release_recovery_lock(pool: &sqlx::PgPool) -> anyhow::Result<()> {
    let _: (bool,) = sqlx::query_as("SELECT pg_advisory_unlock($1)")
        .bind(RECOVERY_LOCK_KEY)
        .fetch_one(pool)
        .await?;
    Ok(())
}

fn load_dotenv() -> anyhow::Result<()> {
    use std::fs;
    use std::io::{BufRead, BufReader};
    let path = std::path::Path::new(".env");
    if !path.exists() {
        return Ok(());
    }
    let f = fs::File::open(path)?;
    for line in BufReader::new(f).lines().map_while(Result::ok) {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let v = v.trim().trim_matches('"');
            if std::env::var(k.trim()).is_err() {
                std::env::set_var(k.trim(), v);
            }
        }
    }
    Ok(())
}
