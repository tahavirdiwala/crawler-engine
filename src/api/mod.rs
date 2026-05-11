use crate::domain::{Job, JobState, ScrapePayload};
use crate::error::{AppError, AppResult};
use crate::metrics as app_metrics;
use crate::queue::JobQueue;
use crate::security::auth::{require_bearer, AuthConfig};
use crate::security::ssrf::{validate_target, SsrfError};
use crate::storage::Store;
use axum::extract::{Path, Query, State};
use axum::response::Json;
use axum::routing::{get, post};
use axum::{middleware, Router};
use chrono::Utc;
use metrics_exporter_prometheus::PrometheusHandle;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tower_http::trace::TraceLayer;
use uuid::Uuid;

#[derive(Clone)]
pub struct ApiState {
    pub queue: Arc<dyn JobQueue>,
    pub store: Store,
    pub allow_private_targets: bool,
    pub metrics: PrometheusHandle,
}

pub fn router(state: ApiState, auth: AuthConfig) -> Router {
    let protected = Router::new()
        .route("/crawl", post(enqueue))
        .route("/jobs", get(list_jobs))
        .route("/jobs/:id", get(get_job))
        .layer(middleware::from_fn_with_state(auth, require_bearer));

    Router::new()
        .route("/healthz", get(health))
        .route("/metrics", get(metrics_handler))
        .merge(protected)
        .with_state(state)
        .layer(TraceLayer::new_for_http())
}

async fn metrics_handler(
    State(s): State<ApiState>,
) -> ([(axum::http::HeaderName, &'static str); 1], String) {
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        s.metrics.render(),
    )
}

async fn health() -> &'static str {
    "ok"
}

#[derive(Deserialize)]
struct EnqueueRequest {
    url: String,
    #[serde(default)]
    strategy: Option<String>,
    #[serde(default)]
    wait_for: Option<String>,
    #[serde(default)]
    scroll: bool,
    #[serde(default)]
    captured_requests: Vec<String>,
    #[serde(default)]
    headers: Option<serde_json::Value>,
}

#[derive(Serialize)]
struct EnqueueResponse {
    job_id: Uuid,
    state: JobState,
}

async fn enqueue(
    State(s): State<ApiState>,
    Json(req): Json<EnqueueRequest>,
) -> AppResult<Json<EnqueueResponse>> {
    match validate_target(&req.url, s.allow_private_targets).await {
        Ok(()) => {}
        Err(SsrfError::InvalidUrl) => {
            app_metrics::rejected_invalid();
            return Err(AppError::BadRequest("invalid url".into()));
        }
        Err(e) => {
            app_metrics::rejected_ssrf();
            return Err(AppError::BadRequest(e.to_string()));
        }
    }
    app_metrics::enqueued();
    let payload = ScrapePayload {
        url: req.url.clone(),
        strategy: req.strategy,
        wait_for: req.wait_for,
        scroll: req.scroll,
        captured_requests: req.captured_requests,
        headers: req.headers,
    };
    let now = Utc::now();
    let job = Job {
        id: Uuid::new_v4(),
        url: req.url,
        payload,
        state: JobState::Queued,
        attempts: 0,
        last_error: None,
        result_id: None,
        created_at: now,
        updated_at: now,
    };

    s.store.insert_job(&job).await?;
    s.queue
        .push(job.clone())
        .await
        .map_err(|e| AppError::Other(anyhow::anyhow!("enqueue: {e}")))?;

    Ok(Json(EnqueueResponse {
        job_id: job.id,
        state: job.state,
    }))
}

#[derive(Deserialize)]
struct ListQuery {
    #[serde(default = "default_limit")]
    limit: i64,
}

fn default_limit() -> i64 {
    50
}

async fn list_jobs(
    State(s): State<ApiState>,
    Query(q): Query<ListQuery>,
) -> AppResult<Json<Vec<Job>>> {
    let jobs = s.store.list_jobs(q.limit.clamp(1, 500)).await?;
    Ok(Json(jobs))
}

async fn get_job(State(s): State<ApiState>, Path(id): Path<Uuid>) -> AppResult<Json<Job>> {
    Ok(Json(s.store.get_job(id).await?))
}
