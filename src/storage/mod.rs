use crate::domain::{Job, JobState, ScrapeOutcome, ScrapePayload};
use crate::error::{AppError, AppResult};
use chrono::Utc;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use uuid::Uuid;

#[derive(Clone)]
pub struct Store {
    pool: PgPool,
}

impl Store {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn migrate(&self) -> anyhow::Result<()> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }

    pub async fn insert_job(&self, job: &Job) -> AppResult<()> {
        sqlx::query(
            "INSERT INTO jobs (id, url, payload, state, attempts, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $6)",
        )
        .bind(job.id)
        .bind(&job.url)
        .bind(serde_json::to_value(&job.payload).unwrap())
        .bind(job.state.as_str())
        .bind(job.attempts as i32)
        .bind(job.created_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn update_job_state(
        &self,
        id: Uuid,
        state: JobState,
        attempts: u32,
        last_error: Option<&str>,
        result_id: Option<Uuid>,
    ) -> AppResult<()> {
        sqlx::query(
            "UPDATE jobs SET state = $1, attempts = $2, last_error = $3,
                             result_id = COALESCE($4, result_id), updated_at = now()
             WHERE id = $5",
        )
        .bind(state.as_str())
        .bind(attempts as i32)
        .bind(last_error)
        .bind(result_id)
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_job(&self, id: Uuid) -> AppResult<Job> {
        let row = sqlx::query(
            "SELECT id, url, payload, state, attempts, last_error, result_id, created_at, updated_at
             FROM jobs WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(AppError::NotFound)?;

        row_to_job(&row)
    }

    pub async fn list_jobs(&self, limit: i64) -> AppResult<Vec<Job>> {
        let rows = sqlx::query(
            "SELECT id, url, payload, state, attempts, last_error, result_id, created_at, updated_at
             FROM jobs ORDER BY created_at DESC LIMIT $1",
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(row_to_job).collect()
    }

    /// Jobs that didn't reach a terminal state before the previous engine instance died.
    /// Ordered oldest-first so recovery preserves submission order.
    pub async fn jobs_to_recover(&self) -> AppResult<Vec<Job>> {
        let rows = sqlx::query(
            "SELECT id, url, payload, state, attempts, last_error, result_id, created_at, updated_at
             FROM jobs WHERE state IN ('queued', 'running')
             ORDER BY created_at ASC",
        )
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(row_to_job).collect()
    }

    /// Insert a scrape result. Returns the existing id if URL already crawled (dedupe).
    pub async fn upsert_result(&self, outcome: &ScrapeOutcome) -> AppResult<Uuid> {
        let hash = url_hash(&outcome.url);
        let id = Uuid::new_v4();
        let row = sqlx::query(
            "INSERT INTO crawl_results (id, url, url_hash, final_url, status, data, captured, duration_ms, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             ON CONFLICT (url_hash) DO UPDATE SET
                final_url = EXCLUDED.final_url,
                status = EXCLUDED.status,
                data = EXCLUDED.data,
                captured = EXCLUDED.captured,
                duration_ms = EXCLUDED.duration_ms,
                created_at = EXCLUDED.created_at
             RETURNING id",
        )
        .bind(id)
        .bind(&outcome.url)
        .bind(&hash)
        .bind(&outcome.final_url)
        .bind(outcome.status)
        .bind(&outcome.data)
        .bind(outcome.captured_requests.as_ref())
        .bind(outcome.duration_ms)
        .bind(Utc::now())
        .fetch_one(&self.pool)
        .await?;
        Ok(row.try_get("id")?)
    }
}

fn row_to_job(row: &sqlx::postgres::PgRow) -> AppResult<Job> {
    let state_s: String = row.try_get("state")?;
    let state = match state_s.as_str() {
        "queued" => JobState::Queued,
        "running" => JobState::Running,
        "succeeded" => JobState::Succeeded,
        "failed" => JobState::Failed,
        other => return Err(AppError::Other(anyhow::anyhow!("bad state: {other}"))),
    };
    let payload: serde_json::Value = row.try_get("payload")?;
    let payload: ScrapePayload = serde_json::from_value(payload)
        .map_err(|e| AppError::Other(anyhow::anyhow!("bad payload: {e}")))?;

    Ok(Job {
        id: row.try_get("id")?,
        url: row.try_get("url")?,
        payload,
        state,
        attempts: row.try_get::<i32, _>("attempts")? as u32,
        last_error: row.try_get("last_error")?,
        result_id: row.try_get("result_id")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn url_hash(url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(url.as_bytes());
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::url_hash;

    #[test]
    fn same_url_same_hash() {
        assert_eq!(url_hash("https://x.com"), url_hash("https://x.com"));
    }

    #[test]
    fn different_url_different_hash() {
        assert_ne!(url_hash("https://x.com"), url_hash("https://y.com"));
    }

    #[test]
    fn hash_is_64_hex_chars() {
        let h = url_hash("https://example.com");
        assert_eq!(h.len(), 64);
        assert!(h.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn hash_is_case_sensitive_to_url() {
        // dedupe should treat differing-case URLs as different — normalization is
        // a caller concern, hashing is not.
        assert_ne!(url_hash("https://X.com"), url_hash("https://x.com"));
    }
}
