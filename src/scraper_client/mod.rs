use crate::domain::{ScrapeOutcome, ScrapePayload};
use crate::error::AppError;
use reqwest::{Client, StatusCode};
use std::time::Duration;
use tracing::warn;

#[derive(Clone)]
pub struct ScraperClient {
    base_url: String,
    http: Client,
}

impl ScraperClient {
    pub fn new(base_url: String, timeout_secs: u64) -> anyhow::Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self { base_url, http })
    }

    pub async fn scrape(&self, payload: &ScrapePayload) -> Result<ScrapeOutcome, AppError> {
        let url = format!("{}/scrape", self.base_url.trim_end_matches('/'));
        // ScrapePayload serializes with camelCase + skips None — matches scraper's zod schema.
        let resp = match self.http.post(&url).json(payload).send().await {
            Ok(r) => r,
            Err(e) if e.is_timeout() || e.is_connect() => {
                warn!(error = %e, "scraper transient error");
                return Err(AppError::ScraperTimeout);
            }
            Err(e) => return Err(AppError::Scraper(e.to_string())),
        };

        let status = resp.status();
        if status.is_success() {
            let outcome: ScraperResponse = resp
                .json()
                .await
                .map_err(|e| AppError::Scraper(format!("decode: {e}")))?;
            return Ok(outcome.into());
        }

        let text = resp.text().await.unwrap_or_default();
        if status == StatusCode::REQUEST_TIMEOUT
            || status == StatusCode::TOO_MANY_REQUESTS
            || status.is_server_error()
        {
            return Err(AppError::ScraperTransient(format!("{status}: {text}")));
        }
        Err(AppError::Scraper(format!("{status}: {text}")))
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScraperResponse {
    url: String,
    final_url: String,
    status: i32,
    data: serde_json::Value,
    captured_requests: Option<serde_json::Value>,
    duration_ms: i64,
}

impl From<ScraperResponse> for ScrapeOutcome {
    fn from(r: ScraperResponse) -> Self {
        Self {
            url: r.url,
            final_url: r.final_url,
            status: r.status,
            data: r.data,
            captured_requests: r.captured_requests,
            duration_ms: r.duration_ms,
        }
    }
}
