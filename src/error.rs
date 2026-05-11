use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AppError {
    #[error("not found")]
    NotFound,
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("scraper error: {0}")]
    Scraper(String),
    #[error("scraper timeout")]
    ScraperTimeout,
    #[error("scraper transient: {0}")]
    ScraperTransient(String),
    #[error(transparent)]
    Db(#[from] sqlx::Error),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

impl AppError {
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::ScraperTimeout | Self::ScraperTransient(_))
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, body) = match &self {
            Self::NotFound => (StatusCode::NOT_FOUND, self.to_string()),
            Self::BadRequest(_) => (StatusCode::BAD_REQUEST, self.to_string()),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, self.to_string()),
        };
        (status, Json(json!({ "error": body }))).into_response()
    }
}

pub type AppResult<T> = Result<T, AppError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transient_variants_are_transient() {
        assert!(AppError::ScraperTimeout.is_transient());
        assert!(AppError::ScraperTransient("503".into()).is_transient());
    }

    #[test]
    fn terminal_variants_are_not_transient() {
        assert!(!AppError::Scraper("400".into()).is_transient());
        assert!(!AppError::BadRequest("bad".into()).is_transient());
        assert!(!AppError::NotFound.is_transient());
    }
}
