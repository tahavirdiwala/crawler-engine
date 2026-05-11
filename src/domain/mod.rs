use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Type;
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize, Type, PartialEq, Eq)]
#[sqlx(type_name = "text", rename_all = "lowercase")]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Queued,
    Running,
    Succeeded,
    Failed,
}

impl JobState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScrapePayload {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_for: Option<String>,
    #[serde(default)]
    pub scroll: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub captured_requests: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers: Option<serde_json::Value>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Job {
    pub id: Uuid,
    pub url: String,
    pub payload: ScrapePayload,
    pub state: JobState,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub result_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScrapeOutcome {
    pub url: String,
    pub final_url: String,
    pub status: i32,
    pub data: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub captured_requests: Option<serde_json::Value>,
    pub duration_ms: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrape_payload_omits_none_fields_and_uses_camelcase() {
        // Regression test for the null-vs-omitted bug: the engine's outbound JSON to the
        // scraper must use camelCase keys AND must not emit `null` for unset Option fields.
        let p = ScrapePayload {
            url: "https://example.com".into(),
            strategy: None,
            wait_for: None,
            scroll: false,
            captured_requests: vec![],
            headers: None,
        };
        let v = serde_json::to_value(&p).unwrap();
        let obj = v.as_object().unwrap();
        assert!(obj.contains_key("url"));
        assert!(obj.contains_key("scroll"));
        assert!(!obj.contains_key("strategy"), "None Option must be skipped");
        assert!(!obj.contains_key("waitFor"));
        assert!(!obj.contains_key("headers"));
        assert!(!obj.contains_key("capturedRequests"));
        assert!(!obj.contains_key("wait_for"), "must rename to camelCase");
    }

    #[test]
    fn scrape_payload_emits_camelcase_when_present() {
        let p = ScrapePayload {
            url: "https://example.com".into(),
            strategy: Some("hackernews".into()),
            wait_for: Some("main".into()),
            scroll: true,
            captured_requests: vec!["/api/".into()],
            headers: Some(serde_json::json!({"X-Tenant": "abc"})),
        };
        let v = serde_json::to_value(&p).unwrap();
        let obj = v.as_object().unwrap();
        assert_eq!(obj.get("waitFor").and_then(|v| v.as_str()), Some("main"));
        assert!(obj.contains_key("capturedRequests"));
        assert_eq!(obj.get("scroll").and_then(|v| v.as_bool()), Some(true));
    }

    #[test]
    fn job_state_serializes_lowercase() {
        assert_eq!(
            serde_json::to_value(&JobState::Queued).unwrap(),
            serde_json::json!("queued")
        );
        assert_eq!(
            serde_json::to_value(&JobState::Succeeded).unwrap(),
            serde_json::json!("succeeded")
        );
    }
}
