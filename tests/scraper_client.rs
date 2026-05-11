// Integration tests for the scraper_client. Spins up a wiremock server and
// asserts the client speaks the right wire protocol and classifies errors
// correctly. No real Playwright or DB needed.

use crawler_engine::domain::ScrapePayload;
use crawler_engine::error::AppError;
use crawler_engine::scraper_client::ScraperClient;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn payload(url: &str) -> ScrapePayload {
    ScrapePayload {
        url: url.into(),
        strategy: None,
        wait_for: None,
        scroll: false,
        captured_requests: vec![],
        headers: None,
    }
}

fn ok_response() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "url": "https://x.com",
        "finalUrl": "https://x.com/",
        "status": 200,
        "data": {"title": "T"},
        "capturedRequests": null,
        "durationMs": 42
    }))
}

#[tokio::test]
async fn happy_path_returns_outcome() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ok_response())
        .mount(&server)
        .await;

    let client = ScraperClient::new(server.uri(), 5).unwrap();
    let outcome = client.scrape(&payload("https://x.com")).await.unwrap();
    assert_eq!(outcome.status, 200);
    assert_eq!(outcome.duration_ms, 42);
    assert_eq!(outcome.final_url, "https://x.com/");
}

#[tokio::test]
async fn server_5xx_is_classified_transient() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(503).set_body_string("upstream down"))
        .mount(&server)
        .await;

    let client = ScraperClient::new(server.uri(), 5).unwrap();
    let err = client.scrape(&payload("https://x.com")).await.unwrap_err();
    assert!(matches!(err, AppError::ScraperTransient(_)), "got {err:?}");
    assert!(err.is_transient());
}

#[tokio::test]
async fn http_429_is_transient() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(429))
        .mount(&server)
        .await;

    let client = ScraperClient::new(server.uri(), 5).unwrap();
    let err = client.scrape(&payload("https://x.com")).await.unwrap_err();
    assert!(err.is_transient());
}

#[tokio::test]
async fn http_4xx_is_terminal() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(400).set_body_string("bad request"))
        .mount(&server)
        .await;

    let client = ScraperClient::new(server.uri(), 5).unwrap();
    let err = client.scrape(&payload("https://x.com")).await.unwrap_err();
    assert!(!err.is_transient(), "400 must be terminal, got {err:?}");
    assert!(matches!(err, AppError::Scraper(_)));
}

#[tokio::test]
async fn outbound_body_uses_camelcase_and_omits_none_regression() {
    // Regression: engine was sending `null` for unset Options, scraper's zod schema
    // rejected that. Wire body must use camelCase and skip Nones.
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ok_response())
        .mount(&server)
        .await;

    let client = ScraperClient::new(server.uri(), 5).unwrap();
    let p = ScrapePayload {
        url: "https://x.com".into(),
        strategy: None,
        wait_for: None,
        scroll: true,
        captured_requests: vec!["/api/".into()],
        headers: None,
    };
    client.scrape(&p).await.expect("scrape ok");

    let received = server.received_requests().await.expect("requests recorded");
    assert_eq!(received.len(), 1);
    let body: serde_json::Value = serde_json::from_slice(&received[0].body).unwrap();
    let obj = body.as_object().expect("body is object");

    // present
    assert!(obj.contains_key("url"));
    assert!(obj.contains_key("scroll"));
    assert!(obj.contains_key("capturedRequests"), "must be camelCase");

    // explicitly absent (None Options must be skipped, not serialized as null)
    assert!(!obj.contains_key("strategy"), "None must be omitted");
    assert!(!obj.contains_key("waitFor"), "None must be omitted");
    assert!(!obj.contains_key("headers"), "None must be omitted");

    // never snake_case on the wire
    assert!(!obj.contains_key("wait_for"));
    assert!(!obj.contains_key("captured_requests"));
}
