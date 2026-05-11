// End-to-end tests for the worker pool. Each test spins up:
//   - real Postgres (via CRAWLER_TEST_DATABASE_URL)
//   - wiremock standing in for node-scraper
//   - real Worker pool, real HTTP API
// then drives jobs through the full pipeline and asserts the resulting state.
//
// Skipped silently when CRAWLER_TEST_DATABASE_URL isn't set.

mod common;

use common::{boot_engine, ok_scrape_response, poll_until_terminal, test_db_url};
use serde_json::json;
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn happy_path_scrape_succeeds_and_stores_result() {
    if test_db_url().is_none() {
        return;
    }
    let scraper = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ok_scrape_response()))
        .mount(&scraper)
        .await;

    let rig = boot_engine(scraper.uri(), 3).await.unwrap();
    let resp = reqwest::Client::new()
        .post(format!("{}/crawl", rig.base_url))
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    let job_id = body["job_id"].as_str().unwrap();

    let final_job = poll_until_terminal(&rig.base_url, job_id, Duration::from_secs(5)).await;
    assert_eq!(final_job.state.as_str(), "succeeded");
    assert_eq!(final_job.attempts, 1, "no retry needed for 200");
    assert!(final_job.result_id.is_some(), "result row should exist");
    assert!(final_job.last_error.is_none());
}

#[tokio::test]
async fn transient_failures_retry_until_success() {
    if test_db_url().is_none() {
        return;
    }
    let scraper = MockServer::start().await;
    // First 2 calls 503, then 200.
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(503).set_body_string("upstream"))
        .up_to_n_times(2)
        .mount(&scraper)
        .await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ok_scrape_response()))
        .mount(&scraper)
        .await;

    let rig = boot_engine(scraper.uri(), 5).await.unwrap();
    let resp = reqwest::Client::new()
        .post(format!("{}/crawl", rig.base_url))
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    let job_id = resp.json::<serde_json::Value>().await.unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let final_job = poll_until_terminal(&rig.base_url, &job_id, Duration::from_secs(5)).await;
    assert_eq!(final_job.state.as_str(), "succeeded");
    assert_eq!(final_job.attempts, 3, "two retries + one success");
    assert!(final_job.result_id.is_some());
}

#[tokio::test]
async fn terminal_failure_does_not_retry() {
    if test_db_url().is_none() {
        return;
    }
    let scraper = MockServer::start().await;
    // 4xx (other than 408/429) is the caller's fault — should NOT retry.
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(400).set_body_string("client error"))
        .mount(&scraper)
        .await;

    let rig = boot_engine(scraper.uri(), 5).await.unwrap();
    let job_id = enqueue(&rig.base_url, "https://example.com").await;

    let final_job = poll_until_terminal(&rig.base_url, &job_id, Duration::from_secs(5)).await;
    assert_eq!(final_job.state.as_str(), "failed");
    assert_eq!(
        final_job.attempts, 1,
        "4xx is terminal — must not retry even though MAX_ATTEMPTS=5"
    );
    let err = final_job.last_error.unwrap();
    assert!(err.contains("400"), "error should record the status: {err}");
}

#[tokio::test]
async fn transient_failures_exhaust_max_attempts_then_fail() {
    if test_db_url().is_none() {
        return;
    }
    let scraper = MockServer::start().await;
    // Always 503 → the worker should retry up to MAX_ATTEMPTS and then mark failed.
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&scraper)
        .await;

    let rig = boot_engine(scraper.uri(), 3).await.unwrap();
    let job_id = enqueue(&rig.base_url, "https://example.com").await;

    let final_job = poll_until_terminal(&rig.base_url, &job_id, Duration::from_secs(10)).await;
    assert_eq!(final_job.state.as_str(), "failed");
    assert_eq!(final_job.attempts, 3, "retried until budget exhausted");
    assert!(final_job
        .last_error
        .unwrap()
        .to_lowercase()
        .contains("transient"));
}

#[tokio::test]
async fn http_429_is_retried_as_transient() {
    if test_db_url().is_none() {
        return;
    }
    let scraper = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .mount(&scraper)
        .await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ok_scrape_response()))
        .mount(&scraper)
        .await;

    let rig = boot_engine(scraper.uri(), 3).await.unwrap();
    let job_id = enqueue(&rig.base_url, "https://example.com").await;

    let final_job = poll_until_terminal(&rig.base_url, &job_id, Duration::from_secs(5)).await;
    assert_eq!(final_job.state.as_str(), "succeeded");
    assert_eq!(final_job.attempts, 2);
}

async fn enqueue(base: &str, url: &str) -> String {
    let resp = reqwest::Client::new()
        .post(format!("{base}/crawl"))
        .json(&json!({"url": url}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "enqueue should succeed");
    resp.json::<serde_json::Value>().await.unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned()
}
