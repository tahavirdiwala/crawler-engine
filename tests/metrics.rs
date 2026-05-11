// Integration test for Prometheus metrics.
// Skipped silently when CRAWLER_TEST_DATABASE_URL isn't set.

mod common;

use common::{boot_engine, ok_scrape_response, poll_until_terminal, test_db_url};
use serde_json::json;
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// Pull a single counter line from the Prometheus exposition text.
/// Returns the numeric value, or None if not found.
fn read_counter(metrics_text: &str, line_prefix: &str) -> Option<f64> {
    metrics_text
        .lines()
        .find(|l| l.starts_with(line_prefix))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|v| v.parse().ok())
}

#[tokio::test]
async fn metrics_endpoint_is_public_and_exposes_app_metrics() {
    if test_db_url().is_none() {
        return;
    }

    // Mock scraper: 1 transient (503) then 1 success (200) — exercises retry + success counters.
    let scraper = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&scraper)
        .await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(200).set_body_json(ok_scrape_response()))
        .mount(&scraper)
        .await;

    let rig = boot_engine(scraper.uri(), 3).await.unwrap();

    // Baseline (metrics persist across tests in the same process via the global recorder).
    let baseline = reqwest::get(format!("{}/metrics", rig.base_url))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();

    let base_enq = read_counter(&baseline, "crawl_enqueued_total ").unwrap_or(0.0);
    let base_succ = read_counter(&baseline, "crawl_succeeded_total ").unwrap_or(0.0);
    let base_retry = read_counter(&baseline, "crawl_retry_total ").unwrap_or(0.0);
    let base_invalid = baseline
        .lines()
        .find(|l| l.starts_with("crawl_rejected_total{") && l.contains("reason=\"invalid_url\""))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);

    // 1) Submit one bad URL → invalid counter +1, no enqueue.
    let r = reqwest::Client::new()
        .post(format!("{}/crawl", rig.base_url))
        .json(&json!({"url": "not-a-url"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // 2) Submit a valid URL → goes through retry then succeed.
    let r = reqwest::Client::new()
        .post(format!("{}/crawl", rig.base_url))
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let job_id = r.json::<serde_json::Value>().await.unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    poll_until_terminal(&rig.base_url, &job_id, Duration::from_secs(5)).await;

    // Read metrics again.
    let resp = reqwest::get(format!("{}/metrics", rig.base_url))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200, "/metrics is public");
    assert!(resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("text/plain"));
    let body = resp.text().await.unwrap();

    // Help / type lines should be present (Prometheus exposition format).
    assert!(body.contains("# TYPE crawl_enqueued_total counter"));
    assert!(body.contains("# TYPE crawl_succeeded_total counter"));
    assert!(body.contains("# TYPE scrape_duration_seconds histogram"));

    let enq = read_counter(&body, "crawl_enqueued_total ").unwrap_or(0.0);
    let succ = read_counter(&body, "crawl_succeeded_total ").unwrap_or(0.0);
    let retry = read_counter(&body, "crawl_retry_total ").unwrap_or(0.0);
    let invalid = body
        .lines()
        .find(|l| l.starts_with("crawl_rejected_total{") && l.contains("reason=\"invalid_url\""))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);

    assert_eq!(enq - base_enq, 1.0, "1 valid enqueue happened");
    assert_eq!(succ - base_succ, 1.0, "1 success");
    assert_eq!(retry - base_retry, 1.0, "1 retry from the 503");
    assert_eq!(invalid - base_invalid, 1.0, "1 rejected URL");

    // Histogram has at least the count line for our success.
    let hist_count_line = body
        .lines()
        .find(|l| l.starts_with("scrape_duration_seconds_count "))
        .expect("scrape_duration_seconds_count line");
    let count: f64 = hist_count_line
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap();
    assert!(count >= 1.0);
}

#[tokio::test]
async fn metrics_records_terminal_failure() {
    if test_db_url().is_none() {
        return;
    }
    let scraper = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/scrape"))
        .respond_with(ResponseTemplate::new(400).set_body_string("client error"))
        .mount(&scraper)
        .await;

    let rig = boot_engine(scraper.uri(), 3).await.unwrap();

    let baseline = reqwest::get(format!("{}/metrics", rig.base_url))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let base_terminal = baseline
        .lines()
        .find(|l| l.starts_with("crawl_failed_total{") && l.contains("reason=\"terminal\""))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);

    let r = reqwest::Client::new()
        .post(format!("{}/crawl", rig.base_url))
        .json(&json!({"url": "https://example.com"}))
        .send()
        .await
        .unwrap();
    let job_id = r.json::<serde_json::Value>().await.unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    poll_until_terminal(&rig.base_url, &job_id, Duration::from_secs(5)).await;

    let body = reqwest::get(format!("{}/metrics", rig.base_url))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();

    let after_terminal = body
        .lines()
        .find(|l| l.starts_with("crawl_failed_total{") && l.contains("reason=\"terminal\""))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);

    assert_eq!(
        after_terminal - base_terminal,
        1.0,
        "one terminal failure recorded"
    );
}
