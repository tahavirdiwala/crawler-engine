//! Prometheus metrics. All app-level counters and histograms in one place so
//! names can't drift across modules.
//!
//! Counter conventions: `_total` suffix on counters, `_seconds` on duration histograms.
//!
//! `install()` is idempotent — calling it from tests after a prior call is safe
//! (we use a OnceLock so the recorder is only installed once per process).

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use std::sync::OnceLock;

static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

pub fn install() -> PrometheusHandle {
    HANDLE
        .get_or_init(|| {
            // Tune histogram buckets to typical scrape durations (ms range).
            PrometheusBuilder::new()
                .set_buckets_for_metric(
                    metrics_exporter_prometheus::Matcher::Suffix("_seconds".into()),
                    &[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0],
                )
                .expect("set buckets")
                .install_recorder()
                .expect("install prometheus recorder")
        })
        .clone()
}

pub fn enqueued() {
    metrics::counter!("crawl_enqueued_total").increment(1);
}

pub fn succeeded() {
    metrics::counter!("crawl_succeeded_total").increment(1);
}

/// `reason` is a small, bounded set: "terminal" (4xx etc.) or "exhausted" (out of retries).
pub fn failed(reason: &'static str) {
    metrics::counter!("crawl_failed_total", "reason" => reason).increment(1);
}

pub fn retried() {
    metrics::counter!("crawl_retry_total").increment(1);
}

pub fn scrape_duration_seconds(secs: f64) {
    metrics::histogram!("scrape_duration_seconds").record(secs);
}

pub fn job_total_duration_seconds(secs: f64) {
    metrics::histogram!("crawl_job_duration_seconds").record(secs);
}

pub fn rejected_ssrf() {
    metrics::counter!("crawl_rejected_total", "reason" => "ssrf").increment(1);
}

pub fn rejected_invalid() {
    metrics::counter!("crawl_rejected_total", "reason" => "invalid_url").increment(1);
}
