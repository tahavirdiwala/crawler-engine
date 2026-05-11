// Minimal repro: install recorder once, increment 3 times, assert counter = 3.

use metrics_exporter_prometheus::PrometheusBuilder;

#[test]
fn three_increments_should_sum_to_three() {
    let handle = PrometheusBuilder::new()
        .install_recorder()
        .expect("install");

    metrics::counter!("repro_test").increment(1);
    metrics::counter!("repro_test").increment(1);
    metrics::counter!("repro_test").increment(1);

    let rendered = handle.render();
    let value_line = rendered
        .lines()
        .find(|l| l.starts_with("repro_test "))
        .unwrap_or_else(|| panic!("counter not in render:\n{rendered}"));
    let value: u64 = value_line.split_whitespace().last().unwrap().parse().unwrap();
    assert_eq!(value, 3, "expected 3, got {value}\n--- full render ---\n{rendered}");
}
