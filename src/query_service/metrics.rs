// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Read-path metrics.

use metrics::{counter, gauge, histogram};

use crate::common::telemetry::names;

pub fn record_query(kind: &'static str, outcome: &'static str, seconds: f64) {
    counter!(names::READ_QUERIES, "kind" => kind, "outcome" => outcome).increment(1);
    histogram!(names::READ_QUERY_SECONDS, "kind" => kind, "outcome" => outcome).record(seconds);
}

pub fn record_rows(n: u64) {
    counter!(names::READ_ROWS).increment(n);
}

pub fn set_active(n: usize) {
    gauge!(names::READ_ACTIVE).set(n as f64);
}

pub fn router(
    handle: metrics_exporter_prometheus::PrometheusHandle,
    active: impl Fn() -> usize + Send + Sync + 'static,
) -> axum::Router {
    use axum::routing::get;
    let active = std::sync::Arc::new(active);
    axum::Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/metrics",
            get(move || {
                set_active(active());
                crate::common::telemetry::record_process_cpu();
                let body = crate::common::telemetry::render(&handle);
                async move {
                    (
                        [(
                            axum::http::header::CONTENT_TYPE,
                            "text/plain; version=0.0.4",
                        )],
                        body,
                    )
                }
            }),
        )
}

/// `with_local_recorder` keeps tests off the process-global recorder.
#[cfg(test)]
pub(crate) mod testing {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use metrics::{
        Counter, CounterFn, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
        SharedString, Unit,
    };

    type Log = Arc<Mutex<BTreeMap<String, f64>>>;

    #[derive(Default)]
    pub struct Capture {
        counters: Log,
        histograms: Log,
    }

    struct Sum(String, Log);
    impl CounterFn for Sum {
        fn increment(&self, v: u64) {
            *self.1.lock().unwrap().entry(self.0.clone()).or_default() += v as f64;
        }
        fn absolute(&self, v: u64) {
            self.1.lock().unwrap().insert(self.0.clone(), v as f64);
        }
    }
    impl HistogramFn for Sum {
        fn record(&self, _: f64) {
            *self.1.lock().unwrap().entry(self.0.clone()).or_default() += 1.0;
        }
    }

    fn id(key: &Key) -> String {
        let mut l: Vec<_> = key
            .labels()
            .map(|l| format!("{}={}", l.key(), l.value()))
            .collect();
        l.sort();
        format!("{}{{{}}}", key.name(), l.join(","))
    }

    impl Recorder for Capture {
        fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
        fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
            Counter::from_arc(Arc::new(Sum(id(key), self.counters.clone())))
        }
        fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
            Gauge::noop()
        }
        fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
            Histogram::from_arc(Arc::new(Sum(id(key), self.histograms.clone())))
        }
    }

    impl Capture {
        pub fn counter(&self, key: &str) -> u64 {
            self.counters
                .lock()
                .unwrap()
                .get(key)
                .copied()
                .unwrap_or(0.0) as u64
        }
        pub fn observations(&self, key: &str) -> u64 {
            self.histograms
                .lock()
                .unwrap()
                .get(key)
                .copied()
                .unwrap_or(0.0) as u64
        }
        pub fn counter_names(&self) -> Vec<String> {
            self.counters.lock().unwrap().keys().cloned().collect()
        }
    }

    pub fn run<F: std::future::Future>(cap: &Capture, fut: F) -> F::Output {
        metrics::with_local_recorder(cap, || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(fut)
        })
    }
}
