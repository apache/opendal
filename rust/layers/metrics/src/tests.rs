// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit, with_local_recorder,
};
use opendal_core::ErrorKind;
use opendal_layer_observe_metrics_common::{self as observe, MetricsIntercept};

use super::{MetricsInterceptor, OperationLabels};

#[derive(Clone, Debug, PartialEq)]
enum RecordedMetric {
    Counter {
        name: String,
        labels: Vec<(String, String)>,
        delta: u64,
    },
    Gauge {
        name: String,
        labels: Vec<(String, String)>,
        delta: f64,
    },
    Histogram {
        name: String,
        labels: Vec<(String, String)>,
        value: f64,
    },
}

#[derive(Clone, Default)]
struct RecordingRecorder {
    records: Arc<Mutex<Vec<RecordedMetric>>>,
}

impl RecordingRecorder {
    fn records(&self) -> Vec<RecordedMetric> {
        self.records.lock().expect("records lock poisoned").clone()
    }
}

struct RecordingCounter {
    key: Key,
    records: Arc<Mutex<Vec<RecordedMetric>>>,
}

impl CounterFn for RecordingCounter {
    fn increment(&self, value: u64) {
        self.records
            .lock()
            .expect("records lock poisoned")
            .push(RecordedMetric::Counter {
                name: self.key.name().to_owned(),
                labels: key_labels(&self.key),
                delta: value,
            });
    }

    fn absolute(&self, _value: u64) {
        unreachable!("MetricsInterceptor only calls increment on counters");
    }
}

struct RecordingGauge {
    key: Key,
    records: Arc<Mutex<Vec<RecordedMetric>>>,
}

impl GaugeFn for RecordingGauge {
    fn increment(&self, value: f64) {
        self.records
            .lock()
            .expect("records lock poisoned")
            .push(RecordedMetric::Gauge {
                name: self.key.name().to_owned(),
                labels: key_labels(&self.key),
                delta: value,
            });
    }

    fn decrement(&self, _value: f64) {
        unreachable!("MetricsInterceptor only calls increment on gauges");
    }

    fn set(&self, _value: f64) {
        unreachable!("MetricsInterceptor only calls increment on gauges");
    }
}

struct RecordingHistogram {
    key: Key,
    records: Arc<Mutex<Vec<RecordedMetric>>>,
}

impl HistogramFn for RecordingHistogram {
    fn record(&self, value: f64) {
        self.records
            .lock()
            .expect("records lock poisoned")
            .push(RecordedMetric::Histogram {
                name: self.key.name().to_owned(),
                labels: key_labels(&self.key),
                value,
            });
    }
}

fn key_labels(key: &Key) -> Vec<(String, String)> {
    key.labels()
        .map(|label| (label.key().to_owned(), label.value().to_owned()))
        .collect()
}

impl Recorder for RecordingRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        Counter::from_arc(Arc::new(RecordingCounter {
            key: key.clone(),
            records: Arc::clone(&self.records),
        }))
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        Gauge::from_arc(Arc::new(RecordingGauge {
            key: key.clone(),
            records: Arc::clone(&self.records),
        }))
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(Arc::new(RecordingHistogram {
            key: key.clone(),
            records: Arc::clone(&self.records),
        }))
    }
}

fn base_labels() -> observe::MetricLabels {
    observe::MetricLabels {
        scheme: "s3",
        namespace: "bucket".into(),
        root: "/prefix/".into(),
        operation: "read",
        ..Default::default()
    }
}

#[test]
fn operation_labels_preserve_required_and_optional_fields() {
    let minimal = OperationLabels(base_labels()).into_labels();
    let minimal_pairs: Vec<(&str, &str)> = minimal.iter().map(|l| (l.key(), l.value())).collect();
    assert_eq!(
        minimal_pairs,
        vec![
            (observe::LABEL_SCHEME, "s3"),
            (observe::LABEL_NAMESPACE, "bucket"),
            (observe::LABEL_ROOT, "/prefix/"),
            (observe::LABEL_OPERATION, "read"),
        ]
    );

    let mut full_input = base_labels();
    full_input.error = Some(ErrorKind::NotFound);
    full_input.status_code = Some(http::StatusCode::NOT_FOUND);
    full_input.service_operation = Some("GetObject");

    let full = OperationLabels(full_input).into_labels();
    let full_pairs: Vec<(&str, &str)> = full.iter().map(|l| (l.key(), l.value())).collect();
    assert_eq!(
        full_pairs,
        vec![
            (observe::LABEL_SCHEME, "s3"),
            (observe::LABEL_NAMESPACE, "bucket"),
            (observe::LABEL_ROOT, "/prefix/"),
            (observe::LABEL_OPERATION, "read"),
            (observe::LABEL_ERROR, "NotFound"),
            (observe::LABEL_STATUS_CODE, "404"),
            (observe::LABEL_SERVICE_OPERATION, "GetObject"),
        ]
    );
}

#[test]
fn interceptor_records_operation_and_http_metrics_with_expected_kinds() {
    let recorder = RecordingRecorder::default();
    let expected_labels = vec![
        (observe::LABEL_SCHEME.to_owned(), "s3".to_owned()),
        (observe::LABEL_NAMESPACE.to_owned(), "bucket".to_owned()),
        (observe::LABEL_ROOT.to_owned(), "/prefix/".to_owned()),
        (observe::LABEL_OPERATION.to_owned(), "read".to_owned()),
    ];

    let mut http_labels = expected_labels.clone();
    http_labels.push((
        observe::LABEL_SERVICE_OPERATION.to_owned(),
        "GetObject".to_owned(),
    ));
    http_labels.push((observe::LABEL_HTTP_METHOD.to_owned(), "GET".to_owned()));

    let values = [
        observe::MetricValue::OperationBytes(128),
        observe::MetricValue::OperationBytesRate(256.0),
        observe::MetricValue::OperationEntries(4),
        observe::MetricValue::OperationEntriesRate(8.0),
        observe::MetricValue::OperationDurationSeconds(Duration::from_millis(500)),
        observe::MetricValue::OperationErrorsTotal,
        observe::MetricValue::OperationExecuting(1),
        observe::MetricValue::OperationTtfbSeconds(Duration::from_millis(250)),
    ];
    let http_values = [
        observe::MetricValue::HttpExecuting(-1),
        observe::MetricValue::HttpRequestBytes(64),
        observe::MetricValue::HttpRequestBytesRate(128.0),
        observe::MetricValue::HttpRequestDurationSeconds(Duration::from_millis(100)),
        observe::MetricValue::HttpResponseBytes(512),
        observe::MetricValue::HttpResponseBytesRate(1024.0),
        observe::MetricValue::HttpResponseDurationSeconds(Duration::from_millis(400)),
        observe::MetricValue::HttpConnectionErrorsTotal,
        observe::MetricValue::HttpStatusErrorsTotal,
    ];

    with_local_recorder(&recorder, || {
        for value in values {
            MetricsInterceptor.observe(base_labels(), value);
        }
        for value in http_values {
            let mut labels = base_labels();
            labels.service_operation = Some("GetObject");
            labels.http_method = Some("GET");
            MetricsInterceptor.observe(labels, value);
        }
    });

    assert_eq!(
        recorder.records(),
        vec![
            RecordedMetric::Histogram {
                name: "opendal_operation_bytes".to_owned(),
                labels: expected_labels.clone(),
                value: 128.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_operation_bytes_rate".to_owned(),
                labels: expected_labels.clone(),
                value: 256.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_operation_entries".to_owned(),
                labels: expected_labels.clone(),
                value: 4.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_operation_entries_rate".to_owned(),
                labels: expected_labels.clone(),
                value: 8.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_operation_duration_seconds".to_owned(),
                labels: expected_labels.clone(),
                value: 0.5,
            },
            RecordedMetric::Counter {
                name: "opendal_operation_errors_total".to_owned(),
                labels: expected_labels.clone(),
                delta: 1,
            },
            RecordedMetric::Gauge {
                name: "opendal_operation_executing".to_owned(),
                labels: expected_labels.clone(),
                delta: 1.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_operation_ttfb_seconds".to_owned(),
                labels: expected_labels.clone(),
                value: 0.25,
            },
            RecordedMetric::Gauge {
                name: "opendal_http_executing".to_owned(),
                labels: http_labels.clone(),
                delta: -1.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_http_request_bytes".to_owned(),
                labels: http_labels.clone(),
                value: 64.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_http_request_bytes_rate".to_owned(),
                labels: http_labels.clone(),
                value: 128.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_http_request_duration_seconds".to_owned(),
                labels: http_labels.clone(),
                value: 0.1,
            },
            RecordedMetric::Histogram {
                name: "opendal_http_response_bytes".to_owned(),
                labels: http_labels.clone(),
                value: 512.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_http_response_bytes_rate".to_owned(),
                labels: http_labels.clone(),
                value: 1024.0,
            },
            RecordedMetric::Histogram {
                name: "opendal_http_response_duration_seconds".to_owned(),
                labels: http_labels.clone(),
                value: 0.4,
            },
            RecordedMetric::Counter {
                name: "opendal_http_connection_errors_total".to_owned(),
                labels: http_labels.clone(),
                delta: 1,
            },
            RecordedMetric::Counter {
                name: "opendal_http_status_errors_total".to_owned(),
                labels: http_labels,
                delta: 1,
            },
        ]
    );
}
