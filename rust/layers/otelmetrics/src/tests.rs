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

use std::time::Duration;

use opendal_core::ErrorKind;
use opendal_layer_observe_metrics_common::{self as observe, MetricsIntercept};
use opentelemetry::metrics::MeterProvider;
use opentelemetry::{KeyValue, Value};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

use super::OtelMetricsLayer;

fn base_labels() -> observe::MetricLabels {
    let mut labels = observe::MetricLabels::default();
    labels.scheme = "s3";
    labels.namespace = "bucket".into();
    labels.root = "/prefix/".into();
    labels.operation = "read";
    labels
}

fn new_test_layer() -> (OtelMetricsLayer, InMemoryMetricExporter, SdkMeterProvider) {
    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone()).build();
    let provider = SdkMeterProvider::builder().with_reader(reader).build();
    let meter = provider.meter("opendal-test");
    let layer = OtelMetricsLayer::builder().register(&meter);
    (layer, exporter, provider)
}

fn collect_resource_metrics(
    exporter: &InMemoryMetricExporter,
    provider: &SdkMeterProvider,
) -> Vec<ResourceMetrics> {
    provider.force_flush().expect("flush otel metrics");
    exporter.get_finished_metrics().expect("get otel metrics")
}

fn find_metric<'a>(rms: &'a [ResourceMetrics], name: &str) -> &'a Metric {
    rms.iter()
        .flat_map(|rm| rm.scope_metrics())
        .flat_map(|sm| sm.metrics())
        .find(|m| m.name() == name)
        .unwrap_or_else(|| panic!("missing metric {name}"))
}

fn kv_map(attrs: &[KeyValue]) -> Vec<(&str, Value)> {
    let mut out: Vec<(&str, Value)> = attrs
        .iter()
        .map(|kv| (kv.key.as_str(), kv.value.clone()))
        .collect();
    out.sort_by_key(|(k, _)| *k);
    out
}

fn assert_u64_histogram(metric: &Metric, expected_sum: u64, expected_attrs: &[KeyValue]) {
    let AggregatedMetrics::U64(MetricData::Histogram(hist)) = metric.data() else {
        panic!(
            "expected u64 histogram for {}, got {:?}",
            metric.name(),
            metric.data()
        );
    };
    let points: Vec<_> = hist.data_points().collect();
    assert_eq!(points.len(), 1, "metric {}", metric.name());
    assert_eq!(points[0].count(), 1, "metric {}", metric.name());
    assert_eq!(points[0].sum(), expected_sum, "metric {}", metric.name());
    let actual: Vec<KeyValue> = points[0].attributes().cloned().collect();
    assert_eq!(
        kv_map(&actual),
        kv_map(expected_attrs),
        "metric {}",
        metric.name()
    );
}

fn assert_f64_histogram(metric: &Metric, expected_sum: f64, expected_attrs: &[KeyValue]) {
    let AggregatedMetrics::F64(MetricData::Histogram(hist)) = metric.data() else {
        panic!(
            "expected f64 histogram for {}, got {:?}",
            metric.name(),
            metric.data()
        );
    };
    let points: Vec<_> = hist.data_points().collect();
    assert_eq!(points.len(), 1, "metric {}", metric.name());
    assert_eq!(points[0].count(), 1, "metric {}", metric.name());
    assert!(
        (points[0].sum() - expected_sum).abs() < 1e-9,
        "metric {}: expected {expected_sum}, got {}",
        metric.name(),
        points[0].sum()
    );
    let actual: Vec<KeyValue> = points[0].attributes().cloned().collect();
    assert_eq!(
        kv_map(&actual),
        kv_map(expected_attrs),
        "metric {}",
        metric.name()
    );
}

fn assert_u64_counter(metric: &Metric, expected_value: u64, expected_attrs: &[KeyValue]) {
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!(
            "expected u64 sum for {}, got {:?}",
            metric.name(),
            metric.data()
        );
    };
    assert!(
        sum.is_monotonic(),
        "metric {} should be monotonic",
        metric.name()
    );
    let points: Vec<_> = sum.data_points().collect();
    assert_eq!(points.len(), 1, "metric {}", metric.name());
    assert_eq!(
        points[0].value(),
        expected_value,
        "metric {}",
        metric.name()
    );
    let actual: Vec<KeyValue> = points[0].attributes().cloned().collect();
    assert_eq!(
        kv_map(&actual),
        kv_map(expected_attrs),
        "metric {}",
        metric.name()
    );
}

fn assert_i64_up_down_counter(metric: &Metric, expected_value: i64, expected_attrs: &[KeyValue]) {
    let AggregatedMetrics::I64(MetricData::Sum(sum)) = metric.data() else {
        panic!(
            "expected i64 sum for {}, got {:?}",
            metric.name(),
            metric.data()
        );
    };
    assert!(
        !sum.is_monotonic(),
        "metric {} should be non-monotonic",
        metric.name()
    );
    let points: Vec<_> = sum.data_points().collect();
    assert_eq!(points.len(), 1, "metric {}", metric.name());
    assert_eq!(
        points[0].value(),
        expected_value,
        "metric {}",
        metric.name()
    );
    let actual: Vec<KeyValue> = points[0].attributes().cloned().collect();
    assert_eq!(
        kv_map(&actual),
        kv_map(expected_attrs),
        "metric {}",
        metric.name()
    );
}

#[test]
fn create_attributes_preserves_required_and_optional_fields() {
    let (layer, _reader, _provider) = new_test_layer();

    let base = layer.interceptor.create_attributes(base_labels());
    assert_eq!(
        base,
        vec![
            KeyValue::new(observe::LABEL_SCHEME, "s3"),
            KeyValue::new(observe::LABEL_NAMESPACE, "bucket"),
            KeyValue::new(observe::LABEL_ROOT, "/prefix/"),
            KeyValue::new(observe::LABEL_OPERATION, "read"),
        ]
    );

    let mut full = base_labels();
    full.error = Some(ErrorKind::NotFound);
    full.status_code = Some(http::StatusCode::NOT_FOUND);
    full.service_operation = Some("GetObject");

    assert_eq!(
        layer.interceptor.create_attributes(full),
        vec![
            KeyValue::new(observe::LABEL_SCHEME, "s3"),
            KeyValue::new(observe::LABEL_NAMESPACE, "bucket"),
            KeyValue::new(observe::LABEL_ROOT, "/prefix/"),
            KeyValue::new(observe::LABEL_OPERATION, "read"),
            KeyValue::new(observe::LABEL_ERROR, "NotFound"),
            KeyValue::new(observe::LABEL_STATUS_CODE, 404_i64),
            KeyValue::new(observe::LABEL_SERVICE_OPERATION, "GetObject"),
        ]
    );
}

#[test]
fn interceptor_records_operation_and_http_metrics() {
    let (layer, exporter, provider) = new_test_layer();

    let op_attrs = vec![
        KeyValue::new(observe::LABEL_SCHEME, "s3"),
        KeyValue::new(observe::LABEL_NAMESPACE, "bucket"),
        KeyValue::new(observe::LABEL_ROOT, "/prefix/"),
        KeyValue::new(observe::LABEL_OPERATION, "read"),
    ];
    let mut op_err_attrs = op_attrs.clone();
    op_err_attrs.push(KeyValue::new(observe::LABEL_ERROR, "NotFound"));

    let mut http_attrs = op_attrs.clone();
    http_attrs.push(KeyValue::new(observe::LABEL_SERVICE_OPERATION, "GetObject"));
    http_attrs.push(KeyValue::new(observe::LABEL_HTTP_METHOD, "GET"));

    let mut http_status_err_attrs = http_attrs.clone();
    http_status_err_attrs.push(KeyValue::new(observe::LABEL_STATUS_CODE, 404_i64));

    let op_values = [
        observe::MetricValue::OperationBytes(128),
        observe::MetricValue::OperationBytesRate(256.0),
        observe::MetricValue::OperationEntries(4),
        observe::MetricValue::OperationEntriesRate(8.0),
        observe::MetricValue::OperationDurationSeconds(Duration::from_millis(500)),
        observe::MetricValue::OperationExecuting(1),
        observe::MetricValue::OperationTtfbSeconds(Duration::from_millis(250)),
    ];
    for value in op_values {
        layer.interceptor.observe(base_labels(), value);
    }

    let mut op_err = base_labels();
    op_err.error = Some(ErrorKind::NotFound);
    layer
        .interceptor
        .observe(op_err, observe::MetricValue::OperationErrorsTotal);

    let http_values = [
        observe::MetricValue::HttpExecuting(-1),
        observe::MetricValue::HttpRequestBytes(64),
        observe::MetricValue::HttpRequestBytesRate(128.0),
        observe::MetricValue::HttpRequestDurationSeconds(Duration::from_millis(100)),
        observe::MetricValue::HttpResponseBytes(512),
        observe::MetricValue::HttpResponseBytesRate(1024.0),
        observe::MetricValue::HttpResponseDurationSeconds(Duration::from_millis(400)),
        observe::MetricValue::HttpConnectionErrorsTotal,
    ];
    for value in http_values {
        let mut labels = base_labels();
        labels.service_operation = Some("GetObject");
        labels.http_method = Some("GET");
        layer.interceptor.observe(labels, value);
    }

    let mut http_status_err = base_labels();
    http_status_err.service_operation = Some("GetObject");
    http_status_err.http_method = Some("GET");
    http_status_err.status_code = Some(http::StatusCode::NOT_FOUND);
    layer
        .interceptor
        .observe(http_status_err, observe::MetricValue::HttpStatusErrorsTotal);

    let metrics = collect_resource_metrics(&exporter, &provider);

    assert_u64_histogram(
        find_metric(&metrics, "opendal.operation.bytes"),
        128,
        &op_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.operation.bytes_rate"),
        256.0,
        &op_attrs,
    );
    assert_u64_histogram(
        find_metric(&metrics, "opendal.operation.entries"),
        4,
        &op_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.operation.entries_rate"),
        8.0,
        &op_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.operation.duration"),
        0.5,
        &op_attrs,
    );
    assert_u64_counter(
        find_metric(&metrics, "opendal.operation.errors"),
        1,
        &op_err_attrs,
    );
    assert_i64_up_down_counter(
        find_metric(&metrics, "opendal.operation.executing"),
        1,
        &op_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.operation.ttfb"),
        0.25,
        &op_attrs,
    );

    assert_i64_up_down_counter(
        find_metric(&metrics, "opendal.http.executing"),
        -1,
        &http_attrs,
    );
    assert_u64_histogram(
        find_metric(&metrics, "opendal.http.request.bytes"),
        64,
        &http_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.http.request.bytes_rate"),
        128.0,
        &http_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.http.request.duration"),
        0.1,
        &http_attrs,
    );
    assert_u64_histogram(
        find_metric(&metrics, "opendal.http.response.bytes"),
        512,
        &http_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.http.response.bytes_rate"),
        1024.0,
        &http_attrs,
    );
    assert_f64_histogram(
        find_metric(&metrics, "opendal.http.response.duration"),
        0.4,
        &http_attrs,
    );
    assert_u64_counter(
        find_metric(&metrics, "opendal.http.connection_errors"),
        1,
        &http_attrs,
    );
    assert_u64_counter(
        find_metric(&metrics, "opendal.http.status_errors"),
        1,
        &http_status_err_attrs,
    );
}
