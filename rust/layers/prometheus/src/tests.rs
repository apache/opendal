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
use prometheus::Registry;
use prometheus::proto::MetricFamily;

use super::{OperationLabels, PrometheusLayer};

fn base_labels() -> observe::MetricLabels {
    let mut labels = observe::MetricLabels::default();
    labels.scheme = "s3";
    labels.namespace = "bucket".into();
    labels.root = "/prefix/".into();
    labels.operation = "read";
    labels
}

fn find_family<'a>(families: &'a [MetricFamily], name: &str) -> &'a MetricFamily {
    families
        .iter()
        .find(|f| f.name() == name)
        .unwrap_or_else(|| panic!("missing metric family {name}"))
}

fn metric_labels(metric: &prometheus::proto::Metric) -> Vec<(&str, &str)> {
    metric
        .get_label()
        .iter()
        .map(|lp| (lp.name(), lp.value()))
        .collect()
}

#[test]
fn operation_labels_preserve_required_and_optional_fields() {
    assert_eq!(
        OperationLabels(base_labels()).op_values(),
        vec!["s3", "bucket", "/prefix/", "read"]
    );

    let mut op_err = base_labels();
    op_err.error = Some(ErrorKind::NotFound);
    assert_eq!(
        OperationLabels(op_err).op_values(),
        vec!["s3", "bucket", "/prefix/", "read", "NotFound"]
    );

    assert_eq!(
        OperationLabels(base_labels()).http_values(),
        vec!["s3", "bucket", "/prefix/", "read", "unknown", "unknown"]
    );

    let mut http = base_labels();
    http.service_operation = Some("GetObject");
    http.http_method = Some("GET");
    assert_eq!(
        OperationLabels(http).http_values(),
        vec!["s3", "bucket", "/prefix/", "read", "GetObject", "GET"]
    );
}

#[test]
fn interceptor_records_operation_and_http_metrics() {
    let registry = Registry::new();
    let layer = PrometheusLayer::builder()
        .register(&registry)
        .expect("register prometheus metrics");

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

    let mut op_error = base_labels();
    op_error.error = Some(ErrorKind::NotFound);
    layer
        .interceptor
        .observe(op_error, observe::MetricValue::OperationErrorsTotal);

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

    let mut status_error = base_labels();
    status_error.service_operation = Some("HeadObject");
    status_error.http_method = Some("HEAD");
    status_error.status_code = Some(404u16.try_into().unwrap());
    layer
        .interceptor
        .observe(status_error, observe::MetricValue::HttpStatusErrorsTotal);

    let families = registry.gather();
    let op_expected_labels = vec![
        (observe::LABEL_NAMESPACE, "bucket"),
        (observe::LABEL_OPERATION, "read"),
        (observe::LABEL_ROOT, "/prefix/"),
        (observe::LABEL_SCHEME, "s3"),
    ];
    let http_expected_labels = vec![
        (observe::LABEL_HTTP_METHOD, "GET"),
        (observe::LABEL_NAMESPACE, "bucket"),
        (observe::LABEL_OPERATION, "read"),
        (observe::LABEL_ROOT, "/prefix/"),
        (observe::LABEL_SCHEME, "s3"),
        (observe::LABEL_SERVICE_OPERATION, "GetObject"),
    ];

    for (name, expected) in [
        ("opendal_operation_bytes", 128.0),
        ("opendal_operation_bytes_rate", 256.0),
        ("opendal_operation_entries", 4.0),
        ("opendal_operation_entries_rate", 8.0),
        ("opendal_operation_duration_seconds", 0.5),
        ("opendal_operation_ttfb_seconds", 0.25),
    ] {
        let metric = &find_family(&families, name).get_metric()[0];
        assert_eq!(metric_labels(metric), op_expected_labels, "{name}");
        assert_eq!(metric.get_histogram().get_sample_count(), 1, "{name}");
        assert_eq!(metric.get_histogram().get_sample_sum(), expected, "{name}");
    }

    let op_exec = &find_family(&families, "opendal_operation_executing").get_metric()[0];
    assert_eq!(metric_labels(op_exec), op_expected_labels);
    assert_eq!(op_exec.get_gauge().value(), 1.0);

    let op_err = &find_family(&families, "opendal_operation_errors_total").get_metric()[0];
    assert_eq!(
        metric_labels(op_err),
        vec![
            (observe::LABEL_ERROR, "NotFound"),
            (observe::LABEL_NAMESPACE, "bucket"),
            (observe::LABEL_OPERATION, "read"),
            (observe::LABEL_ROOT, "/prefix/"),
            (observe::LABEL_SCHEME, "s3"),
        ]
    );
    assert_eq!(op_err.get_counter().value(), 1.0);

    for (name, expected) in [
        ("opendal_http_request_bytes", 64.0),
        ("opendal_http_request_bytes_rate", 128.0),
        ("opendal_http_request_duration_seconds", 0.1),
        ("opendal_http_response_bytes", 512.0),
        ("opendal_http_response_bytes_rate", 1024.0),
        ("opendal_http_response_duration_seconds", 0.4),
    ] {
        let metric = &find_family(&families, name).get_metric()[0];
        assert_eq!(metric_labels(metric), http_expected_labels, "{name}");
        assert_eq!(metric.get_histogram().get_sample_count(), 1, "{name}");
        assert_eq!(metric.get_histogram().get_sample_sum(), expected, "{name}");
    }

    let http_exec = &find_family(&families, "opendal_http_executing").get_metric()[0];
    assert_eq!(metric_labels(http_exec), http_expected_labels);
    assert_eq!(http_exec.get_gauge().value(), -1.0);

    let http_conn_err =
        &find_family(&families, "opendal_http_connection_errors_total").get_metric()[0];
    assert_eq!(metric_labels(http_conn_err), http_expected_labels);
    assert_eq!(http_conn_err.get_counter().value(), 1.0);

    let status = &find_family(&families, "opendal_http_status_errors_total").get_metric()[0];
    assert_eq!(
        metric_labels(status),
        vec![
            (observe::LABEL_HTTP_METHOD, "HEAD"),
            (observe::LABEL_NAMESPACE, "bucket"),
            (observe::LABEL_OPERATION, "read"),
            (observe::LABEL_ROOT, "/prefix/"),
            (observe::LABEL_SCHEME, "s3"),
            (observe::LABEL_SERVICE_OPERATION, "HeadObject"),
            (observe::LABEL_STATUS_CODE, "404"),
        ]
    );
    assert_eq!(status.get_counter().value(), 1.0);
}
