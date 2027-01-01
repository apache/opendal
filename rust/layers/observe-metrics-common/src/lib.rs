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

#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]

//! # OpenDAL Metrics Reference
//!
//! This document describes all metrics exposed by OpenDAL.
//!
//! `OtelMetricsLayer` uses the names in the OpenTelemetry Name column. It records the Gauge
//! metrics as up-down counters. The other metrics layers use the names in the Metric Name
//! column, with these encoder exceptions:
//!
//! * With a Prometheus text profile, such as `TextProfile::PrometheusV0_0_4`, `fastmetrics`
//!   writes counter names without `_total`.
//! * The protobuf output of `fastmetrics` and the OpenMetrics protobuf output of
//!   `prometheus-client` write names without the unit suffix and without `_total`.
//!
//! ## Operation Metrics
//!
//! These metrics track operations at the storage abstraction level.
//!
//! | Metric Name                        | OpenTelemetry Name             | Type      | Description                                                                              | Labels                                    |
//! |------------------------------------|--------------------------------|-----------|------------------------------------------------------------------------------------------|-------------------------------------------|
//! | opendal_operation_bytes            | opendal.operation.bytes        | Histogram | Current operation size in bytes, represents the size of data being processed             | scheme, namespace, root, operation        |
//! | opendal_operation_bytes_rate       | opendal.operation.bytes_rate   | Histogram | Histogram of data processing rates in bytes per second within individual operations      | scheme, namespace, root, operation        |
//! | opendal_operation_entries          | opendal.operation.entries      | Histogram | Current operation size in entries, represents the entries being processed                | scheme, namespace, root, operation        |
//! | opendal_operation_entries_rate     | opendal.operation.entries_rate | Histogram | Histogram of entries processing rates in entries per second within individual operations | scheme, namespace, root, operation        |
//! | opendal_operation_duration_seconds | opendal.operation.duration     | Histogram | Duration of operations in seconds, measured from start to completion                     | scheme, namespace, root, operation        |
//! | opendal_operation_errors_total     | opendal.operation.errors       | Counter   | Total number of failed operations                                                        | scheme, namespace, root, operation, error |
//! | opendal_operation_executing        | opendal.operation.executing    | Gauge     | Number of operations currently being executed                                            | scheme, namespace, root, operation        |
//! | opendal_operation_ttfb_seconds     | opendal.operation.ttfb         | Histogram | Time to first byte in seconds for operations                                             | scheme, namespace, root, operation        |
//!
//! An operation that returns a reader, writer, lister or other handle counts as an `Unexpected`
//! error when the handle is dropped before the operation finishes. A read finishes when it
//! reaches the end of the stream or returns all bytes of its range. If the service returns no
//! read metadata, the layer does not know the object length. A read whose range is open-ended
//! or covers bytes outside the object then finishes only at the end of the stream.
//!
//! ## HTTP Metrics
//!
//! These metrics track the underlying HTTP requests made by OpenDAL services that use HTTP.
//!
//! | Metric Name                            | OpenTelemetry Name               | Type      | Description                                                                                | Labels                                                                          |
//! |----------------------------------------|----------------------------------|-----------|--------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------|
//! | opendal_http_connection_errors_total   | opendal.http.connection_errors   | Counter   | Total number of HTTP requests with no response or a body dropped before it ended           | scheme, namespace, root, operation, service_operation, http_method              |
//! | opendal_http_status_errors_total       | opendal.http.status_errors       | Counter   | Total number of HTTP requests that received error status codes (non-2xx responses)         | scheme, namespace, root, operation, service_operation, http_method, status_code |
//! | opendal_http_executing                 | opendal.http.executing           | Gauge     | Number of HTTP requests currently in flight from this client                               | scheme, namespace, root, operation, service_operation, http_method              |
//! | opendal_http_request_bytes             | opendal.http.request.bytes       | Histogram | Histogram of HTTP request body sizes in bytes                                              | scheme, namespace, root, operation, service_operation, http_method              |
//! | opendal_http_request_bytes_rate        | opendal.http.request.bytes_rate  | Histogram | Histogram of HTTP request bytes per second rates                                           | scheme, namespace, root, operation, service_operation, http_method              |
//! | opendal_http_request_duration_seconds  | opendal.http.request.duration    | Histogram | Histogram of time spent sending HTTP requests, from first byte sent to first byte received | scheme, namespace, root, operation, service_operation, http_method              |
//! | opendal_http_response_bytes            | opendal.http.response.bytes      | Histogram | Histogram of HTTP response body sizes in bytes                                             | scheme, namespace, root, operation, service_operation, http_method              |
//! | opendal_http_response_bytes_rate       | opendal.http.response.bytes_rate | Histogram | Histogram of HTTP response bytes per second rates                                          | scheme, namespace, root, operation, service_operation, http_method              |
//! | opendal_http_response_duration_seconds | opendal.http.response.duration   | Histogram | Histogram of time spent receiving HTTP responses, from first byte to last byte received    | scheme, namespace, root, operation, service_operation, http_method              |
//!
//! `opendal_http_connection_errors_total` counts a response body that is dropped before it ends.
//! A body ends when it reaches the end of the stream, or when it returns all bytes that its
//! `Content-Length` declares and the response has no `Content-Encoding`. A body read error counts
//! only if the body is then dropped before it ends. A size mismatch that `HttpBody` reports after
//! the end of the stream does not count. A 4xx or 5xx response whose body is never read does not
//! count.
//!
//! ## Label Descriptions
//!
//! | Label             | Description                                                | Example Values                  |
//! |-------------------|------------------------------------------------------------|---------------------------------|
//! | scheme            | The storage service scheme                                 | s3, gcs, azblob, fs, memory     |
//! | namespace         | The storage service namespace (bucket, container, etc.)    | my-bucket, my-container         |
//! | root              | The root path within the namespace                         | /data/, /backup/                |
//! | operation         | The operation being performed                              | read, write, stat, list, delete |
//! | error             | The [`ErrorKind`] of the failed operation                  | NotFound, PermissionDenied      |
//! | status_code       | The HTTP status code for HTTP error metrics                | 404, 403, 500                   |
//! | service_operation | The service-specific request name, if the service sets one | GetObject, UploadPart           |
//! | http_method       | The HTTP request method; other methods are `_OTHER`        | GET, PUT, PROPFIND, _OTHER      |
//!
//! `http_method` reports these methods by name: `CONNECT`, `DELETE`, `GET`, `HEAD`,
//! `OPTIONS`, `PATCH`, `POST`, `PUT`, `TRACE`, and the WebDAV methods `COPY`, `MKCOL`,
//! `MOVE`, `PROPFIND` and `PROPPATCH`. Each other method reports as `_OTHER`.
//!
//! An HTTP request without an `Operation` extension, such as a credential request, reports
//! `operation` as `unknown`. If the service sets no `service_operation`, `PrometheusLayer`
//! reports `unknown`. The other layers omit the label. If you call `disable_label_root(true)`
//! on `PrometheusClientLayerBuilder` or `FastmetricsLayerBuilder`, the layer omits `root`.
//!
//! ## Metric Types
//!
//! * **Histogram**: Distribution of values with configurable buckets, includes count, sum and quantiles
//! * **Counter**: Cumulative metric that only increases over time (resets on restart)
//! * **Gauge**: Point-in-time metric that can increase and decrease

use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;
use std::task::ready;

use http::StatusCode;
use opendal_core::raw::*;
use opendal_core::*;

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::time::Instant;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
use web_time::Instant;

const KIB: f64 = 1024.0;
const MIB: f64 = 1024.0 * KIB;
const GIB: f64 = 1024.0 * MIB;

/// Buckets for data size metrics like OperationBytes
/// Covers typical file and object sizes from small files to large objects
pub const DEFAULT_BYTES_BUCKETS: &[f64] = &[
    4.0 * KIB,   // Small files
    64.0 * KIB,  // File system block size
    256.0 * KIB, //
    1.0 * MIB,   // Common size threshold for many systems
    4.0 * MIB,   // Best size for most http based systems
    16.0 * MIB,  //
    64.0 * MIB,  // Widely used threshold for multipart uploads
    256.0 * MIB, //
    1.0 * GIB,   // Considered large for many systems
    5.0 * GIB,   // Maximum size in single upload for many cloud storage services
];

/// Buckets for data transfer rate metrics like OperationBytesRate
///
/// Covers various network speeds from slow connections to high-speed transfers
///
/// Note: this is for single operation rate, not for total bandwidth.
pub const DEFAULT_BYTES_RATE_BUCKETS: &[f64] = &[
    // Low-speed network range (mobile/weak connections)
    8.0 * KIB,   // ~64Kbps - 2G networks
    32.0 * KIB,  // ~256Kbps - 3G networks
    128.0 * KIB, // ~1Mbps - Basic broadband
    // Standard broadband range
    1.0 * MIB,  // ~8Mbps - Entry-level broadband
    8.0 * MIB,  // ~64Mbps - Fast broadband
    32.0 * MIB, // ~256Mbps - Gigabit broadband
    // High-performance network range
    128.0 * MIB, // ~1Gbps - Standard datacenter
    512.0 * MIB, // ~4Gbps - Fast datacenter
    2.0 * GIB,   // ~16Gbps - High-end interconnects
    // Ultra-high-speed range
    8.0 * GIB,  // ~64Gbps - InfiniBand/RDMA
    32.0 * GIB, // ~256Gbps - Top-tier datacenters
];

/// Buckets for batch operation entry counts (OperationEntriesCount)
/// Covers scenarios from single entry operations to large batch operations
pub const DEFAULT_ENTRIES_BUCKETS: &[f64] = &[
    1.0,     // Single item operations
    5.0,     // Very small batches
    10.0,    // Small batches
    50.0,    // Medium batches
    100.0,   // Standard batch size
    500.0,   // Large batches
    1000.0,  // Very large batches, API limits for some services
    5000.0,  // Huge batches, multi-page operations
    10000.0, // Extremely large operations, multi-request batches
];

/// Buckets for batch operation processing rates (OperationEntriesRate)
/// Measures how many entries can be processed per second
pub const DEFAULT_ENTRIES_RATE_BUCKETS: &[f64] = &[
    1.0,     // Slowest processing, heavy operations per entry
    10.0,    // Slow processing, complex operations
    50.0,    // Moderate processing speed
    100.0,   // Good processing speed, efficient operations
    500.0,   // Fast processing, optimized operations
    1000.0,  // Very fast processing, simple operations
    5000.0,  // Extremely fast processing, bulk operations
    10000.0, // Maximum speed, listing operations, local systems
];

/// Buckets for operation duration metrics like OperationDurationSeconds
/// Covers timeframes from fast metadata operations to long-running transfers
pub const DEFAULT_DURATION_SECONDS_BUCKETS: &[f64] = &[
    0.001, // 1ms - Fastest operations, cached responses
    0.01,  // 10ms - Fast metadata operations, local operations
    0.05,  // 50ms - Quick operations, nearby cloud resources
    0.1,   // 100ms - Standard API response times, typical cloud latency
    0.25,  // 250ms - Medium operations, small data transfers
    0.5,   // 500ms - Medium-long operations, larger metadata operations
    1.0,   // 1s - Long operations, small file transfers
    2.5,   // 2.5s - Extended operations, medium file transfers
    5.0,   // 5s - Long-running operations, large transfers
    10.0,  // 10s - Very long operations, very large transfers
    30.0,  // 30s - Extended operations, complex batch processes
    60.0,  // 1min - Near timeout operations, extremely large transfers
];

/// Buckets for time to first byte metrics like OperationTtfbSeconds
/// Focuses on initial response times, which are typically shorter than full operations
pub const DEFAULT_TTFB_BUCKETS: &[f64] = &[
    0.001, // 1ms - Cached or local resources
    0.01,  // 10ms - Very fast responses, same region
    0.025, // 25ms - Fast responses, optimized configurations
    0.05,  // 50ms - Good response times, standard configurations
    0.1,   // 100ms - Average response times for cloud storage
    0.2,   // 200ms - Slower responses, cross-region or throttled
    0.4,   // 400ms - Poor response times, network congestion
    0.8,   // 800ms - Very slow responses, potential issues
    1.6,   // 1.6s - Problematic responses, retry territory
    3.2,   // 3.2s - Critical latency issues, close to timeouts
];

/// The metric label for the scheme like s3, fs, cos.
pub static LABEL_SCHEME: &str = "scheme";
/// The metric label for the namespace like bucket name in s3.
pub static LABEL_NAMESPACE: &str = "namespace";
/// The metric label for the root path.
pub static LABEL_ROOT: &str = "root";
/// The metric label for the operation like read, write, list.
pub static LABEL_OPERATION: &str = "operation";
/// The metric label for the error.
pub static LABEL_ERROR: &str = "error";
/// The metric label for the http code.
pub static LABEL_STATUS_CODE: &str = "status_code";
/// The metric label for the service-specific operation (e.g., "GetObject", "UploadPart").
pub static LABEL_SERVICE_OPERATION: &str = "service_operation";
/// The metric label for the HTTP request method (e.g., "GET", "PROPFIND").
pub static LABEL_HTTP_METHOD: &str = "http_method";

const HTTP_METHOD_LABELS: &[&str] = &[
    "CONNECT",
    "DELETE",
    "GET",
    "HEAD",
    "OPTIONS",
    "PATCH",
    "POST",
    "PUT",
    "TRACE",
    // WebDAV methods that the webdav service sends.
    "COPY",
    "MKCOL",
    "MOVE",
    "PROPFIND",
    "PROPPATCH",
];

fn http_method_label(method: &http::Method) -> &'static str {
    let method = method.as_str();
    HTTP_METHOD_LABELS
        .iter()
        .find(|known| **known == method)
        .copied()
        .unwrap_or("_OTHER")
}

/// MetricLabels are the labels for the metrics.
///
/// `scheme`, `namespace`, and `root` always come from the final service stack's
/// [`ServiceInfo`]. HTTP requests provide request-level labels: [`Operation`] and
/// [`ServiceOperation`] through extensions, and `http_method` from the request method.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct MetricLabels {
    /// The storage scheme identifier (e.g., "s3", "gcs", "azblob", "fs").
    /// Used to differentiate between different storage backends.
    pub scheme: &'static str,
    /// The storage namespace (e.g., bucket name, container name).
    /// Identifies the specific storage container being accessed.
    pub namespace: Arc<str>,
    /// The root path within the namespace that was configured.
    /// Used to track operations within a specific path prefix.
    pub root: Arc<str>,
    /// The operation being performed (e.g., "read", "write", "list").
    /// Identifies which API operation generated this metric.
    pub operation: &'static str,
    /// The specific error kind that occurred during an operation.
    /// Only populated for `OperationErrorsTotal` metric.
    /// Used to track frequency of specific error types.
    pub error: Option<ErrorKind>,
    /// The HTTP status code received in an error response.
    /// Only populated for `HttpStatusErrorsTotal` metric.
    /// Used to track frequency of specific HTTP error status codes.
    pub status_code: Option<StatusCode>,
    /// The service-specific operation name as an optional supplement for operation name.
    pub service_operation: Option<&'static str>,
    /// The method of the HTTP request, such as `GET` or `PROPFIND`, or `_OTHER`.
    /// Only populated for HTTP metrics. The crate docs list the reported methods.
    pub http_method: Option<&'static str>,
}

impl MetricLabels {
    /// Create a new set of MetricLabels.
    fn new(info: ServiceInfo, op: &'static str) -> Self {
        MetricLabels {
            scheme: info.scheme(),
            namespace: info.name(),
            root: info.root(),
            operation: op,
            ..MetricLabels::default()
        }
    }

    /// Add error to the metric labels.
    fn with_error(mut self, err: ErrorKind) -> Self {
        self.error = Some(err);
        self
    }

    /// Add status code to the metric labels.
    fn with_status_code(mut self, code: StatusCode) -> Self {
        self.status_code = Some(code);
        self
    }
}

/// MetricValue is the value the opendal sends to the metrics impls.
///
/// Metrics impls can be `prometheus_client`, `metrics` etc.
///
/// Every metrics impls SHOULD implement observe over the MetricValue to make
/// sure they provide the consistent metrics for users.
#[non_exhaustive]
#[derive(Clone, Copy, Debug)]
pub enum MetricValue {
    /// Record the size of data processed in bytes.
    /// Metrics impl: Update a Histogram with the given byte count.
    OperationBytes(u64),
    /// Record the rate of data processing in bytes/second.
    /// Metrics impl: Update a Histogram with the calculated rate value.
    OperationBytesRate(f64),
    /// Record the number of entries (files, objects, keys) processed.
    /// Metrics impl: Update a Histogram with the entry count.
    OperationEntries(u64),
    /// Record the rate of entries processing in entries/second.
    /// Metrics impl: Update a Histogram with the calculated rate value.
    OperationEntriesRate(f64),
    /// Record the total duration of an operation.
    /// Metrics impl: Update a Histogram with the duration converted to seconds (as f64).
    OperationDurationSeconds(Duration),
    /// Increment the counter for operation errors.
    /// Metrics impl: Increment a Counter by 1.
    OperationErrorsTotal,
    /// Update the current number of executing operations.
    /// Metrics impl: Add the value (positive or negative) to a Gauge.
    OperationExecuting(isize),
    /// Record the time to first byte duration.
    /// Metrics impl: Update a Histogram with the duration converted to seconds (as f64).
    OperationTtfbSeconds(Duration),
    /// Update the current number of executing HTTP requests.
    /// Metrics impl: Add the value (positive or negative) to a Gauge.
    HttpExecuting(isize),
    /// Record the size of HTTP request body in bytes.
    /// Metrics impl: Update a Histogram with the given byte count.
    HttpRequestBytes(u64),
    /// Record the rate of HTTP request data in bytes/second.
    /// Metrics impl: Update a Histogram with the calculated rate value.
    HttpRequestBytesRate(f64),
    /// Record the duration of sending an HTTP request (until first byte received).
    /// Metrics impl: Update a Histogram with the duration converted to seconds (as f64).
    HttpRequestDurationSeconds(Duration),
    /// Record the size of HTTP response body in bytes.
    /// Metrics impl: Update a Histogram with the given byte count.
    HttpResponseBytes(u64),
    /// Record the rate of HTTP response data in bytes/second.
    /// Metrics impl: Update a Histogram with the calculated rate value.
    HttpResponseBytesRate(f64),
    /// Record the duration of receiving an HTTP response (from first byte to last).
    /// Metrics impl: Update a Histogram with the duration converted to seconds (as f64).
    HttpResponseDurationSeconds(Duration),
    /// Increment the counter for HTTP connection errors.
    /// Metrics impl: Increment a Counter by 1.
    HttpConnectionErrorsTotal,
    /// Increment the counter for HTTP status errors (non-2xx responses).
    /// Metrics impl: Increment a Counter by 1.
    HttpStatusErrorsTotal,
}

impl MetricValue {
    /// Returns the full metric name for this metric value.
    pub fn name(&self) -> &'static str {
        match self {
            MetricValue::OperationBytes(_) => "opendal_operation_bytes",
            MetricValue::OperationBytesRate(_) => "opendal_operation_bytes_rate",
            MetricValue::OperationEntries(_) => "opendal_operation_entries",
            MetricValue::OperationEntriesRate(_) => "opendal_operation_entries_rate",
            MetricValue::OperationDurationSeconds(_) => "opendal_operation_duration_seconds",
            MetricValue::OperationErrorsTotal => "opendal_operation_errors_total",
            MetricValue::OperationExecuting(_) => "opendal_operation_executing",
            MetricValue::OperationTtfbSeconds(_) => "opendal_operation_ttfb_seconds",

            MetricValue::HttpConnectionErrorsTotal => "opendal_http_connection_errors_total",
            MetricValue::HttpStatusErrorsTotal => "opendal_http_status_errors_total",
            MetricValue::HttpExecuting(_) => "opendal_http_executing",
            MetricValue::HttpRequestBytes(_) => "opendal_http_request_bytes",
            MetricValue::HttpRequestBytesRate(_) => "opendal_http_request_bytes_rate",
            MetricValue::HttpRequestDurationSeconds(_) => "opendal_http_request_duration_seconds",
            MetricValue::HttpResponseBytes(_) => "opendal_http_response_bytes",
            MetricValue::HttpResponseBytesRate(_) => "opendal_http_response_bytes_rate",
            MetricValue::HttpResponseDurationSeconds(_) => "opendal_http_response_duration_seconds",
        }
    }

    /// Returns the metric name along with unit for this metric value.
    ///
    /// # Notes
    ///
    /// This API is designed for the metrics impls that unit aware. They will handle the names by themselves like append `_total` for counters.
    pub fn name_with_unit(&self) -> (&'static str, Option<&'static str>) {
        match self {
            MetricValue::OperationBytes(_) => ("opendal_operation", Some("bytes")),
            MetricValue::OperationBytesRate(_) => ("opendal_operation_bytes_rate", None),
            MetricValue::OperationEntries(_) => ("opendal_operation_entries", None),
            MetricValue::OperationEntriesRate(_) => ("opendal_operation_entries_rate", None),
            MetricValue::OperationDurationSeconds(_) => {
                ("opendal_operation_duration", Some("seconds"))
            }
            MetricValue::OperationErrorsTotal => ("opendal_operation_errors", None),
            MetricValue::OperationExecuting(_) => ("opendal_operation_executing", None),
            MetricValue::OperationTtfbSeconds(_) => ("opendal_operation_ttfb", Some("seconds")),

            MetricValue::HttpConnectionErrorsTotal => ("opendal_http_connection_errors", None),
            MetricValue::HttpStatusErrorsTotal => ("opendal_http_status_errors", None),
            MetricValue::HttpExecuting(_) => ("opendal_http_executing", None),
            MetricValue::HttpRequestBytes(_) => ("opendal_http_request", Some("bytes")),
            MetricValue::HttpRequestBytesRate(_) => ("opendal_http_request_bytes_rate", None),
            MetricValue::HttpRequestDurationSeconds(_) => {
                ("opendal_http_request_duration", Some("seconds"))
            }
            MetricValue::HttpResponseBytes(_) => ("opendal_http_response", Some("bytes")),
            MetricValue::HttpResponseBytesRate(_) => ("opendal_http_response_bytes_rate", None),
            MetricValue::HttpResponseDurationSeconds(_) => {
                ("opendal_http_response_duration", Some("seconds"))
            }
        }
    }

    /// Returns the help text for this metric value.
    pub fn help(&self) -> &'static str {
        match self {
            MetricValue::OperationBytes(_) => {
                "Current operation size in bytes, represents the size of data being processed in the current operation"
            }
            MetricValue::OperationBytesRate(_) => {
                "Histogram of data processing rates in bytes per second within individual operations"
            }
            MetricValue::OperationEntries(_) => {
                "Current operation size in entries, represents the entries being processed in the current operation"
            }
            MetricValue::OperationEntriesRate(_) => {
                "Histogram of entries processing rates in entries per second within individual operations"
            }
            MetricValue::OperationDurationSeconds(_) => {
                "Duration of operations in seconds, measured from start to completion"
            }
            MetricValue::OperationErrorsTotal => "Total number of failed operations",
            MetricValue::OperationExecuting(_) => "Number of operations currently being executed",
            MetricValue::OperationTtfbSeconds(_) => "Time to first byte in seconds for operations",

            MetricValue::HttpConnectionErrorsTotal => {
                "Total number of HTTP requests with no response (DNS failures, connection refused, timeouts, TLS errors) or a body dropped before it ended"
            }
            MetricValue::HttpStatusErrorsTotal => {
                "Total number of HTTP requests that received error status codes (non-2xx responses)"
            }
            MetricValue::HttpExecuting(_) => {
                "Number of HTTP requests currently in flight from this client"
            }
            MetricValue::HttpRequestBytes(_) => "Histogram of HTTP request body sizes in bytes",
            MetricValue::HttpRequestBytesRate(_) => {
                "Histogram of HTTP request bytes per second rates"
            }
            MetricValue::HttpRequestDurationSeconds(_) => {
                "Histogram of time durations in seconds spent sending HTTP requests, from first byte sent to receiving the first byte"
            }
            MetricValue::HttpResponseBytes(_) => "Histogram of HTTP response body sizes in bytes",
            MetricValue::HttpResponseBytesRate(_) => {
                "Histogram of HTTP response bytes per second rates"
            }
            MetricValue::HttpResponseDurationSeconds(_) => {
                "Histogram of time durations in seconds spent receiving HTTP responses, from first byte received to last byte received"
            }
        }
    }
}

/// The interceptor for metrics.
///
/// All metrics related libs should implement this trait to observe opendal's internal operations.
pub trait MetricsIntercept: Debug + Clone + Send + Sync + Unpin + 'static {
    /// Observe the metric value.
    fn observe(&self, labels: MetricLabels, value: MetricValue) {
        let _ = (labels, value);
    }
}

/// `MetricsLayer` reports operation and HTTP metrics to an interceptor.
///
/// The layer wraps both the storage service and the HTTP transport in the
/// operator's [`OperationContext`]. It reports the metric names and labels
/// documented in the crate-level metrics reference through
/// [`MetricsIntercept::observe`].
///
/// The interceptor must be cheap to clone because each wrapped operation and
/// HTTP request can retain a clone.
#[derive(Clone, Debug)]
pub struct MetricsLayer<I: MetricsIntercept> {
    interceptor: I,
}

impl<I: MetricsIntercept> MetricsLayer<I> {
    /// Create a metrics layer that reports values to `interceptor`.
    pub fn new(interceptor: I) -> Self {
        Self { interceptor }
    }
}

impl<I: MetricsIntercept> Layer for MetricsLayer<I> {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        let info = inner.info();
        Arc::new(MetricsService {
            inner,
            info,
            interceptor: self.interceptor.clone(),
        })
    }

    fn apply_context(&self, srv: Servicer, inner: OperationContext) -> OperationContext {
        // HTTP metrics share the same interceptor and service identity as operation metrics.
        let transport = HttpTransporter::new(MetricsHttpTransport {
            inner: inner.http_transport().clone(),
            info: srv.info(),
            interceptor: self.interceptor.clone(),
        });
        inner.with_http_transport(transport)
    }
}

struct MetricsHttpTransport<I: MetricsIntercept> {
    inner: HttpTransporter,
    info: ServiceInfo,
    interceptor: I,
}

enum ExecutingGuardKind {
    Http,
    Operation,
}

/// Guard to ensure metrics accounted even if the async future is cancelled.
struct ExecutingGuard<I: MetricsIntercept> {
    /// The interceptor to use for recording metrics. `None` if defused.
    interceptor: Option<I>,
    labels: MetricLabels,
    start: Instant,
    kind: ExecutingGuardKind,
    /// Whether the async operation finished.
    completed: bool,
}

impl<I: MetricsIntercept> ExecutingGuard<I> {
    fn new_http(interceptor: I, labels: MetricLabels, start: Instant) -> Self {
        Self {
            interceptor: Some(interceptor),
            labels,
            start,
            kind: ExecutingGuardKind::Http,
            completed: false,
        }
    }

    fn new_operation(interceptor: I, labels: MetricLabels, start: Instant) -> Self {
        Self {
            interceptor: Some(interceptor),
            labels,
            start,
            kind: ExecutingGuardKind::Operation,
            completed: false,
        }
    }

    fn complete(&mut self) {
        self.completed = true;
    }

    fn defuse(&mut self) {
        self.interceptor = None;
    }
}

impl<I: MetricsIntercept> Drop for ExecutingGuard<I> {
    fn drop(&mut self) {
        let Some(ref interceptor) = self.interceptor else {
            return;
        };

        if !self.completed {
            match self.kind {
                ExecutingGuardKind::Http => {
                    interceptor
                        .observe(self.labels.clone(), MetricValue::HttpConnectionErrorsTotal);
                    interceptor.observe(
                        self.labels.clone(),
                        MetricValue::HttpRequestDurationSeconds(self.start.elapsed()),
                    );
                }
                ExecutingGuardKind::Operation => {
                    interceptor.observe(
                        self.labels.clone().with_error(ErrorKind::Unexpected),
                        MetricValue::OperationErrorsTotal,
                    );
                    interceptor.observe(
                        self.labels.clone(),
                        MetricValue::OperationDurationSeconds(self.start.elapsed()),
                    );
                }
            }
        }

        match self.kind {
            ExecutingGuardKind::Http => {
                interceptor.observe(
                    std::mem::take(&mut self.labels),
                    MetricValue::HttpExecuting(-1),
                );
            }
            ExecutingGuardKind::Operation => {
                interceptor.observe(
                    std::mem::take(&mut self.labels),
                    MetricValue::OperationExecuting(-1),
                );
            }
        }
    }
}

/// Compute a per-second rate, returning `None` when the elapsed duration is zero.
fn compute_rate(count: u64, duration: Duration) -> Option<f64> {
    if duration.is_zero() {
        return None;
    }

    Some(count as f64 / duration.as_secs_f64())
}

impl<I: MetricsIntercept> HttpTransport for MetricsHttpTransport<I> {
    async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
        let size = req.body().len() as u64;
        self.observe(req, size, |req| self.inner.fetch(req)).await
    }
    async fn fetch_stream(&self, req: http::Request<HttpBody>) -> Result<http::Response<HttpBody>> {
        let size = req.body().size().unwrap_or_default();
        self.observe(req, size, |req| self.inner.fetch_stream(req))
            .await
    }
}
impl<I: MetricsIntercept> MetricsHttpTransport<I> {
    async fn observe<B, F: std::future::Future<Output = Result<http::Response<HttpBody>>>>(
        &self,
        req: http::Request<B>,
        req_size: u64,
        send: impl FnOnce(http::Request<B>) -> F,
    ) -> Result<http::Response<HttpBody>> {
        let mut labels = MetricLabels::new(
            self.info.clone(),
            req.extensions()
                .get::<Operation>()
                .copied()
                .map(Operation::into_static)
                .unwrap_or("unknown"),
        );
        labels.service_operation = req.extensions().get::<ServiceOperation>().map(|s| s.0);
        labels.http_method = Some(http_method_label(req.method()));

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::HttpExecuting(1));
        let mut guard = ExecutingGuard::new_http(self.interceptor.clone(), labels.clone(), start);

        let res = send(req).await;
        guard.complete();
        let req_duration = start.elapsed();

        match res {
            Err(err) => {
                self.interceptor
                    .observe(labels.clone(), MetricValue::HttpConnectionErrorsTotal);
                self.interceptor.observe(
                    labels,
                    MetricValue::HttpRequestDurationSeconds(req_duration),
                );
                Err(err)
            }
            Ok(resp) => {
                let is_status_error =
                    resp.status().is_client_error() || resp.status().is_server_error();
                if is_status_error {
                    self.interceptor.observe(
                        labels.clone().with_status_code(resp.status()),
                        MetricValue::HttpStatusErrorsTotal,
                    );
                }
                self.interceptor
                    .observe(labels.clone(), MetricValue::HttpRequestBytes(req_size));
                if let Some(rate) = compute_rate(req_size, req_duration) {
                    self.interceptor
                        .observe(labels.clone(), MetricValue::HttpRequestBytesRate(rate));
                }
                self.interceptor.observe(
                    labels.clone(),
                    MetricValue::HttpRequestDurationSeconds(req_duration),
                );

                // A transport can decode the body and keep the wire `Content-Length`.
                let expected_size = match parse_content_encoding(resp.headers()) {
                    Ok(None) => parse_content_length(resp.headers()).ok().flatten(),
                    _ => None,
                };
                let (parts, body) = resp.into_parts();
                let body = body.map_inner(|s| {
                    Box::new(MetricsStream {
                        inner: s,
                        interceptor: self.interceptor.clone(),
                        labels: labels.clone(),
                        size: 0,
                        expected_size,
                        start: Instant::now(),
                        succeeded: false,
                        failed: false,
                        is_status_error,
                        polled: false,
                    })
                });
                // Defuse only after the response body wrapper takes over the
                // `http_executing` decrement, so a panic above can't leak the
                // gauge or double-decrement it.
                guard.defuse();

                Ok(http::Response::from_parts(parts, body))
            }
        }
    }
}

struct MetricsStream<I: MetricsIntercept> {
    inner: Box<dyn HttpBodyStream>,
    interceptor: I,

    labels: MetricLabels,
    size: u64,
    expected_size: Option<u64>,
    start: Instant,
    succeeded: bool,
    failed: bool,
    /// Whether the response carried a 4xx/5xx status code.
    is_status_error: bool,
    /// Whether the body stream was polled at least once.
    ///
    /// Services routinely drop error responses without reading the body, so an
    /// unread 4xx/5xx body does not indicate a transport failure. Once the
    /// body has been polled, an unfinished stream means the transfer was cut
    /// short and counts as a connection error again.
    polled: bool,
}

impl<I: MetricsIntercept> HttpBodyStream for MetricsStream<I> {
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
        self.polled = true;
        match ready!(self.inner.poll_next(cx)) {
            Some(Ok(bs)) => {
                self.size += bs.len() as u64;
                Poll::Ready(Some(Ok(bs)))
            }
            Some(Err(err)) => {
                self.failed = true;
                Poll::Ready(Some(Err(err)))
            }
            None => {
                self.succeeded = true;
                Poll::Ready(None)
            }
        }
    }
}

impl<I: MetricsIntercept> Drop for MetricsStream<I> {
    fn drop(&mut self) {
        let resp_size = self.size;
        let resp_duration = self.start.elapsed();

        // Callers such as limited reads stop after the last expected byte without reading EOF.
        let read_expected = !self.failed && self.expected_size == Some(resp_size);

        // An unread error response body is normal control flow, not a
        // connection failure; only a body that was started and never finished
        // counts as one.
        if !self.succeeded && !read_expected && (!self.is_status_error || self.polled) {
            self.interceptor
                .observe(self.labels.clone(), MetricValue::HttpConnectionErrorsTotal);
        }

        self.interceptor.observe(
            self.labels.clone(),
            MetricValue::HttpResponseBytes(resp_size),
        );
        if let Some(rate) = compute_rate(resp_size, resp_duration) {
            self.interceptor.observe(
                self.labels.clone(),
                MetricValue::HttpResponseBytesRate(rate),
            );
        }
        self.interceptor.observe(
            self.labels.clone(),
            MetricValue::HttpResponseDurationSeconds(resp_duration),
        );
        self.interceptor
            .observe(self.labels.clone(), MetricValue::HttpExecuting(-1));
    }
}

struct MetricsService<I: MetricsIntercept> {
    inner: Servicer,
    info: ServiceInfo,
    interceptor: I,
}

impl<I: MetricsIntercept> Debug for MetricsService<I> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricsService")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<I: MetricsIntercept> Service for MetricsService<I> {
    type Reader = MetricsReader<oio::Reader, I>;
    type Writer = MetricsWrapper<oio::Writer, I>;
    type Lister = MetricsWrapper<oio::Lister, I>;
    type Deleter = MetricsWrapper<oio::Deleter, I>;
    type Copier = MetricsWrapper<oio::Copier, I>;
    type Composer = MetricsWrapper<oio::Composer, I>;

    fn info(&self) -> ServiceInfo {
        self.info.clone()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Compose.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        match self.inner.compose(ctx, to, args) {
            Ok(composer) => {
                guard.defuse();
                Ok(MetricsWrapper::new(
                    composer,
                    self.interceptor.clone(),
                    labels,
                    start,
                ))
            }
            Err(err) => {
                self.interceptor.observe(
                    labels.clone().with_error(err.kind()),
                    MetricValue::OperationErrorsTotal,
                );
                guard.complete();
                Err(err)
            }
        }
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        let labels = MetricLabels::new(self.info.clone(), Operation::CreateDir.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        let res = self.inner.create_dir(ctx, path, args).await;
        guard.complete();
        let duration = start.elapsed();
        if let Err(err) = &res {
            self.interceptor.observe(
                labels.clone().with_error(err.kind()),
                MetricValue::OperationErrorsTotal,
            );
        }
        self.interceptor
            .observe(labels, MetricValue::OperationDurationSeconds(duration));
        res
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Read.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        match self.inner.read(ctx, path, args) {
            Ok(reader) => {
                guard.complete();
                Ok(MetricsReader::new(reader, self.interceptor.clone(), labels))
            }
            Err(err) => {
                self.interceptor.observe(
                    labels.clone().with_error(err.kind()),
                    MetricValue::OperationErrorsTotal,
                );
                guard.complete();
                Err(err)
            }
        }
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Write.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        match self.inner.write(ctx, path, args) {
            Ok(writer) => {
                guard.defuse();
                Ok(MetricsWrapper::new(
                    writer,
                    self.interceptor.clone(),
                    labels,
                    start,
                ))
            }
            Err(err) => {
                self.interceptor.observe(
                    labels.clone().with_error(err.kind()),
                    MetricValue::OperationErrorsTotal,
                );
                guard.complete();
                Err(err)
            }
        }
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Copy.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        match self.inner.copy(ctx, from, to, args) {
            Ok(copier) => {
                guard.defuse();
                Ok(MetricsWrapper::new(
                    copier,
                    self.interceptor.clone(),
                    labels,
                    start,
                ))
            }
            Err(err) => {
                self.interceptor.observe(
                    labels.clone().with_error(err.kind()),
                    MetricValue::OperationErrorsTotal,
                );
                guard.complete();
                Err(err)
            }
        }
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Rename.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        let res = self.inner.rename(ctx, from, to, args).await;
        guard.complete();
        let duration = start.elapsed();
        if let Err(err) = &res {
            self.interceptor.observe(
                labels.clone().with_error(err.kind()),
                MetricValue::OperationErrorsTotal,
            );
        }
        self.interceptor
            .observe(labels, MetricValue::OperationDurationSeconds(duration));
        res
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Restore.into_static());
        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        let res = self.inner.restore(ctx, path, args).await;
        guard.complete();
        let duration = start.elapsed();
        if let Err(err) = &res {
            self.interceptor.observe(
                labels.clone().with_error(err.kind()),
                MetricValue::OperationErrorsTotal,
            );
        }
        self.interceptor
            .observe(labels, MetricValue::OperationDurationSeconds(duration));
        res
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Stat.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        let res = self.inner.stat(ctx, path, args).await;
        guard.complete();
        let duration = start.elapsed();
        if let Err(err) = &res {
            self.interceptor.observe(
                labels.clone().with_error(err.kind()),
                MetricValue::OperationErrorsTotal,
            );
        }
        self.interceptor
            .observe(labels, MetricValue::OperationDurationSeconds(duration));
        res
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Delete.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        match self.inner.delete(ctx) {
            Ok(deleter) => {
                guard.defuse();
                Ok(MetricsWrapper::new(
                    deleter,
                    self.interceptor.clone(),
                    labels,
                    start,
                ))
            }
            Err(err) => {
                self.interceptor.observe(
                    labels.clone().with_error(err.kind()),
                    MetricValue::OperationErrorsTotal,
                );
                guard.complete();
                Err(err)
            }
        }
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        let labels = MetricLabels::new(self.info.clone(), Operation::List.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        match self.inner.list(ctx, path, args) {
            Ok(lister) => {
                guard.defuse();
                Ok(MetricsWrapper::new(
                    lister,
                    self.interceptor.clone(),
                    labels,
                    start,
                ))
            }
            Err(err) => {
                self.interceptor.observe(
                    labels.clone().with_error(err.kind()),
                    MetricValue::OperationErrorsTotal,
                );
                guard.complete();
                Err(err)
            }
        }
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        let labels = MetricLabels::new(self.info.clone(), Operation::Presign.into_static());

        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        let res = self.inner.presign(ctx, path, args).await;
        guard.complete();
        let duration = start.elapsed();
        if let Err(err) = &res {
            self.interceptor.observe(
                labels.clone().with_error(err.kind()),
                MetricValue::OperationErrorsTotal,
            );
        }
        self.interceptor
            .observe(labels, MetricValue::OperationDurationSeconds(duration));
        res
    }
}

struct MetricsReader<R, I: MetricsIntercept> {
    inner: R,
    interceptor: I,
    labels: MetricLabels,
}

impl<R, I: MetricsIntercept> MetricsReader<R, I> {
    fn new(inner: R, interceptor: I, labels: MetricLabels) -> Self {
        Self {
            inner,
            interceptor,
            labels,
        }
    }
}

impl<R: oio::Read, I: MetricsIntercept> oio::Read for MetricsReader<R, I> {
    fn check_range(&self, range: BytesRange) -> Result<()> {
        self.inner.check_range(range)
    }

    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let labels = self.labels.clone();
        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard =
            ExecutingGuard::new_operation(self.interceptor.clone(), labels.clone(), start);

        match self.inner.open(range).await {
            Ok((rp, stream)) => {
                self.interceptor.observe(
                    labels.clone(),
                    MetricValue::OperationTtfbSeconds(start.elapsed()),
                );
                guard.defuse();
                let object_length = rp
                    .metadata()
                    .filter(|metadata| metadata.is_file())
                    .map(|metadata| metadata.content_length());
                let mut stream =
                    MetricsWrapper::new(stream, self.interceptor.clone(), labels, start);
                stream.expected_size = match (range, object_length) {
                    (BytesRange::Range { offset, size }, Some(length)) => {
                        let remaining = length.saturating_sub(offset);
                        Some(size.map_or(remaining, |size| size.min(remaining)))
                    }
                    (BytesRange::Suffix { size }, Some(length)) => Some(size.min(length)),
                    (range, None) => range.size(),
                };
                Ok((rp, Box::new(stream) as Box<dyn oio::ReadStreamDyn>))
            }
            Err(err) => {
                guard.complete();
                self.interceptor.observe(
                    labels.clone().with_error(err.kind()),
                    MetricValue::OperationErrorsTotal,
                );
                self.interceptor.observe(
                    labels,
                    MetricValue::OperationDurationSeconds(start.elapsed()),
                );
                Err(err)
            }
        }
    }

    async fn read(&self, range: BytesRange) -> Result<(RpRead, Buffer)> {
        let labels = self.labels.clone();
        let start = Instant::now();

        self.interceptor
            .observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut metrics = MetricsWrapper::new((), self.interceptor.clone(), labels, start);

        let result = self.inner.read(range).await.inspect_err(|err| {
            metrics.record_error(err);
        });
        if let Ok((_, buffer)) = &result {
            metrics.size = buffer.len() as u64;
            metrics.completed = true;
        }
        result
    }
}

struct MetricsWrapper<R, I: MetricsIntercept> {
    inner: R,
    interceptor: I,
    labels: MetricLabels,

    start: Instant,
    size: u64,
    size_known: bool,
    expected_size: Option<u64>,
    completed: bool,
}

impl<R, I: MetricsIntercept> Drop for MetricsWrapper<R, I> {
    fn drop(&mut self) {
        let size = self.size;
        let duration = self.start.elapsed();
        // Callers such as limited reads stop after the last expected byte without reading EOF.
        let read_expected = self.expected_size == Some(size);

        if !self.completed && !read_expected {
            self.interceptor.observe(
                self.labels.clone().with_error(ErrorKind::Unexpected),
                MetricValue::OperationErrorsTotal,
            );
        }

        if self.labels.operation == Operation::Read.into_static()
            || self.labels.operation == Operation::Write.into_static()
            || self.labels.operation == Operation::Copy.into_static()
        {
            if self.size_known {
                self.interceptor
                    .observe(self.labels.clone(), MetricValue::OperationBytes(size));
                if let Some(rate) = compute_rate(size, duration) {
                    self.interceptor
                        .observe(self.labels.clone(), MetricValue::OperationBytesRate(rate));
                }
            }
        } else {
            self.interceptor.observe(
                self.labels.clone(),
                MetricValue::OperationEntries(self.size),
            );
            if let Some(rate) = compute_rate(size, duration) {
                self.interceptor
                    .observe(self.labels.clone(), MetricValue::OperationEntriesRate(rate));
            }
        }

        self.interceptor.observe(
            self.labels.clone(),
            MetricValue::OperationDurationSeconds(duration),
        );
        self.interceptor
            .observe(self.labels.clone(), MetricValue::OperationExecuting(-1));
    }
}

impl<R, I: MetricsIntercept> MetricsWrapper<R, I> {
    fn new(inner: R, interceptor: I, labels: MetricLabels, start: Instant) -> Self {
        Self {
            inner,
            interceptor,
            labels,
            start,
            size: 0,
            size_known: true,
            expected_size: None,
            completed: false,
        }
    }

    fn record_error(&mut self, err: &Error) {
        self.completed = true;
        self.interceptor.observe(
            self.labels.clone().with_error(err.kind()),
            MetricValue::OperationErrorsTotal,
        );
    }
}

impl<R: oio::ReadStream, I: MetricsIntercept> oio::ReadStream for MetricsWrapper<R, I> {
    async fn read(&mut self) -> Result<Buffer> {
        self.inner
            .read()
            .await
            .inspect(|bs| {
                if bs.is_empty() {
                    self.completed = true;
                }
                self.size += bs.len() as u64;
            })
            .inspect_err(|err| self.record_error(err))
    }
}

impl<R: oio::Write, I: MetricsIntercept> oio::Write for MetricsWrapper<R, I> {
    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        self.inner.resume_token()
    }

    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let size = bs.len();

        self.inner
            .write(bs)
            .await
            .inspect(|_| {
                self.size += size as u64;
            })
            .inspect_err(|err| self.record_error(err))
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        let size = range.end - range.start;

        self.inner
            .write_source(reader, range)
            .await
            .inspect(|_| {
                self.size += size;
            })
            .inspect_err(|err| self.record_error(err))
    }

    async fn copy_from(&mut self, path: &str, args: OpRead, range: BytesRange) -> Result<()> {
        let size = range
            .size()
            .expect("writer copy range must be absolute and bounded");

        self.inner
            .copy_from(path, args, range)
            .await
            .inspect(|_| {
                self.size += size;
            })
            .inspect_err(|err| self.record_error(err))
    }

    async fn close(&mut self) -> Result<Metadata> {
        let result = self
            .inner
            .close()
            .await
            .inspect_err(|err| self.record_error(err));
        self.completed = true;
        result
    }

    async fn abort(&mut self) -> Result<()> {
        let result = self
            .inner
            .abort()
            .await
            .inspect_err(|err| self.record_error(err));
        self.completed = true;
        result
    }
}

impl<R: oio::List, I: MetricsIntercept> oio::List for MetricsWrapper<R, I> {
    fn resume_token(&self) -> Result<Option<String>> {
        self.inner.resume_token()
    }

    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        self.inner
            .next()
            .await
            .inspect(|entry| {
                if entry.is_some() {
                    self.size += 1;
                } else {
                    self.completed = true;
                }
            })
            .inspect_err(|err| self.record_error(err))
    }
}

impl<R: oio::Delete, I: MetricsIntercept> oio::Delete for MetricsWrapper<R, I> {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        self.inner
            .delete(path, args)
            .await
            .inspect(|_| {
                self.size += 1;
            })
            .inspect_err(|err| self.record_error(err))
    }

    async fn close(&mut self) -> Result<()> {
        let result = self
            .inner
            .close()
            .await
            .inspect_err(|err| self.record_error(err));
        self.completed = true;
        result
    }
}

impl<C: oio::Compose, I: MetricsIntercept> oio::Compose for MetricsWrapper<C, I> {
    async fn compose(&mut self, path: &str, args: OpRead) -> Result<()> {
        self.inner
            .compose(path, args)
            .await
            .inspect(|_| {
                self.size += 1;
            })
            .inspect_err(|err| self.record_error(err))
    }

    async fn close(&mut self) -> Result<Metadata> {
        let result = self
            .inner
            .close()
            .await
            .inspect_err(|err| self.record_error(err));
        self.completed = true;
        result
    }
}

impl<C: oio::Copy, I: MetricsIntercept> oio::Copy for MetricsWrapper<C, I> {
    async fn next(&mut self) -> Result<Option<usize>> {
        self.inner
            .next()
            .await
            .inspect(|n| match n {
                Some(n) => self.size += *n as u64,
                None => self.completed = true,
            })
            .inspect_err(|err| self.record_error(err))
    }

    async fn close(&mut self) -> Result<Metadata> {
        let result = self
            .inner
            .close()
            .await
            .inspect(|meta| {
                // One-shot copiers only report size at close. Unknown metadata also returns zero.
                if self.size == 0 {
                    self.size_known = meta.is_file();
                    self.size = meta.content_length();
                }
            })
            .inspect_err(|err| self.record_error(err));
        self.completed = true;
        result
    }

    async fn abort(&mut self) -> Result<()> {
        let result = self
            .inner
            .abort()
            .await
            .inspect_err(|err| self.record_error(err));
        self.completed = true;
        result
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::collections::VecDeque;
    use std::future::poll_fn;
    use std::pin::Pin;
    use std::sync::Mutex;

    use futures_io::AsyncRead;

    use super::*;

    #[derive(Debug, Clone, Default)]
    struct MockInterceptor {
        observations: Arc<Mutex<Vec<(MetricLabels, MetricValue)>>>,
    }

    impl MetricsIntercept for MockInterceptor {
        fn observe(&self, labels: MetricLabels, value: MetricValue) {
            self.observations.lock().unwrap().push((labels, value));
        }
    }

    impl MockInterceptor {
        fn has_metric(&self, name: &str) -> bool {
            self.observations
                .lock()
                .unwrap()
                .iter()
                .any(|(_, v)| v.name() == name)
        }

        fn count_metric(&self, name: &str) -> usize {
            self.observations
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, v)| v.name() == name)
                .count()
        }

        fn count_metric_with_status(&self, name: &str, code: StatusCode) -> usize {
            self.observations
                .lock()
                .unwrap()
                .iter()
                .filter(|(l, v)| v.name() == name && l.status_code == Some(code))
                .count()
        }

        fn count_errors_with_kind(&self, name: &str, kind: ErrorKind) -> usize {
            self.observations
                .lock()
                .unwrap()
                .iter()
                .filter(|(l, v)| v.name() == name && l.error == Some(kind))
                .count()
        }

        fn gauge_value(&self, name: &str) -> isize {
            self.observations
                .lock()
                .unwrap()
                .iter()
                .filter_map(|(_, v)| match v {
                    MetricValue::HttpExecuting(n) if v.name() == name => Some(*n),
                    MetricValue::OperationExecuting(n) if v.name() == name => Some(*n),
                    _ => None,
                })
                .sum()
        }

        fn get_duration_seconds(&self, name: &str) -> Option<Duration> {
            self.observations.lock().unwrap().iter().find_map(|(_, v)| {
                if v.name() != name {
                    return None;
                }
                match v {
                    MetricValue::HttpRequestDurationSeconds(d)
                    | MetricValue::HttpResponseDurationSeconds(d)
                    | MetricValue::OperationDurationSeconds(d)
                    | MetricValue::OperationTtfbSeconds(d) => Some(*d),
                    _ => None,
                }
            })
        }

        fn get_value_u64(&self, name: &str) -> Option<u64> {
            self.observations.lock().unwrap().iter().find_map(|(_, v)| {
                if v.name() != name {
                    return None;
                }
                match v {
                    MetricValue::HttpResponseBytes(n)
                    | MetricValue::HttpRequestBytes(n)
                    | MetricValue::OperationBytes(n)
                    | MetricValue::OperationEntries(n) => Some(*n),
                    _ => None,
                }
            })
        }

        fn get_value_f64(&self, name: &str) -> Option<f64> {
            self.observations.lock().unwrap().iter().find_map(|(_, v)| {
                if v.name() != name {
                    return None;
                }
                match v {
                    MetricValue::OperationBytesRate(r)
                    | MetricValue::OperationEntriesRate(r)
                    | MetricValue::HttpRequestBytesRate(r)
                    | MetricValue::HttpResponseBytesRate(r) => Some(*r),
                    _ => None,
                }
            })
        }
    }

    fn test_info() -> ServiceInfo {
        ServiceInfo::new("test", "", "")
    }

    fn test_labels() -> MetricLabels {
        MetricLabels::new(test_info(), Operation::Read.into_static())
    }

    enum MockFetchBehavior {
        /// Return a response with the given status code and a body stream that
        /// yields the given items.
        Respond(StatusCode, Vec<Result<Buffer>>),
        /// Return a 200 response with the given headers and body items.
        RespondWithHeaders(Vec<(http::HeaderName, &'static str)>, Vec<Result<Buffer>>),
        /// Fail before receiving a response.
        ConnectionError,
    }

    struct MockBody(std::vec::IntoIter<Result<Buffer>>);

    impl HttpBodyStream for MockBody {
        fn poll_next(&mut self, _: &mut Context<'_>) -> Poll<Option<Result<Buffer>>> {
            Poll::Ready(self.0.next())
        }
    }

    struct MockHttpTransport {
        behavior: Mutex<MockFetchBehavior>,
    }

    impl HttpTransport for MockHttpTransport {
        async fn fetch(&self, _req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
            let behavior = std::mem::replace(
                &mut *self.behavior.lock().unwrap(),
                MockFetchBehavior::ConnectionError,
            );
            match behavior {
                MockFetchBehavior::Respond(status, items) => {
                    let body = HttpBody::new(MockBody(items.into_iter()), None);
                    let resp = http::Response::builder().status(status).body(body).unwrap();
                    Ok(resp)
                }
                MockFetchBehavior::RespondWithHeaders(headers, items) => {
                    let mut resp = http::Response::builder();
                    for (name, value) in headers {
                        resp = resp.header(name, value);
                    }
                    Ok(resp
                        .body(HttpBody::new(MockBody(items.into_iter()), None))
                        .unwrap())
                }
                MockFetchBehavior::ConnectionError => {
                    Err(Error::new(ErrorKind::Unexpected, "mock connection refused"))
                }
            }
        }
    }

    fn build_metrics_http_fetcher(
        mock: MockInterceptor,
        behavior: MockFetchBehavior,
    ) -> MetricsHttpTransport<MockInterceptor> {
        let inner_fetch = MockHttpTransport {
            behavior: Mutex::new(behavior),
        };
        MetricsHttpTransport {
            inner: HttpTransporter::new(inner_fetch),
            info: test_info(),
            interceptor: mock,
        }
    }

    fn build_http_request() -> http::Request<Buffer> {
        build_http_request_with_body(Buffer::new())
    }

    fn build_http_request_with_body(body: Buffer) -> http::Request<Buffer> {
        let mut req = http::Request::new(body);
        *req.uri_mut() = "https://example.com/test".parse().unwrap();
        req.extensions_mut().insert(Operation::Read);
        req
    }

    fn build_http_request_with_method(method: &str, body: Buffer) -> http::Request<Buffer> {
        let mut req = build_http_request_with_body(body);
        *req.method_mut() = http::Method::from_bytes(method.as_bytes()).unwrap();
        req
    }

    struct MockRawReader {
        open_result: Mutex<Option<Result<Vec<Result<Buffer>>>>>,
        read_result: Mutex<Option<Result<Buffer>>>,
    }

    impl MockRawReader {
        fn with_open(chunks: Vec<Result<Buffer>>) -> Self {
            Self {
                open_result: Mutex::new(Some(Ok(chunks))),
                read_result: Mutex::new(None),
            }
        }

        fn with_read(buffer: Buffer) -> Self {
            Self {
                open_result: Mutex::new(None),
                read_result: Mutex::new(Some(Ok(buffer))),
            }
        }
    }

    impl oio::Read for MockRawReader {
        async fn open(&self, _: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            match self
                .open_result
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| Err(Error::new(ErrorKind::Unexpected, "open not configured")))
            {
                Ok(chunks) => Ok((
                    RpRead::default(),
                    Box::new(MockReadStream {
                        chunks: chunks.into_iter().collect(),
                    }) as Box<dyn oio::ReadStreamDyn>,
                )),
                Err(err) => Err(err),
            }
        }

        async fn read(&self, _: BytesRange) -> Result<(RpRead, Buffer)> {
            match self
                .read_result
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| Err(Error::new(ErrorKind::Unexpected, "read not configured")))
            {
                Ok(buffer) => Ok((RpRead::default(), buffer)),
                Err(err) => Err(err),
            }
        }
    }

    struct MockReadStream {
        chunks: VecDeque<Result<Buffer>>,
    }

    impl oio::ReadStream for MockReadStream {
        async fn read(&mut self) -> Result<Buffer> {
            self.chunks.pop_front().unwrap_or_else(|| Ok(Buffer::new()))
        }
    }

    #[tokio::test]
    async fn test_http_error_response_records_full_metrics() {
        let mock = MockInterceptor::default();
        let response_body = Buffer::from("<Error><Code>NoSuchKey</Code></Error>");
        let response_size = response_body.len() as u64;
        let fetcher = build_metrics_http_fetcher(
            mock.clone(),
            MockFetchBehavior::Respond(StatusCode::NOT_FOUND, vec![Ok(response_body)]),
        );
        let request_body = Buffer::from("<Delete><Object><Key>file</Key></Object></Delete>");
        let request_size = request_body.len() as u64;

        let resp = fetcher
            .fetch(build_http_request_with_method("PROPFIND", request_body))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // Error responses record the status error and the request metrics just
        // like successful ones; `http_executing` stays elevated until the
        // response body is fully consumed or dropped.
        assert_eq!(
            mock.count_metric_with_status(
                "opendal_http_status_errors_total",
                StatusCode::NOT_FOUND
            ),
            1
        );
        assert_eq!(
            mock.get_value_u64("opendal_http_request_bytes"),
            Some(request_size)
        );
        assert!(
            mock.get_duration_seconds("opendal_http_request_duration_seconds")
                .unwrap()
                > Duration::ZERO
        );
        assert_eq!(mock.gauge_value("opendal_http_executing"), 1);
        assert_eq!(mock.get_value_u64("opendal_http_response_bytes"), None);

        let (_, mut body) = resp.into_parts();
        let buf = body.to_buffer().await.unwrap();
        assert_eq!(buf.len() as u64, response_size);
        drop(body);

        assert_eq!(
            mock.get_value_u64("opendal_http_response_bytes"),
            Some(response_size)
        );
        assert!(
            mock.get_duration_seconds("opendal_http_response_duration_seconds")
                .unwrap()
                > Duration::ZERO
        );
        assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 0);
        assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
        let observations = mock.observations.lock().unwrap();
        assert!(
            observations
                .iter()
                .all(|(labels, _)| labels.http_method == Some("PROPFIND"))
        );
    }

    #[tokio::test]
    async fn test_http_error_response_dropped_early_records_metrics() {
        for (status, chunks) in [
            (StatusCode::NOT_FOUND, vec![]),
            (StatusCode::INTERNAL_SERVER_ERROR, vec![]),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                vec![Ok(Buffer::from("internal error"))],
            ),
        ] {
            let mock = MockInterceptor::default();
            let fetcher = build_metrics_http_fetcher(
                mock.clone(),
                MockFetchBehavior::Respond(status, chunks),
            );

            let resp = fetcher.fetch(build_http_request()).await.unwrap();
            assert_eq!(
                mock.count_metric_with_status("opendal_http_status_errors_total", status),
                1
            );
            assert_eq!(mock.gauge_value("opendal_http_executing"), 1);

            drop(resp);
            assert_eq!(mock.count_metric("opendal_http_status_errors_total"), 1);
            assert_eq!(mock.get_value_u64("opendal_http_response_bytes"), Some(0));
            assert!(
                mock.get_duration_seconds("opendal_http_response_duration_seconds")
                    .is_some()
            );
            assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 0);
            assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
        }
    }

    #[tokio::test]
    async fn test_http_error_response_body_failure_records_connection_error() {
        let mock = MockInterceptor::default();
        let fetcher = build_metrics_http_fetcher(
            mock.clone(),
            MockFetchBehavior::Respond(
                StatusCode::INTERNAL_SERVER_ERROR,
                vec![
                    Ok(Buffer::from("partial")),
                    Err(Error::new(ErrorKind::Unexpected, "connection reset")),
                ],
            ),
        );

        // An error body that was started and then failed mid-read is a real
        // transfer failure and counts as a connection error.
        let resp = fetcher.fetch(build_http_request()).await.unwrap();
        let (_, mut body) = resp.into_parts();
        let res = body.to_buffer().await;
        assert!(res.is_err());
        drop(body);

        assert_eq!(
            mock.count_metric_with_status(
                "opendal_http_status_errors_total",
                StatusCode::INTERNAL_SERVER_ERROR
            ),
            1
        );
        assert_eq!(mock.get_value_u64("opendal_http_response_bytes"), Some(7));
        assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 1);
        assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
    }

    #[tokio::test]
    async fn test_http_success_records_full_metrics() {
        let mock = MockInterceptor::default();
        let fetcher = build_metrics_http_fetcher(
            mock.clone(),
            MockFetchBehavior::Respond(
                StatusCode::OK,
                vec![Ok(Buffer::from("hello")), Ok(Buffer::from(" world"))],
            ),
        );

        let resp = fetcher.fetch(build_http_request()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let (_, mut body) = resp.into_parts();
        let buf = body.to_buffer().await.unwrap();
        assert_eq!(buf.len(), 11);
        drop(body);

        assert_eq!(mock.count_metric("opendal_http_status_errors_total"), 0);
        assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 0);
        assert_eq!(mock.get_value_u64("opendal_http_request_bytes"), Some(0));
        assert!(
            mock.get_duration_seconds("opendal_http_request_duration_seconds")
                .unwrap()
                > Duration::ZERO
        );
        assert_eq!(mock.get_value_u64("opendal_http_response_bytes"), Some(11));
        assert!(
            mock.get_duration_seconds("opendal_http_response_duration_seconds")
                .unwrap()
                > Duration::ZERO
        );
        assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
    }

    #[tokio::test]
    async fn test_http_connection_error_records_connection_error() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mock = MockInterceptor::default();
            let fetcher =
                build_metrics_http_fetcher(mock.clone(), MockFetchBehavior::ConnectionError);

            let res = fetcher
                .fetch(build_http_request_with_method("DELETE", Buffer::new()))
                .await;
            assert!(res.is_err());

            assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 1);
            assert_eq!(mock.count_metric("opendal_http_status_errors_total"), 0);
            assert!(
                mock.get_duration_seconds("opendal_http_request_duration_seconds")
                    .is_some()
            );
            assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
            let observations = mock.observations.lock().unwrap();
            assert!(
                observations
                    .iter()
                    .all(|(labels, _)| labels.http_method == Some("DELETE"))
            );
        })
        .await
        .unwrap();
    }

    #[test]
    fn test_http_method_label_keeps_known_methods_and_maps_others() {
        for method in [
            "CONNECT",
            "DELETE",
            "GET",
            "HEAD",
            "OPTIONS",
            "PATCH",
            "POST",
            "PUT",
            "TRACE",
            "COPY",
            "MKCOL",
            "MOVE",
            "PROPFIND",
            "PROPPATCH",
        ] {
            let parsed = http::Method::from_bytes(method.as_bytes()).unwrap();
            assert_eq!(http_method_label(&parsed), method);
        }

        let unknown = http::Method::from_bytes(b"REPORT").unwrap();
        assert_eq!(http_method_label(&unknown), "_OTHER");
    }

    #[tokio::test]
    async fn test_http_executing_returns_to_zero_for_each_method() {
        let mock = MockInterceptor::default();
        let cases = [
            (
                "GET",
                MockFetchBehavior::Respond(StatusCode::OK, vec![Ok(Buffer::from("ok"))]),
            ),
            (
                "PUT",
                MockFetchBehavior::Respond(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    vec![Ok(Buffer::from("error"))],
                ),
            ),
            ("PROPFIND", MockFetchBehavior::ConnectionError),
            (
                "REPORT",
                MockFetchBehavior::Respond(StatusCode::OK, vec![Ok(Buffer::from("ok"))]),
            ),
        ];
        for (method, behavior) in cases {
            let fetcher = build_metrics_http_fetcher(mock.clone(), behavior);
            let req = build_http_request_with_method(method, Buffer::new());
            if let Ok(resp) = fetcher.fetch(req).await {
                resp.into_body().to_buffer().await.unwrap();
            }
        }

        let mut executing: HashMap<Option<&str>, isize> = HashMap::new();
        for (labels, value) in mock.observations.lock().unwrap().iter() {
            if let MetricValue::HttpExecuting(n) = value {
                *executing.entry(labels.http_method).or_default() += n;
            }
        }
        assert_eq!(
            executing,
            HashMap::from([
                (Some("GET"), 0),
                (Some("PUT"), 0),
                (Some("PROPFIND"), 0),
                (Some("_OTHER"), 0),
            ])
        );
    }

    #[tokio::test]
    async fn test_http_body_read_failure_records_metrics() {
        let mock = MockInterceptor::default();
        let fetcher = build_metrics_http_fetcher(
            mock.clone(),
            MockFetchBehavior::Respond(
                StatusCode::OK,
                vec![
                    Ok(Buffer::from("partial")),
                    Err(Error::new(ErrorKind::Unexpected, "connection reset")),
                ],
            ),
        );

        let resp = fetcher.fetch(build_http_request()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let (_, mut body) = resp.into_parts();
        let res = body.to_buffer().await;
        assert!(res.is_err());
        drop(body);

        assert_eq!(mock.get_value_u64("opendal_http_response_bytes"), Some(7));
        assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 1);
        assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
    }

    #[tokio::test]
    async fn test_http_success_body_dropped_early_records_connection_error() {
        let mock = MockInterceptor::default();
        let fetcher = build_metrics_http_fetcher(
            mock.clone(),
            MockFetchBehavior::Respond(
                StatusCode::OK,
                vec![Ok(Buffer::from("chunk1")), Ok(Buffer::from("chunk2"))],
            ),
        );

        let mut body = fetcher
            .fetch(build_http_request())
            .await
            .unwrap()
            .into_body();
        assert_eq!(
            oio::ReadStream::read(&mut body).await.unwrap().to_vec(),
            b"chunk1"
        );
        drop(body);

        assert_eq!(mock.get_value_u64("opendal_http_response_bytes"), Some(6));
        assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
        assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 1);
    }

    #[tokio::test]
    async fn test_http_body_dropped_after_content_length_records_no_connection_error() {
        let length = (http::header::CONTENT_LENGTH, "5");
        let gzip = (http::header::CONTENT_ENCODING, "gzip");
        let cases: [(_, Vec<Result<Buffer>>, usize, usize); 4] = [
            (vec![length.clone()], vec![Ok(Buffer::from("hello"))], 1, 0),
            (
                vec![length.clone()],
                vec![Ok(Buffer::from("hell")), Ok(Buffer::from("o"))],
                1,
                1,
            ),
            (
                vec![length.clone()],
                vec![
                    Ok(Buffer::from("hello")),
                    Err(Error::new(ErrorKind::Unexpected, "connection reset")),
                ],
                2,
                1,
            ),
            (vec![length, gzip], vec![Ok(Buffer::from("hello"))], 1, 1),
        ];
        for (headers, items, reads, connection_errors) in cases {
            let mock = MockInterceptor::default();
            let fetcher = build_metrics_http_fetcher(
                mock.clone(),
                MockFetchBehavior::RespondWithHeaders(headers, items),
            );

            let mut body = fetcher
                .fetch(build_http_request())
                .await
                .unwrap()
                .into_body();
            for _ in 0..reads {
                let _ = oio::ReadStream::read(&mut body).await;
            }
            drop(body);

            assert_eq!(
                mock.count_metric("opendal_http_connection_errors_total"),
                connection_errors
            );
            assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
        }
    }

    #[test]
    fn test_http_guard_cancelled_records_connection_error() {
        let mock = MockInterceptor::default();
        let labels = test_labels();
        mock.observe(labels.clone(), MetricValue::HttpExecuting(1));
        let guard = ExecutingGuard::new_http(mock.clone(), labels, Instant::now());
        drop(guard);

        assert_eq!(mock.count_metric("opendal_http_connection_errors_total"), 1);
        assert!(mock.has_metric("opendal_http_request_duration_seconds"));
        assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
    }

    #[test]
    fn test_operation_guard_cancelled_records_operation_error() {
        let mock = MockInterceptor::default();
        let labels = test_labels();
        mock.observe(labels.clone(), MetricValue::OperationExecuting(1));
        let guard = ExecutingGuard::new_operation(mock.clone(), labels, Instant::now());
        drop(guard);

        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 1);
        assert!(mock.has_metric("opendal_operation_duration_seconds"));
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[test]
    fn test_operation_guard_completed_only_decrements_executing() {
        let mock = MockInterceptor::default();
        let labels = test_labels();
        mock.observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut guard = ExecutingGuard::new_operation(mock.clone(), labels, Instant::now());
        guard.complete();
        drop(guard);

        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[test]
    fn test_reader_drop_records_no_operation_metrics() {
        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::Read.into_static());

        let reader = MetricsReader::new(
            MockRawReader::with_read(Buffer::new()),
            mock.clone(),
            labels,
        );
        drop(reader);

        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
        assert_eq!(mock.get_value_u64("opendal_operation_bytes"), None);
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[tokio::test]
    async fn test_reader_open_stream_records_operation_metrics_on_stream_drop() {
        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::Read.into_static());
        let reader = MetricsReader::new(
            MockRawReader::with_open(vec![Ok(Buffer::from("hello"))]),
            mock.clone(),
            labels,
        );

        let (_, mut stream) = oio::Read::open(&reader, BytesRange::from(0_u64..5))
            .await
            .unwrap();
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 1);

        let chunk = oio::ReadStream::read(&mut stream).await.unwrap();
        assert_eq!(chunk.len(), 5);
        let chunk = oio::ReadStream::read(&mut stream).await.unwrap();
        assert!(chunk.is_empty());
        drop(stream);
        drop(reader);

        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
        assert!(mock.has_metric("opendal_operation_ttfb_seconds"));
        assert_eq!(mock.get_value_u64("opendal_operation_bytes"), Some(5));
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[tokio::test]
    async fn test_reader_open_stream_dropped_before_range_end_records_operation_error() {
        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::Read.into_static());
        let reader = MetricsReader::new(
            MockRawReader::with_open(vec![Ok(Buffer::from("helloworl")), Ok(Buffer::from("d"))]),
            mock.clone(),
            labels,
        );

        let (_, mut stream) = oio::Read::open(&reader, BytesRange::from(0_u64..10))
            .await
            .unwrap();
        let chunk = oio::ReadStream::read(&mut stream).await.unwrap();
        assert_eq!(chunk.len(), 9);
        drop(stream);

        assert_eq!(
            mock.count_errors_with_kind("opendal_operation_errors_total", ErrorKind::Unexpected),
            1
        );
    }

    #[tokio::test]
    async fn test_read_stopped_after_last_byte_records_no_operation_error() {
        let mock = MockInterceptor::default();
        let op = Operator::new(services::Memory::default())
            .unwrap()
            .layer(MetricsLayer::new(mock.clone()));
        op.write("file", vec![0; 10]).await.unwrap();

        let buffer = op.read_with("file").limit(4).await.unwrap();
        assert_eq!(buffer.len(), 4);

        let buffer = op
            .read_with("file")
            .range(BytesRange::suffix(1024))
            .limit(4)
            .await
            .unwrap();
        assert_eq!(buffer.len(), 4);

        let mut reader = op
            .reader("file")
            .await
            .unwrap()
            .into_futures_async_read(..)
            .await
            .unwrap();
        let mut buf = [0; 10];
        let mut filled = 0;
        while filled < buf.len() {
            let n = poll_fn(|cx| Pin::new(&mut reader).poll_read(cx, &mut buf[filled..]))
                .await
                .unwrap();
            assert_ne!(n, 0, "unexpected EOF");
            filled += n;
        }
        drop(reader);

        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
    }

    #[tokio::test]
    async fn test_reader_read_records_operation_metrics() {
        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::Read.into_static());
        let reader = MetricsReader::new(
            MockRawReader::with_read(Buffer::from("hello")),
            mock.clone(),
            labels,
        );

        let (_, buffer) = oio::Read::read(&reader, BytesRange::from(0_u64..5))
            .await
            .unwrap();
        drop(reader);

        assert_eq!(buffer.len(), 5);
        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
        assert_eq!(mock.get_value_u64("opendal_operation_bytes"), Some(5));
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[tokio::test]
    async fn test_one_shot_copy_records_file_size() {
        for data in ["hello", ""] {
            let op = Operator::new(services::Memory::default()).unwrap();
            op.write("src", data).await.unwrap();
            let mock = MockInterceptor::default();
            let op = op.layer(MetricsLayer::new(mock.clone()));

            op.copy("src", "dst").await.unwrap();

            assert_eq!(mock.count_metric("opendal_operation_bytes"), 1);
            assert_eq!(
                mock.get_value_u64("opendal_operation_bytes"),
                Some(data.len() as u64)
            );
        }
    }

    #[tokio::test]
    async fn test_copy_preserves_progress_at_close() {
        struct ProgressCopier {
            steps: VecDeque<usize>,
            metadata: Metadata,
        }

        impl oio::Copy for ProgressCopier {
            async fn next(&mut self) -> Result<Option<usize>> {
                Ok(self.steps.pop_front())
            }

            async fn close(&mut self) -> Result<Metadata> {
                Ok(self.metadata.clone())
            }

            async fn abort(&mut self) -> Result<()> {
                Ok(())
            }
        }

        for metadata in [
            MetadataBuilder::file(5).build(),
            MetadataBuilder::unknown().build(),
        ] {
            let mock = MockInterceptor::default();
            let labels = MetricLabels::new(test_info(), Operation::Copy.into_static());
            let inner = ProgressCopier {
                steps: VecDeque::from([2, 3]),
                metadata,
            };
            let mut copier = MetricsWrapper::new(inner, mock.clone(), labels, past_instant());

            while oio::Copy::next(&mut copier).await.unwrap().is_some() {}
            oio::Copy::close(&mut copier).await.unwrap();
            drop(copier);

            assert_eq!(mock.count_metric("opendal_operation_bytes"), 1);
            assert_eq!(mock.get_value_u64("opendal_operation_bytes"), Some(5));
        }
    }

    #[tokio::test]
    async fn test_one_shot_copy_skips_unknown_size() {
        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::Copy.into_static());
        mock.observe(labels.clone(), MetricValue::OperationExecuting(1));
        let mut copier = MetricsWrapper::new(
            oio::OneShotCopier::completed(),
            mock.clone(),
            labels,
            past_instant(),
        );

        assert_eq!(oio::Copy::next(&mut copier).await.unwrap(), None);
        oio::Copy::close(&mut copier).await.unwrap();
        drop(copier);

        assert!(!mock.has_metric("opendal_operation_bytes"));
        assert!(!mock.has_metric("opendal_operation_bytes_rate"));
        assert_eq!(mock.count_metric("opendal_operation_duration_seconds"), 1);
        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[test]
    fn test_list_wrapper_drop_records_operation_entries() {
        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::List.into_static());
        mock.observe(labels.clone(), MetricValue::OperationExecuting(1));

        let mut wrapper = MetricsWrapper {
            inner: (),
            interceptor: mock.clone(),
            labels,
            start: past_instant(),
            size: 0,
            size_known: true,
            expected_size: None,
            completed: true,
        };
        wrapper.size = 42;
        drop(wrapper);

        assert_eq!(mock.get_value_u64("opendal_operation_entries"), Some(42));
        assert!(mock.has_metric("opendal_operation_entries_rate"));
        assert_eq!(mock.get_value_u64("opendal_operation_bytes"), None);
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[derive(Debug)]
    struct MockComposer {
        compose_results: Mutex<VecDeque<Result<()>>>,
        close_result: Mutex<Option<Result<Metadata>>>,
    }

    impl MockComposer {
        fn ok() -> Self {
            Self {
                compose_results: Mutex::new(VecDeque::from([Ok(()), Ok(())])),
                close_result: Mutex::new(Some(Ok(MetadataBuilder::file(0).build()))),
            }
        }

        fn with_compose_error(kind: ErrorKind) -> Self {
            Self {
                compose_results: Mutex::new(VecDeque::from([Err(Error::new(
                    kind,
                    "mock compose error",
                ))])),
                close_result: Mutex::new(Some(Ok(MetadataBuilder::file(0).build()))),
            }
        }

        fn with_close_error(kind: ErrorKind) -> Self {
            Self {
                compose_results: Mutex::new(VecDeque::from([Ok(())])),
                close_result: Mutex::new(Some(Err(Error::new(kind, "mock close error")))),
            }
        }
    }

    impl oio::Compose for MockComposer {
        async fn compose(&mut self, _: &str, _: OpRead) -> Result<()> {
            self.compose_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err(Error::new(ErrorKind::Unexpected, "compose not configured")))
        }

        async fn close(&mut self) -> Result<Metadata> {
            self.close_result
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| Err(Error::new(ErrorKind::Unexpected, "close not configured")))
        }
    }

    #[derive(Debug)]
    struct MockComposeService {
        info: ServiceInfo,
        composer: Mutex<Option<MockComposer>>,
        compose_error: Mutex<Option<Error>>,
    }

    impl MockComposeService {
        fn with_composer(composer: MockComposer) -> Self {
            Self {
                info: test_info(),
                composer: Mutex::new(Some(composer)),
                compose_error: Mutex::new(None),
            }
        }

        fn with_compose_error(kind: ErrorKind) -> Self {
            Self {
                info: test_info(),
                composer: Mutex::new(None),
                compose_error: Mutex::new(Some(Error::new(kind, "mock compose init error"))),
            }
        }
    }

    impl Service for MockComposeService {
        type Reader = ();
        type Writer = ();
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = MockComposer;

        fn info(&self) -> ServiceInfo {
            self.info.clone()
        }

        fn capability(&self) -> Capability {
            Capability::default()
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn delete(&self, _: &OperationContext) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn compose(&self, _: &OperationContext, _: &str, _: OpCompose) -> Result<MockComposer> {
            if let Some(err) = self.compose_error.lock().unwrap().take() {
                return Err(err);
            }
            self.composer
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "composer already taken"))
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }
    }

    fn build_compose_service(
        mock: MockInterceptor,
        service: MockComposeService,
    ) -> MetricsService<MockInterceptor> {
        let inner: Servicer = Arc::new(service);
        MetricsService {
            info: inner.info(),
            inner,
            interceptor: mock,
        }
    }

    #[tokio::test]
    async fn test_compose_success_records_operation_metrics() {
        let mock = MockInterceptor::default();
        let service = build_compose_service(
            mock.clone(),
            MockComposeService::with_composer(MockComposer::ok()),
        );
        let ctx = OperationContext::default();

        let mut composer = Service::compose(&service, &ctx, "dst", OpCompose::default()).unwrap();
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 1);

        oio::Compose::compose(&mut composer, "src1", OpRead::default())
            .await
            .unwrap();
        oio::Compose::compose(&mut composer, "src2", OpRead::default())
            .await
            .unwrap();

        oio::Compose::close(&mut composer).await.unwrap();
        drop(composer);

        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
        assert_eq!(mock.get_value_u64("opendal_operation_entries"), Some(2));
        assert!(mock.has_metric("opendal_operation_entries_rate"));
        assert!(mock.has_metric("opendal_operation_duration_seconds"));
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[tokio::test]
    async fn test_compose_source_error_preserves_error_and_records_metrics() {
        let mock = MockInterceptor::default();
        let service = build_compose_service(
            mock.clone(),
            MockComposeService::with_composer(MockComposer::with_compose_error(
                ErrorKind::PermissionDenied,
            )),
        );
        let ctx = OperationContext::default();

        let mut composer = Service::compose(&service, &ctx, "dst", OpCompose::default()).unwrap();
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 1);

        let err = oio::Compose::compose(&mut composer, "src", OpRead::default())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);

        assert_eq!(
            mock.count_errors_with_kind(
                "opendal_operation_errors_total",
                ErrorKind::PermissionDenied
            ),
            1
        );
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 1);

        drop(composer);
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[tokio::test]
    async fn test_compose_close_error_preserves_error_and_records_metrics() {
        let mock = MockInterceptor::default();
        let service = build_compose_service(
            mock.clone(),
            MockComposeService::with_composer(MockComposer::with_close_error(
                ErrorKind::ConditionNotMatch,
            )),
        );
        let ctx = OperationContext::default();

        let mut composer = Service::compose(&service, &ctx, "dst", OpCompose::default()).unwrap();
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 1);

        oio::Compose::compose(&mut composer, "src", OpRead::default())
            .await
            .unwrap();
        let err = oio::Compose::close(&mut composer).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

        assert_eq!(
            mock.count_errors_with_kind(
                "opendal_operation_errors_total",
                ErrorKind::ConditionNotMatch
            ),
            1
        );

        drop(composer);
        // `close` marks the wrapper completed, so the drop must not record a
        // second error.
        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 1);
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
        assert!(mock.has_metric("opendal_operation_duration_seconds"));
    }

    #[tokio::test]
    async fn test_compose_init_error_preserves_error_and_records_metrics() {
        let mock = MockInterceptor::default();
        let service = build_compose_service(
            mock.clone(),
            MockComposeService::with_compose_error(ErrorKind::NotFound),
        );
        let ctx = OperationContext::default();

        let err = match Service::compose(&service, &ctx, "dst", OpCompose::default()) {
            Ok(_) => panic!("compose init should fail"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::NotFound);

        assert_eq!(
            mock.count_errors_with_kind("opendal_operation_errors_total", ErrorKind::NotFound),
            1
        );
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[tokio::test]
    async fn test_compose_dropped_without_close_decrements_executing() {
        let mock = MockInterceptor::default();
        let service = build_compose_service(
            mock.clone(),
            MockComposeService::with_composer(MockComposer::ok()),
        );
        let ctx = OperationContext::default();

        let mut composer = Service::compose(&service, &ctx, "dst", OpCompose::default()).unwrap();
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 1);

        oio::Compose::compose(&mut composer, "src1", OpRead::default())
            .await
            .unwrap();

        // Dropping an unfinished composer is an aborted operation: the gauge
        // returns to zero and the aborted operation counts once as an
        // unexpected error, matching the writer/deleter contract.
        drop(composer);

        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
        assert_eq!(
            mock.count_errors_with_kind("opendal_operation_errors_total", ErrorKind::Unexpected),
            1
        );
        assert_eq!(mock.get_value_u64("opendal_operation_entries"), Some(1));
        assert!(mock.has_metric("opendal_operation_duration_seconds"));
    }

    #[test]
    fn test_wrapper_cancelled_records_operation_error() {
        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::Read.into_static());
        mock.observe(labels.clone(), MetricValue::OperationExecuting(1));

        let wrapper = MetricsWrapper {
            inner: (),
            interceptor: mock.clone(),
            labels,
            start: Instant::now(),
            size: 0,
            size_known: true,
            expected_size: None,
            completed: false,
        };
        drop(wrapper);

        assert_eq!(mock.count_metric("opendal_operation_errors_total"), 1);
        assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
    }

    #[test]
    fn test_compute_rate() {
        assert_eq!(compute_rate(0, Duration::ZERO), None);
        assert_eq!(compute_rate(1024, Duration::ZERO), None);
        assert_eq!(compute_rate(0, Duration::from_secs(1)), Some(0.0));
        assert_eq!(compute_rate(1024, Duration::from_secs(2)), Some(512.0));
    }

    fn past_instant() -> Instant {
        if let Some(past) = Instant::now().checked_sub(Duration::from_secs(1)) {
            return past;
        }
        let start = Instant::now();
        std::thread::sleep(Duration::from_millis(1));
        start
    }

    #[test]
    fn test_wrapper_zero_duration_skips_non_finite_rates() {
        for (op, size_metric, rate_metric, nonzero_size) in [
            (
                Operation::Read,
                "opendal_operation_bytes",
                "opendal_operation_bytes_rate",
                1024_u64,
            ),
            (
                Operation::List,
                "opendal_operation_entries",
                "opendal_operation_entries_rate",
                10_u64,
            ),
        ] {
            for size in [0_u64, nonzero_size] {
                let mock = MockInterceptor::default();
                let labels = MetricLabels::new(test_info(), op.into_static());
                mock.observe(labels.clone(), MetricValue::OperationExecuting(1));

                let wrapper = MetricsWrapper {
                    inner: (),
                    interceptor: mock.clone(),
                    labels,
                    start: Instant::now() + Duration::from_secs(60),
                    size,
                    size_known: true,
                    expected_size: None,
                    completed: true,
                };
                drop(wrapper);

                assert_eq!(mock.get_value_u64(size_metric), Some(size));
                assert_eq!(
                    mock.get_duration_seconds("opendal_operation_duration_seconds"),
                    Some(Duration::ZERO)
                );
                assert_eq!(mock.get_value_f64(rate_metric), None);
                assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
            }

            let mock = MockInterceptor::default();
            let labels = MetricLabels::new(test_info(), op.into_static());
            mock.observe(labels.clone(), MetricValue::OperationExecuting(1));

            let wrapper = MetricsWrapper {
                inner: (),
                interceptor: mock.clone(),
                labels,
                start: past_instant(),
                size: nonzero_size,
                size_known: true,
                expected_size: None,
                completed: true,
            };
            drop(wrapper);

            let rate = mock.get_value_f64(rate_metric).unwrap();
            assert!(rate.is_finite() && rate > 0.0);
        }

        let mock = MockInterceptor::default();
        let labels = MetricLabels::new(test_info(), Operation::Read.into_static());
        mock.observe(labels.clone(), MetricValue::OperationExecuting(1));

        let wrapper = MetricsWrapper {
            inner: (),
            interceptor: mock.clone(),
            labels,
            start: past_instant(),
            size: 0,
            size_known: true,
            expected_size: None,
            completed: true,
        };
        drop(wrapper);

        assert_eq!(
            mock.get_value_f64("opendal_operation_bytes_rate"),
            Some(0.0)
        );
    }

    #[test]
    fn test_stream_zero_duration_skips_non_finite_rate() {
        for size in [0_u64, 1024_u64] {
            let mock = MockInterceptor::default();
            let labels = test_labels();
            mock.observe(labels.clone(), MetricValue::HttpExecuting(1));

            let s = MetricsStream {
                inner: HttpBody::empty().into_stream(),
                interceptor: mock.clone(),
                labels,
                size,
                expected_size: None,
                start: Instant::now() + Duration::from_secs(60),
                succeeded: true,
                failed: false,
                is_status_error: false,
                polled: true,
            };
            drop(s);

            assert_eq!(
                mock.get_value_u64("opendal_http_response_bytes"),
                Some(size)
            );
            assert_eq!(
                mock.get_duration_seconds("opendal_http_response_duration_seconds"),
                Some(Duration::ZERO)
            );
            assert_eq!(mock.get_value_f64("opendal_http_response_bytes_rate"), None);
            assert_eq!(mock.gauge_value("opendal_http_executing"), 0);
        }

        let mock = MockInterceptor::default();
        let labels = test_labels();
        mock.observe(labels.clone(), MetricValue::HttpExecuting(1));

        let s = MetricsStream {
            inner: HttpBody::empty().into_stream(),
            interceptor: mock.clone(),
            labels,
            size: 1024,
            expected_size: None,
            start: past_instant(),
            succeeded: true,
            failed: false,
            is_status_error: false,
            polled: true,
        };
        drop(s);

        let rate = mock
            .get_value_f64("opendal_http_response_bytes_rate")
            .unwrap();
        assert!(rate.is_finite() && rate > 0.0);
    }

    struct MockWriter {
        copy_from_result: Mutex<Option<Result<()>>>,
    }

    impl MockWriter {
        fn with_copy_from_result(result: Result<()>) -> Self {
            Self {
                copy_from_result: Mutex::new(Some(result)),
            }
        }
    }

    impl oio::Write for MockWriter {
        async fn write(&mut self, _: Buffer) -> Result<()> {
            Ok(())
        }

        async fn copy_from(&mut self, _: &str, _: OpRead, _: BytesRange) -> Result<()> {
            self.copy_from_result
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| {
                    Err(Error::new(
                        ErrorKind::Unsupported,
                        "writer doesn't support native copy",
                    ))
                })
        }

        async fn close(&mut self) -> Result<Metadata> {
            Ok(MetadataBuilder::file(0).build())
        }

        async fn abort(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_writer_copy_from_bounded_range_records_bytes() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mock = MockInterceptor::default();
            let labels = MetricLabels::new(test_info(), Operation::Write.into_static());
            mock.observe(labels.clone(), MetricValue::OperationExecuting(1));

            let mut wrapper = MetricsWrapper::new(
                MockWriter::with_copy_from_result(Ok(())),
                mock.clone(),
                labels,
                Instant::now(),
            );

            oio::Write::copy_from(
                &mut wrapper,
                "src",
                OpRead::default(),
                BytesRange::new(0, Some(16)),
            )
            .await
            .unwrap();
            oio::Write::close(&mut wrapper).await.unwrap();
            drop(wrapper);

            assert_eq!(mock.count_metric("opendal_operation_errors_total"), 0);
            assert_eq!(mock.get_value_u64("opendal_operation_bytes"), Some(16));
            assert!(mock.has_metric("opendal_operation_duration_seconds"));
            assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
        })
        .await
        .unwrap();
    }

    #[derive(Debug)]
    struct MockUnaryErrorService {
        info: ServiceInfo,
    }

    impl Service for MockUnaryErrorService {
        type Reader = ();
        type Writer = ();
        type Lister = ();
        type Deleter = ();
        type Copier = ();
        type Composer = ();

        fn info(&self) -> ServiceInfo {
            self.info.clone()
        }

        fn capability(&self) -> Capability {
            Capability::default()
        }

        fn hints(&self) -> Hints {
            Hints::new()
        }

        async fn create_dir(
            &self,
            _: &OperationContext,
            _: &str,
            _: OpCreateDir,
        ) -> Result<RpCreateDir> {
            Err(Error::new(ErrorKind::PermissionDenied, "create_dir failed"))
        }

        fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn delete(&self, _: &OperationContext) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn list(&self, _: &OperationContext, _: &str, _: OpList) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        fn copy(&self, _: &OperationContext, _: &str, _: &str, _: OpCopy) -> Result<()> {
            Err(Error::new(ErrorKind::Unsupported, "not supported"))
        }

        async fn rename(
            &self,
            _: &OperationContext,
            _: &str,
            _: &str,
            _: OpRename,
        ) -> Result<RpRename> {
            Err(Error::new(ErrorKind::NotFound, "rename failed"))
        }

        async fn restore(&self, _: &OperationContext, _: &str, _: OpRestore) -> Result<RpRestore> {
            Err(Error::new(ErrorKind::Unsupported, "restore failed"))
        }

        async fn stat(&self, _: &OperationContext, _: &str, _: OpStat) -> Result<RpStat> {
            Err(Error::new(ErrorKind::RateLimited, "stat failed"))
        }

        async fn presign(&self, _: &OperationContext, _: &str, _: OpPresign) -> Result<RpPresign> {
            Err(Error::new(ErrorKind::ConditionNotMatch, "presign failed"))
        }
    }

    #[tokio::test]
    async fn test_unary_operation_errors_record_duration() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mock = MockInterceptor::default();
            let inner: Servicer = Arc::new(MockUnaryErrorService { info: test_info() });
            let service = MetricsService {
                info: inner.info(),
                inner,
                interceptor: mock.clone(),
            };
            let ctx = OperationContext::default();

            let err = Service::create_dir(&service, &ctx, "dir/", OpCreateDir::default())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);

            let err = Service::rename(&service, &ctx, "a", "b", OpRename::default())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound);

            let err = Service::restore(&service, &ctx, "a", OpRestore::default())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);

            let err = Service::stat(&service, &ctx, "a", OpStat::default())
                .await
                .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::RateLimited);

            let err = Service::presign(
                &service,
                &ctx,
                "a",
                OpPresign::new(OpRead::default(), Duration::from_secs(60)),
            )
            .await
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);

            assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);

            let observations = mock.observations.lock().unwrap();
            for (op, expected_kind) in [
                (Operation::CreateDir, ErrorKind::PermissionDenied),
                (Operation::Rename, ErrorKind::NotFound),
                (Operation::Restore, ErrorKind::Unsupported),
                (Operation::Stat, ErrorKind::RateLimited),
                (Operation::Presign, ErrorKind::ConditionNotMatch),
            ] {
                let op_name = op.into_static();
                let error_count = observations
                    .iter()
                    .filter(|(l, v)| {
                        l.operation == op_name
                            && l.error == Some(expected_kind)
                            && v.name() == "opendal_operation_errors_total"
                    })
                    .count();
                assert_eq!(error_count, 1, "missing error counter for {op_name}");

                let duration_count = observations
                    .iter()
                    .filter(|(l, v)| {
                        l.operation == op_name
                            && matches!(v, MetricValue::OperationDurationSeconds(_))
                    })
                    .count();
                assert_eq!(
                    duration_count, 1,
                    "missing duration histogram for {op_name}"
                );
            }
            assert!(
                observations
                    .iter()
                    .all(|(labels, _)| labels.http_method.is_none())
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_reader_open_error_records_duration() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mock = MockInterceptor::default();
            let labels = MetricLabels::new(test_info(), Operation::Read.into_static());
            let reader = MetricsReader::new(
                MockRawReader {
                    open_result: Mutex::new(Some(Err(Error::new(
                        ErrorKind::NotFound,
                        "missing object",
                    )))),
                    read_result: Mutex::new(None),
                },
                mock.clone(),
                labels,
            );

            let err = match oio::Read::open(&reader, BytesRange::from(0_u64..5)).await {
                Ok(_) => panic!("open should fail"),
                Err(err) => err,
            };
            assert_eq!(err.kind(), ErrorKind::NotFound);

            assert_eq!(
                mock.count_errors_with_kind("opendal_operation_errors_total", ErrorKind::NotFound),
                1
            );
            assert!(
                mock.get_duration_seconds("opendal_operation_duration_seconds")
                    .is_some()
            );
            assert_eq!(mock.gauge_value("opendal_operation_executing"), 0);
        })
        .await
        .unwrap();
    }
}
