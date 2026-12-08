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

use std::fmt::{Debug, Formatter};
use std::sync::Arc;

use http::StatusCode;
use opendal_core::raw::{
    Instant, Layer, Operation, Servicer, Timestamp, parse_retry_after, signed_to_duration,
};
use opendal_core::{
    Buffer, Error, ErrorKind, Executor, HttpBody, HttpTransport, HttpTransporter, OperationContext,
    OperatorRegistry, Result,
};

mod bucket;
mod config;
mod service;

use bucket::Bucket;
use config::AimdConfig;
pub use config::AimdLayerBuilder;

/// Register the `aimd` layer with an operator registry.
///
/// Set options under `layer.aimd.*`. `initial_rate`, `min_rate`, `max_rate`,
/// and `additive_increment` accept finite positive numbers. The rates must
/// satisfy `min_rate <= initial_rate <= max_rate`. `decrease_factor` must be
/// greater than zero and less than one. `window` accepts a positive duration
/// such as `500ms` or `PT1S`. `burst` accepts a positive `u32`.
/// Omitted options use the defaults from [`AimdLayer::builder`].
pub fn register_aimd_layer(registry: &OperatorRegistry) {
    registry.register_layer("aimd", |options| {
        let mut builder = AimdLayer::builder();
        let parse_number = |option, value: &str| {
            value.parse::<f64>().map_err(|_| {
                Error::new(ErrorKind::ConfigInvalid, "expected a number")
                    .with_context("option", option)
            })
        };
        if let Some(value) = options.get("initial_rate") {
            builder = builder.initial_rate(parse_number("initial_rate", value)?);
        }
        if let Some(value) = options.get("min_rate") {
            builder = builder.min_rate(parse_number("min_rate", value)?);
        }
        if let Some(value) = options.get("max_rate") {
            builder = builder.max_rate(parse_number("max_rate", value)?);
        }
        if let Some(value) = options.get("decrease_factor") {
            builder = builder.decrease_factor(parse_number("decrease_factor", value)?);
        }
        if let Some(value) = options.get("additive_increment") {
            builder = builder.additive_increment(parse_number("additive_increment", value)?);
        }
        if let Some(value) = options.get("window") {
            builder = builder.window(signed_to_duration(value).map_err(|_| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    "window must be a positive duration",
                )
            })?);
        }
        if let Some(value) = options.get("burst") {
            builder = builder.burst(value.parse().map_err(|_| {
                Error::new(ErrorKind::ConfigInvalid, "burst must be a positive u32")
            })?);
        }
        builder.build()
    });
}

/// Adaptively pace HTTP storage requests using additive increase and
/// multiplicative decrease (AIMD).
///
/// Each request carrying an OpenDAL [`Operation`] consumes one token from its
/// read, write, delete, or list budget. Read and stat share the read budget;
/// create_dir, write, copy, compose, rename, and restore share the write budget.
/// Unmarked requests, presigning, and non-HTTP I/O are not paced.
///
/// A window with an observed [`opendal_core::ErrorKind::RateLimited`] multiplies
/// its rate by `decrease_factor`. Otherwise, a window with HTTP responses adds
/// `additive_increment`. Empty windows leave the rate unchanged. Changes are
/// applied lazily at the next admission or feedback event, at most once per
/// window. Rates remain between `min_rate` and `max_rate`.
///
/// HTTP responses establish activity; service and I/O wrappers observe parsed
/// errors. Feedback can therefore arrive after the corresponding HTTP response
/// and only includes errors propagated to those wrappers. Other errors pass
/// through unchanged and do not trigger a decrease.
/// Feedback is attributed to the enclosing storage operation's budget. A
/// composite operation can also send requests in other categories, such as
/// stat requests during a copy; this layer does not correlate an error with
/// the individual HTTP request that produced it.
///
/// This layer does not retry. Add it before a retry layer so it observes errors
/// from each attempt. Add layers that produce local rate-limit errors, such as
/// a bandwidth throttle, outside it to avoid treating those errors as backend
/// congestion. An inner layer that consumes errors can hide feedback.
/// Add a layer that limits HTTP concurrency before AIMD so queued requests
/// wait for admission before acquiring an HTTP concurrency permit.
///
/// A marked HTTP 429 or 503 response with a usable `Retry-After` pauses new
/// admissions to all four budgets until the deadline. The response is returned
/// immediately, and requests already admitted may finish. A later deadline
/// extends the pause. Each budget resumes admission in FIFO order, and callers
/// can cancel queued requests without spending a token.
///
/// One layer represents one shared quota. Clones share the four budgets and
/// the pause across operators and context replacement. Build separate layers
/// for separate accounts, credentials, or operation-specific quotas, and
/// install them in the HTTP transports used by the corresponding requests.
///
/// A request needs a timer only if it reaches the head of its budget's FIFO
/// queue and still has to wait for a token or for the cooldown to end. AIMD
/// uses the executor from the operator's [`OperationContext`] for that wait.
/// If the executor supplies no timer for that wait, AIMD returns a
/// non-temporary [`opendal_core::ErrorKind::ConfigInvalid`] before consuming
/// a token or reaching the next transport. A queued request that can proceed
/// as soon as it reaches the head needs no timer.
///
/// Pacing happens after the service builds and signs a request. Bound operation
/// duration when queued requests could outlive a backend's signature validity period. This layer
/// limits dispatches to the next transport, not redirects or retries hidden
/// inside that transport. Transport wrappers must forward to their inner
/// transport to preserve pacing.
#[derive(Clone)]
pub struct AimdLayer {
    buckets: Arc<Buckets>,
}

fn monotonic_now() -> Instant {
    // Let native tests drive both the clock and admission timers with Tokio.
    #[cfg(all(test, not(target_family = "wasm")))]
    {
        tokio::time::Instant::now().into_std()
    }
    #[cfg(not(all(test, not(target_family = "wasm"))))]
    {
        Instant::now()
    }
}

impl Debug for AimdLayer {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AimdLayer")
            .field("buckets", &self.buckets)
            .finish_non_exhaustive()
    }
}

impl AimdLayer {
    /// Configure the rates, burst capacity, and feedback window.
    pub fn builder() -> AimdLayerBuilder {
        AimdLayerBuilder::default()
    }
}

impl Default for AimdLayer {
    fn default() -> Self {
        Self::builder()
            .build()
            .expect("default AIMD configuration is valid")
    }
}

impl Layer for AimdLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(service::AimdService {
            inner,
            buckets: self.buckets.clone(),
        })
    }

    fn apply_context(&self, _: Servicer, inner: OperationContext) -> OperationContext {
        inner.with_http_transport(HttpTransporter::new(AimdTransport {
            inner: inner.http_transport().clone(),
            executor: inner.executor().clone(),
            buckets: self.buckets.clone(),
        }))
    }
}

#[derive(Debug)]
struct Buckets {
    read: Arc<Bucket>,
    write: Arc<Bucket>,
    delete: Arc<Bucket>,
    list: Arc<Bucket>,
}

impl Buckets {
    fn for_operation(&self, op: Operation) -> Option<&Arc<Bucket>> {
        match op {
            Operation::Read | Operation::Stat => Some(&self.read),
            Operation::Write
            | Operation::Copy
            | Operation::Compose
            | Operation::Rename
            | Operation::CreateDir
            | Operation::Restore => Some(&self.write),
            Operation::Delete => Some(&self.delete),
            Operation::List => Some(&self.list),
            _ => None,
        }
    }
}

struct AimdTransport {
    inner: HttpTransporter,
    executor: Executor,
    buckets: Arc<Buckets>,
}

impl HttpTransport for AimdTransport {
    async fn fetch(&self, req: http::Request<Buffer>) -> Result<http::Response<HttpBody>> {
        let bucket = req
            .extensions()
            .get::<Operation>()
            .and_then(|op| self.buckets.for_operation(*op));
        let Some(bucket) = bucket else {
            return self.inner.fetch(req).await;
        };
        bucket.acquire(self.executor.inner()).await?;
        let result = self.inner.fetch(req).await;
        if let Ok(response) = &result {
            let retry_after = match response.status() {
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
                    parse_retry_after(response.headers(), Timestamp::now())
                }
                _ => None,
            };
            bucket.complete_http(retry_after);
        }
        result
    }
}

#[cfg(test)]
mod tests;
