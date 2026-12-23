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

use std::sync::Once;
use std::time::Duration;

use napi::bindgen_prelude::Env;
use napi::bindgen_prelude::Error;
use napi::bindgen_prelude::External;
use napi::bindgen_prelude::Result;
use napi::bindgen_prelude::Status;

use crate::validate::duration_from_millis;
use tokio::sync::Semaphore;

pub trait NodeLayer: Send + Sync {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator;
}

/// A public layer wrapper
#[napi]
pub struct Layer {
    pub(crate) inner: Box<dyn NodeLayer>,
}

impl NodeLayer for opendal::layers::RetryLayer {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator {
        op.layer(self.clone())
    }
}

impl NodeLayer for opendal::layers::CapabilityOverrideLayer {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator {
        op.layer(self.clone())
    }
}

/// Capability override layer
///
/// Override the capabilities and storage hints exposed by an operator.
#[napi]
pub struct CapabilityOverrideLayer {
    overrides: String,
}

#[napi]
impl CapabilityOverrideLayer {
    /// Create a new CapabilityOverrideLayer from capability override entries.
    #[napi(constructor)]
    pub fn new(overrides: String) -> Self {
        Self { overrides }
    }

    #[napi]
    pub fn build(&self, env: &Env) -> Result<External<Layer>> {
        let l = opendal::layers::CapabilityOverrideLayer::from_overrides(&self.overrides)
            .map_err(crate::error::format_napi_error(env))?;

        Ok(External::new(Layer { inner: Box::new(l) }))
    }
}

/// Retries operations that OpenDAL identifies as having failed temporarily.
///
/// For `write()` and `writeSync()`, retries happen at individual steps such as
/// opening the writer, writing data, and closing the writer.
///
/// When retries run out, the operation fails with a JavaScript `Error`.
///
/// # Examples
///
/// ```javascript
/// import { Operator, RetryLayer } from 'opendal'
///
/// const op = new Operator('memory')
/// const retry = new RetryLayer()
/// retry.maxTimes = 3
/// retry.jitter = true
///
/// const retryingOp = op.layer(retry.build())
/// await retryingOp.write('hello.txt', 'Hello, World!')
/// console.log((await retryingOp.read('hello.txt')).toString())
/// ```
#[derive(Default)]
#[napi]
pub struct RetryLayer {
    jitter: bool,
    max_times: Option<u32>,
    factor: Option<f32>,
    max_delay: Option<Duration>,
    min_delay: Option<Duration>,
}

#[napi]
impl RetryLayer {
    #[napi(constructor)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a random amount between zero and the current base delay to each retry's delay.
    /// This can make the total delay exceed `maxDelay`.
    #[napi(setter)]
    pub fn jitter(&mut self, v: bool) {
        self.jitter = v;
    }

    /// Set the maximum number of retries after the first attempt. Use `0` to disable retries.
    #[napi(setter)]
    pub fn max_times(&mut self, v: u32) {
        self.max_times = Some(v);
    }

    /// Set the multiplier between retry delays.
    #[napi(setter)]
    pub fn factor(&mut self, v: f64) {
        self.factor = Some(v as f32);
    }

    /// Set the exponential backoff cap in milliseconds, before jitter.
    #[napi(setter)]
    pub fn max_delay(&mut self, v: f64) {
        self.max_delay = Some(duration_from_millis(v));
    }

    /// Set the starting delay for exponential backoff in milliseconds.
    #[napi(setter)]
    pub fn min_delay(&mut self, v: f64) {
        self.min_delay = Some(duration_from_millis(v));
    }

    #[napi]
    pub fn build(&self) -> External<Layer> {
        let mut l = opendal::layers::RetryLayer::default();
        if self.jitter {
            l = l.with_jitter();
        }
        if let Some(max_times) = self.max_times {
            l = l.with_max_times(max_times as usize);
        }
        if let Some(factor) = self.factor {
            l = l.with_factor(factor);
        }
        if let Some(max_delay) = self.max_delay {
            l = l.with_max_delay(max_delay);
        }
        if let Some(min_delay) = self.min_delay {
            l = l.with_min_delay(min_delay);
        }

        External::new(Layer { inner: Box::new(l) })
    }
}

impl NodeLayer for opendal::layers::ConcurrentLimitLayer {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator {
        op.layer(self.clone())
    }
}

fn parse_permits(value: i64, field: &str) -> Result<usize> {
    let permits = usize::try_from(value).ok();
    match permits {
        Some(permits) if (1..=Semaphore::MAX_PERMITS).contains(&permits) => Ok(permits),
        _ => Err(Error::new(
            Status::InvalidArg,
            format!("{field} must be between 1 and {}", Semaphore::MAX_PERMITS),
        )),
    }
}

/// Limits concurrent storage operations and, optionally, concurrent HTTP requests.
///
/// Passing the same built layer to multiple `Operator.layer()` calls shares its
/// limits across those operators. Calling `build()` again creates independent
/// limits.
///
/// # Examples
///
/// ```javascript
/// import { Operator, ConcurrentLimitLayer } from 'opendal'
///
/// const op = new Operator('memory')
/// const limit = new ConcurrentLimitLayer(1024)
/// limit.httpPermits = 512
///
/// const limitedOp = op.layer(limit.build())
/// await limitedOp.write('hello.txt', 'Hello, World!')
/// console.log((await limitedOp.read('hello.txt')).toString())
/// ```
#[napi]
pub struct ConcurrentLimitLayer {
    permits: usize,
    http_permits: Option<usize>,
}

#[napi]
impl ConcurrentLimitLayer {
    /// Create a `ConcurrentLimitLayer` with the maximum number of concurrent storage operations.
    ///
    /// Throws an error if `permits` is less than `1` or exceeds the supported permit limit.
    #[napi(constructor)]
    pub fn new(permits: i64) -> Result<Self> {
        Ok(Self {
            permits: parse_permits(permits, "permits")?,
            http_permits: None,
        })
    }

    /// Set the maximum number of concurrent HTTP requests, independent of `permits`.
    ///
    /// Throws an error if `v` is less than `1` or exceeds the supported permit limit.
    #[napi(setter)]
    pub fn http_permits(&mut self, v: i64) -> Result<()> {
        self.http_permits = Some(parse_permits(v, "httpPermits")?);
        Ok(())
    }

    /// Build a layer for `Operator.layer()`.
    #[napi]
    pub fn build(&self) -> External<Layer> {
        let mut l = opendal::layers::ConcurrentLimitLayer::new(self.permits);

        if let Some(http_permits) = self.http_permits {
            l = l.with_http_concurrent_limit(http_permits);
        }

        External::new(Layer { inner: Box::new(l) })
    }
}

impl NodeLayer for opendal::layers::TimeoutLayer {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator {
        op.layer(self.clone())
    }
}

/// Sets deadlines for control operations and individual I/O steps.
///
/// `timeout` applies to control operations such as `stat()` and `rename()`.
/// `ioTimeout` applies to each I/O step in operations such as `read()`, `write()`
/// and `delete()`. For example, writing data and closing the writer each get
/// their own deadline.
///
/// # Examples
///
/// ```javascript
/// import { Operator, TimeoutLayer } from 'opendal'
///
/// const op = new Operator('memory')
/// const timeout = new TimeoutLayer()
/// timeout.timeout = 10000
/// timeout.ioTimeout = 3000
///
/// const timedOp = op.layer(timeout.build())
/// await timedOp.write('hello.txt', 'Hello, World!')
/// await timedOp.stat('hello.txt')
/// await timedOp.delete('hello.txt')
/// ```
#[derive(Default)]
#[napi]
pub struct TimeoutLayer {
    timeout: Option<Duration>,
    io_timeout: Option<Duration>,
}

#[napi]
impl TimeoutLayer {
    #[napi(constructor)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the timeout for control operations in milliseconds. Defaults to 60000.
    #[napi(setter)]
    pub fn timeout(&mut self, v: f64) {
        self.timeout = Some(duration_from_millis(v));
    }

    /// Set the timeout for each I/O step in milliseconds. Defaults to 10000.
    #[napi(setter)]
    pub fn io_timeout(&mut self, v: f64) {
        self.io_timeout = Some(duration_from_millis(v));
    }

    #[napi]
    pub fn build(&self) -> External<Layer> {
        let mut l = opendal::layers::TimeoutLayer::default();

        if let Some(timeout) = self.timeout {
            l = l.with_timeout(timeout);
        }
        if let Some(io_timeout) = self.io_timeout {
            l = l.with_io_timeout(io_timeout);
        }

        External::new(Layer { inner: Box::new(l) })
    }
}

impl NodeLayer for opendal::layers::LoggingLayer {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator {
        op.layer(opendal::layers::LoggingLayer::default())
    }
}

/// Records storage operations and outbound HTTP requests through Rust's `log` facade.
///
/// Constructing the first `LoggingLayer` installs an `env_logger` backend that
/// writes to stderr and reads `RUST_LOG`. If a Rust `log` logger is already
/// installed, it is left in place.
///
/// # Logging
///
/// - OpenDAL emits structured logs through `opendal::services` and `opendal::services::http`.
/// - Operations log `started` on entry and record lifecycle and outcome events
///   (such as `finished`, `succeeded`, or `failed`).
/// - Normal operation events log at `Debug`, expected errors log at `Warn`,
///   and unexpected errors log at `Error`.
///
/// By default, only `Error` records are emitted. To change the log level, set
/// `RUST_LOG` before constructing `LoggingLayer`:
///
/// ```shell
/// RUST_LOG=debug node app.js
/// ```
///
/// # Examples
///
/// ```javascript
/// import { Operator, LoggingLayer } from 'opendal'
///
/// const op = new Operator('memory')
/// const logging = new LoggingLayer()
///
/// const loggedOp = op.layer(logging.build())
/// await loggedOp.write('hello.txt', 'Hello, World!')
/// console.log((await loggedOp.read('hello.txt')).toString())
/// ```
#[napi]
pub struct LoggingLayer;

impl Default for LoggingLayer {
    fn default() -> Self {
        Self::new()
    }
}

#[napi]
impl LoggingLayer {
    #[napi(constructor)]
    pub fn new() -> Self {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            let _ = env_logger::Builder::from_default_env().try_init();
        });
        Self
    }

    #[napi]
    pub fn build(&self) -> External<Layer> {
        let l = opendal::layers::LoggingLayer::default();
        External::new(Layer { inner: Box::new(l) })
    }
}

impl NodeLayer for opendal::layers::ThrottleLayer {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator {
        op.layer(self.clone())
    }
}

/// Limits read and write bandwidth using the Generic Cell Rate Algorithm (GCRA).
///
/// Streaming reads acquire quota as they deliver bytes. The underlying request
/// can start before that quota is available. An exact range request from a
/// chunked read or a write buffer fails with a rate limit error if it exceeds
/// `burst`.
///
/// Passing the same built layer to multiple `Operator.layer()` calls shares its
/// rate limiter across those operators. Calling `build()` again creates an
/// independent rate limiter.
///
/// # Examples
///
/// This example limits bandwidth to 10 KiB/s and burst size to 10 MiB.
///
/// ```javascript
/// import { Operator, ThrottleLayer } from 'opendal'
///
/// const op = new Operator('memory')
/// const throttle = new ThrottleLayer(10 * 1024, 10 * 1024 * 1024)
///
/// const throttledOp = op.layer(throttle.build())
/// await throttledOp.write('hello.txt', 'Hello, World!')
/// console.log((await throttledOp.read('hello.txt')).toString())
/// ```
#[napi]
pub struct ThrottleLayer {
    bandwidth: u32,
    burst: u32,
}

#[napi]
impl ThrottleLayer {
    /// Create a `ThrottleLayer` with `bandwidth` in bytes per second and `burst` in bytes.
    ///
    /// `burst` is the maximum number of bytes for a single quota acquisition.
    /// Throws an error if `bandwidth` or `burst` converts to `0` as an unsigned 32-bit integer.
    #[napi(constructor)]
    pub fn new(bandwidth: u32, burst: u32) -> Result<Self> {
        if bandwidth == 0 {
            return Err(Error::new(
                Status::InvalidArg,
                "bandwidth must be greater than 0",
            ));
        }
        if burst == 0 {
            return Err(Error::new(
                Status::InvalidArg,
                "burst must be greater than 0",
            ));
        }

        Ok(Self { bandwidth, burst })
    }

    #[napi]
    pub fn build(&self) -> External<Layer> {
        let l = opendal::layers::ThrottleLayer::new(self.bandwidth, self.burst);
        External::new(Layer { inner: Box::new(l) })
    }
}
