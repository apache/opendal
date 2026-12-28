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

use std::fmt;
use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use napi::bindgen_prelude::Either;
use napi::bindgen_prelude::Env;
use napi::bindgen_prelude::Error;
use napi::bindgen_prelude::External;
use napi::bindgen_prelude::Function;
use napi::bindgen_prelude::Result;
use napi::bindgen_prelude::Status;
use napi::bindgen_prelude::Unknown;
use napi::threadsafe_function::ThreadsafeFunction;
use napi::threadsafe_function::ThreadsafeFunctionCallMode;
use opendal::raw::Operation;
use opendal::raw::ServiceInfo;
use url::Url;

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

const MAX_LOG_EVENT_QUEUE: usize = 1024;

/// Severity of a logging event.
#[napi(string_enum = "lowercase")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogLevel {
    /// Normal operation lifecycle events.
    Debug,
    /// Expected errors.
    Warn,
    /// Unexpected errors.
    Error,
}

impl LogLevel {
    fn as_str(self) -> &'static str {
        match self {
            LogLevel::Debug => "debug",
            LogLevel::Warn => "warn",
            LogLevel::Error => "error",
        }
    }

    fn rank(self) -> u8 {
        match self {
            LogLevel::Error => 0,
            LogLevel::Warn => 1,
            LogLevel::Debug => 2,
        }
    }

    /// Whether an event of severity `self` passes a minimum `threshold`.
    fn passes(self, threshold: LogLevel) -> bool {
        self.rank() <= threshold.rank()
    }
}

/// A structured, redacted operation logging event.
#[napi(object)]
#[derive(Clone, Debug)]
pub struct LogEvent {
    /// Event severity: `debug`, `warn`, or `error`.
    #[napi(ts_type = "'debug' | 'warn' | 'error'")]
    pub level: LogLevel,
    /// Scheme of the service that handled the operation.
    pub service: String,
    /// Name of the service that handled the operation.
    pub name: String,
    /// Operation name, such as `read` or `write`.
    pub operation: String,
    /// Event message, such as `started`, `finished`, or `failed`.
    pub message: String,
    /// Error kind when the event reports a failed operation.
    pub error_kind: Option<crate::error_kind::ErrorKind>,
}

/// Options for [`LoggingLayer`].
#[napi(object, object_to_js = false)]
pub struct LoggingLayerOptions<'a> {
    /// Called on the Node.js event loop for each operation event at or above `level`.
    ///
    /// Events carry only structured, redacted fields: object paths and raw
    /// errors or context are never forwarded.
    #[napi(ts_type = "(event: LogEvent) => void")]
    pub on_log: Option<Function<'a, LogEvent, Unknown<'static>>>,
    /// Minimum severity to emit: `debug`, `warn`, or `error`. Defaults to `debug`.
    #[napi(ts_type = "LogLevel | 'debug' | 'warn' | 'error'")]
    pub level: Option<LogLevel>,
    /// Write formatted events to a standalone sink.
    ///
    /// `true` or `'stderr'` writes to stderr, which is the default target.
    /// A `file:///path` URL appends to that file.
    #[napi(ts_type = "boolean | 'stderr' | `file://${string}`")]
    pub output: Option<Either<bool, String>>,
}

type LogCallback = ThreadsafeFunction<
    LogEvent,
    Unknown<'static>,
    LogEvent,
    Status,
    false,
    true,
    MAX_LOG_EVENT_QUEUE,
>;

#[derive(Clone)]
enum LogOutput {
    Stderr,
    File(Arc<Mutex<std::fs::File>>),
}

impl LogOutput {
    fn parse(output: Option<Either<bool, String>>) -> Result<Option<Self>> {
        match output {
            None => Ok(None),
            Some(Either::A(false)) => Ok(None),
            Some(Either::A(true)) => Ok(Some(Self::Stderr)),
            Some(Either::B(target)) if target == "stderr" => Ok(Some(Self::Stderr)),
            Some(Either::B(target)) => {
                let path = Url::parse(&target)
                    .ok()
                    .filter(|url| url.scheme() == "file")
                    .and_then(|url| url.to_file_path().ok())
                    .ok_or_else(|| {
                        Error::new(
                            Status::InvalidArg,
                            format!(
                                "output must be true, 'stderr', or a file:// URL, got '{target}'"
                            ),
                        )
                    })?;
                let file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .map_err(|err| {
                        Error::new(
                            Status::InvalidArg,
                            format!("failed to open logging output '{target}': {err}"),
                        )
                    })?;
                Ok(Some(Self::File(Arc::new(Mutex::new(file)))))
            }
        }
    }

    fn write(&self, event: &LogEvent) {
        let mut line = format!(
            "[{}] service={} name={}: {} {}",
            event.level.as_str(),
            event.service,
            event.name,
            event.operation,
            event.message,
        );
        if let Some(kind) = event.error_kind {
            line.push_str(&format!(" error_kind={kind:?}"));
        }
        match self {
            Self::Stderr => {
                let _ = writeln!(std::io::stderr().lock(), "{line}");
            }
            Self::File(file) => {
                if let Ok(mut file) = file.lock() {
                    let _ = writeln!(file, "{line}");
                    let _ = file.flush();
                }
            }
        }
    }
}

#[derive(Clone)]
struct NodeLoggingInterceptor {
    on_log: Option<Arc<LogCallback>>,
    level: LogLevel,
    output: Option<LogOutput>,
}

impl fmt::Debug for NodeLoggingInterceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeLoggingInterceptor")
            .field("has_on_log", &self.on_log.is_some())
            .field("level", &self.level)
            .field("has_output", &self.output.is_some())
            .finish()
    }
}

impl opendal::layers::LoggingInterceptor for NodeLoggingInterceptor {
    fn log(
        &self,
        info: &ServiceInfo,
        operation: Operation,
        _context: &[(&str, &str)],
        message: &str,
        err: Option<&opendal::Error>,
    ) {
        let level = match err {
            Some(err) if err.kind() == opendal::ErrorKind::Unexpected => LogLevel::Error,
            Some(_) => LogLevel::Warn,
            None => LogLevel::Debug,
        };
        if !level.passes(self.level) {
            return;
        }
        let event = LogEvent {
            level,
            service: info.scheme().to_string(),
            name: info.name().to_string(),
            operation: operation.into_static().to_string(),
            message: message.to_string(),
            error_kind: err.map(|err| err.kind().into()),
        };
        if let Some(on_log) = &self.on_log {
            let _ = on_log.call(event.clone(), ThreadsafeFunctionCallMode::NonBlocking);
        }
        if let Some(output) = &self.output {
            output.write(&event);
        }
    }
}

impl From<opendal::ErrorKind> for crate::error_kind::ErrorKind {
    fn from(kind: opendal::ErrorKind) -> Self {
        match kind {
            opendal::ErrorKind::Unexpected => Self::Unexpected,
            opendal::ErrorKind::Unsupported => Self::Unsupported,
            opendal::ErrorKind::ConfigInvalid => Self::ConfigInvalid,
            opendal::ErrorKind::NotFound => Self::NotFound,
            opendal::ErrorKind::PermissionDenied => Self::PermissionDenied,
            opendal::ErrorKind::IsADirectory => Self::IsADirectory,
            opendal::ErrorKind::NotADirectory => Self::NotADirectory,
            opendal::ErrorKind::AlreadyExists => Self::AlreadyExists,
            opendal::ErrorKind::RateLimited => Self::RateLimited,
            opendal::ErrorKind::IsSameFile => Self::IsSameFile,
            opendal::ErrorKind::ConditionNotMatch => Self::ConditionNotMatch,
            opendal::ErrorKind::RangeNotSatisfied => Self::RangeNotSatisfied,
            opendal::ErrorKind::Conflict => Self::Conflict,
            opendal::ErrorKind::ChecksumMismatch => Self::ChecksumMismatch,
            _ => Self::Unexpected,
        }
    }
}

impl NodeLayer for opendal::layers::LoggingLayer<NodeLoggingInterceptor> {
    fn layer(&self, op: opendal::Operator) -> opendal::Operator {
        op.layer(self.clone())
    }
}

/// Records storage operation events as structured, redacted JavaScript objects.
///
/// Without options, `new LoggingLayer()` is silent. Pass `onLog` to receive
/// operation events, `output` to write formatted events to stderr or a file,
/// and `level` to filter out lower-severity events before they are enqueued.
///
/// Events include `level`, `service`, `name`, `operation`, `message`, and
/// `errorKind` when the operation failed. Object paths, raw errors, and raw
/// context are never forwarded.
///
/// Callback delivery is non-blocking and drops events when its bounded queue
/// is full. The callback does not keep the Node.js event loop alive.
///
/// Only storage operation events are forwarded. Outbound HTTP events remain on
/// the core Rust logging path until HTTP logging hooks are available.
///
/// # Examples
///
/// ```javascript
/// import { Operator, LoggingLayer } from 'opendal'
///
/// const op = new Operator('memory')
/// const logging = new LoggingLayer({
///   level: 'debug',
///   onLog(event) {
///     console.log(event.level, event.operation, event.message, event.errorKind)
///   },
/// })
///
/// const loggedOp = op.layer(logging.build())
/// await loggedOp.write('hello.txt', 'Hello, World!')
/// ```
#[napi]
pub struct LoggingLayer {
    on_log: Option<Arc<LogCallback>>,
    level: LogLevel,
    output: Option<LogOutput>,
}

#[napi]
impl LoggingLayer {
    /// Create a new LoggingLayer from optional `{ onLog, level, output }` options.
    #[napi(constructor)]
    pub fn new(options: Option<LoggingLayerOptions<'_>>) -> Result<Self> {
        let options = options.unwrap_or(LoggingLayerOptions {
            on_log: None,
            level: None,
            output: None,
        });
        let output = LogOutput::parse(options.output)?;
        let on_log = options
            .on_log
            .map(|on_log| {
                on_log
                    .build_threadsafe_function::<LogEvent>()
                    .weak::<true>()
                    .max_queue_size::<MAX_LOG_EVENT_QUEUE>()
                    .build_callback(|ctx| Ok(ctx.value))
                    .map(Arc::new)
            })
            .transpose()?;

        Ok(Self {
            on_log,
            level: options.level.unwrap_or(LogLevel::Debug),
            output,
        })
    }

    #[napi]
    pub fn build(&self) -> External<Layer> {
        let l = opendal::layers::LoggingLayer::new(NodeLoggingInterceptor {
            on_log: self.on_log.clone(),
            level: self.level,
            output: self.output.clone(),
        });
        External::new(Layer { inner: Box::new(l) })
    }
}

impl Default for LoggingLayer {
    fn default() -> Self {
        Self {
            on_log: None,
            level: LogLevel::Debug,
            output: None,
        }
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
