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

use magnus::Error;
use magnus::RHash;
use magnus::RModule;
use magnus::Ruby;
use magnus::Value;
use magnus::method;
use magnus::prelude::*;
use magnus::r_hash::ForEach;
use magnus::scan_args::get_kwargs;
use magnus::scan_args::scan_args;

use crate::operator::Operator;
use crate::operator::parse_strict_bool;
use crate::*;

/// @yard
/// Adds retry for temporary failed operations.
///
/// See [`opendal::layers::RetryLayer`] for more information.
#[magnus::wrap(class = "OpenDal::Middleware::Retry")]
struct RetryMiddleware(ocore::layers::RetryLayer);

impl RetryMiddleware {
    fn new() -> Self {
        Self(ocore::layers::RetryLayer::default())
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// Adds concurrent request limit.
///
/// See [`opendal::layers::ConcurrentLimitLayer`] for more information.
#[magnus::wrap(class = "OpenDal::Middleware::ConcurrentLimit")]
struct ConcurrentLimitMiddleware(ocore::layers::ConcurrentLimitLayer);

impl ConcurrentLimitMiddleware {
    fn new(ruby: &Ruby, permits: usize) -> Result<Self, Error> {
        if permits == 0 {
            return Err(Error::new(
                ruby.exception_arg_error(),
                "permits must be greater than 0",
            ));
        }
        Ok(Self(ocore::layers::ConcurrentLimitLayer::new(permits)))
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// Adds a bandwidth rate limiter to the underlying services.
///
/// See [`opendal::layers::ThrottleLayer`] for more information.
#[magnus::wrap(class = "OpenDal::Middleware::Throttle")]
struct ThrottleMiddleware(ocore::layers::ThrottleLayer);

impl ThrottleMiddleware {
    fn new(ruby: &Ruby, bandwidth: u32, burst: u32) -> Result<Self, Error> {
        if bandwidth == 0 {
            return Err(Error::new(
                ruby.exception_arg_error(),
                "bandwidth must be greater than 0",
            ));
        }
        if burst == 0 {
            return Err(Error::new(
                ruby.exception_arg_error(),
                "burst must be greater than 0",
            ));
        }
        Ok(Self(ocore::layers::ThrottleLayer::new(bandwidth, burst)))
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

fn parse_duration(ruby: &Ruby, val: f64) -> Result<Duration, Error> {
    Duration::try_from_secs_f64(val).map_err(|e| {
        Error::new(
            ruby.exception_arg_error(),
            format!("invalid float duration: {e}"),
        )
    })
}

/// @yard
/// Adds timeout for every operation to avoid slow or unexpected hang operations.
///
/// See [`opendal::layers::TimeoutLayer`] for more information.
#[magnus::wrap(class = "OpenDal::Middleware::Timeout")]
struct TimeoutMiddleware(ocore::layers::TimeoutLayer);

impl TimeoutMiddleware {
    fn new(ruby: &Ruby, timeout: f64, io_timeout: f64) -> Result<Self, Error> {
        let layer = ocore::layers::TimeoutLayer::new()
            .with_timeout(parse_duration(ruby, timeout)?)
            .with_io_timeout(parse_duration(ruby, io_timeout)?);
        Ok(Self(layer))
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// Requests fast write checksums and verifies supported whole-object read
/// checksums when available. Apply after Retry to verify a resumed read.
///
/// Use `Checksum.new(require_read: true, require_write: true)` to reject
/// missing read checksums and unsupported write checksums. Both keywords
/// default to false. Partial reads are exempt.
#[magnus::wrap(class = "OpenDal::Middleware::Checksum")]
struct ChecksumMiddleware(ocore::layers::ChecksumLayer);

impl ChecksumMiddleware {
    fn new(ruby: &Ruby, args: &[Value]) -> Result<Self, Error> {
        let args = scan_args::<(), (), (), (), _, ()>(args)?;
        let kwargs = get_kwargs::<_, (), (Option<Value>, Option<Value>), ()>(
            args.keywords,
            &[],
            &["require_read", "require_write"],
        )?;
        let (require_read, require_write) = kwargs.optional;
        let mut layer = ocore::layers::ChecksumLayer::new();
        if let Some(value) = require_read {
            layer = layer.with_require_read(parse_strict_bool(ruby, value, "require_read")?);
        }
        if let Some(value) = require_write {
            layer = layer.with_require_write(parse_strict_bool(ruby, value, "require_write")?);
        }
        Ok(Self(layer))
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// `Hedge.new(delay)` starts one extra attempt if a stat or read request
/// is still pending after `delay` seconds. Both attempts can incur charges.
/// Apply before Timeout and Retry.
#[magnus::wrap(class = "OpenDal::Middleware::Hedge")]
struct HedgeMiddleware(ocore::layers::HedgeLayer);

impl HedgeMiddleware {
    fn new(ruby: &Ruby, delay: f64) -> Result<Self, Error> {
        Ok(Self(
            ocore::layers::HedgeLayer::new().with_delay(parse_duration(ruby, delay)?),
        ))
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// `ImmutableIndex.new(paths)` copies an array of relative paths and uses
/// it for all listings. End directory paths with a slash. Writes and
/// deletes do not update the index. Other operations use the service.
#[magnus::wrap(class = "OpenDal::Middleware::ImmutableIndex")]
struct ImmutableIndexMiddleware(ocore::layers::ImmutableIndexLayer);

impl ImmutableIndexMiddleware {
    fn new(paths: Vec<String>) -> Self {
        let mut layer = ocore::layers::ImmutableIndexLayer::new();
        layer.extend_iter(paths);
        Self(layer)
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// `MimeGuess.new` fills in missing content types on write and stat from
/// the file extension. Unknown extensions leave the content type unset.
#[magnus::wrap(class = "OpenDal::Middleware::MimeGuess")]
struct MimeGuessMiddleware(ocore::layers::MimeGuessLayer);

impl MimeGuessMiddleware {
    fn new() -> Self {
        Self(ocore::layers::MimeGuessLayer::new())
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// `Route.new(routes)` takes a hash of glob strings to operators. The first
/// matching pattern wins. Unmatched paths use the wrapped operator.
/// Copy and rename select the source route. Listings use one operator.
#[magnus::wrap(class = "OpenDal::Middleware::Route")]
struct RouteMiddleware(ocore::layers::RouteLayer);

impl RouteMiddleware {
    fn new(ruby: &Ruby, routes: RHash) -> Result<Self, Error> {
        let mut builder = ocore::layers::RouteLayer::builder();
        routes.foreach(|pattern: String, target: &Operator| {
            builder = std::mem::take(&mut builder).route(pattern, target.async_op.clone());
            Ok(ForEach::Continue)
        })?;
        builder
            .build()
            .map(Self)
            .map_err(|err| Error::new(ruby.exception_arg_error(), err.to_string()))
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

/// @yard
/// `SanityCheck.new` raises RuntimeError when a listing repeats a path.
/// It keeps track of every path seen during that listing.
#[magnus::wrap(class = "OpenDal::Middleware::SanityCheck")]
struct SanityCheckMiddleware(ocore::layers::SanityCheckLayer);

impl SanityCheckMiddleware {
    fn new() -> Self {
        Self(ocore::layers::SanityCheckLayer)
    }

    fn apply_to(&self, operator: &Operator) -> Operator {
        Operator::from_operator(operator.async_op.clone().layer(self.0.clone()))
    }
}

pub fn include(ruby: &Ruby, middleware_module: &RModule) -> Result<(), Error> {
    let retry = middleware_module.define_class("Retry", ruby.class_object())?;
    retry.define_singleton_method("new", function!(RetryMiddleware::new, 0))?;
    retry.define_method("apply_to", method!(RetryMiddleware::apply_to, 1))?;

    let concurrent_limit =
        middleware_module.define_class("ConcurrentLimit", ruby.class_object())?;
    concurrent_limit
        .define_singleton_method("new", function!(ConcurrentLimitMiddleware::new, 1))?;
    concurrent_limit.define_method("apply_to", method!(ConcurrentLimitMiddleware::apply_to, 1))?;

    let throttle_middleware = middleware_module.define_class("Throttle", ruby.class_object())?;
    throttle_middleware.define_singleton_method("new", function!(ThrottleMiddleware::new, 2))?;
    throttle_middleware.define_method("apply_to", method!(ThrottleMiddleware::apply_to, 1))?;

    let timeout_middleware = middleware_module.define_class("Timeout", ruby.class_object())?;
    timeout_middleware.define_singleton_method("new", function!(TimeoutMiddleware::new, 2))?;
    timeout_middleware.define_method("apply_to", method!(TimeoutMiddleware::apply_to, 1))?;

    let checksum = middleware_module.define_class("Checksum", ruby.class_object())?;
    checksum.define_singleton_method("new", function!(ChecksumMiddleware::new, -1))?;
    checksum.define_method("apply_to", method!(ChecksumMiddleware::apply_to, 1))?;

    let hedge = middleware_module.define_class("Hedge", ruby.class_object())?;
    hedge.define_singleton_method("new", function!(HedgeMiddleware::new, 1))?;
    hedge.define_method("apply_to", method!(HedgeMiddleware::apply_to, 1))?;

    let immutable_index = middleware_module.define_class("ImmutableIndex", ruby.class_object())?;
    immutable_index.define_singleton_method("new", function!(ImmutableIndexMiddleware::new, 1))?;
    immutable_index.define_method("apply_to", method!(ImmutableIndexMiddleware::apply_to, 1))?;

    let mime_guess = middleware_module.define_class("MimeGuess", ruby.class_object())?;
    mime_guess.define_singleton_method("new", function!(MimeGuessMiddleware::new, 0))?;
    mime_guess.define_method("apply_to", method!(MimeGuessMiddleware::apply_to, 1))?;

    let route = middleware_module.define_class("Route", ruby.class_object())?;
    route.define_singleton_method("new", function!(RouteMiddleware::new, 1))?;
    route.define_method("apply_to", method!(RouteMiddleware::apply_to, 1))?;

    let sanity_check = middleware_module.define_class("SanityCheck", ruby.class_object())?;
    sanity_check.define_singleton_method("new", function!(SanityCheckMiddleware::new, 0))?;
    sanity_check.define_method("apply_to", method!(SanityCheckMiddleware::apply_to, 1))?;

    Ok(())
}
