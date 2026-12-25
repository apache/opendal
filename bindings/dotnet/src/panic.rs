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

//! Panic containment for the FFI boundary.
//!
//! A panic that reaches an `extern "C"` function aborts the process, and a
//! panic in a spawned operation skips its completion callback, which leaves the
//! managed task pending forever. Exports and spawned operations run through
//! these helpers so the caller receives an error instead.
//!
//! A panic can leave a stream or lister half-finished, which is safe: the managed
//! side does not commit a write or continue a listing after an error, and a
//! repeated read panics again, because the core keeps the future that panicked.
//!
//! The helpers see only panics that reach the calling thread or the spawned
//! task. A panic on a thread that a service owns, as in `compfs`, surfaces as
//! whatever that service reports, usually an ordinary error.

use std::any::Any;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};

use futures::FutureExt;

use crate::error::{ErrorCode, OpenDALError};

#[cfg(panic = "abort")]
compile_error!(
    "the .NET binding catches panics at its FFI boundary and requires panic = \"unwind\""
);

/// Run the body of an export and report a panic as its error.
pub fn catch_panic<T>(body: impl FnOnce() -> Result<T, OpenDALError>) -> Result<T, OpenDALError> {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or_else(|payload| Err(panic_error(&*payload)))
}

/// Run a spawned operation and report a panic as its error.
pub fn catch_panic_async<T>(
    operation: impl Future<Output = Result<T, OpenDALError>>,
) -> impl Future<Output = Result<T, OpenDALError>> {
    AssertUnwindSafe(operation)
        .catch_unwind()
        .map(|result| result.unwrap_or_else(|payload| Err(panic_error(&*payload))))
}

/// Run the body of a release export, which has no way to report an error.
///
/// The panic hook has already logged the panic when this discards it.
pub fn catch_release_panic(release: impl FnOnce()) {
    let _ = catch_unwind(AssertUnwindSafe(release));
}

fn panic_error(payload: &(dyn Any + Send)) -> OpenDALError {
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic payload");
    OpenDALError::from_error(ErrorCode::Panic, format!("native code panicked: {message}"))
}
