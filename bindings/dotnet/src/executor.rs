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

use std::ffi::c_void;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};
use std::thread::available_parallelism;

use futures::FutureExt;

use crate::error::OpenDALError;
use crate::panic::{catch_panic, catch_panic_async, catch_release_panic};
use crate::result::OpendalExecutorResult;
use crate::utils::config_invalid_error;

static DEFAULT_EXECUTOR: OnceLock<Arc<Executor>> = OnceLock::new();

pub struct Executor {
    runtime: Option<tokio::runtime::Runtime>,
}

impl Executor {
    fn new(threads: usize) -> Result<Self, OpenDALError> {
        if threads == 0 {
            return Err(config_invalid_error(
                "executor threads must be greater than 0",
            ));
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .map_err(|e| {
                OpenDALError::from_opendal_error(
                    opendal::Error::new(
                        opendal::ErrorKind::Unexpected,
                        "failed to create tokio runtime",
                    )
                    .set_source(e),
                )
            })?;

        Ok(Self {
            runtime: Some(runtime),
        })
    }

    fn runtime(&self) -> &tokio::runtime::Runtime {
        self.runtime
            .as_ref()
            .expect("executor runtime is only taken in Drop")
    }

    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime().block_on(future)
    }

    fn spawn<F>(self: &Arc<Self>, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // Keep the executor alive until the spawned future finishes so freeing
        // the caller's handles does not cancel in-flight FFI callbacks. An `async`
        // block would store the future twice.
        let keep_alive = Arc::clone(self);
        self.runtime().spawn(future.inspect(|_| drop(keep_alive)))
    }

    /// Run an operation in the background and pass its result to `callback`.
    ///
    /// The callback runs exactly once, whether or not the operation panics, and
    /// only after the operation has released the operator or stream that it used.
    pub fn spawn_operation<T, R>(
        self: &Arc<Self>,
        callback: extern "C" fn(context: i64, result: R),
        context: i64,
        operation: impl Future<Output = Result<T, OpenDALError>> + Send + 'static,
    ) where
        T: 'static,
        R: From<Result<T, OpenDALError>> + 'static,
    {
        // The callback stays outside the guard, so a panic cannot skip it. An
        // `async` block would store the operation twice here, too.
        self.spawn(
            catch_panic_async(operation).map(move |result| callback(context, result.into())),
        );
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        let Some(runtime) = self.runtime.take() else {
            return;
        };

        // Dropping a Tokio runtime inside an async runtime context panics. Use
        // non-blocking shutdown when the last reference drops on a runtime
        // thread (for example when the final in-flight task finishes or a
        // completion callback frees handles).
        if tokio::runtime::Handle::try_current().is_ok() {
            runtime.shutdown_background();
        } else {
            drop(runtime);
        }
    }
}

fn default_executor() -> Result<Arc<Executor>, OpenDALError> {
    if let Some(executor) = DEFAULT_EXECUTOR.get() {
        return Ok(executor.clone());
    }

    let threads = available_parallelism().map(NonZeroUsize::get).unwrap_or(1);
    let executor = Arc::new(Executor::new(threads)?);

    if DEFAULT_EXECUTOR.set(executor.clone()).is_ok() {
        return Ok(executor);
    }

    if let Some(existing) = DEFAULT_EXECUTOR.get() {
        return Ok(existing.clone());
    }

    Ok(executor)
}

/// Resolve the executor an operator binds at construction.
///
/// # Safety
///
/// `executor` must be either null or a pointer previously returned by
/// `executor_create` that stays alive for the duration of this call. The
/// returned clone keeps the runtime alive on its own afterwards.
pub(crate) unsafe fn executor_or_default(
    executor: *const c_void,
) -> Result<Arc<Executor>, OpenDALError> {
    if executor.is_null() {
        return default_executor();
    }

    // SAFETY: per the contract above the pointer came from `executor_create`'s
    // `Arc::into_raw` and is still alive, so bumping the strong count and
    // rebuilding an owned clone is sound.
    unsafe {
        let executor = executor as *const Executor;
        Arc::increment_strong_count(executor);
        Ok(Arc::from_raw(executor))
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn executor_create(threads: usize) -> OpendalExecutorResult {
    match catch_panic(|| Executor::new(threads)) {
        Ok(executor) => OpendalExecutorResult::ok(Arc::into_raw(Arc::new(executor)) as *mut c_void),
        Err(error) => OpendalExecutorResult::from_error(error),
    }
}

/// # Safety
///
/// - `executor` must be either null or a pointer returned by `executor_create`.
/// - The pointer must not be used after this call.
/// - This function must be called at most once for the same pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn executor_free(executor: *mut c_void) {
    if executor.is_null() {
        return;
    }

    // SAFETY: reclaims the reference handed out by `executor_create`.
    // Operators and in-flight spawned tasks hold their own clones, so work
    // keeps its runtime alive until completion.
    catch_release_panic(|| drop(unsafe { Arc::from_raw(executor as *const Executor) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorCode;
    use crate::result::{OpendalResult, opendal_error_release};
    use std::sync::{Mutex, mpsc};
    use std::time::{Duration, Instant};

    #[test]
    fn spawn_keeps_runtime_alive_after_external_drop() {
        let executor = Arc::new(Executor::new(1).expect("create executor"));
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();

        let handle = executor.spawn(async move {
            started_tx.send(()).expect("signal task started");
            release_rx.await.expect("receive release signal");
            42usize
        });

        started_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("spawned task should start");

        // Drop the caller's last handle while the spawned task is suspended.
        drop(executor);

        release_tx
            .send(())
            .expect("runtime must not cancel in-flight task when caller drops executor");

        let output = futures::executor::block_on(handle).expect(
            "in-flight task must finish without cancellation or panic on final executor drop",
        );
        assert_eq!(output, 42);
    }

    #[test]
    fn operation_completes_exactly_once_with_or_without_a_panic() {
        static COMPLETIONS: Mutex<Vec<(i64, u8, i32)>> = Mutex::new(Vec::new());

        extern "C" fn on_completed(context: i64, result: OpendalResult) {
            let completion = (context, result.error.has_error, result.error.code);
            COMPLETIONS.lock().unwrap().push(completion);
            opendal_error_release(result.error);
        }

        let executor = Arc::new(Executor::new(1).expect("create executor"));
        executor.spawn_operation(on_completed, 1, async { Ok(()) });
        executor.spawn_operation(on_completed, 2, async { panic!("panic on the first poll") });
        executor.spawn_operation(on_completed, 3, async {
            tokio::task::yield_now().await;
            panic!("panic on a later poll")
        });
        executor.spawn_operation(on_completed, 4, async {
            Err(config_invalid_error("ordinary error"))
        });

        // Each operation holds a reference to the executor until it is done.
        let deadline = Instant::now() + Duration::from_secs(30);
        while Arc::strong_count(&executor) > 1 {
            assert!(Instant::now() < deadline, "an operation is still running");
            std::thread::sleep(Duration::from_millis(1));
        }

        let mut completions = COMPLETIONS.lock().unwrap().clone();
        completions.sort_unstable();
        assert_eq!(
            completions,
            [
                (1, 0, 0),
                (2, 1, ErrorCode::Panic as i32),
                (3, 1, ErrorCode::Panic as i32),
                (4, 1, ErrorCode::ConfigInvalid as i32),
            ]
        );
    }

    #[test]
    fn dropping_executor_inside_runtime_does_not_panic() {
        let host = Arc::new(Executor::new(1).expect("create host executor"));
        let target = Arc::new(Executor::new(1).expect("create target executor"));

        let handle = host.spawn(async move {
            drop(target);
        });

        futures::executor::block_on(handle)
            .expect("dropping executor on a Tokio worker thread must not panic");
    }
}
