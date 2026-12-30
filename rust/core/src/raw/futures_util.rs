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

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;

use asyncband::mutex::Mutex;

use crate::*;

/// A pinned, boxed future that can be sent between threads.
#[cfg(not(target_arch = "wasm32"))]
pub type BoxedFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;
/// A pinned, boxed future that can run on the local thread.
#[cfg(target_arch = "wasm32")]
pub type BoxedFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + 'a>>;

/// A pinned, boxed `'static` future that can be sent between threads.
#[cfg(not(target_arch = "wasm32"))]
pub type BoxedStaticFuture<T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'static>>;
/// A pinned, boxed `'static` future that can run on the local thread.
#[cfg(target_arch = "wasm32")]
pub type BoxedStaticFuture<T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + 'static>>;

/// Return the operation's output if ready, preferring it when both futures are ready.
pub(crate) async fn race_timeout<F: Future>(
    fut: F,
    mut timeout: BoxedStaticFuture<()>,
) -> Option<F::Output> {
    let mut fut = std::pin::pin!(fut);
    std::future::poll_fn(|cx| {
        if let Poll::Ready(output) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }
        timeout.as_mut().poll(cx).map(|()| None)
    })
    .await
}

/// MaybeSend is a marker to determine whether a type is `Send` or not.
/// We use this trait to wrap the `Send` requirement for wasm32 target.
///
/// # Safety
///
/// [`MaybeSend`] is equivalent to `Send` on non-wasm32 target.
/// And it's empty trait on wasm32 target to indicate that a type is not `Send`.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSend: Send {}

/// MaybeSend is a marker to determine whether a type is `Send` or not.
/// We use this trait to wrap the `Send` requirement for wasm32 target.
///
/// # Safety
///
/// [`MaybeSend`] is equivalent to `Send` on non-wasm32 target.
/// And it's empty trait on wasm32 target to indicate that a type is not `Send`.
#[cfg(target_arch = "wasm32")]
pub trait MaybeSend {}

#[cfg(not(target_arch = "wasm32"))]
impl<T: Send> MaybeSend for T {}
#[cfg(target_arch = "wasm32")]
impl<T> MaybeSend for T {}

/// ConcurrentTasks executes tasks concurrently and collects outputs in submission order.
///
/// Submit inputs with [`Self::execute`] and collect outputs with [`Self::next`].
/// The queue owns the task handles and tracks their completion for concurrency control.
///
/// ConcurrentTasks has two generic types:
///
/// - `I` represents the input type of the task.
/// - `O` represents the output type of the task.
///
/// The queue leaves the front task in place while awaiting it. If the caller
/// stops polling before the task completes, the next call can resume waiting
/// without canceling the task. On a temporary error, the queue retains the
/// failed input at the front. It resubmits that input when the caller next
/// tries to collect the front.
pub struct ConcurrentTasks<I, O> {
    /// The executor to execute the tasks.
    ///
    /// If user doesn't provide an executor, the tasks will be executed with the default executor.
    executor: Executor,
    /// The factory to create the task.
    ///
    /// Caller of ConcurrentTasks must provide a factory to create the task for executing.
    ///
    /// The factory must accept an input and return a future that resolves to a tuple of input and
    /// output result. The queue returns temporary errors to the caller and retains the input
    /// for a later collection attempt.
    factory: fn(I) -> BoxedStaticFuture<(I, Result<O>)>,

    /// `tasks` holds the ongoing tasks.
    ///
    /// Please keep in mind that all tasks are running in the background by `Executor`. We only need
    /// to poll the tasks to see if they are ready.
    ///
    /// Dropping task without `await` it will cancel the task.
    tasks: VecDeque<Task<Result<O, (I, Error)>>>,
    /// A failed input awaiting retry. It still occupies the front queue slot.
    /// The box keeps the queue `Unpin` and the mutex keeps it `Sync` for `Send`
    /// inputs. The queue takes ownership of the input without locking.
    retry_input: Option<Box<Mutex<I>>>,
    /// `results` stores the successful results.
    results: VecDeque<O>,

    /// The maximum number of concurrent tasks.
    concurrent: usize,
    /// The maximum number of completed tasks that can be buffered.
    prefetch: usize,
    /// Tracks completed task handles whose outputs have yet to be collected.
    /// Up to `prefetch` such handles allow extra inputs to be queued.
    completed_but_unretrieved: Arc<AtomicUsize>,
    /// hitting the last unrecoverable error.
    ///
    /// If concurrent tasks hit an unrecoverable error, it will stop executing new tasks and return
    /// an unrecoverable error to users.
    errored: bool,
}

impl<I: Send + 'static, O: Send + 'static> ConcurrentTasks<I, O> {
    /// Create a new concurrent tasks with given executor, concurrent, prefetch and factory.
    ///
    /// `prefetch` is extra completed tasks allowed in the queue before
    /// [`Self::execute`] waits to collect the head. Pass `0` when the caller
    /// does not collect results while still submitting work; otherwise failed
    /// tasks keep their inputs until collection.
    ///
    /// The factory is a function pointer that shouldn't capture any context.
    pub fn new(
        executor: Executor,
        concurrent: usize,
        prefetch: usize,
        factory: fn(I) -> BoxedStaticFuture<(I, Result<O>)>,
    ) -> Self {
        Self {
            executor,
            factory,

            tasks: VecDeque::with_capacity(concurrent),
            retry_input: None,
            results: VecDeque::with_capacity(concurrent),
            concurrent,
            prefetch,
            completed_but_unretrieved: Arc::default(),
            errored: false,
        }
    }

    /// Return true if the tasks are running concurrently.
    #[inline]
    fn is_concurrent(&self) -> bool {
        self.concurrent > 1
    }

    /// Clear all tasks and results.
    ///
    /// All ongoing tasks will be canceled and any pending retry discarded.
    pub fn clear(&mut self) {
        self.tasks.clear();
        self.retry_input = None;
        self.results.clear();
        self.completed_but_unretrieved = Arc::default();
    }

    /// Check if there are remaining space to push new tasks.
    #[inline]
    pub fn has_remaining(&self) -> bool {
        let queued = self.tasks.len() + usize::from(self.retry_input.is_some());
        let completed = self.completed_but_unretrieved.load(Ordering::Relaxed);
        // Allow up to `prefetch` completed tasks to be buffered
        queued < self.concurrent + completed.min(self.prefetch)
    }

    /// Chunk if there are remaining results to fetch.
    #[inline]
    pub fn has_result(&self) -> bool {
        !self.results.is_empty()
    }

    /// Check if concurrent tasks hit an unrecoverable error.
    #[inline]
    pub(crate) fn is_errored(&self) -> bool {
        self.errored
    }

    fn spawn_task(&self, input: I) -> Result<Task<Result<O, (I, Error)>>> {
        let completed = self.completed_but_unretrieved.clone();
        let fut = (self.factory)(input);
        self.executor.execute(async move {
            let (input, result) = fut.await;
            completed.fetch_add(1, Ordering::Relaxed);
            // Only failures need to retain their input for a retry.
            result.map_err(|err| (input, err))
        })
    }

    /// Execute the task with given input.
    ///
    /// - Execute the task in the current thread if is not concurrent.
    /// - Execute the task in the background if there are available slots.
    /// - Await the first task in the queue if there is no available slots.
    pub async fn execute(&mut self, input: I) -> Result<()> {
        if self.errored {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "concurrent tasks met an unrecoverable error",
            ));
        }

        // Short path for non-concurrent case.
        if !self.is_concurrent() {
            let (_, o) = (self.factory)(input).await;
            return match o {
                Ok(o) => {
                    self.results.push_back(o);
                    Ok(())
                }
                // We don't need to rebuild the future if it's not concurrent.
                Err(err) => Err(err),
            };
        }

        if !self.has_remaining() {
            let output = self
                .collect_task()
                .await
                .expect("tasks must be available")?;
            self.results.push_back(output);
        }

        let task = self.spawn_task(input).inspect_err(|_| self.fail())?;
        self.tasks.push_back(task);
        Ok(())
    }

    /// Fetch the successful result from the result queue.
    pub async fn next(&mut self) -> Option<Result<O>> {
        if self.errored {
            return Some(Err(Error::new(
                ErrorKind::Unexpected,
                "concurrent tasks met an unrecoverable error",
            )));
        }

        if let Some(result) = self.results.pop_front() {
            return Some(Ok(result));
        }

        self.collect_task().await
    }

    /// Pop an already-collected result without waiting or failing.
    #[inline]
    pub fn pop_result(&mut self) -> Option<O> {
        self.results.pop_front()
    }

    async fn collect_task(&mut self) -> Option<Result<O>> {
        if let Some(input) = self.retry_input.take() {
            match self.spawn_task(input.into_inner()) {
                Ok(task) => self.tasks.push_front(task),
                Err(err) => {
                    self.fail();
                    return Some(Err(err));
                }
            }
        }

        let task = self.tasks.front_mut()?;
        let result = match task.await {
            Ok(result) => result,
            Err(err) => {
                self.fail();
                return Some(Err(err));
            }
        };
        self.tasks.pop_front();
        self.completed_but_unretrieved
            .fetch_sub(1, Ordering::Relaxed);
        match result {
            Ok(output) => Some(Ok(output)),
            Err((input, err)) if err.is_temporary() => {
                self.retry_input = Some(Box::new(Mutex::new(input)));
                Some(Err(err))
            }
            Err((_, err)) => {
                self.fail();
                Some(Err(err))
            }
        }
    }

    fn fail(&mut self) {
        self.clear();
        self.errored = true;
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::task::Context;
    use std::task::Waker;

    use pretty_assertions::assert_eq;
    use rand::RngExt;
    use tokio::sync::oneshot;
    use tokio::time::sleep;

    use super::*;
    use crate::raw::Duration;

    #[tokio::test]
    async fn test_concurrent_tasks() {
        let executor = crate::test_executor();

        let mut tasks = ConcurrentTasks::new(executor, 16, 8, |(i, dur)| {
            Box::pin(async move {
                sleep(dur).await;

                // 5% rate to fail.
                if rand::rng().random_range(0..100) > 90 {
                    return (
                        (i, dur),
                        Err(Error::new(ErrorKind::Unexpected, "I'm lucky").set_temporary()),
                    );
                }
                ((i, dur), Ok(i))
            })
        });

        let mut ans = vec![];

        for i in 0..10240 {
            // Sleep up to 10ms
            let dur = Duration::from_millis(rand::rng().random_range(0..10));
            loop {
                let res = tasks.execute((i, dur)).await;
                if res.is_ok() {
                    break;
                }
            }
        }

        loop {
            match tasks.next().await.transpose() {
                Ok(Some(i)) => ans.push(i),
                Ok(None) => break,
                Err(_) => continue,
            }
        }

        assert_eq!(ans, (0..10240).collect::<Vec<_>>())
    }

    #[tokio::test]
    async fn test_concurrent_retry_waits_for_collection() {
        struct EagerExecutor(Arc<AtomicUsize>);

        impl Execute for EagerExecutor {
            fn execute(&self, mut future: BoxedStaticFuture<()>) {
                self.0.fetch_add(1, Ordering::Relaxed);
                assert!(
                    Pin::new(&mut future)
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_ready()
                );
            }
        }

        let submissions = Arc::new(AtomicUsize::new(0));
        let executor = Executor::with(EagerExecutor(submissions.clone()));
        let mut tasks = ConcurrentTasks::new(executor, 2, 1, |(id, fail_once)| {
            Box::pin(async move {
                let result = if fail_once {
                    Err(Error::new(ErrorKind::Unexpected, "temporary failure").set_temporary())
                } else {
                    Ok(id)
                };
                ((id, false), result)
            })
        });

        tasks.execute((0, true)).await.unwrap();
        tasks.execute((1, false)).await.unwrap();
        assert!(tasks.has_remaining());
        tasks.execute((2, false)).await.unwrap();

        let error = tasks.next().await.unwrap().unwrap_err();
        assert!(error.is_temporary());
        assert_eq!(submissions.load(Ordering::Relaxed), 3);
        assert!(!tasks.has_remaining());

        // At capacity, execute must collect the retained front task first.
        tasks.execute((3, false)).await.unwrap();
        assert_eq!(submissions.load(Ordering::Relaxed), 5);
        for id in 0..4 {
            assert_eq!(tasks.next().await.unwrap().unwrap(), id);
        }
        assert!(tasks.next().await.is_none());
    }

    #[tokio::test]
    async fn test_prefetch_backpressure() {
        let executor = crate::test_executor();
        let concurrent = 4;
        let prefetch = 2;

        // Create a slower task to ensure they don't complete immediately
        let mut tasks = ConcurrentTasks::new(executor, concurrent, prefetch, |i: usize| {
            Box::pin(async move {
                sleep(Duration::from_millis(100)).await;
                (i, Ok(i))
            })
        });

        // Initially, we should have space for concurrent tasks
        assert!(tasks.has_remaining(), "Should have space initially");

        // Submit concurrent tasks
        for i in 0..concurrent {
            assert!(tasks.has_remaining(), "Should have space for task {i}");
            tasks.execute(i).await.unwrap();
        }

        // Now we shouldn't have any more space (since no tasks have completed yet)
        assert!(
            !tasks.has_remaining(),
            "Should not have space after submitting concurrent tasks"
        );

        // Wait for some tasks to complete
        sleep(Duration::from_millis(150)).await;

        // Now we should have space up to prefetch limit
        for i in concurrent..concurrent + prefetch {
            assert!(
                tasks.has_remaining(),
                "Should have space for prefetch task {i}"
            );
            tasks.execute(i).await.unwrap();
        }

        // Now has_remaining should return false
        assert!(
            !tasks.has_remaining(),
            "Should not have remaining space after filling up prefetch buffer"
        );

        // Retrieve one result
        let result = tasks.next().await;
        assert!(result.is_some());

        // Now there should be space for one more task
        assert!(
            tasks.has_remaining(),
            "Should have remaining space after retrieving one result"
        );
    }

    #[tokio::test]
    async fn test_prefetch_zero() {
        let executor = crate::test_executor();
        let concurrent = 4;
        let prefetch = 0; // No prefetching allowed

        let mut tasks = ConcurrentTasks::new(executor, concurrent, prefetch, |i: usize| {
            Box::pin(async move {
                sleep(Duration::from_millis(10)).await;
                (i, Ok(i))
            })
        });

        // With prefetch=0, we can only submit up to concurrent tasks
        for i in 0..concurrent {
            tasks.execute(i).await.unwrap();
        }

        // Should not have space for more
        assert!(
            !tasks.has_remaining(),
            "Should not have remaining space with prefetch=0"
        );

        // Retrieve one result
        let result = tasks.next().await;
        assert!(result.is_some());

        // Now there should be space for exactly one more task
        assert!(
            tasks.has_remaining(),
            "Should have remaining space after retrieving one result"
        );

        // Execute one more
        tasks.execute(concurrent).await.unwrap();

        // Should be full again
        assert!(!tasks.has_remaining(), "Should be full again");
    }

    #[tokio::test]
    async fn test_clear_resets_and_detaches_completed_counter() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let executor = crate::test_executor();
            let mut tasks = ConcurrentTasks::new(
                executor,
                2,
                2,
                |(id, gate): (usize, Option<oneshot::Receiver<()>>)| {
                    Box::pin(async move {
                        if let Some(rx) = gate {
                            let _ = rx.await;
                        }
                        ((id, None), Ok(id))
                    })
                },
            );

            // Submit two fast tasks and wait until both record completion.
            tasks.execute((0, None)).await.unwrap();
            tasks.execute((1, None)).await.unwrap();
            while tasks.completed_but_unretrieved.load(Ordering::Relaxed) < 2 {
                tokio::task::yield_now().await;
            }

            let old_counter = tasks.completed_but_unretrieved.clone();
            tasks.clear();

            // A late completion on a canceled task from before `clear()` must not
            // create space for more prefetch tasks.
            old_counter.fetch_add(1, Ordering::Relaxed);

            // Submitting `concurrent` blocked tasks must fill all slots without
            // leaking prefetch capacity from cleared tasks.
            let (tx1, rx1) = oneshot::channel();
            let (tx2, rx2) = oneshot::channel();
            tasks.execute((2, Some(rx1))).await.unwrap();
            tasks.execute((3, Some(rx2))).await.unwrap();
            assert!(!tasks.has_remaining());

            let _ = tx1.send(());
            let _ = tx2.send(());
            assert_eq!(tasks.next().await.unwrap().unwrap(), 2);
            assert_eq!(tasks.next().await.unwrap().unwrap(), 3);
            assert!(tasks.next().await.is_none());
        })
        .await
        .expect("test_clear_resets_and_detaches_completed_counter timed out");
    }
}
