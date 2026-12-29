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

use std::sync::Arc;

use futures::Future;
use futures::FutureExt;
use futures::TryFutureExt;
use futures::select;
use uuid::Uuid;

use crate::raw::*;
use crate::*;

/// BlockWrite is used to implement [`oio::Write`] based on block
/// uploads. By implementing BlockWrite, services don't need to
/// care about the details of uploading blocks.
///
/// # Architecture
///
/// The architecture after adopting [`BlockWrite`]:
///
/// - Services impl `BlockWrite`
/// - `BlockWriter` impl `Write`
/// - Expose `BlockWriter` as `Service::Writer`
///
/// # Notes
///
/// `BlockWrite` has an oneshot optimization when `write` has been called only once:
///
/// ```no_build
/// w.write(bs).await?;
/// w.close().await?;
/// ```
///
/// We will use `write_once` instead of starting a new block upload.
///
/// # Requirements
///
/// Services that implement `BlockWrite` must fulfill the following requirements:
///
/// - Must be a http service that could accept `AsyncBody`.
/// - Don't need initialization before writing.
/// - The caller supplies block IDs, using the service’s range encoding for resumable writes.
/// - Complete block by an ordered block id list.
pub trait BlockWrite: Send + Sync + Unpin + 'static {
    /// Whether the service can recover staged blocks by session.
    fn can_resume(&self) -> bool {
        false
    }

    /// Identify a range within a resumable session. Replaying a different
    /// range must not overwrite a block still referenced by another attempt.
    fn block_id(&self, _session: Uuid, _offset: u64, _size: u64) -> Result<Uuid> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "block writer cannot resume",
        ))
    }

    /// Return the requested session and its contiguous reusable prefix in
    /// completion order, including the byte length of each block.
    fn list_blocks(&self) -> impl Future<Output = Result<(Uuid, Vec<(Uuid, u64)>)>> + MaybeSend {
        std::future::ready(Err(Error::new(
            ErrorKind::Unsupported,
            "block writer cannot resume",
        )))
    }

    /// `write_once` writes all data to storage in a single operation.
    ///
    /// BlockWriter will call this API when:
    ///
    /// - The buffer contains all data, so `BlockWriter` can upload it in one
    ///   operation, for example, in a single network request.
    fn write_once(
        &self,
        size: u64,
        body: Buffer,
    ) -> impl Future<Output = Result<Metadata>> + MaybeSend;

    /// write_block will write a block of the data.
    ///
    /// BlockWriter will call this API and stores the result in
    /// order.
    ///
    /// - block_id is the id of the block.
    fn write_block(
        &self,
        block_id: Uuid,
        size: u64,
        body: Buffer,
    ) -> impl Future<Output = Result<()>> + MaybeSend;

    /// complete_block will complete the block upload to build the final
    /// file.
    fn complete_block(
        &self,
        block_ids: Vec<Uuid>,
    ) -> impl Future<Output = Result<Metadata>> + MaybeSend;

    /// abort_block will cancel the block upload and purge all data.
    fn abort_block(&self, block_ids: Vec<Uuid>) -> impl Future<Output = Result<()>> + MaybeSend;
}

struct WriteInput<W: BlockWrite> {
    w: Arc<W>,
    executor: Executor,
    block_id: Uuid,
    bytes: Buffer,
}

/// BlockWriter will implement [`oio::Write`] based on block
/// uploads.
pub struct BlockWriter<W: BlockWrite> {
    w: Arc<W>,
    executor: Executor,

    /// Block IDs scheduled for upload, in submission order.
    ///
    /// The IDs remain here until `abort_block` succeeds, so a failed abort can
    /// be retried with the complete list.
    scheduled_block_ids: Vec<Uuid>,
    session: Option<Uuid>,
    offset: u64,
    state: State,
    tasks: ConcurrentTasks<WriteInput<W>, Uuid>,
}

enum State {
    Open(Option<Buffer>),
    Closing,
    Aborting,
    Done,
}

impl<W: BlockWrite> BlockWriter<W> {
    /// Create a new BlockWriter.
    pub fn new(executor: impl Into<Executor>, inner: W, concurrent: usize) -> Self {
        let executor = executor.into();

        Self {
            w: Arc::new(inner),
            executor: executor.clone(),
            scheduled_block_ids: Vec::new(),
            session: None,
            offset: 0,
            state: State::Open(None),

            tasks: ConcurrentTasks::new(executor, concurrent, 0, |input| {
                Box::pin(async move {
                    let fut = input
                        .w
                        .write_block(
                            input.block_id,
                            input.bytes.len() as u64,
                            input.bytes.clone(),
                        )
                        .map_ok(|_| input.block_id);
                    match input.executor.timeout() {
                        None => {
                            let result = fut.await;
                            (input, result)
                        }
                        Some(timeout) => {
                            let result = select! {
                                result = fut.fuse() => {
                                    result
                                }
                                _ = timeout.fuse() => {
                                      Err(Error::new(
                                            ErrorKind::Unexpected, "write block timeout")
                                                .set_temporary())
                                }
                            };
                            (input, result)
                        }
                    }
                })
            }),
        }
    }

    async fn schedule(&mut self, bytes: Buffer) -> Result<()> {
        let size = bytes.len() as u64;
        let end = self
            .offset
            .checked_add(size)
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "block offset overflow"))?;
        let block_id = if self.w.can_resume() {
            let session = self.session.unwrap_or_else(Uuid::new_v4);
            let id = self.w.block_id(session, self.offset, size)?;
            self.session = Some(session);
            id
        } else {
            Uuid::new_v4()
        };
        self.tasks
            .execute(WriteInput {
                w: self.w.clone(),
                executor: self.executor.clone(),
                block_id,
                bytes,
            })
            .await?;
        // A rejected task must retry at the same offset and never enter the commit list.
        self.scheduled_block_ids.push(block_id);
        self.offset = end;
        Ok(())
    }
}

impl<W: BlockWrite> oio::Write for BlockWriter<W> {
    fn resume_token(&self) -> Result<Option<String>> {
        if !self.w.can_resume() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "block writer cannot resume",
            ));
        }
        Ok(self.session.map(|id| id.simple().to_string()))
    }

    async fn resume(&mut self) -> Result<u64> {
        let (session, blocks) = self.w.list_blocks().await?;
        let offset = blocks.iter().try_fold(0u64, |total, &(_, size)| {
            total
                .checked_add(size)
                .filter(|&end| end > total)
                .ok_or_else(|| Error::new(ErrorKind::Unexpected, "invalid block prefix length"))
        })?;
        self.session = Some(session);
        self.scheduled_block_ids = blocks.into_iter().map(|(id, _)| id).collect();
        self.offset = offset;
        Ok(offset)
    }

    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let State::Open(cache) = &self.state else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "block writer cannot accept more data while closing or aborting",
            ));
        };
        if let Some(bytes) = cache {
            self.schedule(bytes.clone()).await?;
        }
        self.state = State::Open(Some(bs));
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        match &self.state {
            State::Aborting | State::Done => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "block writer is aborting or finished",
                ));
            }
            State::Open(cache) if self.scheduled_block_ids.is_empty() => {
                let body = cache.clone().unwrap_or_default();
                let meta = self.w.write_once(body.len() as u64, body).await?;
                self.state = State::Done;
                self.session = None;
                return Ok(meta);
            }
            State::Open(cache) => {
                if let Some(bytes) = cache {
                    self.schedule(bytes.clone()).await?;
                }
                self.state = State::Closing;
            }
            State::Closing => {}
        }
        while self.tasks.next().await.transpose()?.is_some() {}
        let meta = self
            .w
            .complete_block(self.scheduled_block_ids.clone())
            .await?;
        self.state = State::Done;
        self.session = None;
        Ok(meta)
    }

    async fn abort(&mut self) -> Result<()> {
        if matches!(self.state, State::Done) {
            return Ok(());
        }
        self.tasks.clear();
        self.state = State::Aborting;
        // Keep all scheduled IDs until cleanup succeeds, including after a failed close.
        if !self.scheduled_block_ids.is_empty() {
            self.w.abort_block(self.scheduled_block_ids.clone()).await?;
            self.scheduled_block_ids.clear();
        }
        self.state = State::Done;
        self.session = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use pretty_assertions::assert_eq;
    use rand::{Rng, RngExt, rng};
    use tokio::time::sleep;

    use super::*;
    use crate::raw::oio::Write;

    struct TestWrite {
        length: u64,
        bytes: HashMap<Uuid, Buffer>,
        content: Option<Buffer>,
    }

    impl TestWrite {
        pub fn new() -> Arc<Mutex<Self>> {
            let v = Self {
                length: 0,
                bytes: HashMap::new(),
                content: None,
            };

            Arc::new(Mutex::new(v))
        }
    }

    impl BlockWrite for Arc<Mutex<TestWrite>> {
        async fn write_once(&self, size: u64, body: Buffer) -> Result<Metadata> {
            sleep(Duration::from_nanos(50)).await;

            if rng().random_bool(1.0 / 10.0) {
                return Err(
                    Error::new(ErrorKind::Unexpected, "I'm a crazy monkey!").set_temporary()
                );
            }

            let mut this = self.lock().unwrap();
            this.length = size;
            this.content = Some(body);
            Ok(MetadataBuilder::unknown().build())
        }

        async fn write_block(&self, block_id: Uuid, size: u64, body: Buffer) -> Result<()> {
            // Add an async sleep here to enforce some pending.
            sleep(Duration::from_millis(50)).await;

            // We will have 10% percent rate for write part to fail.
            if rng().random_bool(1.0 / 10.0) {
                return Err(
                    Error::new(ErrorKind::Unexpected, "I'm a crazy monkey!").set_temporary()
                );
            }

            let mut this = self.lock().unwrap();
            this.length += size;
            this.bytes.insert(block_id, body);

            Ok(())
        }

        async fn complete_block(&self, block_ids: Vec<Uuid>) -> Result<Metadata> {
            let mut this = self.lock().unwrap();
            let mut bs = Vec::new();
            for id in block_ids {
                bs.push(this.bytes[&id].clone());
            }
            this.content = Some(bs.into_iter().flatten().collect());

            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort_block(&self, _: Vec<Uuid>) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_block_writer_with_concurrent_errors() {
        let mut rng = rng();

        let mut w = BlockWriter::new(crate::test_executor(), TestWrite::new(), 8);
        let mut total_size = 0u64;
        let mut expected_content = Vec::new();

        for _ in 0..1000 {
            let size = rng.random_range(1..1024);
            total_size += size as u64;

            let mut bs = vec![0; size];
            rng.fill_bytes(&mut bs);

            expected_content.extend_from_slice(&bs);

            loop {
                match w.write(bs.clone().into()).await {
                    Ok(_) => break,
                    Err(_) => continue,
                }
            }
        }

        loop {
            match w.close().await {
                Ok(_) => break,
                Err(_) => continue,
            }
        }

        let inner = w.w.lock().unwrap();

        assert_eq!(total_size, inner.length, "length must be the same");
        assert!(inner.content.is_some());
        assert_eq!(
            expected_content,
            inner.content.clone().unwrap().to_bytes(),
            "content must be the same"
        );
    }

    #[tokio::test]
    async fn test_block_writer_with_retry_when_write_once_error() {
        let mut rng = rng();

        for _ in 1..100 {
            let mut w = BlockWriter::new(crate::test_executor(), TestWrite::new(), 8);

            let size = rng.random_range(1..1024);
            let mut bs = vec![0; size];
            rng.fill_bytes(&mut bs);

            loop {
                match w.write(bs.clone().into()).await {
                    Ok(_) => break,
                    Err(_) => continue,
                }
            }

            loop {
                match w.close().await {
                    Ok(_) => break,
                    Err(_) => continue,
                }
            }

            let inner = w.w.lock().unwrap();
            assert_eq!(size as u64, inner.length, "length must be the same");
            assert!(inner.content.is_some());
            assert_eq!(
                bs,
                inner.content.clone().unwrap().to_bytes(),
                "content must be the same"
            );
        }
    }

    #[derive(Default)]
    struct RecordingState {
        written: Vec<Uuid>,
        aborted: Vec<Uuid>,
        abort_calls: Vec<Vec<Uuid>>,
        abort_failures: usize,
        complete_calls: Vec<Vec<Uuid>>,
        fail_first_complete: bool,
        fail_write_on: Option<&'static [u8]>,
    }

    struct RecordingWrite {
        state: Arc<Mutex<RecordingState>>,
    }

    impl RecordingWrite {
        fn new() -> (Self, Arc<Mutex<RecordingState>>) {
            let state = Arc::new(Mutex::new(RecordingState::default()));
            (
                Self {
                    state: state.clone(),
                },
                state,
            )
        }
    }

    impl BlockWrite for RecordingWrite {
        async fn write_once(&self, _: u64, _: Buffer) -> Result<Metadata> {
            Ok(MetadataBuilder::unknown().build())
        }

        async fn write_block(&self, block_id: Uuid, _: u64, body: Buffer) -> Result<()> {
            let fail = {
                let mut state = self.state.lock().expect("test state mutex poisoned");
                state.written.push(block_id);
                state.fail_write_on == Some(body.to_bytes().as_ref())
            };
            if fail {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "injected write block failure",
                ));
            }

            Ok(())
        }

        async fn complete_block(&self, block_ids: Vec<Uuid>) -> Result<Metadata> {
            let mut state = self.state.lock().expect("test state mutex poisoned");
            state.complete_calls.push(block_ids);
            if std::mem::take(&mut state.fail_first_complete) {
                return Err(
                    Error::new(ErrorKind::Unexpected, "injected complete failure").set_temporary(),
                );
            }
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort_block(&self, block_ids: Vec<Uuid>) -> Result<()> {
            let mut state = self.state.lock().expect("test state mutex poisoned");
            state.abort_calls.push(block_ids.clone());
            state.aborted.extend(block_ids);

            if state.abort_failures > 0 {
                state.abort_failures -= 1;
                return Err(
                    Error::new(ErrorKind::Unexpected, "injected abort block failure")
                        .set_temporary(),
                );
            }

            Ok(())
        }
    }

    fn assert_same_block_ids(actual: &[Uuid], expected: &[Uuid]) {
        let mut actual = actual.to_vec();
        let mut expected = expected.to_vec();
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected);
    }

    async fn wait_for_writes(state: &Arc<Mutex<RecordingState>>, expected: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while state
                .lock()
                .expect("test state mutex poisoned")
                .written
                .len()
                < expected
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all scheduled blocks should start");
    }

    #[tokio::test]
    async fn test_block_writer_abort_returns_uploaded_block_ids_when_not_concurrent() -> Result<()>
    {
        let (inner, state) = RecordingWrite::new();
        let mut w = BlockWriter::new(crate::test_executor(), inner, 1);

        w.write(Buffer::from("a")).await?;
        w.write(Buffer::from("b")).await?;
        w.write(Buffer::from("c")).await?;

        let written = state
            .lock()
            .expect("test state mutex poisoned")
            .written
            .clone();
        assert_eq!(written.len(), 2);

        w.abort().await?;

        let state = state.lock().expect("test state mutex poisoned");
        assert_eq!(state.abort_calls, vec![written]);
        assert_eq!(state.aborted, state.written);
        Ok(())
    }

    #[tokio::test]
    async fn test_block_writer_abort_returns_all_scheduled_block_ids_when_concurrent() -> Result<()>
    {
        let (inner, state) = RecordingWrite::new();
        let mut w = BlockWriter::new(crate::test_executor(), inner, 4);

        for data in ["a", "b", "c", "d", "e", "f"] {
            w.write(Buffer::from(data)).await?;
        }

        wait_for_writes(&state, 5).await;
        let written = state
            .lock()
            .expect("test state mutex poisoned")
            .written
            .clone();
        assert_eq!(written.len(), 5);

        w.abort().await?;

        let state = state.lock().expect("test state mutex poisoned");
        assert_eq!(state.abort_calls.len(), 1);
        assert_same_block_ids(&state.abort_calls[0], &written);
        assert_same_block_ids(&state.aborted, &written);
        Ok(())
    }

    #[tokio::test]
    async fn test_block_writer_abort_after_partial_close_failure() -> Result<()> {
        let (inner, state) = RecordingWrite::new();
        state
            .lock()
            .expect("test state mutex poisoned")
            .fail_write_on = Some(b"b");
        let mut w = BlockWriter::new(crate::test_executor(), inner, 2);

        w.write(Buffer::from("a")).await?;
        w.write(Buffer::from("b")).await?;
        w.write(Buffer::from("c")).await?;
        w.write(Buffer::from("d")).await?;

        wait_for_writes(&state, 3).await;

        let err = w.close().await.expect_err("close should fail");
        assert!(!err.is_temporary());

        w.abort().await?;

        let state = state.lock().expect("test state mutex poisoned");
        assert_eq!(state.written.len(), 3);
        assert_eq!(state.abort_calls.len(), 1);
        assert_same_block_ids(&state.abort_calls[0], &state.written);
        assert_same_block_ids(&state.aborted, &state.written);
        Ok(())
    }

    #[tokio::test]
    async fn test_block_writer_close_can_retry_after_temporary_commit_failure() -> Result<()> {
        let (inner, state) = RecordingWrite::new();
        state.lock().unwrap().fail_first_complete = true;
        let mut w = BlockWriter::new(crate::test_executor(), inner, 1);

        w.write(Buffer::from("a")).await?;
        w.write(Buffer::from("b")).await?;
        let err = w.close().await.expect_err("first commit fails");
        assert_eq!(err.message(), "injected complete failure");
        assert!(err.is_temporary());
        let err = w
            .write(Buffer::from("extra"))
            .await
            .expect_err("final block was already scheduled");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        w.close().await?;

        let state = state.lock().unwrap();
        assert_eq!(state.written.len(), 2);
        assert_eq!(
            state.complete_calls,
            vec![state.written.clone(), state.written.clone()]
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_block_writer_abort_can_retry_after_temporary_abort_failure() -> Result<()> {
        let (inner, state) = RecordingWrite::new();
        let mut w = BlockWriter::new(crate::test_executor(), inner, 1);

        w.write(Buffer::from("a")).await?;
        w.write(Buffer::from("b")).await?;
        w.write(Buffer::from("c")).await?;

        let written = state
            .lock()
            .expect("test state mutex poisoned")
            .written
            .clone();
        assert_eq!(written.len(), 2);

        state
            .lock()
            .expect("test state mutex poisoned")
            .abort_failures = 1;

        let err = w.abort().await.expect_err("first abort should fail");
        assert_eq!(err.message(), "injected abort block failure");
        assert!(err.is_temporary());
        let err = w
            .write(Buffer::from("extra"))
            .await
            .expect_err("cleanup is still pending");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());
        let err = w.close().await.expect_err("cleanup is still pending");
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(err.is_permanent());

        w.abort().await?;

        let state = state.lock().expect("test state mutex poisoned");
        assert!(state.complete_calls.is_empty());
        assert_eq!(state.abort_calls, vec![written.clone(), written.clone()]);
        assert_eq!(state.aborted, [written.clone(), written].concat());
        Ok(())
    }
}
