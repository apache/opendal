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
/// - Start writing without a separate initialization request.
/// - Supply fresh IDs across simultaneous uploads and process restarts.
/// - Commit blocks in the supplied order.
pub trait BlockWrite: Send + Sync + Unpin + 'static {
    /// Return a fresh, nonempty service ID. Retries reuse the same ID.
    fn new_block_id(&self) -> String;

    /// Whether this writer supports upload checkpoints.
    fn can_resume(&self) -> bool {
        false
    }

    /// Validate a restored ID locally before accepting the checkpoint.
    /// Return [`ErrorKind::ConfigInvalid`] for an incompatible ID.
    fn validate_block_id(&self, _block_id: &str) -> Result<()> {
        Ok(())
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

    /// Stage the bytes under the supplied ID. Retrying the same block must
    /// leave a single block available for completion.
    fn write_block(
        &self,
        block_id: &str,
        size: u64,
        body: Buffer,
    ) -> impl Future<Output = Result<()>> + MaybeSend;

    /// Whether this writer accepts reader input. Other writers reject it before
    /// scheduling a block.
    fn can_write_source(&self) -> bool {
        false
    }

    /// Stage one absolute source range under the supplied ID, with the same retry
    /// contract as [`BlockWrite::write_block`].
    ///
    /// `BlockWriter` stages every range, even one that covers the entire input, so
    /// a source that fails midway never reaches the target.
    fn write_block_source(
        &self,
        _block_id: &str,
        _reader: crate::Reader,
        _range: std::ops::Range<u64>,
    ) -> impl Future<Output = Result<()>> + MaybeSend {
        async {
            Err(Error::new(
                ErrorKind::Unsupported,
                "block writer does not support reader input",
            ))
        }
    }

    /// Commit the ordered (ID, byte length) pairs after all blocks succeed.
    fn complete_block(
        &self,
        blocks: &[(String, u64)],
    ) -> impl Future<Output = Result<Metadata>> + MaybeSend;

    /// Clean up all scheduled blocks, including those that may still be in flight.
    fn abort_block(&self, blocks: &[(String, u64)])
    -> impl Future<Output = Result<()>> + MaybeSend;
}

struct WriteInput<W: BlockWrite> {
    w: Arc<W>,
    executor: Executor,
    block_id: String,
    input: crate::WriteInputInner,
}

/// BlockWriter will implement [`oio::Write`] based on block
/// uploads.
pub struct BlockWriter<W: BlockWrite> {
    w: Arc<W>,
    executor: Executor,

    /// Blocks scheduled for upload, in submission order.
    ///
    /// `blocks[..confirmed]` have completed and can be checkpointed.
    /// All IDs remain here until `abort_block` succeeds, so a failed abort can
    /// be retried with the complete list.
    blocks: Vec<(String, u64)>,
    confirmed: usize,
    state: State,
    tasks: ConcurrentTasks<WriteInput<W>, ()>,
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
            blocks: Vec::new(),
            confirmed: 0,
            state: State::Open(None),

            tasks: ConcurrentTasks::new(executor, concurrent, 0, |input| {
                Box::pin(async move {
                    let fut = async {
                        match input.input.clone() {
                            crate::WriteInputInner::Buffer(bytes) => {
                                let size = bytes.len() as u64;
                                input.w.write_block(&input.block_id, size, bytes).await
                            }
                            crate::WriteInputInner::Source(reader, range) => {
                                input
                                    .w
                                    .write_block_source(&input.block_id, reader, range)
                                    .await
                            }
                        }
                    };
                    let result = match input.executor.timeout() {
                        None => fut.await,
                        Some(timeout) => race_timeout(fut, timeout).await.unwrap_or_else(|| {
                            Err(Error::new(ErrorKind::Unexpected, "write block timeout")
                                .set_temporary())
                        }),
                    };
                    (input, result)
                })
            }),
        }
    }

    /// Restore confirmed block IDs and sizes from a saved checkpoint.
    pub fn with_resume(mut self, token: Option<&WriteResumeToken>) -> Result<Self> {
        let Some(token) = token else {
            return Ok(self);
        };
        if !self.w.can_resume() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "block writer cannot resume",
            ));
        }
        let blocks = token.blocks()?;
        for (id, _) in &blocks {
            self.w.validate_block_id(id)?;
        }
        self.confirmed = blocks.len();
        self.blocks = blocks;
        Ok(self)
    }

    fn finish(&mut self) {
        self.state = State::Done;
        self.blocks.clear();
        self.confirmed = 0;
    }

    fn confirm_completed(&mut self) {
        while self.tasks.pop_result().is_some() {
            self.confirmed += 1;
        }
    }

    async fn schedule(&mut self, input: crate::WriteInputInner) -> Result<()> {
        let size = match &input {
            crate::WriteInputInner::Buffer(bytes) => bytes.len() as u64,
            crate::WriteInputInner::Source(_, range) => range.end - range.start,
        };
        // Inline execution can fail after dispatch. Retain the ID for retry or abort.
        // Concurrent execution can fail collecting an earlier task before dispatch.
        let block_id = if self.tasks.is_concurrent() {
            self.w.new_block_id()
        } else {
            if self.blocks.len() == self.confirmed {
                self.blocks.push((self.w.new_block_id(), size));
            }
            self.blocks[self.confirmed].0.clone()
        };
        self.tasks
            .execute(WriteInput {
                w: self.w.clone(),
                executor: self.executor.clone(),
                block_id: block_id.clone(),
                input,
            })
            .await?;
        if self.tasks.is_concurrent() {
            self.blocks.push((block_id, size));
        }
        Ok(())
    }
}

impl<W: BlockWrite> oio::Write for BlockWriter<W> {
    fn resume_token(&self) -> Result<Option<WriteResumeToken>> {
        if !self.w.can_resume() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "block writer cannot resume",
            ));
        }
        if matches!(self.state, State::Done) || self.confirmed == 0 {
            return Ok(None);
        }
        Ok(Some(WriteResumeToken::block(
            &self.blocks[..self.confirmed],
        )))
    }

    async fn write(&mut self, bs: Buffer) -> Result<()> {
        let State::Open(cache) = &self.state else {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "block writer cannot accept more data while closing or aborting",
            ));
        };
        if let Some(bytes) = cache {
            self.schedule(crate::WriteInputInner::Buffer(bytes.clone()))
                .await?;
            self.confirm_completed();
        }
        self.state = State::Open(Some(bs));
        Ok(())
    }

    async fn write_source(
        &mut self,
        reader: crate::Reader,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        if !self.w.can_write_source() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "block writer does not support reader input",
            ));
        }
        match &self.state {
            State::Open(None) => {}
            State::Open(Some(_)) => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot mix reader input with pending data",
                ));
            }
            _ => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "block writer cannot accept more data while closing or aborting",
                ));
            }
        }
        if range.start > range.end {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "inverted write source range",
            ));
        }
        self.schedule(crate::WriteInputInner::Source(reader, range))
            .await?;
        self.confirm_completed();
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
            State::Open(cache) if self.blocks.is_empty() => {
                let body = cache.clone().unwrap_or_default();
                let meta = self.w.write_once(body.len() as u64, body).await?;
                self.finish();
                return Ok(meta);
            }
            State::Open(cache) => {
                if let Some(bytes) = cache {
                    self.schedule(crate::WriteInputInner::Buffer(bytes.clone()))
                        .await?;
                }
                self.state = State::Closing;
            }
            State::Closing => {}
        }
        while let Some(result) = self.tasks.next().await {
            result?;
            self.confirmed += 1;
        }
        // An inline reader upload can fail without being retried before close.
        if self.confirmed != self.blocks.len() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "block writer has an incomplete block",
            ));
        }
        let meta = self.w.complete_block(&self.blocks).await?;
        self.finish();
        Ok(meta)
    }

    async fn abort(&mut self) -> Result<()> {
        if matches!(self.state, State::Done) {
            return Ok(());
        }
        self.tasks.clear();
        self.state = State::Aborting;
        // Keep all scheduled IDs until cleanup succeeds, including after a failed close.
        if !self.blocks.is_empty() {
            self.w.abort_block(&self.blocks).await?;
        }
        self.finish();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;

    use pretty_assertions::assert_eq;
    use rand::{Rng, RngExt, rng};
    use tokio::time::sleep;

    use super::*;
    use crate::raw::oio::Write;
    use crate::{Operator, Reader, services};

    struct TestWrite {
        length: u64,
        bytes: HashMap<String, Buffer>,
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
        fn new_block_id(&self) -> String {
            format!("opaque-{}", rand::random::<u64>())
        }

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

        async fn write_block(&self, block_id: &str, size: u64, body: Buffer) -> Result<()> {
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
            this.bytes.insert(block_id.to_owned(), body);

            Ok(())
        }

        async fn complete_block(&self, blocks: &[(String, u64)]) -> Result<Metadata> {
            let mut this = self.lock().unwrap();
            let mut bs = Vec::new();
            for (id, _) in blocks {
                bs.push(this.bytes[id].clone());
            }
            this.content = Some(bs.into_iter().flatten().collect());

            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort_block(&self, _: &[(String, u64)]) -> Result<()> {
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
        written: Vec<String>,
        aborted: Vec<String>,
        abort_calls: Vec<Vec<String>>,
        abort_failures: usize,
        complete_calls: Vec<Vec<String>>,
        fail_first_complete: bool,
        fail_first_write: bool,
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
        fn new_block_id(&self) -> String {
            format!("opaque-{}", rand::random::<u64>())
        }

        fn can_resume(&self) -> bool {
            true
        }

        async fn write_once(&self, _: u64, _: Buffer) -> Result<Metadata> {
            Ok(MetadataBuilder::unknown().build())
        }

        async fn write_block(&self, block_id: &str, _: u64, body: Buffer) -> Result<()> {
            let fail = {
                let mut state = self.state.lock().expect("test state mutex poisoned");
                state.written.push(block_id.to_owned());
                if std::mem::take(&mut state.fail_first_write) {
                    return Err(Error::new(ErrorKind::Unexpected, "retry write").set_temporary());
                }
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

        async fn complete_block(&self, blocks: &[(String, u64)]) -> Result<Metadata> {
            let mut state = self.state.lock().expect("test state mutex poisoned");
            state
                .complete_calls
                .push(blocks.iter().map(|(id, _)| id.clone()).collect());
            if std::mem::take(&mut state.fail_first_complete) {
                return Err(
                    Error::new(ErrorKind::Unexpected, "injected complete failure").set_temporary(),
                );
            }
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort_block(&self, blocks: &[(String, u64)]) -> Result<()> {
            let mut state = self.state.lock().expect("test state mutex poisoned");
            let block_ids: Vec<_> = blocks.iter().map(|(id, _)| id.clone()).collect();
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

    #[test]
    fn block_resume_rejects_inconsistent_ranges() {
        let valid = WriteResumeToken::block(&[("opaque/id".to_string(), 3)]);
        let roundtrip: WriteResumeToken =
            serde_json::from_slice(&serde_json::to_vec(&valid).unwrap()).unwrap();
        assert_eq!(roundtrip, valid);

        let mut empty_blocks: serde_json::Value = serde_json::to_value(&valid).unwrap();
        empty_blocks["state"]["Block"]["blocks"] = serde_json::json!([]);
        let mut zero_size: serde_json::Value = serde_json::to_value(&valid).unwrap();
        zero_size["state"]["Block"]["blocks"] = serde_json::json!([["opaque/id", 0]]);
        let mut overflow: serde_json::Value = serde_json::to_value(&valid).unwrap();
        overflow["state"]["Block"]["blocks"] =
            serde_json::json!([["first", u64::MAX], ["second", 1]]);
        let unsupported = BlockWriter::new(Executor::default(), TestWrite::new(), 1);
        assert_eq!(
            unsupported.resume_token().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            unsupported.with_resume(Some(&valid)).err().unwrap().kind(),
            ErrorKind::Unsupported
        );

        let multipart_token = WriteResumeToken::multipart("upload", &[]);
        for bad in [
            serde_json::from_value::<WriteResumeToken>(empty_blocks).unwrap(),
            serde_json::from_value::<WriteResumeToken>(zero_size).unwrap(),
            serde_json::from_value::<WriteResumeToken>(overflow).unwrap(),
            WriteResumeToken::block(&[(String::new(), 1)]),
            multipart_token,
        ] {
            let err = BlockWriter::new(Executor::default(), RecordingWrite::new().0, 1)
                .with_resume(Some(&bad))
                .err()
                .unwrap();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }

    fn assert_same_block_ids(actual: &[String], expected: &[String]) {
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
    async fn inline_retry_reuses_unconfirmed_id() -> Result<()> {
        let (inner, state) = RecordingWrite::new();
        state.lock().unwrap().fail_first_write = true;
        let mut writer = BlockWriter::new(crate::test_executor(), inner, 1);
        writer.write(Buffer::from("abc")).await?;
        assert!(
            writer
                .write(Buffer::from("d"))
                .await
                .unwrap_err()
                .is_temporary()
        );
        assert!(writer.resume_token()?.is_none());
        writer.write(Buffer::from("d")).await?;
        let token = writer.resume_token()?.unwrap();
        let saved = serde_json::to_vec(&token).unwrap();
        drop(writer);
        let restored = serde_json::from_slice(&saved).unwrap();
        let (inner, reopened) = RecordingWrite::new();
        let mut writer =
            BlockWriter::new(crate::test_executor(), inner, 1).with_resume(Some(&restored))?;
        writer.close().await?;
        let state = state.lock().unwrap();
        assert_eq!(state.written[0], state.written[1]);
        assert_eq!(token.offset(), 3);
        assert_eq!(
            reopened.lock().unwrap().complete_calls,
            [vec![state.written[0].clone()]]
        );
        Ok(())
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

    #[derive(Default)]
    struct SourceState {
        attempts: Vec<(String, String)>,
        failures: usize,
        completed: Vec<(String, u64)>,
        aborted: Vec<(String, u64)>,
    }

    struct SourceWrite(Arc<Mutex<SourceState>>);

    impl BlockWrite for SourceWrite {
        fn new_block_id(&self) -> String {
            format!("opaque-{}", rand::random::<u64>())
        }

        fn can_write_source(&self) -> bool {
            true
        }

        async fn write_once(&self, _: u64, _: Buffer) -> Result<Metadata> {
            panic!("reader input must be staged")
        }

        async fn write_block(&self, _: &str, _: u64, _: Buffer) -> Result<()> {
            panic!("reader input must not be buffered")
        }

        async fn write_block_source(
            &self,
            block_id: &str,
            reader: Reader,
            range: std::ops::Range<u64>,
        ) -> Result<()> {
            let content = reader.read(range).await?.to_vec();
            let mut state = self.0.lock().unwrap();
            state
                .attempts
                .push((block_id.to_owned(), String::from_utf8(content).unwrap()));
            if state.failures > 0 {
                state.failures -= 1;
                return Err(Error::new(ErrorKind::Unexpected, "retry block").set_temporary());
            }
            Ok(())
        }

        async fn complete_block(&self, blocks: &[(String, u64)]) -> Result<Metadata> {
            self.0.lock().unwrap().completed = blocks.to_vec();
            Ok(MetadataBuilder::unknown().build())
        }

        async fn abort_block(&self, blocks: &[(String, u64)]) -> Result<()> {
            self.0.lock().unwrap().aborted = blocks.to_vec();
            Ok(())
        }
    }

    async fn source(content: &'static str) -> Result<Reader> {
        let op = Operator::new(services::Memory::default())?;
        op.write("input", content).await?;
        op.reader("input").await
    }

    #[tokio::test]
    async fn source_ranges_commit_in_order_and_retry_under_the_same_id() -> Result<()> {
        let reader = source("0123456789").await?;
        for concurrent in [1, 2, 4] {
            let state = Arc::new(Mutex::new(SourceState {
                failures: 1,
                ..Default::default()
            }));
            let inner = SourceWrite(state.clone());
            let mut w = BlockWriter::new(crate::test_executor(), inner, concurrent);
            for range in [1..5, 5..9, 9..10] {
                while let Err(err) = w.write_source(reader.clone(), range.clone()).await {
                    assert!(err.is_temporary());
                }
            }
            while let Err(err) = w.close().await {
                assert!(err.is_temporary());
            }

            let state = state.lock().unwrap();
            assert_eq!(state.attempts.len(), 4);
            let failed = &state.attempts[0];
            assert_eq!(state.attempts.iter().filter(|v| *v == failed).count(), 2);
            let ids = state.attempts.iter().map(|(id, _)| id);
            assert_eq!(ids.collect::<HashSet<_>>().len(), 3);
            let blocks = state
                .completed
                .iter()
                .map(|(id, size)| {
                    let mut contents = state.attempts.iter().filter(|(v, _)| v == id);
                    let content = &contents.next().unwrap().1;
                    assert!(contents.all(|(_, v)| v == content));
                    (content.as_str(), *size)
                })
                .collect::<Vec<_>>();
            assert_eq!(blocks, [("1234", 4), ("5678", 4), ("9", 1)]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn failed_source_is_not_committed_by_close() -> Result<()> {
        let state = Arc::new(Mutex::new(SourceState {
            failures: 1,
            ..Default::default()
        }));
        let mut w = BlockWriter::new(crate::test_executor(), SourceWrite(state.clone()), 1);
        w.write_source(source("0123").await?, 0..4)
            .await
            .unwrap_err();
        w.close().await.unwrap_err();
        w.abort().await?;

        let state = state.lock().unwrap();
        assert!(state.completed.is_empty());
        assert_eq!(state.aborted, [(state.attempts[0].0.clone(), 4)]);
        Ok(())
    }

    #[tokio::test]
    async fn source_input_is_rejected_before_scheduling() -> Result<()> {
        let reader = source("0123").await?;

        let (inner, state) = RecordingWrite::new();
        let mut w = BlockWriter::new(crate::test_executor(), inner, 1);
        let err = w.write_source(reader.clone(), 0..4).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        w.abort().await?;
        assert!(state.lock().unwrap().abort_calls.is_empty());

        let state = Arc::new(Mutex::new(SourceState::default()));
        let mut w = BlockWriter::new(crate::test_executor(), SourceWrite(state.clone()), 1);
        w.write(Buffer::from("pending")).await?;
        let err = w.write_source(reader.clone(), 0..4).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        w.abort().await?;
        let err = w.write_source(reader, 0..4).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(state.lock().unwrap().attempts.is_empty());
        Ok(())
    }
}
