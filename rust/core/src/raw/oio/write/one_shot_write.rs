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

use std::future::Future;
use std::sync::Arc;

use crate::raw::*;
use crate::*;

/// OneShotWrite is used to implement [`oio::Write`] based on one shot operation.
/// By implementing OneShotWrite, services don't need to care about the details.
///
/// For example, S3 `PUT Object` and fs `write_all`.
///
/// The layout after adopting [`OneShotWrite`]:
pub trait OneShotWrite: Send + Sync + Unpin + 'static {
    /// write_once write all data at once.
    ///
    /// Implementations should make sure that the data is written correctly at once.
    fn write_once(&self, bs: Buffer) -> impl Future<Output = Result<Metadata>> + MaybeSend;
    /// Send a replayable source in a single request.
    fn write_once_source(
        &self,
        _reader: Arc<dyn oio::ReadDyn>,
        _range: std::ops::Range<u64>,
    ) -> impl Future<Output = Result<Metadata>> + MaybeSend {
        async {
            Err(Error::new(
                ErrorKind::Unsupported,
                "one-shot writer does not support reader input",
            ))
        }
    }
}

enum State {
    Open(Option<OneShotInput>),
    Done,
}

enum OneShotInput {
    Buffer(Buffer),
    Source(Arc<dyn oio::ReadDyn>, std::ops::Range<u64>),
}

/// OneShotWrite is used to implement [`oio::Write`] based on one shot.
pub struct OneShotWriter<W: OneShotWrite> {
    inner: W,
    state: State,
}

impl<W: OneShotWrite> OneShotWriter<W> {
    /// Create a new one shot writer.
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            state: State::Open(None),
        }
    }
}

impl<W: OneShotWrite> oio::Write for OneShotWriter<W> {
    async fn write(&mut self, bs: Buffer) -> Result<()> {
        match self.state {
            State::Done => Err(Error::new(
                ErrorKind::Unexpected,
                "one-shot writer is finished",
            )),
            State::Open(Some(_)) => Err(Error::new(
                ErrorKind::Unsupported,
                "OneShotWriter doesn't support multiple writes to the same upload. Streaming \
                 multiple buffers requires Capability::write_can_multi. Pass the complete payload \
                 as a single buffer to Operator::write or Writer::write, or set \
                 writer_with(...).chunk(size) to fit the complete payload when its size is known.",
            )),
            State::Open(None) => {
                self.state = State::Open(Some(OneShotInput::Buffer(bs)));
                Ok(())
            }
        }
    }

    async fn write_source(
        &mut self,
        reader: Arc<dyn oio::ReadDyn>,
        range: std::ops::Range<u64>,
    ) -> Result<()> {
        match self.state {
            State::Done => Err(Error::new(
                ErrorKind::Unexpected,
                "one-shot writer is finished",
            )),
            State::Open(Some(_)) => Err(Error::new(
                ErrorKind::Unsupported,
                "one-shot writer already has input",
            )),
            State::Open(None) if range.start > range.end => Err(Error::new(
                ErrorKind::ConfigInvalid,
                "inverted write source range",
            )),
            State::Open(None) => {
                self.state = State::Open(Some(OneShotInput::Source(reader, range)));
                Ok(())
            }
        }
    }

    async fn close(&mut self) -> Result<Metadata> {
        let metadata = match &self.state {
            State::Open(Some(OneShotInput::Buffer(bs))) => {
                self.inner.write_once(bs.clone()).await?
            }
            State::Open(Some(OneShotInput::Source(reader, range))) => {
                self.inner
                    .write_once_source(reader.clone(), range.clone())
                    .await?
            }
            State::Open(None) => self.inner.write_once(Buffer::new()).await?,
            State::Done => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "one-shot writer is finished",
                ));
            }
        };
        self.state = State::Done;
        Ok(metadata)
    }

    async fn abort(&mut self) -> Result<()> {
        self.state = State::Done;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raw::oio::Write;

    #[tokio::test]
    async fn finish_prevents_another_write_once() -> Result<()> {
        struct Record;
        impl OneShotWrite for Record {
            async fn write_once(&self, bs: Buffer) -> Result<Metadata> {
                Ok(MetadataBuilder::file(bs.len() as u64).build())
            }
        }

        for abort in [true, false] {
            let mut writer = OneShotWriter::new(Record);
            writer.write(Buffer::from("abc")).await?;
            if abort {
                writer.abort().await?;
            } else {
                assert_eq!(writer.close().await?.content_length(), 3);
            }
            assert_eq!(
                writer.close().await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
            assert_eq!(
                writer.write(Buffer::new()).await.unwrap_err().kind(),
                ErrorKind::Unexpected
            );
        }
        Ok(())
    }

    struct TestWriter;

    impl OneShotWrite for TestWriter {
        async fn write_once(&self, _: Buffer) -> Result<Metadata> {
            panic!("OneShotWriter should defer writing until close")
        }
    }

    #[tokio::test]
    async fn second_write_returns_single_buffer_guidance() {
        let mut writer = OneShotWriter::new(TestWriter);
        writer.write(Buffer::from("first")).await.unwrap();

        let err = writer.write(Buffer::from("second")).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert!(err.is_permanent());
        assert!(err.message().contains("Capability::write_can_multi"));
        assert!(err.message().contains("Operator::write"));
        assert!(err.message().contains("Writer::write"));
        assert!(err.message().contains(".chunk(size)"));
    }

    #[tokio::test]
    async fn write_source_rejects_inverted_range_without_poisoning() -> Result<()> {
        struct Record;
        impl OneShotWrite for Record {
            async fn write_once(&self, bs: Buffer) -> Result<Metadata> {
                Ok(MetadataBuilder::file(bs.len() as u64).build())
            }
        }

        let mut writer = OneShotWriter::new(Record);
        let mut ranges = vec![
            std::ops::Range { start: 5, end: 2 },
            std::ops::Range { start: 1, end: 0 },
            std::ops::Range {
                start: u64::MAX,
                end: 0,
            },
            std::ops::Range {
                start: u64::MAX,
                end: u64::MAX - 1,
            },
        ];
        let mut seed: u64 = 0x10841;
        for _ in 0..32 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let a = seed;
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let b = seed;
            if a != b {
                ranges.push(std::ops::Range {
                    start: a.max(b),
                    end: a.min(b),
                });
            }
        }

        for range in ranges {
            let err = writer.write_source(Arc::new(()), range).await.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }

        // Writer must remain open and usable after rejecting invalid ranges.
        writer.write(Buffer::from("ok")).await?;

        // Existing-input and terminal-state checks take precedence over range validation.
        let err = writer
            .write_source(Arc::new(()), std::ops::Range { start: 5, end: 2 })
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);

        assert_eq!(writer.close().await?.content_length(), 2);

        let err = writer
            .write_source(Arc::new(()), std::ops::Range { start: 5, end: 2 })
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        Ok(())
    }
}
