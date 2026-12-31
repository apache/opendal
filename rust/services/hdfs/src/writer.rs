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

use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Buf;
use futures_io::AsyncWrite;

use opendal_core::raw::*;
use opendal_core::*;

struct Staging {
    path: String,
    phase: Phase,
}

enum Phase {
    Create,
    Overwrite,
    Deleting,
    Renaming,
    Aborted,
}

pub struct HdfsWriter {
    target_path: String,
    staging: Option<Staging>,
    file: hdrs::AsyncFile,
    client: Arc<hdrs::Client>,
    size: u64,
}

impl HdfsWriter {
    pub fn new(
        target_path: String,
        tmp_path: Option<String>,
        file: hdrs::AsyncFile,
        client: Arc<hdrs::Client>,
        target_path_exists: bool,
        initial_size: u64,
    ) -> Self {
        Self {
            target_path,
            staging: tmp_path.map(|path| Staging {
                path,
                phase: if target_path_exists {
                    Phase::Overwrite
                } else {
                    Phase::Create
                },
            }),
            file,
            client,
            size: initial_size,
        }
    }
}

impl oio::Write for HdfsWriter {
    async fn write(&mut self, mut bs: Buffer) -> Result<()> {
        let len = bs.len() as u64;

        while bs.has_remaining() {
            let n = poll_fn(|cx| Pin::new(&mut self.file).poll_write(cx, bs.chunk()))
                .await
                .map_err(new_std_io_error)?;
            bs.advance(n);

            if n == 0 {
                poll_fn(|cx| Pin::new(&mut self.file).poll_flush(cx))
                    .await
                    .map_err(new_std_io_error)?;
            }
        }

        self.size += len;
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        poll_fn(|cx| Pin::new(&mut self.file).poll_close(cx))
            .await
            .map_err(new_std_io_error)?;

        // TODO: we need to make rename async.
        if let Some(stage) = &mut self.staging {
            if matches!(stage.phase, Phase::Overwrite | Phase::Deleting) {
                // Even a failed delete may have left the staged file as the only copy.
                stage.phase = Phase::Deleting;
                self.client
                    .remove_file(&self.target_path)
                    .map_err(new_std_io_error)?;
                // A close retry must not delete a new target created after this point.
                stage.phase = Phase::Renaming;
            }
            self.client
                .rename_file(&stage.path, &self.target_path)
                .map_err(new_std_io_error)?
        }

        Ok({
            let mut metadata = MetadataBuilder::unknown();
            metadata.set_file(self.size);
            metadata.build()
        })
    }

    async fn abort(&mut self) -> Result<()> {
        if let Some(stage) = &mut self.staging {
            match stage.phase {
                Phase::Create | Phase::Overwrite => {
                    poll_fn(|cx| Pin::new(&mut self.file).poll_close(cx))
                        .await
                        .map_err(new_std_io_error)?;
                    self.client
                        .remove_file(&stage.path)
                        .map_err(new_std_io_error)?;
                    stage.phase = Phase::Aborted;
                    return Ok(());
                }
                Phase::Aborted => return Ok(()),
                Phase::Deleting | Phase::Renaming => {}
            }
        }
        Err(Error::new(
            ErrorKind::Unsupported,
            "cannot abort a direct HDFS write or an overwrite after deletion starts",
        ))
    }
}
