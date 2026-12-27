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

use super::core::RemoteStorageCore;
use super::core::parse_error;
use opendal_core::raw::*;
use opendal_core::*;

pub struct RemoteStorageWriter {
    core: Arc<RemoteStorageCore>,
    ctx: OperationContext,
    path: String,
    args: OpWrite,
}

impl RemoteStorageWriter {
    pub(super) fn new(
        core: Arc<RemoteStorageCore>,
        ctx: OperationContext,
        path: &str,
        args: OpWrite,
    ) -> Self {
        Self {
            core,
            ctx,
            path: path.to_string(),
            args,
        }
    }
}

impl oio::OneShotWrite for RemoteStorageWriter {
    async fn write_once(&self, bs: Buffer) -> Result<Metadata> {
        let resp = self.core.put(&self.ctx, &self.path, &self.args, bs).await?;

        match resp.status() {
            status if status.is_success() => {
                let mut meta = MetadataBuilder::unknown();
                if let Some(etag) = parse_etag(resp.headers())? {
                    meta.etag(etag);
                }
                Ok(meta.build())
            }
            _ => Err(parse_error(ServiceOperation("Put"), resp)),
        }
    }
}
