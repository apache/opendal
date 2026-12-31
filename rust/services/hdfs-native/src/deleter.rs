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

use super::core::{HdfsNativeCore, parse_hdfs_error};
use opendal_core::raw::*;
use opendal_core::*;

pub struct HdfsNativeDeleter {
    core: Arc<HdfsNativeCore>,
}

impl HdfsNativeDeleter {
    pub fn new(core: Arc<HdfsNativeCore>) -> Self {
        Self { core }
    }
}

impl oio::OneShotDelete for HdfsNativeDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        if path == "/" {
            if !args.recursive() {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "cannot delete the configured root",
                ));
            }
            let children = match self.core.client.list_status(&self.core.root, false).await {
                Ok(children) => children,
                Err(hdfs_native::HdfsError::FileNotFound(_)) => return Ok(()),
                Err(err) => return Err(parse_hdfs_error(err)),
            };
            for child in children {
                // Hadoop lists a file as its own sole entry.
                if child.path.trim_end_matches('/') == self.core.root.trim_end_matches('/') {
                    continue;
                }
                self.core
                    .client
                    .delete(&child.path, true)
                    .await
                    .map_err(parse_hdfs_error)?;
            }
            return Ok(());
        }
        self.core.hdfs_delete(&path, args.recursive()).await
    }
}
