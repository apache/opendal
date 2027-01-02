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

use http::StatusCode;

use super::core::parse_error;
use super::core::*;
use opendal_core::raw::*;
use opendal_core::*;

pub struct DropboxDeleter {
    core: Arc<DropboxCore>,
    ctx: OperationContext,
}

impl DropboxDeleter {
    pub fn new(core: Arc<DropboxCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }
}

impl oio::OneShotDelete for DropboxDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        if path == "/" {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "Dropbox cannot delete the configured root",
            ));
        }
        if args.recursive() && args.is_conditional() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "Dropbox does not support recursive conditional delete",
            ));
        }

        let parent_rev = args.if_version_match();
        if path.ends_with('/') && parent_rev.is_some() {
            return Err(Error::new(
                ErrorKind::ConditionNotMatch,
                "Dropbox folders do not have a revision to match",
            ));
        }
        let resp = self
            .core
            .dropbox_delete(&self.ctx, &path, parent_rev)
            .await?;

        let status = resp.status();

        match status {
            StatusCode::OK => Ok(()),
            _ => {
                let has_version_match = parent_rev.is_some();
                let err = parse_error(
                    ErrorContext::new(ServiceOperation("DeleteFile"))
                        .with_delete_match_condition(has_version_match),
                    resp,
                );
                match err.kind() {
                    ErrorKind::NotFound if !has_version_match => Ok(()),
                    _ => Err(err),
                }
            }
        }
    }
}
