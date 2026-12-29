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
use super::core::{ErrorContext, WebhdfsCore};
use super::lister::WebhdfsLister;
use opendal_core::raw::oio::{self, List};
use opendal_core::raw::*;
use opendal_core::*;

pub struct WebhdfsDeleter {
    core: Arc<WebhdfsCore>,
    ctx: OperationContext,
}

impl WebhdfsDeleter {
    pub fn new(core: Arc<WebhdfsCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }

    async fn delete_entry(&self, path: &str, recursive: bool) -> Result<()> {
        let resp = self.core.webhdfs_delete(&self.ctx, path, recursive).await?;

        match resp.status() {
            StatusCode::OK => Ok(()),
            _ => Err(parse_error(
                ErrorContext::new(ServiceOperation("Delete")),
                resp,
            )),
        }
    }
}

impl oio::OneShotDelete for WebhdfsDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> Result<()> {
        if path != "/" {
            return self.delete_entry(&path, args.recursive()).await;
        }
        if !args.recursive() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "cannot delete the configured root",
            ));
        }

        let mut lister =
            oio::PageLister::new(WebhdfsLister::new(self.core.clone(), self.ctx.clone(), "/"));
        let mut children = Vec::new();
        while let Some(entry) = lister.next().await? {
            if entry.path() != "/" {
                children.push(entry.into_parts().0);
            }
        }
        for child in children {
            self.delete_entry(&child, true).await?;
        }
        Ok(())
    }
}
