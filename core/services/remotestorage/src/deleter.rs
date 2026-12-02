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

use super::core::RemoteStorageCore;
use super::core::parse_error;
use opendal_core::raw::*;
use opendal_core::*;

pub struct RemoteStorageDeleter {
    core: Arc<RemoteStorageCore>,
    ctx: OperationContext,
}

impl RemoteStorageDeleter {
    pub(super) fn new(core: Arc<RemoteStorageCore>, ctx: OperationContext) -> Self {
        Self { core, ctx }
    }
}

impl oio::OneShotDelete for RemoteStorageDeleter {
    async fn delete_once(&self, path: String, _args: OpDelete) -> Result<()> {
        // A folder disappears once its last document is deleted, and servers
        // reject DELETE on a folder path, so there is nothing to delete.
        if path.ends_with('/') {
            return Ok(());
        }

        let resp = self.core.delete(&self.ctx, &path).await?;

        match resp.status() {
            status if status.is_success() || status == StatusCode::NOT_FOUND => Ok(()),
            _ => Err(parse_error(ServiceOperation("Delete"), resp)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use http::Request;
    use http::Response;
    use opendal_executor_tokio::TokioExecutor;

    use super::*;
    use crate::RemoteStorage;

    /// Records request paths and answers every request with 404.
    #[derive(Debug)]
    struct NotFound {
        paths: Arc<Mutex<Vec<String>>>,
    }

    impl HttpTransport for NotFound {
        async fn fetch(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
            self.paths
                .lock()
                .expect("lock must not be poisoned")
                .push(req.uri().path().to_string());
            Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(HttpBody::new(futures::stream::empty(), Some(0)))
                .expect("response must build"))
        }
    }

    fn operator(paths: Arc<Mutex<Vec<String>>>) -> Result<Operator> {
        Ok(Operator::new(
            RemoteStorage::default()
                .endpoint("https://storage.example.com/alice")
                .token("token"),
        )?
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(NotFound { paths }))
                .with_executor(Executor::with(TokioExecutor::default())),
        ))
    }

    #[tokio::test]
    async fn delete_on_folder_path_sends_no_request() -> Result<()> {
        let paths = Arc::new(Mutex::new(Vec::new()));
        operator(paths.clone())?.delete("docs/").await?;

        assert!(paths.lock().unwrap().is_empty());
        Ok(())
    }
}
