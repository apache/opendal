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

use super::core::FolderItem;
use super::core::RemoteStorageCore;
use opendal_core::raw::oio::Entry;
use opendal_core::raw::*;
use opendal_core::*;

pub struct RemoteStorageLister {
    core: Arc<RemoteStorageCore>,
    ctx: OperationContext,
    path: String,
}

impl RemoteStorageLister {
    pub(super) fn new(core: Arc<RemoteStorageCore>, ctx: OperationContext, path: &str) -> Self {
        Self {
            core,
            ctx,
            path: path.to_string(),
        }
    }
}

impl oio::PageList for RemoteStorageLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        // Folder GETs enumerate one folder. Resolve a partial name in its parent.
        let folder = if self.path.ends_with('/') {
            self.path.as_str()
        } else {
            get_parent(&self.path)
        };
        let desc = self
            .core
            .list_folder(&self.ctx, Operation::List, folder)
            .await?;

        // A folder description is a single page. Mark the listing done only
        // after the page is processed, so a retried `next()` after a failed
        // GET sends the GET again.

        // An empty folder does not exist in remoteStorage.
        if desc.items.is_empty() {
            ctx.done = true;
            return Ok(());
        }

        if folder == self.path && folder != "/" {
            ctx.entries
                .push_back(Entry::new(folder, MetadataBuilder::dir().build()));
        }

        let prefix = if folder == "/" { "" } else { folder };
        for (name, item) in desc.items {
            let path = format!("{prefix}{name}");
            if folder != self.path && !path.starts_with(&self.path) {
                continue;
            }
            let meta = item_metadata(&path, item)?;
            ctx.entries.push_back(Entry::new(&path, meta));
        }

        ctx.done = true;
        Ok(())
    }
}

/// Build metadata from a folder description item.
fn item_metadata(path: &str, item: FolderItem) -> Result<Metadata> {
    let mut meta = if path.ends_with('/') {
        MetadataBuilder::dir()
    } else {
        let size = item.content_length.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                "remoteStorage folder description has no Content-Length for a document",
            )
            .with_context("path", path)
        })?;
        MetadataBuilder::file(size)
    };

    // Listings carry the bare ETag while response headers quote it. Quote it
    // so an ETag from a listing works in conditional requests like one from
    // stat.
    if let Some(etag) = item.etag {
        if etag.starts_with('"') {
            meta.etag(etag);
        } else {
            meta.etag(format!("\"{etag}\""));
        }
    }
    if let Some(v) = item.content_type {
        meta.content_type(v);
    }
    if let Some(v) = item.last_modified {
        meta.last_modified(Timestamp::parse_rfc2822(&v)?);
    }

    Ok(meta.build())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use http::Request;
    use http::Response;
    use http::StatusCode;
    use opendal_executor_tokio::TokioExecutor;
    use opendal_layer_retry::RetryLayer;

    use super::*;
    use crate::RemoteStorage;

    const LISTING: &str = r#"{"@context":"http://remotestorage.io/spec/folder-description","items":{"a.txt":{"ETag":"e1","Content-Type":"text/plain","Content-Length":5}}}"#;

    /// Answers the first folder GET with 503 and every later one with a listing.
    #[derive(Debug)]
    struct UnavailableOnce {
        requests: Arc<AtomicUsize>,
    }

    impl HttpTransport for UnavailableOnce {
        async fn fetch(&self, _req: Request<Buffer>) -> Result<Response<HttpBody>> {
            let (status, body) = match self.requests.fetch_add(1, Ordering::SeqCst) {
                0 => (StatusCode::SERVICE_UNAVAILABLE, ""),
                _ => (StatusCode::OK, LISTING),
            };
            let size = body.len() as u64;
            Ok(Response::builder()
                .status(status)
                .body(HttpBody::new(
                    futures::stream::iter([Ok(Buffer::from(body))]),
                    Some(size),
                ))
                .expect("response must build"))
        }
    }

    #[tokio::test]
    async fn list_retries_folder_get_after_temporary_error() -> Result<()> {
        let requests = Arc::new(AtomicUsize::new(0));
        let op = Operator::new(
            RemoteStorage::default()
                .endpoint("https://storage.example.com/alice")
                .token("token"),
        )?
        .with_context(
            OperationContext::new()
                .with_http_transport(HttpTransporter::new(UnavailableOnce {
                    requests: requests.clone(),
                }))
                .with_executor(Executor::with(TokioExecutor::default())),
        )
        .layer(
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(1))
                .with_max_times(1),
        );

        let entries = op.list("docs/").await?;

        assert_eq!(
            requests.load(Ordering::SeqCst),
            2,
            "the folder GET must be retried"
        );
        let paths: Vec<_> = entries.iter().map(|e| e.path()).collect();
        assert!(paths.contains(&"docs/a.txt"), "entries: {paths:?}");
        Ok(())
    }
}
