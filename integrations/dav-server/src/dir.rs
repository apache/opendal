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

use super::metadata::OpendalMetaData;
use super::utils::*;
use dav_server::fs::{DavDirEntry, DavMetaData, FsResult};
use futures::StreamExt;
use futures::{FutureExt, Stream};
use opendal_core::raw::normalize_path;
use opendal_core::{Entry, ErrorKind, Lister, Operator};
use std::pin::Pin;
use std::task::Poll::Ready;
use std::task::{Context, Poll, ready};

/// OpendalStream is a stream of `DavDirEntry` that is used to list the contents of a directory.
pub struct OpendalStream {
    op: Operator,
    lister: Lister,
    path: String,
    use_list_metadata: bool,
}

impl OpendalStream {
    /// Create a new opendal stream.
    pub fn new(op: Operator, lister: Lister, p: &str, use_list_metadata: bool) -> Self {
        OpendalStream {
            op,
            lister,
            path: normalize_path(p),
            use_list_metadata,
        }
    }
}

impl Stream for OpendalStream {
    type Item = FsResult<Box<dyn DavDirEntry>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let dav_stream = self.get_mut();
        loop {
            match ready!(dav_stream.lister.poll_next_unpin(cx)) {
                Some(entry) => {
                    let entry = entry.map_err(convert_error)?;
                    if entry.path() == dav_stream.path {
                        continue;
                    }
                    let webdav_entry = OpendalDirEntry {
                        op: dav_stream.op.clone(),
                        dir_entry: entry,
                        use_list_metadata: dav_stream.use_list_metadata,
                    };
                    return Ready(Some(Ok(Box::new(webdav_entry) as Box<dyn DavDirEntry>)));
                }
                None => return Ready(None),
            }
        }
    }
}

/// OpendalDirEntry is a `DavDirEntry` implementation for opendal.
pub struct OpendalDirEntry {
    op: Operator,
    dir_entry: Entry,
    use_list_metadata: bool,
}

impl DavDirEntry for OpendalDirEntry {
    fn name(&self) -> Vec<u8> {
        self.dir_entry
            .name()
            .trim_end_matches('/')
            .as_bytes()
            .to_vec()
    }

    fn metadata(&self) -> dav_server::fs::FsFuture<'_, Box<dyn DavMetaData>> {
        async move {
            let listed = self.dir_entry.metadata();
            let metadata = if self.use_list_metadata && OpendalMetaData::can_use_listing(listed) {
                listed.clone()
            } else {
                match self.op.stat(self.dir_entry.path()).await {
                    Ok(metadata) => metadata,
                    Err(err) if err.kind() == ErrorKind::NotFound && listed.is_dir() => {
                        listed.clone()
                    }
                    Err(err) => return Err(convert_error(err)),
                }
            };
            Ok(Box::new(OpendalMetaData::new(metadata)) as Box<dyn DavMetaData>)
        }
        .boxed()
    }
}
